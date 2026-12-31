"""Measures the sinks of a run, each on its own.

All batches of a run go through one kind of queue, and all its sinks work in one thread, so
this is measured there and needs to know nothing of a single sink. The last batches of the
run are held back for each sink. When the model has ended, one sink after the other gets its
own: half of them for its processor time, and half with Python's profiler for its steps. So
the steps of a sink are not mixed with those of the model or of another sink, and each record
is written once.
"""

import asyncio
import contextlib
import cProfile
import functools
import os
import pickle
import signal
import time
from collections import deque
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Deque, Dict, Iterator, List, Optional, Set

from desflow.connectors.egress import _worker
from desflow.core.environment import Batches
from desflow.profile.groups import Step, steps_of

# How many batches are held back for each sink
_HELD = 100
# How often it is asked whether a sink has written all, in seconds. To ask takes time too,
# which is not that of the sink
_ASK = 0.01
# For how long a sink writes them in each of the two measurements, in seconds
_LONGEST = 1.0
# A shorter wait for a place in the queue is the time of the call itself, in seconds
_WAIT = 0.0005
# How long a process is given to notice a signal, in seconds
_NOTICE = 0.05
# How long a sink may write nothing before its measurement ends, in seconds
_STALL = 30.0


@dataclass
class ProcessTimes:
    """What a sink takes in a process of its own.

    Attributes:
        per_record: The processor time of a record, in seconds.
        steps: What takes it, the slowest first.
    """

    per_record: float
    steps: List[Step]


@dataclass
class SinkTimes:
    """What one sink takes.

    Attributes:
        name: The kind of the sink, with a number when the run has several of it.
        records: The records that the model gave it.
        held: Those that were held back until the model had ended.
        lost: The records that it did not write.
        blocked: How long the model waited because the queue of the sink was full.
        per_record: The processor time of a record in the process of the run, in seconds.
        steps: What takes it, the slowest first.
        apart: What the sink takes in a process of its own, or None without one.
    """

    name: str
    records: int = 0
    held: int = 0
    lost: int = 0
    blocked: float = 0.0
    per_record: float = 0.0
    steps: List[Step] = field(default_factory=list)
    apart: Optional[ProcessTimes] = None


@contextlib.contextmanager
def around(
    owner: Any, name: str, make: Callable[[Callable[..., Any]], Callable[..., Any]]
) -> Iterator[None]:
    """Puts another function around a method inside the block.

    Args:
        owner: The class that has the method.
        name: The name of the method.
        make: Gives the other function for the method.
    """
    before = vars(owner)[name]
    setattr(owner, name, functools.wraps(before)(make(before)))
    try:
        yield
    finally:
        setattr(owner, name, before)


@contextlib.contextmanager
def _own_program(folder: str) -> Iterator[None]:
    """Lets the own process of a sink measure itself inside the block."""
    before = _worker.PROGRAM
    _worker.PROGRAM = "desflow.profile.sink_process"
    os.environ["DESFLOW_PROFILE_FOLDER"] = folder
    try:
        yield
    finally:
        _worker.PROGRAM = before
        del os.environ["DESFLOW_PROFILE_FOLDER"]


class SinkWatch:
    """Notes what the sinks of the run of this process take.

    Args:
        folder: Where the own process of a sink leaves what it noted.
    """

    def __init__(self, folder: str):
        self.sinks: List[SinkTimes] = []
        self._folder = folder
        self._env: Any = None
        self._put: Callable[..., None] = Batches.put
        self._times: Dict[int, SinkTimes] = {}
        self._held: Dict[int, Deque[list]] = {}
        # The own process of a sink, by the arguments of the sink
        self._workers: Dict[int, _worker.Worker] = {}
        # The sinks that stopped writing, which get no more
        self._stalled: Set[int] = set()

    @contextlib.contextmanager
    def on(self) -> Iterator[None]:
        """Notes the run that happens inside the block."""
        with (
            _own_program(self._folder),
            around(Batches, "put", self._hold),
            around(_worker.Worker, "__init__", self._note_worker),
            around(_worker.Worker, "give", self._begin),
        ):
            yield

    def set_up(self, env: Any) -> None:
        """Takes the sinks of a run that has just set them up.

        Args:
            env: The environment of the run.
        """
        self._env = env
        kinds = [
            # As a blueprint names it: `JsonlStorageEgress` is `Jsonl` there
            type(run.sink.provider)
            .__name__.removesuffix("Egress")
            .removesuffix("Storage")
            .lower()
            for run in env._egress_sinks
        ]
        for index, (kind, run) in enumerate(zip(kinds, env._egress_sinks)):
            several = kinds.count(kind) > 1
            number = kinds[: index + 1].count(kind)
            times = SinkTimes(f"{kind} {number}" if several else kind)
            self.sinks.append(times)
            self._times[id(run.batches)] = times
            self._held[id(run.batches)] = deque()

    def _hold(self, put: Callable[..., None]) -> Callable[..., None]:
        self._put = put

        def held(batches: Any, batch: list, block: bool = True, timeout: Any = None):
            times = self._times.get(id(batches))
            if times is None:
                return put(batches, batch, block, timeout)
            waiting = self._held[id(batches)]
            if len(waiting) >= _HELD:
                began = time.perf_counter()
                try:
                    # It raises when the queue stays full, and the run tries again
                    put(batches, waiting[0], block, timeout)
                finally:
                    spent = time.perf_counter() - began
                    if spent > _WAIT:
                        times.blocked += spent
                waiting.popleft()
            waiting.append(batch)
            times.records += len(batch)

        return held

    def _note_worker(self, init: Callable[..., None]) -> Callable[..., None]:
        def noted(worker: Any, factory: Any, arguments: dict, attributes: dict) -> None:
            init(worker, factory, arguments, attributes)
            self._workers[id(arguments)] = worker

        return noted

    def _begin(self, give: Callable[..., None]) -> Callable[..., None]:
        begun = set()

        def given(worker: Any, *args: Any, **kwargs: Any) -> None:
            if id(worker) not in begun:
                # It listens by now, because it has said that it is ready
                begun.add(id(worker))
                self._tell(worker, "SIGUSR1")
            give(worker, *args, **kwargs)

        return given

    def measure_each(self, together: float) -> None:
        """Gives each sink the batches that were held back, and notes what it takes. The
        sinks have written all others.

        The time of all sinks during the run is exact, and that of one sink alone is short
        and holds the waits around it. So the second only says how the first is divided.

        Args:
            together: The processor time that all sinks took during the run, in seconds.
        """
        while self.sinks and self._env._egress_loop is None:
            time.sleep(
                0.001
            )  # a short run can end before the thread of the sinks starts
        for run, times in zip(self._env._egress_sinks, self.sinks):
            held = self._held[id(run.batches)]
            times.held = sum(map(len, held))
            if held and not run.failed:
                done = asyncio.run_coroutine_threadsafe(
                    self._measure(run, times, held), self._env._egress_loop
                )
                done.result()
            times.lost = run.lost() + sum(map(len, held))
        alone = sum((each.records - each.held) * each.per_record for each in self.sinks)
        if alone:
            for each in self.sinks:
                each.per_record *= together / alone

    async def _measure(self, run: Any, times: SinkTimes, held: Deque[list]) -> None:
        """Lets one sink write its batches. It runs in the thread of the sinks, so no
        other thread works meanwhile."""
        worker = self._workers.get(id(getattr(run.sink.provider, "_arguments", None)))
        if worker is not None and (worker.gone or not worker.ready):
            worker = None
        # What the own process took since its first batch, which is exact for a whole run
        counted = times.records - times.held
        if counted:
            self._tell(worker, "SIGUSR1")
            await asyncio.sleep(_NOTICE)
        # The first batch shows how many the sink can write in the time
        began, before = time.perf_counter(), time.process_time()
        records = await self._write(run, held, 1)
        if records:
            # It stands for a run too short for more
            times.per_record = (time.process_time() - before) / records
        most = max(1, int(_LONGEST / (time.perf_counter() - began)))
        count = min((len(held) + 1) // 2, most)
        before = time.process_time()
        more = await self._write(run, held, count)
        if more:
            times.per_record = (time.process_time() - before) / more
        if not counted:
            counted = records + more
            self._tell(worker, "SIGUSR1")
            await asyncio.sleep(_NOTICE)
        self._tell(worker, "SIGUSR2")
        await asyncio.sleep(_NOTICE)
        profile = cProfile.Profile()
        await self._write(run, held, count, profile)
        self._tell(worker, "SIGUSR2")
        times.steps = steps_of(profile, waits=False)
        if worker is not None:
            times.apart = await self._read(worker, counted)
        await self._write(run, held, len(held))

    async def _write(
        self,
        run: Any,
        held: Deque[list],
        count: int,
        profile: Optional[cProfile.Profile] = None,
    ) -> int:
        """Lets a sink write some batches, and waits until it has written them.

        Args:
            run: The sink.
            held: The batches, which are taken out.
            count: How many of them.
            profile: What notes the steps meanwhile, or None.

        Returns:
            int: The records of these batches.
        """
        records = 0
        count = min(count, len(held))
        while count and not run.failed and id(run) not in self._stalled:
            # The queue can be set to hold fewer
            some = min(count, max(run.batches.maxsize, 1))
            for _ in range(some):
                batch = held.popleft()
                self._put(run.batches, batch, False)
                records += len(batch)
            count -= some
            if profile is not None:
                profile.enable()
            try:
                if not await _written(run):
                    self._stalled.add(id(run))
            finally:
                if profile is not None:
                    profile.disable()
        return records

    @staticmethod
    def _tell(worker: Optional[_worker.Worker], name: str) -> None:
        """Tells the own process of a sink to note its time, or to begin or end its
        profile. Only a system that has the signal has such a process."""
        if worker is not None and worker._process.poll() is None:
            os.kill(worker._process.pid, getattr(signal, name))

    async def _read(
        self, worker: _worker.Worker, records: int
    ) -> Optional[ProcessTimes]:
        """What the own process of a sink left, or None when it left nothing."""
        file = Path(self._folder) / f"sink-{worker._process.pid}.pickle"
        for _ in range(100):
            if file.exists():
                seconds, steps = pickle.loads(file.read_bytes())
                return ProcessTimes(seconds / max(records, 1), steps)
            await asyncio.sleep(_NOTICE)
        return None


async def _written(run: Any) -> bool:
    """Waits until a sink has written all that is in its queue.

    Returns:
        bool: Whether it has. A sink that failed or writes no more has not.
    """
    last: Any = None
    until = 0.0
    while not run.failed:
        waiting = run.batches.qsize(), getattr(run.sink.provider, "active_tasks", 0)
        # `writes` tells it for a sink that does not count what it writes
        if not any(waiting) and run.batches.drained() and not run.writes():
            return True
        if waiting != last:
            last, until = waiting, time.monotonic() + _STALL
        elif time.monotonic() > until:
            return False
        await asyncio.sleep(_ASK)
    return False
