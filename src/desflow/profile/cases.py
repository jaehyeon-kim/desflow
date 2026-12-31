"""Runs a model to be measured, each time in a process of its own.

A model is measured as one run, as one share of a split that runs alone, and as the whole
split. Each process does what `desflow run` does, and notes on a clock that all processes
have in common when the model is ready, when its work is done, and what each window of a
split takes. It notes this around the functions of the engine that do these things, so the
engine has no code for it, and a run that is not measured pays nothing.
"""

import asyncio
import contextlib
import cProfile
import dataclasses
import functools
import logging
import multiprocessing
import pickle
import signal
import sys
import tempfile
import time
import traceback
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import (
    Any,
    Callable,
    ContextManager,
    Dict,
    Iterator,
    List,
    Mapping,
    Optional,
)

from desflow.blueprint.build import hold_now
from desflow.builder.context import SimulationContext, parts_of
from desflow.connectors.egress.base import BaseEgress
from desflow.core.environment import EgressMixIn, IngressMixIn, Batches
from desflow.profile.groups import Step, steps_of
from desflow.profile.sinks import SinkTimes, SinkWatch, around
from desflow.split.changes import Changes
from desflow.split.job import SplitFailed, run_job, start_process
from desflow.split.link import Failure, PipeLink
from desflow.split.memory import Collector
from desflow.split.windows import Swap, Taken
from desflow.split.worker import Job, run_one

logger = logging.getLogger(__name__)

# What a process measures: the model as one run, one share of a split alone, or the split
ONE, SHARE, SPLIT = "one", "share", "split"

# How long a process has to end after Ctrl+C
_STOP_WAIT = 5.0


class CaseFailed(RuntimeError):
    """A run that is measured failed."""


@dataclass(frozen=True)
class Case:
    """What one process measures. It is sent to the process.

    Attributes:
        job: The model with its seed, its end and its split.
        kind: `ONE`, `SHARE` or `SPLIT`.
        folder: Where the process leaves what it noted.
        index: The number of the share, from 0.
        sinks: Whether the records go to the sinks of the model.
        profiled: Whether Python's profiler runs too, which slows the run down.
        each: Whether each sink is measured on its own after the run. Only for one run.
        store: The address of the Redis through which the runs of a split swap their
            changes, or None for the split inside one command.
    """

    job: Job
    kind: str
    folder: str
    index: int = 0
    sinks: bool = False
    profiled: bool = False
    each: bool = False
    store: Optional[str] = field(default=None, repr=False)


@dataclass
class Window:
    """What one run of a split did at the end of one window, as readings of the clock.

    Attributes:
        begun: When it began to gather its changes.
        handed: When it handed them over.
        taken: When it had those of all runs.
        applied: When it had applied them.
        collected: The seconds between `handed` and `taken` in which it freed memory,
            which an ordinary run does too, inside its work.
    """

    begun: float
    handed: float = 0.0
    taken: float = 0.0
    applied: float = 0.0
    collected: float = 0.0


@dataclass
class Spans:
    """What one run noted.

    Attributes:
        ready: When the model was loaded and started, as a reading of the clock.
        done: When its simulation had reached the end and its sinks had written all.
        windows: The ends of its windows, in a split.
        steps: The functions that took the work, when it was profiled.
        sinks: How many sinks the model has.
        records: The records made, when they were dropped.
        model: The processor time of the model, without its sinks.
        each: What each sink took, when that was measured.
    """

    ready: float = 0.0
    done: float = 0.0
    windows: List[Window] = field(default_factory=list)
    steps: List[Step] = field(default_factory=list)
    sinks: int = 0
    records: int = 0
    model: float = 0.0
    each: List[SinkTimes] = field(default_factory=list)

    @property
    def work(self) -> float:
        """The seconds that the run worked on the simulation and on its records."""
        apart = sum(each.applied - each.begun - each.collected for each in self.windows)
        return self.whole - apart

    @property
    def whole(self) -> float:
        """The seconds of the work and of the ends of the windows."""
        return self.done - self.ready


@dataclass(frozen=True)
class Measured:
    """One measured process.

    Attributes:
        seconds: The time from its start to its end.
        runs: What each run noted, which is one but for a split.
    """

    seconds: float
    runs: List[Spans]


# ------------------------------------------------- in the process that runs the model


class _LeftOut(BaseEgress):
    """Stands in the place of a sink of the model and writes nothing. Its batches are
    dropped before they reach its thread, because the profiler of some versions of Python
    counts the time of every thread."""

    def __init__(self, sink: Any):
        # Such a sink is given other records, which take the run another time to make
        self.takes_visits = getattr(sink, "takes_visits", False)

    async def run(self, egress_queue: Any) -> None:
        """Waits until the run ends.

        Args:
            egress_queue: The queue of the sink, which stays empty.
        """
        await asyncio.Event().wait()


class _Alone:
    """The link of a share that runs without the others: it gets its own changes back."""

    def __init__(self, index: int):
        self._index = index

    def swap(self, number: int, swap: Swap) -> Taken:
        """See `Link.swap`.

        Args:
            number: The number of the window, from 1.
            swap: The changes of this run.
        """
        return [(self._index, swap.changes)]

    def fail(self, failure: Failure) -> None:
        """See `Link.fail`. `run_one` raises the error too.

        Args:
            failure: Why.
        """

    def closing(self) -> None:
        """See `Link.closing`."""


class _Watch:
    """Notes the spans of the run of this process.

    Args:
        sinks: Whether the records go to the sinks of the model.
        profiled: Whether Python's profiler runs during the work.
        each: What measures each sink on its own, or None.
    """

    def __init__(
        self, sinks: bool, profiled: bool = False, each: Optional[SinkWatch] = None
    ):
        self.spans = Spans()
        self._sinks = sinks
        self._profile = cProfile.Profile() if profiled else None
        self._each = each
        # The records given to each sink, by its queue
        self._given: Dict[int, int] = {}
        self._began = self._all_began = 0.0

    @contextlib.contextmanager
    def on(self) -> Iterator[None]:
        """Notes the run that happens inside the block."""
        with contextlib.ExitStack() as stack:
            for owner, name, make in (
                (SimulationContext, "start", self._start),
                (SimulationContext, "close", self._close),
                (EgressMixIn, "setup_egress", self._setup_egress),
                (IngressMixIn, "setup_ingress", self._setup_ingress),
                (Changes, "take", self._take),
                (Changes, "apply", self._apply),
                (PipeLink, "swap", self._swap),
                (_Alone, "swap", self._swap),
                (Collector, "collect", self._collect),
            ):
                stack.enter_context(around(owner, name, make))
            store = sys.modules.get("desflow.split.store")
            if store is not None:  # which needs the library of Redis
                stack.enter_context(around(store.StoreLink, "swap", self._swap))
            if not self._sinks:
                stack.enter_context(around(Batches, "put", self._drop))
            if self._each is not None:
                stack.enter_context(self._each.on())
            yield
        if self._profile is not None:
            self.spans.steps = steps_of(self._profile)
        self.spans.records = max(self._given.values(), default=0)
        if self._each is not None:
            self.spans.each = self._each.sinks

    def _drop(self, put: Callable[..., None]) -> Callable[..., None]:
        """In place of handing a batch to a sink."""

        def dropped(batches: Any, batch: list, block: bool = True, timeout: Any = None):
            self._given[id(batches)] = self._given.get(id(batches), 0) + len(batch)

        return dropped

    def _start(self, start: Callable[..., Any]) -> Callable[..., Any]:
        def started(*args: Any, **kwargs: Any) -> Any:
            env = start(*args, **kwargs)
            self.spans.ready = time.perf_counter()
            self._began = time.thread_time()
            self._all_began = time.process_time()
            if self._profile is not None:
                self._profile.enable()
            return env

        return started

    def _close(self, close: Callable[..., Any]) -> Callable[..., Any]:
        def closed(context: SimulationContext) -> None:
            if self.spans.ready and not self.spans.done:
                self.spans.model = time.thread_time() - self._began
                if self._profile is not None:
                    self._profile.disable()
                try:
                    if sys.exc_info()[0] is None:
                        self._end_sinks(context)
                finally:
                    close(context)  # also after a Ctrl+C, as in any other run
            else:
                close(context)

        return closed

    def _end_sinks(self, context: SimulationContext) -> None:
        """Lets the sinks write what they still have, and measures each on its own."""
        # That is work, and the fixed waits of the close are not. A sink that has failed
        # says so in the close
        with contextlib.suppress(RuntimeError):
            context.env.flush_egress()
        self.spans.done = time.perf_counter()
        if self._each is not None:
            here = time.thread_time() - self._began
            everywhere = time.process_time() - self._all_began
            self._each.measure_each(everywhere - here)

    def _setup_egress(self, setup: Callable[..., Any]) -> Callable[..., Any]:
        def set_up(env: Any, providers: List[Any], *args: Any, **kwargs: Any) -> Any:
            self.spans.sinks = len(providers)
            if not self._sinks:
                providers = [_LeftOut(sink) for sink in providers]
            given = setup(env, providers, *args, **kwargs)
            if self._each is not None and providers:
                self._each.set_up(env)
            return given

        return set_up

    @staticmethod
    def _setup_ingress(setup: Callable[..., Any]) -> Callable[..., Any]:
        return lambda env, providers: None  # nobody changes the model from outside

    def _take(self, take: Callable[..., bytes]) -> Callable[..., bytes]:
        def taken(changes: Changes) -> bytes:
            self.spans.windows.append(Window(time.perf_counter()))
            return take(changes)

        return taken

    def _swap(self, swap: Callable[..., Taken]) -> Callable[..., Taken]:
        def swapped(link: Any, number: int, own: Swap) -> Taken:
            window = self.spans.windows[-1]
            window.handed = time.perf_counter()
            taken = swap(link, number, own)
            window.taken = time.perf_counter()
            return taken

        return swapped

    def _collect(self, collect: Callable[..., None]) -> Callable[..., None]:
        def collected(collector: Collector) -> None:
            began = time.perf_counter()
            collect(collector)
            self.spans.windows[-1].collected = time.perf_counter() - began

        return collected

    def _apply(self, apply: Callable[..., None]) -> Callable[..., None]:
        def applied(changes: Changes, taken: Any) -> None:
            apply(changes, taken)
            self.spans.windows[-1].applied = time.perf_counter()

        return applied


@contextlib.contextmanager
def _watched(
    prepare: Callable[[int], ContextManager[Any]], folder: str, sinks: bool, index: int
) -> Iterator[None]:
    """What prepares one run of a split: its log, and what notes its spans."""
    watch = _Watch(sinks)
    with prepare(index):
        with watch.on():
            yield
        _write(folder, index, watch.spans)


def _write(folder: str, index: int, found: Any) -> None:
    (Path(folder) / f"{index}.pickle").write_bytes(pickle.dumps(found))


def _process(case: Case) -> None:
    """Runs the model of a case, and leaves what it noted, or why it failed."""
    assert case.job.prepare is not None  # the command gives it
    try:
        if sys.platform != "win32":
            # `start_process` blocked it, so Ctrl+C prints no error while Python starts
            signal.pthread_sigmask(signal.SIG_UNBLOCK, [signal.SIGINT])
        with case.job.prepare(case.index):
            if case.kind == SPLIT:
                _run_split(case)
                return
            each = SinkWatch(case.folder) if case.each else None
            watch = _Watch(case.sinks, case.profiled, each)
            with watch.on():
                if case.kind == ONE:
                    lost = _run_as_one(case)
                else:
                    lost = run_one(case.job, case.index, _Alone(case.index)).lost
            # A sink that stopped answering leaves records that the run never gave it
            _check_written(
                lost or {each.name: each.lost for each in watch.spans.each if each.lost}
            )
            _write(case.folder, 0, watch.spans)
    except KeyboardInterrupt:
        pass  # the command has it too, and leaves what is noted
    except BaseException as error:
        text = str(error)
        if not isinstance(error, (ValueError, SplitFailed, CaseFailed)):
            text = f"{type(error).__name__}: {text}"
            logger.error("".join(traceback.format_exception(error)).rstrip())
        _write(case.folder, 0, CaseFailed(text))


def _check_written(lost: Mapping[str, int]) -> None:
    """Refuses a run whose sinks did not write all records, because its time is not that of
    the work.

    Raises:
        CaseFailed: If records are lost.
    """
    if lost:
        # A sink that did not finish its last write does not know how many
        names = [
            f"{f'{count:,}' if count else 'some'} of {name}"
            for name, count in lost.items()
        ]
        raise CaseFailed(
            f"the sinks did not write all records, so the time of the run says nothing. "
            f"Lost: {', '.join(names)}. The log says why"
        )


def _load(case: Case) -> SimulationContext:
    """Builds the model as `desflow run` does, before it knows whether it is split."""
    job = case.job
    assert callable(job.source)  # the command gives a function
    with hold_now(job.now):
        return job.source()


def _run_as_one(case: Case) -> Mapping[str, int]:
    """Runs the whole model once, as fast as the computer can, and gives the records that
    each sink lost."""
    context, job = _load(case), case.job
    if job.start is not None:
        context.logical_start_time = job.start
    context.random_seed = job.seed
    run_at_full_speed(context)
    defaults = parts_of(context).defaults
    defaults.split = None
    if not case.sinks:
        # Its functions prepare the sinks
        defaults.before_run = []
    context.start(job.until, drain=job.drain)
    context.finish()
    return context.env.lost_records


def run_at_full_speed(context: SimulationContext) -> None:
    """Takes the pace out of a model, so its run waits for no clock.

    Args:
        context: The model, not started yet.
    """
    context.factor, context.go_live_at, context.strict = 0.0, None, None


def _run_split(case: Case) -> None:
    """Runs the model as a split, whose runs leave what they noted."""
    if case.store is not None:
        _run_in_store(case)
        return
    context = _load(case)
    before = parts_of(context).defaults.before_run if case.sinks else []
    assert case.job.prepare is not None  # the command gives it
    watched = functools.partial(_watched, case.job.prepare, case.folder, case.sinks)
    job = dataclasses.replace(case.job, prepare=watched)
    for end in run_job(job, before):
        _check_written(end.lost)


def _raise(error: Exception) -> None:
    raise error


def _run_in_store(case: Case) -> None:
    """Runs each part of a split in a process of its own, as one command for each does, and
    lets them swap their changes through the store."""
    name = f"profile-{uuid.uuid4().hex}"
    spawn = multiprocessing.get_context("spawn")
    parts = [
        spawn.Process(target=_part, args=(dataclasses.replace(case, index=index), name))
        for index in range(case.job.split.runs)
    ]
    try:
        for part in parts:
            start_process(part)
    except Exception:
        # The parts that have started would wait for this one without an end
        for part in parts:
            if part.pid is not None:
                part.terminate()
        raise
    finally:
        # Each has the Ctrl+C of the terminal too, and closes its sinks
        for part in parts:
            if part.pid is not None:
                part.join()
    for index, part in enumerate(parts):
        if part.exitcode:
            text = f"{case.job.name(index)} ended with exit code {part.exitcode}"
            _write(case.folder, index, CaseFailed(text))


def _part(case: Case, name: str) -> None:
    """The process of one part of a split whose changes go through a store."""
    from desflow.split.store import StoreError, run_in_store

    assert case.job.prepare is not None and case.store is not None
    watched = functools.partial(_watched, case.job.prepare, case.folder, case.sinks)
    before: List[Callable[[], Any]] = []
    try:
        if sys.platform != "win32":
            signal.pthread_sigmask(signal.SIG_UNBLOCK, [signal.SIGINT])
        if case.sinks and case.index == 0:
            try:
                before = parts_of(_load(case)).defaults.before_run
            except Exception as error:
                # The other parts wait for this one, and hear of it through the store
                before = [functools.partial(_raise, error)]
        job = dataclasses.replace(case.job, prepare=watched)
        _, end = run_in_store(job, case.index, case.store, name, case.job.seed, before)
        _check_written(end.lost)
    except KeyboardInterrupt:
        pass
    except BaseException as error:
        text = str(error)
        if not isinstance(error, (CaseFailed, SplitFailed, StoreError, ValueError)):
            text = f"{type(error).__name__}: {text}"
        _write(case.folder, case.index, CaseFailed(text))


# ------------------------------------------------- in the process of the command


def measure(
    job: Job,
    kind: str,
    index: int = 0,
    sinks: bool = False,
    profiled: bool = False,
    each: bool = False,
    store: Optional[str] = None,
) -> Measured:
    """Runs a model once in a new process, and gives what it noted.

    Args:
        job: The model with its seed, its end and its split. Its `prepare` sets up the
            log of each process.
        kind: `ONE`, `SHARE` or `SPLIT`.
        index: The number of the share, from 0.
        sinks: Whether the records go to the sinks of the model. Without it they are made
            and dropped.
        profiled: Whether Python's profiler runs too.
        each: Whether each sink is measured on its own after the run.
        store: The address of the Redis for the changes of a split, or None.

    Raises:
        CaseFailed: If the run fails.
        KeyboardInterrupt: If the user stops it. The process has ended then.
    """
    with tempfile.TemporaryDirectory(prefix="desflow-profile-") as folder:
        case = Case(job, kind, folder, index, sinks, profiled, each, store)
        # Not forked, so that Python starts as it does for a command
        process = multiprocessing.get_context("spawn").Process(
            target=_process, args=(case,)
        )
        began = time.perf_counter()
        try:
            start_process(process)
            process.join()
        except KeyboardInterrupt:
            if process.pid is not None:
                # It has the Ctrl+C of the terminal too, unless it had not begun yet
                process.join(_STOP_WAIT)
                process.terminate()
                process.join()
            raise
        ended = time.perf_counter()
        runs = _read(Path(folder), job.split.runs if kind == SPLIT else 1)
        if process.exitcode or runs is None:
            raise CaseFailed(f"the run ended with exit code {process.exitcode}")
    return Measured(ended - began, runs)


def _read(folder: Path, count: int) -> Optional[List[Spans]]:
    """What the runs noted, or None when one of them left nothing.

    Raises:
        CaseFailed: If one of them failed, also when another left nothing.
    """
    files = [folder / f"{index}.pickle" for index in range(count)]
    found = [pickle.loads(file.read_bytes()) for file in files if file.exists()]
    for each in found:
        if isinstance(each, CaseFailed):
            raise each
    return found if len(found) == count else None
