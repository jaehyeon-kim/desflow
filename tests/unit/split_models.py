"""What the tests of runs in step share: a sink that keeps the records, and the runs of a
split in one process."""

import asyncio
import contextlib
import queue
import time
from typing import Any, Callable, Dict, Iterator, List, NamedTuple, Optional
from unittest import mock

from desflow import SimulationContext, Split
from desflow.builder.context import parts_of
from desflow.builder.division import Division
from desflow.connectors.egress.base import BaseEgress
from desflow.split.changes import Changes
from desflow.split.windows import windows


class Keep(BaseEgress):
    """A sink that keeps every record."""

    def __init__(self):
        self.records: List[Dict[str, Any]] = []

    async def run(self, egress_queue):
        while True:
            try:
                self.records.extend(egress_queue.get_nowait())
            except queue.Empty:
                await asyncio.sleep(0.001)


class Start(NamedTuple):
    """One record of a task."""

    at: float
    key: str
    task: str
    instance: Any
    payload: Any


@contextlib.contextmanager
def short_waits() -> Iterator[None]:
    """Shortens the half second that the end of a run gives to files, which `Keep` does
    not need."""
    sleep = time.sleep
    with mock.patch("time.sleep", lambda seconds: sleep(min(seconds, 0.002))):
        yield


def division(split: Split, index: int, seed: int = 7) -> Optional[Division]:
    """One run of a split with a seed of its own, or None for an ordinary run."""
    return Division(index, split, seed, seed * 100 + index) if split.runs > 1 else None


def runs_of(
    make: Callable[[], SimulationContext],
    split: Split,
    until: Any = None,
    prepare: Callable[[SimulationContext], Any] = lambda context: None,
) -> List[List[Start]]:
    """The records of the tasks in each run of a split, run in this process one after
    another without an exchange."""
    found = []
    for index in range(split.runs):
        context, sink = make(), Keep()
        context.add_egress(sink)
        parts_of(context).defaults.division = division(split, index)
        context.start(until=until)
        prepare(context)
        with short_waits():
            context.finish()
        found.append(starts(sink.records))
    return found


def starts(records: List[Dict[str, Any]]) -> List[Start]:
    """The records of tasks, without the telemetry."""
    return [
        Start(
            each["sim_ts"], each["key"], each["task"], each["instance"], each["value"]
        )
        for each in records
        if each["stream_type"] == "event"
    ]


class Lockstep:
    """The runs of a split in one process, which go on window by window together.

    Attributes:
        contexts: The context of each run.
        sinks: What each run wrote.
        seen: What `look` gave for each run, once it had applied the changes of a window.
    """

    def __init__(
        self,
        make: Callable[[], SimulationContext],
        split: Split,
        until: Any,
        drain: Any = None,
        seed: int = 7,
        look: Optional[Callable[[SimulationContext], Any]] = None,
    ):
        self.contexts, self.sinks, self._runs = [], [], {}
        self.seen: List[List[Any]] = [[] for _ in range(split.runs)]
        self._look = look
        for index in range(split.runs):
            context, sink = make(), Keep()
            part = Division(index, split, seed, seed * 100 + index)
            context.add_egress(sink)
            parts_of(context).defaults.division = part
            changes = Changes(context, part)
            context.start(until=until, drain=drain)
            self.contexts.append(context)
            self.sinks.append(sink)
            self._runs[index] = windows(
                context, changes, split.window, until, bool(drain)
            )

    def run(self) -> None:
        """Goes on to the end, window by window."""
        apply = Changes.apply

        def applied(changes: Changes, taken: Any) -> None:
            apply(changes, taken)
            if self._look is not None:
                index = self.contexts.index(changes._context)
                self.seen[index].append(self._look(changes._context))

        with mock.patch.object(Changes, "apply", applied):
            self._run()

    def _run(self) -> None:
        swaps = {index: next(run) for index, run in self._runs.items()}
        while swaps:
            taken = [(index, swap.changes) for index, swap in sorted(swaps.items())]
            going = {}
            for index, swap in swaps.items():
                try:
                    going[index] = self._runs[index].send(taken)
                    assert not swap.leaves
                except StopIteration:
                    assert swap.leaves
            swaps = going

    def finish(self) -> List[List[Start]]:
        """Runs every run to its end, and gives the records of each."""
        self.run()
        with short_waits():
            for context in self.contexts:
                context.finish()
        return [starts(sink.records) for sink in self.sinks]

    def close(self) -> None:
        """Closes every run where it is."""
        with short_waits():
            for context in self.contexts:
                context.close()
