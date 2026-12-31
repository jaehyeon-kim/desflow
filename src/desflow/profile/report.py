"""What `desflow profile` prints: the steps of one run, or the table of a split.

Both are sums. The shares of a run add up to its time. The lines of a split add up to the
time of the split, because each moment of a run is one of four things: its work, the
exchange of changes, a wait for another run, or the start and the end of its process. The
work is then divided into an Nth of the work of one run and what comes on top of it.
"""

import json
from dataclasses import dataclass, field, replace
from statistics import fmean
from typing import Any, Dict, List, Optional, Sequence, Tuple

from desflow.models.split import time_text
from desflow.profile.cases import Measured, Spans
from desflow.profile.groups import (
    CHANGES,
    LOOP,
    MODEL,
    RECORDS,
    RESOURCES,
    REST,
    STATISTICS,
    TASKS,
    VALUES,
    Step,
    shares_by_part,
)
from desflow.profile.sinks import SinkTimes

START, WAITING, TOGETHER = "start", "waiting", "at the same time"
# The parts that are no work of the model or of a sink
_BESIDE = (START, WAITING, TOGETHER)

# What the text says of each part, and what a reader can do about it
_MEANINGS = {
    START: "starting Python, loading the model and closing the run",
    LOOP: "SimPy and the clock, which run one event after the other",
    RESOURCES: "requests, queues and releases of resources, stores and containers",
    TASKS: "starting entities and taking them through their tasks",
    VALUES: "random numbers, payloads, expressions and parameters",
    RECORDS: "making the records",
    STATISTICS: "counting for the statistics",
    CHANGES: "gathering and applying the changes of a split",
    MODEL: "the functions in the files of the model",
    REST: "everything else in desflow",
    WAITING: "the model or a sink waits, such as for the last records",
    TOGETHER: "what the model and the sinks did at once",
}
_ADVICE = {
    LOOP: "Fewer steps for each entity, such as waits and tasks, make it faster.",
    RESOURCES: "Fewer resources for each entity make it faster.",
    TASKS: "Fewer tasks for each entity make it faster.",
    VALUES: "Fewer generated fields make it faster.",
    RECORDS: "Fewer records make it faster.",
    STATISTICS: "A lower statistics level makes it faster.",
    CHANGES: "A longer window makes it faster.",
    MODEL: "The functions below it are in your own files.",
}
_OF_A_SINK = "Fewer or smaller records, or larger batches, make it faster."

# The smallest share of the run for which a function has a line, and how many a part has
_LEAST_SHARE = 0.01
_MOST_STEPS = 3
_MOST_TEXT = 60


@dataclass(frozen=True)
class RunProfile:
    """Where the time of one run goes.

    Attributes:
        sim_id: The model.
        seconds: The time of the run without the profiler.
        shares: The share of each part in it, the largest first. They add up to 1. What
            the model and the sinks did at the same time is below 0.
        sinks: What happened to the records: `written`, `left out`, or `none` for a model
            without a sink.
        records: The records that the model made, or 0 when no sink takes any.
        steps: The functions of each part, with their shares in the time of the run.
        each: What each sink took, when the records were written.
    """

    sim_id: str
    seconds: float
    shares: Dict[str, float]
    sinks: str
    records: int = 0
    steps: Dict[str, List[Step]] = field(default_factory=dict)
    each: List[SinkTimes] = field(default_factory=list)

    def text(self) -> str:
        """The profile as `desflow profile` prints it."""
        lines = [self._first_line(), ""]
        shown = _rounded([100 * share for share in self.shares.values()], 100.0, 1)
        width = max(map(len, self._names()), default=0)
        micro = 1e6 * self.seconds / self.records if self.records else 0.0
        if micro:
            lines.append(f"{'share':>6}  {'µs a record':>11}")

        def line(share: float, name: str, does: str, indent: str = "") -> str:
            each = f"  {share / 100 * micro:11.3f}" if micro else ""
            return f"{share:5.1f}%{each}  {indent}{name:{width - len(indent)}}  {does}".rstrip()

        for part, percent in zip(self.shares, shown):
            if not percent and not part.startswith("sink "):
                continue
            does = _MEANINGS.get(part, "making its messages and sending them")
            lines.append(line(percent, part, does))
            for step in self._steps_of(part):
                lines.append(line(100 * step.share, step.name, _short(step.does), "  "))
        lines.append("")
        lines += self._apart(width)
        lines += [self._slowest(), _OF_SINKS[self.sinks]]
        lines.append(
            "The functions come from Python's profiler. It makes code with many short "
            "calls look slower than it is."
        )
        return "\n".join(lines)

    def _first_line(self) -> str:
        seconds = _seconds(self.seconds)
        if not self.records:
            return f"{self.sim_id} takes {seconds} s as one run."
        return (
            f"{self.sim_id} makes {self.records:,} records in {seconds} s, "
            f"{self.records / self.seconds:,.0f} a second."
        )

    def _names(self) -> List[str]:
        found = [part for part, share in self.shares.items() if share]
        for part in list(found):
            found += [f"  {step.name}" for step in self._steps_of(part)]
        for sink in self.each:
            if sink.apart is not None:
                found += [f"  {step.name}" for step in _first(sink.apart.steps)]
        return found

    def _steps_of(self, part: str) -> List[Step]:
        return _first(self.steps.get(part, []))

    def _apart(self, width: int) -> List[str]:
        """The sinks that work in a process of their own, beside the run."""
        lines = []
        for sink in self.each:
            if sink.apart is None:
                continue
            micro = 1e6 * sink.apart.per_record
            lines.append(
                f"The sink {sink.name} also works in a process of its own, beside the run: "
                f"{micro:.3f} µs a record."
            )
            for step in _first(sink.apart.steps):
                share = f"{100 * step.share:5.1f}%  {step.share * micro:11.3f}"
                text = f"{share}    {step.name:{width - 2}}  {_short(step.does)}"
                lines.append(text.rstrip())
            lines.append("")
        return lines

    def _slowest(self) -> str:
        """Which part limits the run, and what can be done."""
        for sink in self.each:
            if sink.blocked > 0.05 * self.seconds:
                return (
                    f"Slowest: the sink {sink.name}. The model waited "
                    f"{_seconds(sink.blocked)} s because its queue was full. {_OF_A_SINK}"
                )
        work = {part: s for part, s in self.shares.items() if part not in _BESIDE}
        busy = sum(work.values()) * self.seconds
        for sink in self.each:
            if sink.apart is not None and sink.apart.per_record * sink.records > busy:
                return (
                    f"Slowest: the sink {sink.name}, in its own process. It takes longer "
                    f"for a record than the run, which waits for it. {_OF_A_SINK}"
                )
        if not work:
            return "Nothing took any time."
        part = max(work, key=lambda each: work[each])
        advice = _ADVICE.get(part, _OF_A_SINK if part.startswith("sink ") else "")
        return f"Slowest: {part}, {100 * work[part]:.0f}% of the run. {advice}".rstrip()

    def json(self) -> str:
        """The profile as JSON, with `schema_version` "0"."""
        return _json(**self.fields())

    def fields(self) -> Dict[str, Any]:
        """What the JSON holds."""
        return {
            "sim_id": self.sim_id,
            "seconds": self.seconds,
            "sinks": self.sinks,
            "records": self.records,
            "shares": self.shares,
            "steps": {
                part: [_step(step) for step in steps]
                for part, steps in self.steps.items()
            },
            "sink_times": [
                {
                    "name": sink.name,
                    "records": sink.records,
                    "microseconds_a_record": 1e6 * sink.per_record,
                    "model_waited_seconds": sink.blocked,
                    "own_process": sink.apart
                    and {
                        "microseconds_a_record": 1e6 * sink.apart.per_record,
                        "steps": [_step(step) for step in sink.apart.steps],
                    },
                }
                for sink in self.each
            ],
        }


def _first(steps: Sequence[Step]) -> List[Step]:
    """The functions of a part that have a line."""
    return [step for step in steps if step.share >= _LEAST_SHARE][:_MOST_STEPS]


def _step(step: Step) -> Dict[str, Any]:
    return {"name": step.name, "does": step.does, "share": step.share}


def _short(text: str) -> str:
    """A text that fits on the line, cut between two words."""
    text = text.removeprefix("Internal: ")
    if len(text) <= _MOST_TEXT:
        return text
    return text[: _MOST_TEXT + 1].rsplit(" ", 1)[0].rstrip(",.:;") + " ..."


def run_profile(
    sim_id: str, plain: Measured, profiled: Measured, written: Optional[Measured] = None
) -> RunProfile:
    """Where the time of a run goes, with its sinks or without them.

    A sink works in a thread of its own, and Python runs one thread at a time. So the
    processor times of the model and of the sinks add up to the time of the run, but for
    what they did at the same time, outside of Python, and for the waits.

    Args:
        sim_id: The model.
        plain: The run whose records are dropped, without the profiler.
        profiled: The same run with the profiler, which gives the functions.
        written: The run whose records go to the sinks, each measured on its own.
    """
    whole = plain.runs[0].whole
    start = plain.seconds - whole
    each: List[SinkTimes] = []
    model = whole
    if written is not None and written.runs[0].each:
        run = written.runs[0]
        each, model = run.each, run.model
        # The batches held back were written after the run was measured
        whole = run.whole + sum(sink.held * sink.per_record for sink in each)
    parts = {START: start}
    for part, share in shares_by_part(profiled.runs[0].steps).items():
        parts[part] = model * share
    steps = {part: _shared(profiled, part, model / (start + whole)) for part in parts}
    for sink in each:
        part = f"sink {sink.name}"
        parts[part] = sink.records * sink.per_record
        steps[part] = _scaled(sink.steps, parts[part] / (start + whole))
    left = start + whole - sum(parts.values())
    if each:
        parts[WAITING if left > 0 else TOGETHER] = left
    records = max([sink.records for sink in each] or [plain.runs[0].records])
    return RunProfile(
        sim_id=sim_id,
        seconds=start + whole,
        shares=_shares(parts),
        sinks=_sinks_of(plain, written is not None),
        records=records,
        steps={part: found for part, found in steps.items() if found},
        each=each,
    )


def _shared(profiled: Measured, part: str, share: float) -> List[Step]:
    """The functions of one part, with their shares in the whole run."""
    found = [step for step in profiled.runs[0].steps if step.part == part]
    return _scaled(found, share)


def _scaled(steps: Sequence[Step], share: float) -> List[Step]:
    return [replace(step, share=step.share * share) for step in steps]


def _shares(parts: Dict[str, float]) -> Dict[str, float]:
    total = sum(parts.values())
    ordered = sorted(parts.items(), key=lambda each: -each[1])
    return {part: seconds / total for part, seconds in ordered}


@dataclass(frozen=True)
class SplitProfile:
    """What keeps a split from taking an Nth of the time of one run.

    The six parts are seconds, and add up to `seconds`.

    Attributes:
        sim_id: The model.
        runs: How many runs the split has.
        window: The length of a window, in simulated seconds.
        one_seconds: The time of the model as one run.
        seconds: The time of the split.
        perfect: An Nth of the work of one run.
        not_divided: What the work of a run of the split, measured alone, is more than
            that. It is below 0 when a smaller model works faster.
        at_once: What the work takes longer when all runs work at the same time.
        start: Starting Python, loading the model, and closing the runs.
        exchange: Gathering, passing and applying the changes.
        waiting: Waiting for the slowest run at the end of a window.
        sinks: What happened to the records: `written`, `left out`, or `none` for a model
            without a sink.
        first: Where the time of the first run goes, when it runs alone.
        stored: Whether the changes went through a store.
    """

    sim_id: str
    runs: int
    window: float
    one_seconds: float
    seconds: float
    perfect: float
    not_divided: float
    start: float
    at_once: float
    exchange: float
    waiting: float
    sinks: str
    first: Optional[RunProfile] = None
    stored: bool = False

    def text(self) -> str:
        """The table as `desflow profile --split` prints it."""
        digits = _digits(self.seconds)
        nth = _nth(self.runs)
        parts: List[Tuple[float, str]] = [
            (self.perfect, f"a perfect {nth} of the work"),
            (
                self.not_divided,
                "a run of the split alone needs "
                f"{'more' if self.not_divided > 0 else 'less'} than that",
            ),
            (self.start, "starting Python, loading the model and closing the runs"),
            (
                self.at_once,
                f"{self.runs} programs at once, each slower"
                if self.at_once >= 0
                else f"{self.runs} programs at once, none of them slower",
            ),
            (self.exchange, "passing the changes between the runs and applying them"),
            (self.waiting, "waiting for the slowest run after every window"),
        ]
        shown = _rounded([value for value, _ in parts], self.seconds, digits)
        total = f"{self.seconds:.{digits}f}"
        width = max(len(total), *(len(f"{abs(value):.{digits}f}") for value in shown))
        lines = [
            f"{self.sim_id} takes {_seconds(self.one_seconds)} s as one run and {total} s "
            f"as {self.runs} runs{' through the store' if self.stored else ''} with a "
            f"window of {time_text(self.window)}: "
            f"{self.one_seconds / self.seconds:.1f} times as fast.",
            "",
        ]
        for index, (value, (_, meaning)) in enumerate(zip(shown, parts)):
            if index == 1 and not value:
                continue
            sign = " " if index == 0 else "-" if value < 0 else "+"
            lines.append(f"{sign} {abs(value):{width}.{digits}f} s  {meaning}")
        lines += [f"= {total:>{width}} s  the split", ""]
        # The table of the first run says what happened to the records
        lines.append(_OF_SINKS[self.sinks] if self.first is None else self.first.text())
        return "\n".join(lines)

    def json(self) -> str:
        """The table as JSON, with `schema_version` "0"."""
        return _json(
            sim_id=self.sim_id,
            seconds=self.seconds,
            sinks=self.sinks,
            runs=self.runs,
            window_seconds=self.window,
            one_run_seconds=self.one_seconds,
            parts={
                "perfect_share": self.perfect,
                "not_divided": self.not_divided,
                "start": self.start,
                "at_once": self.at_once,
                "exchange": self.exchange,
                "waiting": self.waiting,
            },
            store=self.stored,
            first_run=self.first and self.first.fields(),
        )


def split_profile(
    sim_id: str,
    window: float,
    one: Measured,
    shares: Sequence[Measured],
    split: Measured,
    written: bool = False,
    first: Optional[RunProfile] = None,
    stored: bool = False,
) -> SplitProfile:
    """The table of a split.

    Args:
        sim_id: The model.
        window: The length of a window, in simulated seconds.
        one: The model as one run.
        shares: Each run of the split alone, one after another.
        split: The split.
        written: Whether the records went to the sinks of the model.
        first: Where the time of the first run goes.
        stored: Whether the changes went through a store.
    """
    runs = len(split.runs)
    perfect = one.runs[0].work / runs
    alone = fmean(each.runs[0].work for each in shares)
    together = fmean(run.work for run in split.runs)
    waiting = fmean(waits(split.runs))
    exchange = fmean(_apart(run) for run in split.runs) - fmean(_in_line(split.runs))
    return SplitProfile(
        sim_id=sim_id,
        runs=runs,
        window=window,
        one_seconds=one.seconds,
        seconds=split.seconds,
        perfect=perfect,
        not_divided=alone - perfect,
        # The rest of the time: before the last run is ready, and after the last is done
        start=split.seconds - together - exchange - waiting,
        at_once=together - alone,
        exchange=exchange,
        waiting=waiting,
        sinks=_sinks_of(split, written),
        first=first,
        stored=stored,
    )


def waits(runs: Sequence[Spans]) -> List[float]:
    """How long each run of a split waited for a slower one: at the end of each window for
    the last one that came, and after its own end for the last one to end. The first wait
    does not count what another run was ready later, because that is a part of the start.

    Args:
        runs: What each run noted.
    """
    last_ready, last_done = (
        max(run.ready for run in runs),
        max(run.done for run in runs),
    )
    return [
        line - min(line_first, last_ready - run.ready) + last_done - run.done
        for run, line, line_first in zip(
            runs, _in_line(runs), _in_line(runs, first=True)
        )
    ]


def _in_line(runs: Sequence[Spans], first: bool = False) -> List[float]:
    """How long each run stood at the ends of its windows, or of the first one, until the
    last run came."""
    found = [0.0] * len(runs)
    count = max(len(run.windows) for run in runs)
    for number in range(min(count, 1) if first else count):
        # A run that drained and has left takes part in no later window
        here = [i for i, run in enumerate(runs) if number < len(run.windows)]
        came = max(runs[i].windows[number].handed for i in here)
        for i in here:
            found[i] += came - runs[i].windows[number].handed
    return found


def _apart(run: Spans) -> float:
    """The seconds of a run between its work of one window and that of the next."""
    return run.done - run.ready - run.work


def _rounded(values: Sequence[float], total: float, digits: int) -> List[float]:
    """The values with so many digits that they still add up to the total as it is shown:
    those that lose most by rounding down are rounded up."""
    unit = 10**digits
    whole = [int(value * unit // 1) for value in values]
    missing = round(round(total, digits) * unit) - sum(whole)
    order = sorted(range(len(values)), key=lambda i: whole[i] - values[i] * unit)
    for i in order[: max(missing, 0)]:
        whole[i] += 1
    return [each / unit for each in whole]


def _digits(seconds: float) -> int:
    return 1 if seconds >= 5 else 2


def _seconds(seconds: float) -> str:
    return f"{seconds:.{_digits(seconds)}f}"


def _nth(number: int) -> str:
    """A share in words, such as `half` or `8th`."""
    if number == 2:
        return "half"
    ending = "th"
    if number % 100 not in (11, 12, 13):
        ending = {1: "st", 2: "nd", 3: "rd"}.get(number % 10, "th")
    return f"{number}{ending}"


def _sinks_of(measured: Measured, written: bool = False) -> str:
    if not measured.runs[0].sinks:
        return "none"
    return "written" if written else "left out"


_OF_SINKS = {
    "none": "The model has no sink, so nothing was written.",
    "written": "The records went to the sinks of the model.",
    "left out": "The sinks of the model were left out: the records were made and then "
    "dropped. --sinks writes them.",
}


def _json(**fields: Any) -> str:
    return json.dumps({"schema_version": "0", **fields}, indent=2)
