"""The work and the capacity of each resource between scenario steps, and over a run.

Work left from an interval with too few units is done in the next one, so the
intervals are not independent and no wait or queue length follows from them. Each
interval has the work that arrives in it beside its units, and the run has one ratio
for each resource: all the work divided by all the open capacity.
"""

from typing import Any, Dict, List, NamedTuple, Optional, Sequence, Tuple

from desflow.explain import loads, support
from desflow.explain.arrivals import arrival_results
from desflow.explain.formulas import UNSTABLE_AT
from desflow.explain.models import (
    VERIFY_HINT,
    Explanation,
    Interval,
    IntervalLoad,
    RunLoad,
)
from desflow.explain.periods import Period
from desflow.explain.rates import REACHED, task_results

_NO_END = "the run has no end, so it has no total work; set run.until"
_STOPPED = "run.stop can end a run before run.until, so its total work is not known"
_NO_LIMIT = "it has no limit on its units"
_NO_UNITS = "it has no units in the whole run while work arrives"
_OPENING = (
    "it also starts entities at the start of the run (initial), which its rate does "
    "not count" + VERIFY_HINT
)

_LATE = (
    "the run keeps a gap it has drawn when a step changes the arrival, and that gap is "
    "long beside an interval" + VERIFY_HINT
)

_DELAYED = (
    "it waits for first_at, which the intervals do not show; start it with active: false "
    "and turn it on with an activate step at that time"
)
# The share of the work in the measured time that may move over its edges
_MOST_MOVED = 0.01


class Average(NamedTuple):
    """A value averaged over the measured time, or the reason there is none."""

    value: Optional[float]
    reason: Optional[str]


def interval_results(
    periods: Sequence[Period], stopped: bool
) -> Tuple[List[Interval], List[RunLoad]]:
    """Each interval's rates and loads, and each resource's load over the run.

    Args:
        periods: The parts of the run, as `periods.periods` gives them.
        stopped: Whether `run.stop` can end the run before `run.until`.

    Returns:
        Tuple[List[Interval], List[RunLoad]]: The intervals in time order, and one
            load for each resource.
    """
    reasons: Dict[str, str] = {}
    intervals = [_interval(period, reasons) for period in periods]
    names = [load.resource for load in intervals[0].loads] if intervals else []
    return intervals, [
        _run_load(name, intervals, reasons.get(name), stopped) for name in names
    ]


def _interval(period: Period, reasons: Dict[str, str]) -> Interval:
    """One interval's rates and loads; `reasons` gains why a resource has none."""
    graph = period.graph
    arrivals = arrival_results(graph)
    for arrival in arrivals:
        if arrival.name in period.opening:
            arrival.rate, arrival.reason = None, _OPENING
        elif arrival.name in period.delayed:
            arrival.rate, arrival.reason = None, _DELAYED
        elif arrival.name in period.off:
            arrival.rate, arrival.reason = 0.0, None
        elif arrival.name in period.late:
            arrival.rate, arrival.reason = None, _LATE
    tasks = task_results(graph, arrivals)
    for arrival in arrivals:
        if arrival.rate is None:
            unknown_rate = f"arrival {arrival.name} has no known rate"
            after = set(support.after(graph, [f"arrival:{arrival.name}"]))
            for task in tasks:
                if task.reason == unknown_rate or (
                    task.reason == REACHED and f"task:{task.name}" in after
                ):
                    task.reason = f"{unknown_rate}: {arrival.reason}"
    # A queue's order changes who waits, not how much work arrives
    marks = support.static_marks(graph, order=False)
    for task in tasks:
        if f"task:{task.name}" in marks and task.rate is not None:
            task.rate, task.reason = None, marks[f"task:{task.name}"]
    by_id = {f"task:{task.name}": task for task in tasks}
    users = loads.users(graph)
    found = []
    for node in loads.resources(graph):
        using = [by_id[task] for task in users[node.id]]
        unknown = [task for task in using if task.rate is None]
        load = IntervalLoad(resource=node.label, capacity=node.capacity)
        if unknown:
            reasons.setdefault(
                node.label,
                f"task {unknown[0].name} has no known rate: {unknown[0].reason}",
            )
        else:
            load.rate = sum(task.rate or 0.0 for task in using)
            load.work = sum((task.rate or 0.0) * task.service_mean for task in using)
            load.overloaded = (
                node.capacity is not None
                and load.work > 0
                and load.work >= UNSTABLE_AT * node.capacity
            )
        found.append(load)
    return Interval(
        start=period.start,
        end=period.end,
        arrivals={arrival.name: arrival.rate for arrival in arrivals},
        tasks={task.name: task.rate for task in tasks},
        services={task.name: task.service_mean for task in tasks},
        loads=found,
    )


def _run_load(
    name: str, intervals: List[Interval], unknown: Optional[str], stopped: bool
) -> RunLoad:
    """A resource's work and open capacity over the run, with their ratio."""
    result = RunLoad(resource=name)
    if unknown is not None:
        result.reason = unknown
        return result
    if stopped or intervals[-1].end is None:
        result.reason = _STOPPED if stopped else _NO_END
        return result
    found = [(_length(i), _of(i, name)) for i in intervals]
    result.work = sum(length * (load.work or 0.0) for length, load in found)
    if any(load.capacity is None for _, load in found):
        result.reason = _NO_LIMIT
        return result
    result.capacity = sum(length * (load.capacity or 0) for length, load in found)
    if result.capacity > 0:
        result.load = result.work / result.capacity
    elif result.work > 0:
        result.reason = _NO_UNITS
    else:
        result.load = 0.0
    return result


def _length(interval: Interval) -> float:
    assert interval.end is not None
    return interval.end - interval.start


def _of(interval: Interval, resource: str) -> IntervalLoad:
    return next(load for load in interval.loads if load.resource == resource)


def bottleneck(run_loads: Sequence[RunLoad]) -> Optional[str]:
    """The resource with the highest load over the run, one with work and no units
    first.

    Args:
        run_loads: Each resource's load over the run.

    Returns:
        Optional[str]: Its name, or None when no resource has a load.
    """
    ranked = [
        (float("inf") if r.load is None else r.load, r.resource)
        for r in run_loads
        if r.load is not None or r.reason == _NO_UNITS
    ]
    return max(ranked, key=lambda pair: pair[0])[1] if ranked else None


def _time_in(explanation: Explanation, names: Sequence[str]) -> float:
    """The mean time an entity is served in some tasks, without its waits. Tasks that run
    side by side are added, so it is not below the time that passes."""
    graph = explanation.graph
    sources: Dict[str, List[str]] = {name: [] for name in names}
    for arrival in explanation.arrivals:
        for node in support.after(graph, [f"arrival:{arrival.name}"]):
            name = node.split(":", 1)[1]
            if name in sources:
                sources[name].append(arrival.name)
    longest = 0.0
    for interval in explanation.intervals:
        total = 0.0
        for name, starts in sources.items():
            started = sum(interval.arrivals[a] or 0.0 for a in starts)
            if started > 0:
                visits = (interval.tasks[name] or 0.0) / started
                # The mean over several arrivals hides one whose entities all come
                visits = max(visits, 1.0) if len(starts) > 1 else visits
                total += interval.services[name] * visits
        longest = max(longest, total)
    return longest


def _before(explanation: Explanation, resource: str) -> List[str]:
    """The tasks an entity can pass before a task that uses the resource."""
    graph = explanation.graph
    using = set(loads.users(graph)[f"resource:{resource}"])
    return [
        task.name
        for task in explanation.tasks
        if using & set(support.affected(graph, [f"task:{task.name}"]))
    ]


def _moves(
    values: Sequence[Tuple[Interval, float]],
    delay: float,
    start: float,
    end: float,
    drain: Any,
) -> bool:
    """Whether what arrives in the measured time differs from what is served in it, when
    each entity is served `delay` seconds after it arrives.

    Args:
        values: A value of each interval, for each second of it.
        delay: The time from an arrival to the service.
        start: The start of the measured time.
        end: Its end.
        drain: The model's `run.drain`: with True, what arrives before the end counts.
    """

    def total(first: float, last: float) -> float:
        return sum(value * _overlap(i, first, last) for i, value in values)

    first = values[0][0].start
    # What the warm-up leaves comes in, and what a run without a drain leaves goes out
    served = total(max(start - delay, first), end if drain is True else end - delay)
    arrived = total(start, end)
    return abs(served - arrived) > _MOST_MOVED * arrived


def average_utilization(
    explanation: Explanation, resource: str, start: float, end: float, drain: Any
) -> Average:
    """The utilisation a run should measure for a resource between two times.

    Args:
        explanation: The analysis, with its intervals.
        resource: The resource's name.
        start: The start of the measured time, a reading of the clock.
        end: Its end, the end of the run.
        drain: The model's `run.drain`.

    Returns:
        Average: The mean of each interval's work over its units, by time; or why
            there is none.
    """
    load = next(r for r in explanation.run_loads if r.resource == resource)
    if load.reason not in (None, _NO_LIMIT):
        return Average(None, load.reason)
    if explanation.intervals[-1].end != end:
        return Average(None, "the intervals are for a run with another end")
    # Work held back at one resource reaches the others later too
    for interval in explanation.intervals:
        for one in interval.loads:
            if one.overloaded or (one.capacity == 0 and _used(explanation, one)):
                name = "it" if one.resource == resource else one.resource
                state = "closed" if one.capacity == 0 else "overloaded"
                return Average(
                    None,
                    f"{name} is {state} from {interval.start:g} s, and the work left "
                    "then is done in a later interval",
                )
    if len({_of(i, resource).capacity for i in explanation.intervals}) > 1:
        return Average(
            None,
            "its units change, and some work of one interval is done with the units of "
            "the next",
        )
    shares = []
    for interval in explanation.intervals:
        found = _of(interval, resource)
        units = found.capacity
        shares.append((interval, 0.0 if units is None else (found.work or 0) / units))
    delay = _time_in(explanation, _before(explanation, resource))
    if _moves(shares, delay, start, end, drain):
        return Average(
            None,
            "the tasks before it take long, so it does some work of the measured time "
            "after it, or work of the warm-up in it",
        )
    total = sum(share * _overlap(i, start, end) for i, share in shares)
    return Average(total / (end - start), None)


def _used(explanation: Explanation, load: IntervalLoad) -> bool:
    """Whether work can reach a resource in some interval of the run."""
    return any(_of(i, load.resource).work != 0 for i in explanation.intervals)


def average_rate(
    explanation: Explanation,
    arrival: str,
    flow: Sequence[str],
    start: float,
    end: float,
    drain: Any,
) -> Average:
    """The finished flows a second that a run should measure for an arrival.

    Args:
        explanation: The analysis, with its intervals.
        arrival: The arrival's name.
        flow: The names of the tasks its entities can reach.
        start: The start of the measured time, a reading of the clock.
        end: The end of the arrivals.
        drain: The model's `run.drain`: True goes on until every entity has
            finished.

    Returns:
        Average: The mean of its rate, by time; or why there is none.
    """
    intervals = explanation.intervals
    if intervals[-1].end != end:
        return Average(None, "the intervals are for a run with another end")
    if drain is not True:
        advice = (
            "a drain with a limit does not prevent it" if drain else "set run.drain"
        )
        return Average(
            None,
            f"the run can end with work left from an earlier interval; {advice}",
        )
    shut = [
        load.resource
        for load in intervals[-1].loads
        if load.capacity == 0 and _used(explanation, load)
    ]
    if shut:
        return Average(
            None,
            f"{shut[0]} has no units at the end of the run, so the drain cannot finish "
            "the work left at it",
        )
    if start > intervals[0].start and any(
        load.overloaded for interval in intervals for load in interval.loads
    ):
        return Average(None, "work left at the end of the warm-up is finished after it")
    rates = []
    for interval in intervals:
        rate = interval.arrivals[arrival]
        if rate is None:
            return Average(
                None, f"its rate from {interval.start:g} s is not known before a run"
            )
        unknown = [task for task in flow if interval.tasks[task] is None]
        if unknown:
            return Average(
                None, f"the rate of task {unknown[0]} in its flow is not known"
            )
        rates.append((interval, rate))
    if _moves(rates, _time_in(explanation, flow), start, end, drain):
        return Average(
            None, "its flow takes long, so flows of the warm-up finish after it"
        )
    total = sum(rate * _overlap(i, start, end) for i, rate in rates)
    return Average(total / (end - start), None)


def _overlap(interval: Interval, start: float, end: float) -> float:
    """The seconds of an interval that are inside the measured time."""
    last = end if interval.end is None else min(interval.end, end)
    return max(0.0, last - max(interval.start, start))
