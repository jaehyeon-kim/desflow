"""`compare_logs`: how far one event log is from another, one measure at a time.

The order of activities is compared by the shares of their 3-grams, and times by the
earth mover's distance. The measures follow Chapela-Campa, Benchekroun, Baron, Dumas,
Krass and Senderovich, "Can I Trust My Simulation Model? Measuring the Quality of Business
Process Simulation Models" (BPM 2023), with shares in place of counts, so that two logs
of the same process with different numbers of cases are equal. `field_distances` compares
the fields of the payloads.
"""

import math
from collections import Counter
from dataclasses import dataclass, replace
from itertools import pairwise
from typing import (
    Any,
    Collection,
    Dict,
    Iterable,
    List,
    Mapping,
    Optional,
    Sequence,
    Tuple,
)

import numpy as np

from desflow.mining.batches import batched_activities, group_batches
from desflow.mining.events import Activity, EventLog
from desflow.mining.field_distances import FieldRules
from desflow.mining.parts import (
    group_names,
    of_cases,
    of_items,
    with_groups,
    with_items,
)
from desflow.mining.week import DAY, HOUR, HOURS, Clocks, covered

_MINUTE = 60.0
_GRAM = 3


@dataclass(frozen=True)
class Measure:
    """One row of a comparison.

    Attributes:
        name: `order`, `arrival_gaps`, `arrivals_by_hour`, `cycle_time`, or
            `resource_use` with its pool, `batch_size` with its activity, or `field`
            with its activity and its name.
        unit: The unit of the distance, or empty for a share from 0 to 1.
        distance: How far the two logs are apart; 0 is equal. None when they could not
            be compared.
        noise: The same distance between the first and the second half of the first log's
            cases, or None when it could not be measured.
        reason: Why there is no distance, or empty.
        pool: The pool of a `resource_use` row, or None.
        activity: The activity of a `batch_size` row, or the one whose records have the
            field; None for a field of the case and for the other measures.
        field: The field of a `field` row, or None.
        follows: The field that it follows, when the row compares it inside each value of
            that one, or None.
        item: The kind of item that the row is about, for a log whose cases have items
            with activities of their own, or None for the cases.
    """

    name: str
    unit: str
    distance: Optional[float]
    noise: Optional[float] = None
    reason: str = ""
    pool: Optional[str] = None
    activity: Optional[str] = None
    field: Optional[str] = None
    follows: Optional[str] = None
    item: Optional[str] = None

    @property
    def title(self) -> str:
        """The name with what it is about, such as `field Pay.amount by tier`."""
        if self.field is None:
            about = self.pool or self.activity or self.item
            return f"{self.name} {about}" if about else self.name
        of = self.activity or self.item
        place = f"{of}." if of else ""
        by = f" by {self.follows}" if self.follows else ""
        return f"{self.name} {place}{self.field}{by}"

    @property
    def excess(self) -> float:
        """How far the distance is above its noise. A field that one log lacks is as far
        away as a field can be."""
        return 1.0 if self.distance is None else self.distance - (self.noise or 0.0)


@dataclass(frozen=True)
class Size:
    """How many cases a log has, and how many arrive in a day.

    Attributes:
        cases: The number of cases.
        per_day: The cases divided by the days from the first case to the last, or None
            when every case began at the same time.
    """

    cases: int
    per_day: Optional[float]


@dataclass(frozen=True)
class Comparison:
    """How far one log is from another. The measures have different units, so there is no
    total.

    Attributes:
        measures: One row for each measure.
        log: The size of the first log.
        simulated: The size of the second log.
        notes: What was left out of the comparison because one log does not have it.
    """

    measures: Tuple[Measure, ...]
    log: Size
    simulated: Size
    notes: Tuple[str, ...] = ()

    def to_dict(self) -> Dict[str, Any]:
        """The comparison as plain values, for JSON."""
        return {
            "cases": {"log": vars(self.log), "simulated": vars(self.simulated)},
            "measures": [dict(vars(each)) for each in self.measures],
            "notes": list(self.notes),
        }

    def text(self, fields: Optional[int] = 10) -> str:
        """
        The comparison as a table.

        Args:
            fields: The most rows for fields. Those farthest above their noise come first.
                None shows every one.
        """
        shown = [each for each in self.measures if each.field is None]
        of_fields = [each for each in self.measures if each.field is not None]
        of_fields.sort(key=lambda each: -each.excess)
        shown += of_fields[:fields]
        hidden = of_fields[len(of_fields[:fields]) :]
        notes = list(self.notes)
        near = sum(1 for each in hidden if each.distance is not None)
        if near and fields:
            notes.append(f"{near} more rows for fields are nearer to their noise.")
        if fields and len(hidden) > near:
            notes.append(f"{len(hidden) - near} more fields were not compared.")
        rows = [("measure", "distance", "noise", "unit")]
        for each in shown:
            name = each.title
            if each.distance is None:
                rows.append((name, "not compared", "", each.reason))
                continue
            noise = "" if each.noise is None else f"{each.noise:.3g}"
            rows.append((name, f"{each.distance:.3g}", noise, each.unit or "0 to 1"))
        widths = [max(len(row[place]) for row in rows) for place in range(3)]
        lines = [
            f"{row[0]:<{widths[0]}}  {row[1]:>{widths[1]}}  {row[2]:>{widths[2]}}  {row[3]}"
            for row in rows
        ]
        sizes = [f"{title}: {_size_text(size)}" for title, size in self._sizes()]
        return "\n".join([*sizes, "", *lines, *(["", *notes] if notes else [])])

    def _sizes(self) -> Tuple[Tuple[str, Size], ...]:
        return ("log", self.log), ("simulated", self.simulated)


def _size_text(size: Size) -> str:
    rate = "" if size.per_day is None else f", {size.per_day:.3g} a day"
    return f"{size.cases} case{'' if size.cases == 1 else 's'}{rate}"


def compare_logs(
    log: EventLog,
    simulated: EventLog,
    *,
    pools: Optional[Mapping[str, Collection[str]]] = None,
    ignore: Collection[str] = (),
    fields: bool = True,
) -> Comparison:
    """
    Compares two event logs. A log compared with itself has 0 in every row.

    The start times are used only when both logs have them, and so are the times at
    which activities could have started. The hours of the week are those of each log's
    own time zone.

    Args:
        log: The log to compare with, often of the real process. The noise is measured
            on it.
        simulated: The other log.
        pools: The resources of each pool, for a log that names workers when the other
            one names pools. A resource that no pool lists keeps its own name.
        ignore: The names of activities to leave out of both logs.
        fields: Whether to compare the fields of the payloads.

    Returns:
        Comparison: The distance of each measure.

    Raises:
        ValueError: If a resource is in two pools, or a log has no activity left.
    """
    pool_of = _pool_of(pools or {})
    kinds = log.items.kinds or simulated.items.kinds
    named = [with_items(each, kinds).without(ignore) for each in (log, simulated)]
    logs = [_with_pools(each, pool_of) for each in named]
    for name, each in zip(("first", "second"), logs, strict=True):
        if not of_cases(each).activities:
            raise ValueError(f"the {name} log has no activity to compare")
    starts = all(each.has_starts for each in logs)
    enabled = all(each.has_enabled for each in logs)
    notes = []
    if not starts:
        notes.append(
            "Not every activity has a start time, so end times give the order."
        )
    if not enabled and any(each.has_enabled for each in logs):
        notes.append(
            "Only one log says when activities could have started, so a case begins "
            "when its first activity starts."
        )
    first, second = (each.reduced(starts=starts, enabled=enabled) for each in logs)
    groups = group_names(first, second)
    rules: _Rules = None
    if fields:
        rules = {None: FieldRules(of_cases(first))}
        rules |= {kind: FieldRules(of_items(first, kind)) for kind in groups}
    measures = _measures(first, second, rules, groups)
    noise = _noise(first, rules, groups)
    # Before the workers became pools, because one worker does a whole batch
    in_batches, other = (each.reduced(starts=starts, enabled=enabled) for each in named)
    batched = batched_activities(in_batches)
    place = next(at for at, each in enumerate(measures) if each.name == "cycle_time")
    measures[place + 1 : place + 1] = _batch_sizes(in_batches, other, batched)
    if batched and len(in_batches.whole_cases()) > 1:
        halves = _batch_sizes(*_halves(in_batches), batched)
        noise |= {each.title: each.distance for each in halves}
    return Comparison(
        measures=tuple(replace(each, noise=noise.get(each.title)) for each in measures),
        log=_size(of_cases(first)),
        simulated=_size(of_cases(second)),
        notes=tuple(notes),
    )


def _pool_of(pools: Mapping[str, Collection[str]]) -> Dict[str, str]:
    found: Dict[str, str] = {}
    for pool, resources in pools.items():
        for resource in resources:
            if found.setdefault(resource, pool) != pool:
                raise ValueError(
                    f"the resource {resource!r} is in two pools, {found[resource]!r} "
                    f"and {pool!r}"
                )
    return found


def _with_pools(log: EventLog, pool_of: Dict[str, str]) -> EventLog:
    if not pool_of:
        return log
    return replace(
        log,
        activities=tuple(
            each
            if each.resource is None
            else replace(each, resource=pool_of.get(each.resource, each.resource))
            for each in log.activities
        ),
    )


# The fields that follow another, for the cases (None) and for each kind of item
_Rules = Optional[Dict[Optional[str], FieldRules]]


def _noise(
    log: EventLog, rules: _Rules, groups: Mapping[str, str]
) -> Dict[str, Optional[float]]:
    """The distances between the first and the second half of the log's cases. The rows by
    hour of the week need each half to cover a week, so a shorter log has none."""
    if len(log.whole_cases()) < 2:
        return {}
    halves = _halves(log)
    first = min(each.arrived for each in log.activities)
    last = max(each.end for each in log.activities)
    hourly = last - first >= 14 * DAY
    return {
        each.title: each.distance
        for each in _measures(halves[0], halves[1], rules, groups)
        if hourly or each.name not in ("arrivals_by_hour", "resource_use")
    }


def _halves(log: EventLog) -> Tuple[EventLog, EventLog]:
    cases = list(log.whole_cases().values())
    half = len(cases) // 2
    first, second = (
        replace(log, activities=tuple(each for case in part for each in case))
        for part in (cases[:half], cases[half:])
    )
    return first, second


def _batch_sizes(
    first: EventLog, second: EventLog, names: Collection[str]
) -> List[Measure]:
    """How far the numbers of cases that an activity is done for at once are apart."""
    sizes: List[Dict[str, List[int]]] = []
    for log in (first, second):
        found: Dict[str, List[int]] = {name: [] for name in names}
        for place, members in group_batches(log, names).members.items():
            found[log.activities[place].name].append(len(members))
        sizes.append(found)
    rows = []
    for name in sorted(names):
        both = [found[name] for found in sizes]
        distance = _earth_mover(*both) if all(both) else None
        reason = "" if all(both) else "a log does not have this activity"
        rows.append(
            Measure("batch_size", "cases", distance, reason=reason, activity=name)
        )
    return rows


def _measures(
    first: EventLog, second: EventLog, rules: _Rules, groups: Mapping[str, str]
) -> List[Measure]:
    """The rows of the cases, of the pools, of each kind of item and of the fields."""
    logs = (first, second)
    rows = _of_cases(*(of_cases(with_groups(each, groups)) for each in logs))
    rows += _resource_use(first, second)
    for kind in groups:
        rows += _of_items(kind, *(of_items(each, kind) for each in logs))
    for item, known in (rules or {}).items():
        parts = [
            of_cases(each) if item is None else of_items(each, item) for each in logs
        ]
        if not all(each.activities for each in parts):
            continue
        rows += [
            Measure(
                "field",
                "",
                each.distance,
                reason=each.reason,
                activity=each.activity,
                field=each.field,
                follows=each.follows,
                item=item,
            )
            for each in known.compare(*parts)
        ]
    return rows


def _of_items(kind: str, first: EventLog, second: EventLog) -> List[Measure]:
    logs = [list(each.cases().values()) for each in (first, second)]
    if not all(logs):
        reason = "a log does not have them"
        return [Measure("order", "", None, reason=reason, item=kind)]
    cycles = [_cycles(each) for each in logs]
    return [
        Measure("order", "", _order(*logs), item=kind),
        Measure("cycle_time", "min", _earth_mover(*cycles), item=kind),
    ]


def _cycles(cases: Iterable[List[Activity]]) -> List[float]:
    """The minutes from the arrival of each case to its end."""
    return [
        (max(each.end for each in case) - min(each.arrived for each in case)) / _MINUTE
        for case in cases
    ]


def _of_cases(first: EventLog, second: EventLog) -> List[Measure]:
    logs = [list(each.cases().values()) for each in (first, second)]
    arrivals = [
        np.sort([min(each.arrived for each in case) for case in cases])
        for cases in logs
    ]
    cycles = [_cycles(cases) for cases in logs]
    rows = [Measure("order", "", _order(*logs))]
    if min(len(each) for each in arrivals) < 2:
        rows.append(
            Measure("arrival_gaps", "min", None, reason="a log has only one case")
        )
    else:
        gaps = [np.diff(each) / _MINUTE for each in arrivals]
        rows.append(Measure("arrival_gaps", "min", _earth_mover(*gaps)))
    rows.append(_arrivals_by_hour(first, second, arrivals))
    rows.append(Measure("cycle_time", "min", _earth_mover(*cycles)))
    return rows


def _size(log: EventLog) -> Size:
    arrivals = [min(e.arrived for e in case) for case in log.cases().values()]
    days = (max(arrivals) - min(arrivals)) / DAY
    return Size(len(arrivals), len(arrivals) / days if days > 0 else None)


def _order(first: List[List[Activity]], second: List[List[Activity]]) -> float:
    shares = [_gram_shares(first), _gram_shares(second)]
    grams = sorted(shares[0].keys() | shares[1].keys())
    # fsum, so that the result does not depend on the order of the grams
    return (
        math.fsum(abs(shares[0].get(g, 0.0) - shares[1].get(g, 0.0)) for g in grams) / 2
    )


def _gram_shares(cases: Iterable[List[Activity]]) -> Dict[Tuple[str, ...], float]:
    counts: Counter[Tuple[str, ...]] = Counter()
    edge = ("",) * (_GRAM - 1)
    for case in cases:
        names = (*edge, *(each.name for each in _in_order(case)), *edge)
        counts.update(names[at : at + _GRAM] for at in range(len(names) - _GRAM + 1))
    total = sum(counts.values())
    return {gram: count / total for gram, count in counts.items()}


def _in_order(case: List[Activity]) -> List[Activity]:
    """The activities by the time they began. Those that began together are in the order
    of their names, so that the order of a file's rows does not count. One that took no
    time ended before the others began, and keeps its place in the file."""

    def key(each: Activity) -> Tuple[float, bool, str]:
        works = each.end > each.began
        return each.began, works, each.name if works else ""

    return sorted(case, key=key)


def _earth_mover(first: Any, second: Any) -> float:
    """The area between the cumulative distributions of two samples."""
    samples = [np.sort(np.asarray(each, dtype=float)) for each in (first, second)]
    points = np.sort(np.concatenate(samples))
    below = [
        np.searchsorted(each, points[:-1], side="right") / len(each) for each in samples
    ]
    return float(np.sum(np.abs(below[0] - below[1]) * np.diff(points)))


# Hours of the week


def _mean_difference(
    totals: Sequence[np.ndarray], times: Sequence[np.ndarray]
) -> Optional[float]:
    both = (times[0] > 0) & (times[1] > 0)
    if not both.any():
        return None
    rates = [
        total[both] / hours[both] for total, hours in zip(totals, times, strict=True)
    ]
    return float(np.mean(np.abs(rates[0] - rates[1])))


_NO_HOUR = "the logs have no hour of the week in common"


def _arrivals_by_hour(
    first: EventLog, second: EventLog, arrivals: List[np.ndarray]
) -> Measure:
    totals, times = [], []
    for log, moments in zip((first, second), arrivals, strict=True):
        hours = (Clocks(log.zone).locals(moments) // HOUR).astype(int)
        totals.append(np.bincount(hours % HOURS, minlength=HOURS))
        times.append(covered(int(hours.min()), int(hours.max())))
    distance = _mean_difference(totals, times)
    return Measure(
        "arrivals_by_hour",
        "cases an hour",
        distance,
        reason=_NO_HOUR if distance is None else "",
    )


def _resource_use(first: EventLog, second: EventLog) -> List[Measure]:
    def refused(reason: str) -> List[Measure]:
        return [Measure("resource_use", "busy units", None, reason=reason)]

    if not (first.has_starts and second.has_starts):
        return refused("a log has activities without a start time")
    names = [
        {each.resource for each in log.activities if each.resource is not None}
        for log in (first, second)
    ]
    if not all(names):
        return refused("a log names no resource")
    # A pool that did no work is in one log only. When each log has names of its own, one
    # names people and the other pools, and a person who is a pool alone is in both
    if names[0] - names[1] and names[1] - names[0]:
        return refused(
            "the logs name different resources; give the pools of the workers"
        )
    spans = [_hours_of(log) for log in (first, second)]
    times = [covered(*span) for span in spans]
    rows = []
    work = [_work_of(log) for log in (first, second)]
    for pool in sorted(names[0] | names[1]):
        busy = [
            _busy(log, each.get(pool, []), span)
            for log, each, span in zip((first, second), work, spans, strict=True)
        ]
        distance = _mean_difference(busy, times)
        if distance is None:
            return refused(_NO_HOUR)
        rows.append(Measure("resource_use", "busy units", distance, pool=pool))
    return rows


def _hours_of(log: EventLog) -> Tuple[int, int]:
    """The first and the last hour in which an activity of the log was at work."""
    began = Clocks(log.zone).locals([each.began for each in log.activities])
    # A start and a length, as in `_busy`, so an hour that comes twice is not lost
    ended = began + np.asarray([each.end - each.began for each in log.activities])
    first = int(began.min() // HOUR)
    return first, max(first, math.ceil(ended.max() / HOUR) - 1)


def _work_of(log: EventLog) -> Dict[Optional[str], List[Tuple[float, float]]]:
    """The times at which each pool was at work."""
    found: Dict[Optional[str], List[Tuple[float, float]]] = {}
    for each in log.activities:
        found.setdefault(each.resource, []).extend(_worked(each))
    return found


def _busy(
    log: EventLog, pieces: List[Tuple[float, float]], span: Tuple[int, int]
) -> np.ndarray:
    """The hours of work of one pool in each hour of the week."""
    totals = np.zeros(HOURS)
    if not pieces:
        return totals
    starts = Clocks(log.zone).locals([piece[0] for piece in pieces])
    ends = starts + np.asarray([piece[1] - piece[0] for piece in pieces])
    edges = np.arange(span[0], span[1] + 2) * HOUR
    # The work done up to each edge, then between one edge and the next. Times count
    # from the first edge, because sums of large times lose their fractions
    origin = edges[0]
    done = _passed(starts - origin, edges - origin) - _passed(
        ends - origin, edges - origin
    )
    np.add.at(totals, np.arange(span[0], span[1] + 1) % HOURS, np.diff(done))
    return totals / HOUR


def _worked(activity: Activity) -> List[Tuple[float, float]]:
    """The times at which an activity was served, without its pauses."""
    edges = [activity.began]
    for paused, resumed in activity.pauses:
        edges += [paused, resumed]
    edges.append(activity.end)
    return [(a, b) for a, b in list(pairwise(edges))[::2] if b > a]


def _passed(moments: np.ndarray, edges: np.ndarray) -> np.ndarray:
    """For each edge, the total time that has passed since the moments before it."""
    ordered = np.sort(moments)
    before = np.searchsorted(ordered, edges)
    sums = np.concatenate([[0.0], np.cumsum(ordered)])
    return edges * before - sums[before]
