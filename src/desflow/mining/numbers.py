"""Measures the numbers of a model on a log: service times, arrivals and start times."""

import math
import statistics
from bisect import bisect_left, bisect_right, insort
from collections import defaultdict
from dataclasses import dataclass, field, replace
from itertools import combinations, pairwise
from typing import Any, Dict, FrozenSet, List, Mapping, Optional, Sequence, Set, Tuple

import numpy as np

from desflow.analysis.fit import FitResult, fit_column
from desflow.mining.events import Activity, EventLog
from desflow.mining.pools import Pools, member_hours
from desflow.mining.tree import Kind, Node
from desflow.mining.week import (
    ALWAYS,
    DAY,
    HOUR,
    HOURS,
    WEEK,
    Clocks,
    closed_pieces,
    covered,
    overlap,
)

# A family further than this from the data is not used, unless so few values were
# measured that chance alone gives a larger distance (1.36 / sqrt(n), the 5% level)
_FAR = 0.1
_BINS = 20
# Bins of equal width are not used when they change the mean by more than this share
_OFF = 0.05
# How many times a family is fitted to. More take longer and change little
_FITTED = 20_000
# Two rates differ when chi-squared is this many standard deviations above its mean
_DIFFERENT = 3.0
_ASSUMED_TIME = 60.0
# The part of a log from which arrivals are measured holds this many cases
_FEWEST_CASES = 100
_DAYS = 7
# The rate changed when two parts differ by this many standard errors
_CHANGED = 4.0


@dataclass(frozen=True)
class Times:
    """A distribution fitted to measured times.

    Attributes:
        settings: `dist` and its parameters, in seconds, as a blueprint holds them.
        count: How many times were measured.
        mean: Their mean, in seconds.
        note: What the reader of the report must know, or empty.
    """

    settings: Mapping[str, Any]
    count: int
    mean: float
    note: str = ""


def _sample(values: Sequence[float]) -> Sequence[float]:
    """The values, or of a long list as many as are fitted: evenly spaced in order of
    size, the shortest and the longest included, so they have the same distribution. They
    keep their order in the list, in which a fit looks for a trend."""
    if len(values) <= _FITTED:
        return values
    ranks = np.linspace(0, len(values) - 1, _FITTED).round().astype(int)
    every = np.asarray(values, dtype=float)
    chosen: List[float] = every[np.sort(np.argsort(every)[ranks])].tolist()
    return chosen


def fit_times(values: Sequence[float]) -> Times:
    """
    Fits a distribution to times in seconds.

    Args:
        values: The times. There must be at least one.

    Returns:
        Times: The best family, or the histogram of the times when no family is close.
    """
    return chosen_times(fit_values(values), values)


def fit_values(values: Sequence[float], **options: Any) -> FitResult:
    """
    Fits every family to times in seconds, or to a sample of a long list.

    Args:
        values: The times. There must be at least one.
        **options: What `fit_column` takes. The lowest time is 0 and the histogram has
            20 bins, unless they are given.

    Returns:
        FitResult: Every family with its result.
    """
    return fit_column(_sample(values), **{"lower": 0, "bins": _BINS, **options})


def chosen_times(result: FitResult, values: Sequence[float]) -> Times:
    """
    The distribution that a blueprint gets from a fit.

    Args:
        result: The fit of the times.
        values: All times, in seconds.

    Returns:
        Times: The best family, or the histogram of the times when no family is close.

    Raises:
        ValueError: If no family is usable.
    """
    mean = statistics.fmean(values if len(values) > _FITTED else result.values)
    usable = {each.family: each for each in result.candidates if each.usable}
    kind, note = result.best or "empirical", ""
    best = usable.get(kind)
    limit = max(_FAR, 1.36 / math.sqrt(len(result.values) or 1))
    if best and best.ks_statistic is not None and best.ks_statistic > limit:
        if "empirical" in usable:
            kind, note = "empirical", "no family is close, so the histogram is used"
        else:
            note = "the family is not close to the times"
    if len(values) < 20 and kind == "empirical":
        note = "fewer than 20 values, so the histogram is used"
    settings = result.settings(kind)
    if "edges" in settings and min(result.values) == max(result.values):
        # A histogram has a width, and these have none
        settings = {"dist": "constant", "value": short(result.values[0])}
        note = "every value is the same"
    if "edges" in settings and _off(settings, mean):
        settings |= _narrow_bins(result.values, len(settings["counts"]))
    if settings["dist"] == "exponential" and "rate" in settings:
        settings = {"dist": "exponential", "mean": short(1 / settings["rate"])}
    if "edges" in settings:
        edges = [short(edge) for edge in settings["edges"]]
        # Edges that rounding makes equal keep every digit
        if all(first < second for first, second in pairwise(edges)):
            settings["edges"] = edges
        settings["counts"] = [short(count) for count in settings["counts"]]
    return Times(settings, len(values), mean, note)


def _off(settings: Mapping[str, Any], mean: float) -> bool:
    """Whether the mean of a histogram is not that of its values."""
    edges, counts = np.array(settings["edges"]), np.array(settings["counts"])
    drawn = float((counts * (edges[:-1] + edges[1:]) / 2).sum() / counts.sum())
    return abs(drawn - mean) > _OFF * mean


def _narrow_bins(values: Sequence[float], count: int) -> Dict[str, List[float]]:
    """A histogram for values of which a few are very long. The bin whose middle is
    furthest from its values is halved until there are enough bins, so they are narrow
    where most values are."""
    ordered = np.sort(np.asarray(values, dtype=float))
    total = np.concatenate([[0.0], np.cumsum(ordered)])
    edges = np.array([ordered[0], ordered[-1]])
    while True:
        # As in np.histogram, a value on an edge is in the bin after it, and the last
        # bin has its end too
        places = np.append(np.searchsorted(ordered, edges[:-1]), len(ordered))
        middles = (edges[:-1] + edges[1:]) / 2
        counts = np.diff(places)
        off = np.abs(counts * middles - np.diff(total[places]))
        widest = int(np.argmax(off))
        # A bin that holds one value many times becomes too narrow to have a middle
        divided = edges[widest] < middles[widest] < edges[widest + 1]
        if len(counts) == count or not divided:
            return {"edges": edges.tolist(), "counts": counts.astype(float).tolist()}
        edges = np.insert(edges, widest + 1, middles[widest])


def short(value: float) -> float:
    """
    Rounds a number to six significant digits.

    Args:
        value: The number.

    Returns:
        float: The rounded number, as a whole number when it is one.
    """
    rounded = float(f"{value:.6g}")
    return int(rounded) if rounded.is_integer() else rounded


@dataclass(frozen=True)
class Services:
    """The service times of each activity.

    Attributes:
        times: The distribution of each activity that takes time.
        crossed: How many instances were at work when their resource's hours ended.
    """

    times: Mapping[str, Times]
    crossed: Mapping[str, int] = field(default_factory=dict)


# The steps in which logs round their times, the largest first
_STEPS = (DAY, HOUR, 900.0, 60.0, 1.0)


def time_step(log: EventLog) -> float:
    """
    The largest step in which all times of a log are rounded.

    Args:
        log: The log.

    Returns:
        float: A day, an hour, a quarter of an hour, a minute or a second, in seconds,
            or 0 when the times are finer than a second.
    """
    clocks = Clocks(log.zone)
    times = clocks.locals(
        {
            moment
            for each in log.activities
            for moment in (each.start, each.end)
            if moment is not None
        }
    )
    for step in _STEPS:
        # Times of a file are fractions of a second, so a whole one can be a little off
        if np.all(np.abs(times - np.round(times / step) * step) < 1e-4):
            return step
    return 0.0


def worked_times(
    log: EventLog, pools: Pools, guessed: FrozenSet[int] = frozenset()
) -> Tuple[List[Optional[float]], Dict[str, int]]:
    """
    Measures how long each activity of a log was worked on.

    The time in which it was interrupted is taken off, and so is a night or a weekend
    that it went on after. Work that ends before its resource's hours begin again went on
    after closing time, so all of its time counts.

    Args:
        log: The log, with start times.
        pools: The pools, with the hours of their members.
        guessed: The places in the log of the activities whose start is not known.

    Returns:
        Tuple[List[Optional[float]], Dict[str, int]]: The seconds of each activity, in
            the order of the log, or None when its start is not known; and how many
            instances of each activity were at work when their resource's hours ended.
    """
    clocks = Clocks(log.zone)
    found: List[Optional[float]] = []
    crossed: Dict[str, int] = defaultdict(int)
    for place, each in enumerate(log.activities):
        if each.start is None or place in guessed:
            found.append(None)
            continue
        worked = each.end - each.start - sum(end - start for start, end in each.pauses)
        start, end = clocks.local(each.start), clocks.local(each.end)
        pauses = [
            (clocks.local(first), clocks.local(last)) for first, last in each.pauses
        ]
        closed = [
            (first, last)
            for first, last in closed_pieces(_hours_for(each, pools), start, end)
            if last > first
        ]
        crossed[each.name] += bool(closed)
        off = sum(
            last - first - overlap(pauses, first, last)
            for first, last in closed
            if last < end
        )
        if off:
            # The hours of the clocks: they can change in the time that is taken off
            worked = end - start - sum(last - first for first, last in pauses)
        found.append(max(worked - off, 0.0))
    return found, {name: count for name, count in crossed.items() if count}


def measure_services(
    log: EventLog,
    pools: Pools,
    guessed: FrozenSet[int] = frozenset(),
    speeds: Optional[Mapping[str, float]] = None,
) -> Services:
    """
    Measures the service times of each activity, from its `worked_times`.

    Args:
        log: The log, with start times.
        pools: The pools, with the hours of their members.
        guessed: The places in the log of the activities whose start is not known.
        speeds: The speed of each resource whose speed is not 1. A time is multiplied by
            it, so the services are those of a resource with the speed 1.

    Returns:
        Services: The times. An activity that never takes time has none.
    """
    worked, crossed = worked_times(log, pools, guessed)
    values: Dict[str, List[float]] = defaultdict(list)
    for each, seconds in zip(log.activities, worked, strict=True):
        found = values[each.name]  # an activity with no known start is still listed
        if seconds is not None:
            speed = 1.0 if speeds is None else speeds.get(each.resource or "", 1.0)
            found.append(seconds * speed)
    known = [statistics.median(found) for found in values.values() if found]
    assumed = statistics.median(known) if known else _ASSUMED_TIME
    times = {}
    for name in sorted(values):
        found = values[name]
        if not found:
            times[name] = Times(
                {"dist": "constant", "value": short(assumed)},
                0,
                assumed,
                "no start is known, so the median of the other activities is assumed",
            )
        elif max(found) > 0:
            times[name] = fit_times(found)
    return Services(times, crossed)


def _hours_for(activity: Activity, pools: Pools) -> FrozenSet[int]:
    if activity.resource is not None:
        return member_hours(pools, activity.resource)
    pool = pools.pools.get(pools.of.get(activity.name, ""))
    return ALWAYS if pool is None else pool.open_hours


@dataclass(frozen=True)
class Arrivals:
    """How cases arrive.

    Attributes:
        times: The gaps between cases, or None when there is only one case.
        rates: The cases an hour in each hour of the week, or None when the rate does
            not change by the hour.
        first: When the first case arrived, in seconds since 1970.
        last: When the last case arrived.
        count: How many arrived.
    """

    times: Optional[Times]
    rates: Optional[Tuple[float, ...]]
    first: float
    last: float
    count: int


def measure_arrivals(log: EventLog, period: str = "all") -> Arrivals:
    """
    Measures the gaps between cases, and the rate in each hour of the week when it
    changes by more than chance.

    Args:
        log: The log. A case arrives when its first activity could have started.
        period: The part of the log that is used, as `Settings.arrival_period` names it.

    Returns:
        Arrivals: The gaps, or the rates.
    """
    moments = sorted(
        min(each.arrived for each in case) for case in log.cases().values()
    )
    moments = _recent(moments, period, Clocks(log.zone))
    gaps = [second - first for first, second in pairwise(moments)]
    times = fit_times(gaps) if gaps and max(gaps) > 0 else None
    rates = None
    if moments[-1] - moments[0] >= WEEK:
        rates = _hourly_rates(Clocks(log.zone).locals(moments))
    return Arrivals(times, rates, moments[0], moments[-1], len(moments))


def _recent(moments: List[float], period: str, clocks: Clocks) -> List[float]:
    """The last arrivals of a log. All of them, when the period has too few."""
    if period == "change":
        since = _last_change(moments, clocks)
    else:
        part = {"all": 1.0, "half": 0.5, "quarter": 0.25}[period]
        since = moments[-1] - part * (moments[-1] - moments[0])
    kept = moments[bisect_left(moments, since) :]
    enough = len(kept) >= _FEWEST_CASES and moments[-1] - since >= 2 * WEEK
    return kept if enough else moments


def _last_change(moments: List[float], clocks: Clocks) -> float:
    """When the rate of arrivals last changed, or the first arrival when it did not.

    The days are parted where the averages of 7 days differ most before and after, and
    the later part is looked at again until no part differs by more than chance.
    """
    days = (clocks.locals(moments) // DAY).astype(int)
    counts = np.bincount(days - days[0]).astype(float)
    # The first and the last day are not whole
    first, counts = 1, counts[1:-1]
    found = 0
    while len(counts) >= 4 * _DAYS:
        mean = np.convolve(counts, np.ones(_DAYS) / _DAYS, "valid")
        places = np.arange(2 * _DAYS, len(counts) - 2 * _DAYS + 1)
        sizes = [
            abs(counts[:at].mean() - counts[at:].mean())
            * math.sqrt(at * (len(counts) - at) / len(counts))
            for at in places
        ]
        at = int(places[int(np.argmax(sizes))])
        # How much the averages of 7 days move within the two parts
        inside = np.concatenate([mean[: at - _DAYS + 1], mean[at:]])
        middle = [mean[: at - _DAYS + 1].mean(), mean[at:].mean()]
        middles = np.repeat(middle, [at - _DAYS + 1, len(mean) - at])
        spread = float(np.sqrt(((inside - middles) ** 2).mean() * _DAYS))
        if max(sizes) <= _CHANGED * spread:
            break
        found, counts = first + at, counts[at:]
        first = found
    if not found:
        return moments[0]
    return moments[int(np.searchsorted(days, days[0] + found))]


def _hourly_rates(local: np.ndarray) -> Optional[Tuple[float, ...]]:
    hours = (local // HOUR).astype(int)
    counts = np.bincount(hours % HOURS, minlength=HOURS).astype(float)
    # The time before the first case and after the last says nothing about the rate. The
    # log covers a week, so each hour of the week is in it
    spent = covered(int(hours[0]), int(hours[-1])).astype(float)
    if not _differs(counts, spent):
        return None
    rates = np.zeros(HOURS)
    for group in _alike_days(counts.reshape(7, 24), spent.reshape(7, 24)):
        by_hour = sum(counts.reshape(7, 24)[day] for day in group)
        time = sum(spent.reshape(7, 24)[day] for day in group)
        for first, last in _alike_hours(by_hour, time):
            total = time[first:last].sum()
            rate = by_hour[first:last].sum() / total if total else 0.0
            for day in group:
                rates[day * 24 + first : day * 24 + last] = rate
    return tuple(short(each) for each in rates)


def _differs(counts: np.ndarray, spent: np.ndarray) -> bool:
    """Whether the rate is not the same in every part, by a chi-squared test."""
    expected = counts.sum() * spent / spent.sum()
    used = expected > 0
    free = int(used.sum()) - 1
    if free < 1:
        return False
    squares = float((((counts - expected) ** 2)[used] / expected[used]).sum())
    return squares > free + _DIFFERENT * math.sqrt(2 * free)


def _same(
    first: np.ndarray,
    first_time: np.ndarray,
    second: np.ndarray,
    second_time: np.ndarray,
) -> bool:
    """Whether two profiles could have the same rate in each of their parts."""
    both, time = first + second, first_time + second_time
    used = (both > 0) & (first_time > 0) & (second_time > 0)
    if not used.any():
        return True
    expected = both[used] * first_time[used] / time[used]
    other = both[used] - expected
    squares = float(
        ((first[used] - expected) ** 2 / expected).sum()
        + ((second[used] - other) ** 2 / other).sum()
    )
    free = int(used.sum())
    return squares <= free + _DIFFERENT * math.sqrt(2 * free)


def _alike_days(counts: np.ndarray, spent: np.ndarray) -> List[List[int]]:
    groups: List[List[int]] = []
    for day in range(7):
        for group in groups:
            if _same(
                counts[group].sum(axis=0),
                spent[group].sum(axis=0),
                counts[day],
                spent[day],
            ):
                group.append(day)
                break
        else:
            groups.append([day])
    return groups


def _alike_hours(counts: np.ndarray, spent: np.ndarray) -> List[Tuple[int, int]]:
    """The day in spans whose hours could have one rate, the most alike joined first."""
    spans = [(hour, hour + 1) for hour in range(24)]

    def distance(first: Tuple[int, int], second: Tuple[int, int]) -> float:
        a, b = counts[slice(*first)].sum(), counts[slice(*second)].sum()
        s, t = spent[slice(*first)].sum(), spent[slice(*second)].sum()
        if a + b == 0 or s == 0 or t == 0:
            return 0.0
        expected = (a + b) * s / (s + t)
        other = a + b - expected
        return float((a - expected) ** 2 / expected + (b - other) ** 2 / other)

    while len(spans) > 1:
        apart = [distance(first, second) for first, second in pairwise(spans)]
        place = int(np.argmin(apart))
        if apart[place] > _DIFFERENT**2:
            break
        spans[place : place + 2] = [(spans[place][0], spans[place + 1][1])]
    return spans


def concurrent(tree: Node) -> Set[FrozenSet[str]]:
    """
    Finds the activities that do not wait for each other.

    Args:
        tree: The order of the activities.

    Returns:
        Set[FrozenSet[str]]: The pairs that stand in different branches of a parallel
            block.
    """
    found: Set[FrozenSet[str]] = set()
    if tree.kind is Kind.PARALLEL:
        for first, second in combinations(tree.children, 2):
            found |= {
                frozenset((a, b))
                for a in first.activities()
                for b in second.activities()
            }
    for child in tree.children:
        found |= concurrent(child)
    return found


def enabled_times(
    log: EventLog, parallel: Set[FrozenSet[str]]
) -> List[Optional[float]]:
    """When each activity could have started: the end of the one before it in its case.

    Args:
        log: The log.
        parallel: The pairs that do not wait for each other.

    Returns:
        List[Optional[float]]: One time for each activity of the log, in its order. The
            first of a case has none.
    """
    found: List[Optional[float]] = []
    # The ends in each case by name, sorted, because a case can be very long
    ended: Dict[str, Dict[str, List[float]]] = defaultdict(dict)
    for each in log.activities:
        before = []
        for name, ends in ended[each.case].items():
            place = bisect_right(ends, each.end)
            if place and frozenset((name, each.name)) not in parallel:
                before.append(ends[place - 1])
        latest = max(before) if before else None
        if latest is not None and each.start is not None:
            latest = min(latest, each.start)
        found.append(latest)
        insort(ended[each.case].setdefault(each.name, []), each.end)
    return found


def estimate_starts(
    log: EventLog, parallel: Set[FrozenSet[str]]
) -> Tuple[EventLog, FrozenSet[int]]:
    """
    Gives a start time to each activity that has none.

    An activity starts when the one before it in its case has ended and its resource has
    ended its last work. The first activity of a case has no activity before it, so its
    start is known only when its resource ended other work earlier on that day.

    Args:
        log: The log, with an end time for each activity.
        parallel: The pairs that do not wait for each other.

    Returns:
        Tuple[EventLog, FrozenSet[int]]: The log with start times, and the places of
            those that are not known. They start when they end.
    """
    clocks = Clocks(log.zone)
    ends: Dict[str, List[float]] = defaultdict(list)
    for each in log.activities:
        if each.resource is not None:
            ends[each.resource].append(each.end)
    for found in ends.values():
        found.sort()
    enabled = enabled_times(log, parallel)
    started: List[Tuple[Activity, bool]] = []
    for each, ready in zip(log.activities, enabled, strict=True):
        if each.start is not None:
            started.append((each, True))
            continue
        ready = each.enabled if each.enabled is not None else ready
        free = None
        if each.resource is not None:
            # The last work that ended before this one did
            earlier = ends[each.resource]
            place = bisect_right(earlier, math.nextafter(each.end, -math.inf))
            free = earlier[place - 1] if place else None
        if ready is None and free is not None:
            same_day = clocks.local(free) // DAY == clocks.local(each.end) // DAY
            free = free if same_day else None
        times = [moment for moment in (ready, free) if moment is not None]
        start = min(max(times), each.end) if times else each.end
        started.append((replace(each, start=start), bool(times)))
    # The log puts its activities in the order they began, so the places come after
    order = sorted(range(len(started)), key=lambda at: started[at][0].began)
    unknown = frozenset(n for n, at in enumerate(order) if not started[at][1])
    return replace(log, activities=tuple(each for each, _ in started)), unknown
