"""Finds the pools of a log: who does which activities, how many at once, and when.

Resources that do the same activities are one pool, and a resource's hours are the hours
of the week in which it often works. Both methods follow pix-framework's description of
them, and none of its code was used.
"""

import math
from collections import Counter, defaultdict
from dataclasses import dataclass
from typing import Dict, FrozenSet, Iterable, List, Mapping, Optional, Set, Tuple

import numpy as np

from desflow.mining.events import Activity, EventLog
from desflow.mining.layout import free_name, plain_name, plain_names
from desflow.mining.settings import Settings
from desflow.mining.week import ALWAYS, DAY, HOUR, HOURS, WEEK, Clocks, hour_of_week

# Two resources whose counts of each activity correlate more than this are one pool
_ALIKE = 0.7
# An activity belongs to one pool when the pool does at least this share of it
_MAIN = 0.8
# A resource can hold as many at once as it does in this share of its working time
_OFTEN = 0.05
# How many more hours of the week than chance would leave must be without any work
_EMPTY = 0.1
# An hour with little work between two open ones is open when chance leaves as little in
# at least this share of cases
_CHANCE = 0.01


# A time that shows a resource at work, the activity, and whether it began then
_Point = Tuple[float, str, bool]


@dataclass(frozen=True)
class Pool:
    """Resources that do the same activities.

    Attributes:
        name: The name of the resource in the blueprint.
        members: The resources of the log, or nothing when the log names none.
        units: How many activities each member can do at once.
        hours: The hours of the week in which each member works.
    """

    name: str
    members: Tuple[str, ...]
    units: Mapping[str, int]
    hours: Mapping[str, FrozenSet[int]]

    @property
    def capacity(self) -> List[int]:
        """The units that are there in each hour of the week."""
        return [
            sum(self.units[each] for each in self.units if hour in self.hours[each])
            for hour in range(HOURS)
        ]

    @property
    def open_hours(self) -> FrozenSet[int]:
        """The hours of the week in which at least one member works."""
        return frozenset(h for h, units in enumerate(self.capacity) if units > 0)


@dataclass(frozen=True)
class Pools:
    """The pools of a log.

    Attributes:
        pools: The pools, by name.
        of: The pool of each activity. An activity that needs no resource has none.
        assumed: Whether the log names no resource, so each activity has its own pool.
        merged: The pools that were joined because they share an activity.
    """

    pools: Mapping[str, Pool]
    of: Mapping[str, str]
    assumed: bool = False
    merged: Tuple[str, ...] = ()


def find_pools(log: EventLog, settings: Settings = Settings()) -> Pools:
    """
    Finds the pools of a log, with their units and their hours.

    Args:
        log: The log. The units need start times; without them each member does one
            activity at a time.
        settings: The limits of the hours.

    Returns:
        Pools: The pools.
    """
    by_name: Dict[str, List[Activity]] = defaultdict(list)
    for each in log.activities:
        by_name[each.name].append(each)
    if all(each.resource is None for each in log.activities):
        return _one_for_each(log, by_name, settings)
    counts: Dict[str, "Counter[str]"] = defaultdict(Counter)
    for each in log.activities:
        if each.resource is not None:
            counts[each.resource][each.name] += 1
    groups = _alike(counts)
    # An activity that is mostly done by nobody is a step that needs no resource
    served = {
        name: sum(1 for each in group if each.resource is not None)
        for name, group in by_name.items()
    }
    staffed = [
        name for name in sorted(by_name) if 2 * served[name] >= len(by_name[name])
    ]
    groups, merged = _joined(groups, counts, staffed)
    held: Dict[str, List[Activity]] = {resource: [] for resource in counts}
    for each in log.activities:
        if each.resource is not None:
            held[each.resource].append(each)
    clocks = Clocks(log.zone)
    # Two groups can do the same activity most
    labels: List[str] = []
    for group in groups:
        labels.append(free_name(plain_name(_label(group, counts)), labels))
    pools: Dict[str, Pool] = {}
    of: Dict[str, str] = {}
    for group, name in zip(groups, labels, strict=True):
        members = tuple(sorted(group))
        hours = _hours(members, held, counts, clocks, settings)
        units = {each: _at_once(held[each]) for each in members}
        pools[name] = Pool(name, members, units, hours)
        for activity in staffed:
            if any(counts[each][activity] for each in group) and (
                activity not in of
                or _done(group, activity, counts)
                > _done(pools[of[activity]].members, activity, counts)
            ):
                of[activity] = name
    used = {name: pool for name, pool in pools.items() if name in of.values()}
    return Pools(used, of, merged=tuple(merged))


def given_pools(
    log: EventLog, of: Mapping[str, str], settings: Settings = Settings()
) -> Pools:
    """
    Measures the units and the hours of pools whose activities are known.

    Args:
        log: The log.
        of: The pool of each activity that needs one.
        settings: The limits of the hours.

    Returns:
        Pools: The pools. A resource of the log belongs to the pool it works for most.
    """
    work: Dict[str, "Counter[str]"] = defaultdict(Counter)
    held: Dict[str, List[Activity]] = defaultdict(list)
    unnamed: Dict[str, List[Activity]] = defaultdict(list)
    counts: Dict[str, "Counter[str]"] = defaultdict(Counter)
    for each in log.activities:
        pool = of.get(each.name)
        if pool is None:
            continue
        if each.resource is None:
            unnamed[pool].append(each)
        else:
            work[each.resource][pool] += 1
            held[each.resource].append(each)
            counts[each.resource][each.name] += 1
    members: Dict[str, List[str]] = defaultdict(list)
    for resource in sorted(work):
        members[min(work[resource], key=lambda p: (-work[resource][p], p))].append(
            resource
        )
    clocks = Clocks(log.zone)
    pools = {}
    for name in sorted(set(of.values())):
        if members[name]:
            group = tuple(members[name])
            units = {each: _at_once(held[each]) for each in group}
            pools[name] = Pool(
                name, group, units, _hours(group, held, counts, clocks, settings)
            )
        elif unnamed[name]:
            alone = unnamed[name]
            hours = _hours((name,), {name: alone}, {name: Counter()}, clocks, settings)
            pools[name] = Pool(name, (), {name: _peak(alone)}, hours)
    used = {activity: pool for activity, pool in of.items() if pool in pools}
    return Pools(pools, used, assumed=not work)


def _one_for_each(
    log: EventLog, by_name: Mapping[str, List[Activity]], settings: Settings
) -> Pools:
    if not log.has_starts:
        # Without starts or resources, nothing shows how many are at work at once
        return Pools({}, {}, assumed=True)
    names = plain_names(f"{name}_pool" for name in sorted(by_name))
    pools: Dict[str, Pool] = {}
    of: Dict[str, str] = {}
    clocks = Clocks(log.zone)
    for name in sorted(by_name):
        pool = names[f"{name}_pool"]
        group = by_name[name]
        hours = _hours((pool,), {pool: group}, {pool: Counter()}, clocks, settings)
        pools[pool] = Pool(pool, (), {pool: _peak(group)}, hours)
        of[name] = pool
    return Pools(pools, of, assumed=True)


def _done(
    group: Iterable[str], activity: str, counts: Mapping[str, Mapping[str, int]]
) -> int:
    return sum(counts[each].get(activity, 0) for each in group)


def _label(group: Set[str], counts: Mapping[str, "Counter[str]"]) -> str:
    """One resource keeps its name; several are named after what they do most."""
    if len(group) == 1:
        return next(iter(group))
    total: Counter[str] = Counter()
    for each in sorted(group):
        total.update(counts[each])
    most = min(total, key=lambda name: (-total[name], name))
    return f"{most}_pool"


def _alike(counts: Mapping[str, "Counter[str]"]) -> List[Set[str]]:
    """The resources in groups that do the same activities in the same shares."""
    names = sorted({name for each in counts.values() for name in each})
    resources = sorted(counts)
    table = np.array(
        [[counts[each][name] for name in names] for each in resources], dtype=float
    )
    shares = table / table.sum(axis=1, keepdims=True)
    group = {each: {each} for each in resources}
    for at, first in enumerate(resources):
        for other in range(at + 1, len(resources)):
            second = resources[other]
            if group[first] is not group[second] and _correlate(
                shares[at], shares[other]
            ):
                joined = group[first] | group[second]
                group.update(dict.fromkeys(joined, joined))
    return list({id(each): each for each in group.values()}.values())


def _correlate(first: np.ndarray, second: np.ndarray) -> bool:
    a, b = first - first.mean(), second - second.mean()
    size = math.sqrt(float(a @ a) * float(b @ b))
    if size < 1e-12:
        # A resource that does every activity equally often has no correlation
        return bool(np.allclose(first, second, atol=0.1))
    return float(a @ b) / size > _ALIKE


def _joined(
    groups: List[Set[str]],
    counts: Mapping[str, "Counter[str]"],
    activities: Iterable[str],
) -> Tuple[List[Set[str]], List[str]]:
    """Joins the groups that share an activity which none of them does mostly."""
    merged = []
    for activity in activities:
        doing = [each for each in groups if _done(each, activity, counts)]
        total = sum(_done(each, activity, counts) for each in doing)
        if (
            len(doing) > 1
            and max(_done(each, activity, counts) for each in doing) < _MAIN * total
        ):
            groups = [each for each in groups if each not in doing]
            groups.append(set().union(*doing))
            merged.append(activity)
    return sorted(groups, key=min), merged


def _changes(held: Iterable[Activity]) -> List[Tuple[float, int]]:
    # One that ends when another starts has given up its place, so ends come first
    return sorted(
        change
        for each in held
        for start, end in _worked(each)
        for change in ((start, 1), (end, -1))
    )


def _worked(activity: Activity) -> List[Tuple[float, float]]:
    """The times in which an activity was worked on: all but its interruptions."""
    if activity.start is None:
        return []
    found, start = [], activity.start
    for first, last in sorted(activity.pauses):
        found.append((start, first))
        start = max(start, last)
    found.append((start, activity.end))
    return [(first, last) for first, last in found if last > first]


def _peak(held: Iterable[Activity]) -> int:
    running = peak = 0
    for _, step in _changes(held):
        running += step
        peak = max(peak, running)
    return max(peak, 1)


def _at_once(held: Iterable[Activity]) -> int:
    """The most that a resource does at once in more than a small part of its time."""
    spent: Dict[int, float] = defaultdict(float)
    running, before = 0, 0.0
    for moment, step in _changes(held):
        spent[running] += moment - before if running else 0.0
        running, before = running + step, moment
    total = sum(spent.values())
    above, units = 0.0, 1
    for level in sorted(spent, reverse=True):
        above += spent[level]
        if level and above >= _OFTEN * total:
            units = level
            break
    return units


def _hours(
    members: Tuple[str, ...],
    held: Mapping[str, List[Activity]],
    counts: Mapping[str, "Counter[str]"],
    clocks: Clocks,
    settings: Settings,
) -> Dict[str, FrozenSet[int]]:
    """The hours of the week in which each member works; every hour when the log is
    shorter than a week or the pool works at all hours."""
    points = {
        each: [
            (moment, activity.name, place == 0)
            for activity in held[each]
            for place, moment in enumerate(_seen_at_work(activity, clocks))
        ]
        for each in members
    }
    every = [point for each in members for point in points[each]]
    ends = {
        each: Counter(hour_of_week(clocks.local(done.end)) for done in held[each])
        for each in members
    }
    moments = [moment for moment, _, _ in every]
    if max(moments) - min(moments) < WEEK or not _keeps_hours(moments):
        return dict.fromkeys(members, ALWAYS)
    ended = sum(ends.values(), Counter())
    # Work that is spread thinly has no hour that is worked often enough. Its pool is
    # open when it was seen at work
    together = _open_hours(every, ended, settings.confidence) or frozenset(
        hour_of_week(moment) for moment in moments
    )
    # One person can have too little late work to show that the place is closed then
    after_closing = _closed_at_the_end(every, ended, settings.confidence)
    most = {
        name: max(counts[each][name] for each in members)
        for each in members
        for name in counts[each]
    }
    found = {}
    for each in members:
        possible = sum(most[name] for name in counts[each])
        done = sum(counts[each].values())
        alone = _open_hours(points[each], ends[each], settings.confidence)
        begun = _often(_starts(points[each]), settings.confidence)
        alone -= after_closing - begun
        enough = possible > 0 and done >= settings.participation * possible
        found[each] = alone if enough and alone else together
    return found


def _seen_at_work(activity: Activity, clocks: Clocks) -> List[float]:
    """The local times that show a resource on duty: the start, and then each hour of long
    work that ends on the same day. The end of short work shows nothing, because work that
    began before closing time goes on after it."""
    start = clocks.local(activity.began)
    end = start + activity.end - activity.began
    if end - start <= HOUR or start // DAY != end // DAY:
        return [start]
    shift = start - activity.began
    pauses = [(first + shift, last + shift) for first, last in activity.pauses]
    hours = (n * HOUR for n in range(int(start // HOUR) + 1, int(end // HOUR)))
    return [
        start,
        *(each for each in hours if not any(a <= each < b for a, b in pauses)),
    ]


def _keeps_hours(moments: List[float]) -> bool:
    """Whether more hours of the week are without work than chance would leave."""
    used = len({hour_of_week(each) for each in moments})
    chance = math.exp(-len(moments) / HOURS)
    return 1 - used / HOURS > chance + _EMPTY


def _open_hours(
    points: List[_Point], ends: Mapping[int, int], confidence: float
) -> FrozenSet[int]:
    """The hours in which an activity is done on enough of the days of that weekday on
    which it is done at all, without those in which long work is only finished."""
    kept = _often(points, confidence) - _closed_at_the_end(points, ends, confidence)
    return _without_gaps(kept, Counter(hour_of_week(moment) for moment, _, _ in points))


def _closed_at_the_end(
    points: List[_Point], ends: Mapping[int, int], confidence: float
) -> Set[int]:
    """The hours at the end of a day in which work is only finished."""
    starts = _starts(points)
    return _finishing(
        _often(points, confidence),
        _often(starts, confidence),
        Counter(hour_of_week(moment) for moment, _, _ in starts),
        ends,
    )


def _starts(points: List[_Point]) -> List[_Point]:
    return [point for point in points if point[2]]


def _often(points: List[_Point], confidence: float) -> Set[int]:
    """The hours with a point on enough of the days of that weekday."""
    days: Dict[Tuple[int, str], Set[int]] = defaultdict(set)
    in_hour: Dict[Tuple[int, str], Set[int]] = defaultdict(set)
    for moment, name, _ in points:
        day = int(moment // DAY)
        days[day % 7, name].add(day)
        in_hour[hour_of_week(moment), name].add(day)
    return {
        hour
        for (hour, name), dates in in_hour.items()
        if len(dates) >= confidence * len(days[hour // 24, name])
    }


def _finishing(
    kept: Set[int], begun: Set[int], starts: Mapping[int, int], ends: Mapping[int, int]
) -> Set[int]:
    """The hours at the end of a day in which work ends and too little begins for chance:
    the place is closed, and what began before is finished. The same hours of several
    days are taken together.

    Args:
        kept: The hours with work.
        begun: Those in which work often begins.
        starts: How often work begins in each hour.
        ends: How often it ends in each hour, after which more could begin.
    """
    late: List[List[int]] = []
    for hour in begun:
        after = []
        following = (hour + 1) % HOURS
        while following in kept and following not in begun:
            after.append(following)
            following = (following + 1) % HOURS
        if after and following not in kept:
            late.append(after)
    clocks: Dict[int, List[int]] = defaultdict(list)
    for after in late:
        for hour in after:
            clocks[hour % 24].append(hour)
    closed = {
        hour
        for hours in clocks.values()
        if (ended := sum(ends.get(each, 0) for each in hours))
        and _at_most(sum(starts.get(each, 0) for each in hours), ended) < _CHANCE
        for hour in hours
    }
    # Nothing is open after a closed hour at the end of a day
    return {
        hour
        for after in late
        for place, hour in enumerate(after)
        if closed.intersection(after[: place + 1])
    }


def _without_gaps(hours: Set[int], counts: Mapping[int, int]) -> FrozenSet[int]:
    """Opens one or two hours between two open ones when chance could leave as little work
    in them as was seen. The same hours of several days are taken together, so a break at
    noon stays closed."""
    found = set(hours)
    for gap in (1, 2):
        breaks: Dict[int, List[int]] = defaultdict(list)
        for hour in hours:
            between = {(hour + step) % HOURS for step in range(1, gap + 1)}
            if (hour + gap + 1) % HOURS in hours and not between & hours:
                breaks[hour % 24].append(hour)
        for places in breaks.values():
            inside = [
                (hour + step) % HOURS for hour in places for step in range(1, gap + 1)
            ]
            beside = sum(
                counts[hour] + counts[(hour + gap + 1) % HOURS] for hour in places
            )
            seen = sum(counts.get(hour, 0) for hour in inside)
            if _at_most(seen, beside / 2 * gap) >= _CHANCE:
                found.update(inside)
    return frozenset(found)


def _at_most(count: int, expected: float) -> float:
    """The chance of this count or less where so many are expected (Poisson)."""
    return sum(
        math.exp(each * math.log(expected) - expected - math.lgamma(each + 1))
        for each in range(count + 1)
    )


def pool_table(pools: Pools) -> Dict[str, List[str]]:
    """The members of each pool, as `desflow compare --pools` reads them.

    Args:
        pools: The pools.
    """
    return {
        name: list(each.members) for name, each in pools.pools.items() if each.members
    }


def member_hours(pools: Pools, resource: Optional[str]) -> FrozenSet[int]:
    """The hours in which a resource of the log works; every hour for an unknown one.

    Args:
        pools: The pools.
        resource: The resource's name in the log, or None.
    """
    for pool in pools.pools.values():
        if resource in pool.hours:
            return pool.hours[resource]  # type: ignore[index]
    return ALWAYS
