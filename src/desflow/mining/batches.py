"""Finds the activities that one resource does for several cases at once, and the rule that
starts such a batch.

The two kinds, cases done together and cases saved up and done one after another, are
those of Martin, Pufahl and Mannhardt, "Detection of batch activities from event logs"
(Information Systems 95, 2021). None of its code was used.
"""

import math
import statistics
from collections import Counter, defaultdict
from dataclasses import dataclass, field, replace
from typing import (
    Any,
    Collection,
    Dict,
    FrozenSet,
    List,
    Mapping,
    Optional,
    Sequence,
    Tuple,
)

import numpy as np

from desflow.mining.events import EventLog
from desflow.mining.numbers import short, time_step
from desflow.mining.pools import Pools, member_hours
from desflow.mining.week import Clocks, closed_time

# An activity is done in batches when at least this share of it is in a batch of two or
# more, and this many times more than when the times are moved
_SHARE = 0.5
_TIMES = 3.0
_FEWEST = 5
# The times are moved by up to this many steps, this often
_STEPS = 60
_MOVES = 5
# A rule holds when at least this share of the batches agree with it
_AGREE = 0.9
# The wait of a batch is the same when it varies by less than this share of its mean
_VARIES = 0.1
# The largest batch of a rule that takes everything is this many times the largest seen
_ROOM = 4
_ROUNDING = 2e-3

FREE, TIMEOUT, SIZE, ABOUT = "free", "timeout", "size", "about"


@dataclass(frozen=True)
class Batch:
    """How an activity is done for several cases at once.

    Attributes:
        rule: What starts a batch: `free` when its resource is free, `timeout` when its
            first case has waited long enough, `size` when it is full, or `about` when
            none of these holds in the log, so a size and a wait are assumed.
        size: The most cases of a batch.
        timeout: The seconds that the first case waits at most, or None.
        count: The number of batches in the log.
        mean: The mean number of cases of a batch.
    """

    rule: str
    size: int
    timeout: Optional[float]
    count: int
    mean: float

    def ready(self, first: float, last: float, members: int) -> float:
        """When a batch was complete.

        Args:
            first: When its first case was ready.
            last: When its last case was ready.
            members: How many cases it has.
        """
        if self.timeout is None or self.rule == FREE or members >= self.size:
            return last
        return max(last, first + self.timeout)


@dataclass(frozen=True)
class Grouped:
    """The batches of a log.

    Attributes:
        members: The places in the log of the cases of each batch, by the place of its
            first one. A batch can hold one case.
        names: The activities that are done in batches.
    """

    members: Mapping[int, Tuple[int, ...]] = field(default_factory=dict)
    names: FrozenSet[str] = frozenset()


def batched_activities(log: EventLog) -> FrozenSet[str]:
    """
    Finds the activities that are done for several cases at once.

    Args:
        log: The log. Without start times, the end times decide.

    Returns:
        FrozenSet[str]: The names of the activities.
    """
    return find_batched(log)[0]


# From this time step on, in seconds, several services one after another fit into one
_COARSE = 60


def find_batched(log: EventLog) -> Tuple[FrozenSet[str], FrozenSet[str]]:
    """
    Finds the activities that are done for several cases at once, and those that may be.

    Several cases are one batch when the same resource started them at the same time and
    ended them at most one time step of the log apart. A log that is rounded makes work
    look simultaneous that was not, in three ways. Cases of a busy activity fall into
    one step by chance, so the share of such cases must be much larger than when the
    times are moved. Several short services fit into one step, one after another, so
    when a step is a minute or more, a service must take at least one on average. And of
    many cases that a team starts in one step, some end together, so a batch counts here
    only when it is all that its
    resource started then.

    Args:
        log: The log. Without start times, the end times decide.

    Returns:
        Tuple[FrozenSet[str], FrozenSet[str]]: The names of the activities, and the names
            of those of which the times do not tell.
    """
    step = time_step(log)
    rng = np.random.default_rng(0)
    found, unclear = set(), set()
    rows: Dict[str, List[Tuple[str, Optional[str], float, float]]] = defaultdict(list)
    for each in log.activities:
        rows[each.name].append((each.case, each.resource, each.began, each.end))
    for name, group in rows.items():
        starts = Counter((who, round(start, 3)) for _, who, start, _ in group)
        together = [each for each in _same_time(group, step) if len(each) > 1]
        batches = [
            each
            for each in together
            if len(each) == starts[group[each[0]][1], round(group[each[0]][2], 3)]
        ]
        share = sum(len(each) for each in batches) / len(group)
        if len(batches) < _FEWEST or share < _SHARE:
            if len(together) >= _FEWEST and sum(map(len, together)) >= _SHARE * len(
                group
            ):
                unclear.add(name)
            continue
        service = statistics.fmean(end - start for _, _, start, end in group)
        if log.has_starts and service < step and step >= _COARSE:
            unclear.add(name)
            continue
        by_chance = []
        for _ in range(_MOVES):
            moves = rng.integers(-_STEPS, _STEPS + 1, len(group)) * (step or 1.0)
            moved = [
                (case, who, start + move, end + move)
                for (case, who, start, end), move in zip(group, moves, strict=True)
            ]
            by_chance.append(
                sum(len(each) for each in _same_time(moved, step) if len(each) > 1)
                / len(group)
            )
        if share >= _TIMES * statistics.fmean(by_chance):
            found.add(name)
        elif step:
            unclear.add(name)
    return frozenset(found), frozenset(unclear)


def _same_time(
    rows: Sequence[Tuple[str, Optional[str], float, float]], step: float
) -> List[List[int]]:
    """The places of the rows in groups of one resource, one start and nearly one end."""
    order = sorted(
        range(len(rows)),
        key=lambda at: (rows[at][1] or "", round(rows[at][2], 3), rows[at][3], at),
    )
    found: List[List[int]] = []
    cases: set[str] = set()
    for at in order:
        case, who, start, end = rows[at]
        if found:
            first = rows[found[-1][0]]
            if (
                who == first[1]
                and abs(start - first[2]) < _ROUNDING
                and end - first[3] <= step + _ROUNDING
                # A case that does it twice at once is not a batch of cases
                and case not in cases
            ):
                found[-1].append(at)
                cases.add(case)
                continue
        found.append([at])
        cases = {case}
    return found


def group_batches(log: EventLog, names: Collection[str]) -> Grouped:
    """
    Puts the activities of a log into batches.

    Args:
        log: The log.
        names: The activities that are done in batches.

    Returns:
        Grouped: The batches.
    """
    places: Dict[str, List[int]] = defaultdict(list)
    for place, each in enumerate(log.activities):
        if each.name in names:
            places[each.name].append(place)
    step = time_step(log)
    members = {}
    for group in places.values():
        rows = [
            (each.case, each.resource, each.began, each.end)
            for each in (log.activities[place] for place in group)
        ]
        for batch in _same_time(rows, step):
            found = tuple(sorted(group[at] for at in batch))
            members[found[0]] = found
    return Grouped(dict(sorted(members.items())), frozenset(names))


def with_one_start(
    log: EventLog, timed: EventLog, guessed: FrozenSet[int], names: Collection[str]
) -> Tuple[EventLog, FrozenSet[int]]:
    """
    Gives the cases of a batch one estimated start, the latest of theirs.

    Args:
        log: The log as it was read. It is in the order of the ends where no start is
            known.
        timed: The log with estimated starts.
        guessed: The places in `timed` of the activities whose start is not known.
        names: The activities that are done in batches.

    Returns:
        Tuple[EventLog, FrozenSet[int]]: The timed log, and the places that are not known.
    """
    if log.has_starts or not names:
        return timed, guessed
    rows = [
        (each.case, each.resource, 0.0, each.end, each.name)
        for each in timed.activities
    ]
    activities = list(timed.activities)
    known = [place not in guessed for place in range(len(rows))]
    by_name: Dict[str, List[int]] = defaultdict(list)
    for place, row in enumerate(rows):
        if row[4] in names:
            by_name[row[4]].append(place)
    step = time_step(log)
    for group in by_name.values():
        for batch in _same_time([rows[place][:4] for place in group], step):
            places = [group[at] for at in batch]
            starts = [activities[at].began for at in places if known[at]]
            if not starts:
                continue
            start = max(starts)
            for at in places:
                each = activities[at]
                activities[at] = replace(each, start=min(start, each.end))
                known[at] = True
    order = sorted(range(len(activities)), key=lambda at: activities[at].began)
    return (
        replace(timed, activities=tuple(activities)),
        frozenset(n for n, at in enumerate(order) if not known[at]),
    )


def one_for_each(
    log: EventLog,
    guessed: FrozenSet[int],
    grouped: Grouped,
    without: Collection[str] = (),
) -> Tuple[EventLog, FrozenSet[int]]:
    """
    The log with one activity for each batch, because a batch takes its resource once.

    Args:
        log: The log.
        guessed: The places of the activities whose start is not known.
        grouped: Its batches.
        without: The names of activities to leave out.

    Returns:
        Tuple[EventLog, FrozenSet[int]]: The log and the places in it that are not known.
    """
    others = {place for group in grouped.members.values() for place in group[1:]}
    others |= {n for n, each in enumerate(log.activities) if each.name in without}
    kept = [place for place in range(len(log.activities)) if place not in others]
    return (
        replace(log, activities=tuple(log.activities[place] for place in kept)),
        frozenset(n for n, place in enumerate(kept) if place in guessed),
    )


def batch_rules(
    log: EventLog,
    grouped: Grouped,
    pools: Pools,
    ready: Sequence[Optional[float]],
) -> Dict[str, Batch]:
    """
    Finds what starts the batches of each activity.

    Args:
        log: The log, with start times.
        grouped: Its batches.
        pools: Its pools.
        ready: When each activity of the log could have started, or None.

    Returns:
        Dict[str, Batch]: The rule of each activity that is done in batches.
    """
    step = time_step(log)
    seen = _seen(log, grouped, ready, step)
    alone = {
        name
        for name in grouped.names
        if name in pools.of
        and sum(pool == pools.of[name] for pool in pools.of.values()) == 1
    }
    return {
        name: _rule(sorted(batches, key=lambda each: each.start), name in alone, step)
        for name, batches in sorted(seen.items())
    }


@dataclass(frozen=True)
class _Seen:
    """A batch in a log: its cases, when they were ready, and what its resource did."""

    size: int
    first: float
    last: float
    start: float
    # When the resource ended the work before it, or None
    before: Optional[float]
    # How many cases were ready and were not taken
    left: int


def _seen(
    log: EventLog, grouped: Grouped, ready: Sequence[Optional[float]], step: float
) -> Dict[str, List[_Seen]]:
    activities = log.activities
    ends: Dict[Optional[str], List[float]] = defaultdict(list)
    for each in activities:
        ends[each.resource].append(each.end)
    ordered = {who: np.sort(np.asarray(times)) for who, times in ends.items()}
    # When each case of an activity was ready, and when it was started
    waits: Dict[str, List[Tuple[float, float]]] = defaultdict(list)

    def ready_at(place: int) -> float:
        known, start = ready[place], activities[place].began
        return start if known is None else min(known, start)

    for group in grouped.members.values():
        for place in group:
            each = activities[place]
            waits[each.name].append((ready_at(place), each.began))
    counts = {
        name: tuple(np.sort(np.asarray(times)) for times in zip(*pairs, strict=True))
        for name, pairs in waits.items()
    }
    found: Dict[str, List[_Seen]] = defaultdict(list)
    for group in grouped.members.values():
        leader = activities[group[0]]
        start, times = leader.began, [ready_at(place) for place in group]
        own_end = max(activities[place].end for place in group)
        before = ordered[leader.resource]
        # An activity that takes no time ends as it starts
        at = int(np.searchsorted(before, start + step + _ROUNDING, side="right"))
        while at and before[at - 1] >= own_end - _ROUNDING:
            at -= 1
        readies, starts = counts[leader.name]
        # One that is ready in the same moment may have come just after
        waiting = np.searchsorted(readies, start - step - _ROUNDING, side="right")
        taken = np.searchsorted(starts, start + _ROUNDING, side="right")
        found[leader.name].append(
            _Seen(
                len(group),
                min(times),
                max(times),
                start,
                float(before[at - 1]) if at else None,
                max(int(waiting - taken), 0),
            )
        )
    return found


def _rule(batches: List[_Seen], alone: bool, step: float) -> Batch:
    sizes = [each.size for each in batches]
    largest, count, mean = max(sizes), len(batches), statistics.fmean(sizes)
    if all(size == largest for size in sizes[:-1]):
        return Batch(SIZE, largest, None, count, mean)
    near = step + _ROUNDING
    waited = [each for each in batches if each.start - each.first > near]
    if alone and len(waited) >= _FEWEST:
        agree = sum(
            each.before is not None
            and abs(each.start - each.before) <= near
            and each.left == 0
            for each in waited
        )
        if agree >= _AGREE * len(waited):
            return Batch(FREE, _ROOM * largest, 0.0, count, mean)
    part = [each for each in batches if each.size < largest]
    waits = [each.start - each.first for each in part]
    # Those whose resource was at work until they started may have waited for it too
    clear = [
        each.start - each.first
        for each in part
        if each.before is None or each.start - each.before > near
    ]
    if len(clear) >= _FEWEST:
        spread = statistics.pstdev(clear)
        if statistics.fmean(clear) > near and spread <= max(
            _VARIES * statistics.fmean(clear), step
        ):
            wait = float(short(statistics.median(clear)))
            return Batch(TIMEOUT, largest, wait, count, mean)
    wait = float(short(max(statistics.median(waits), 0.0)))
    return Batch(ABOUT, largest, wait, count, mean)


def one_after_another(
    log: EventLog,
    ready: Sequence[Optional[float]],
    names: Collection[str],
    pools: Pools,
) -> Dict[str, int]:
    """
    Finds the activities that a resource saves up and then does for one case after
    another without a pause.

    Args:
        log: The log, with start times.
        ready: When each activity of the log could have started, or None.
        names: The activities that are done in batches, which are left out.
        pools: The pools of the log. A resource is not free in its closed hours.

    Returns:
        Dict[str, int]: How many cases were in such a series, for each activity that is
            mostly done so.
    """
    near = time_step(log) + _ROUNDING
    held: Dict[str, List[Tuple[Any, Optional[float]]]] = defaultdict(list)
    counts: Dict[str, int] = defaultdict(int)
    for each, known in zip(log.activities, ready, strict=True):
        counts[each.name] += 1
        if each.resource is not None and each.start is not None:
            held[each.resource].append((each, known))
    series: Dict[str, int] = defaultdict(int)
    clocks = Clocks(log.zone)
    for who, work in held.items():
        hours = member_hours(pools, who)
        run: List[Tuple[Any, Optional[float]]] = []
        idle_from = -math.inf
        for each, known in [*work, (None, None)]:
            if run and (
                each is None
                or each.name != run[-1][0].name
                or abs(each.began - run[-1][0].end) > near
                or known is None
                or known > run[0][0].began
            ):
                start, first = run[0][0].began, run[0][1]
                if len(run) > 1 and first is not None:
                    # The resource was free while the first case waited
                    since = max(first, idle_from)
                    closed = closed_time(
                        hours, clocks.local(since), clocks.local(start)
                    )
                    if start - since - closed > near:
                        series[run[0][0].name] += len(run)
                idle_from = max(idle_from, *(one.end for one, _ in run))
                run = []
            if each is not None:
                run.append((each, known))
    return {
        name: count
        for name, count in sorted(series.items())
        if name not in names and count >= _SHARE * counts[name] and count >= _FEWEST
    }
