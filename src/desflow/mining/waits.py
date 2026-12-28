"""Explains the waits of a log: by closed hours, by busy pools, by priority, or not at all.

A wait runs from the end of the activity before it in the case to the start. The split by
cause follows the idea of Lashkevich et al., "Why am I waiting?" (2023), at the level of a
pool, because a pool is what an entity waits for in a blueprint.
"""

import math
import statistics
from bisect import bisect_left, bisect_right
from collections import defaultdict
from dataclasses import dataclass, replace
from typing import (
    Any,
    Collection,
    Dict,
    FrozenSet,
    List,
    Mapping,
    Optional,
    Tuple,
)

import numpy as np

from desflow.mining.batches import ABOUT, FREE, Batch, group_batches
from desflow.mining.events import Activity, EventLog
from desflow.mining.numbers import Times, enabled_times, fit_times
from desflow.mining.pools import Pools
from desflow.mining.rules import Attributes
from desflow.mining.settings import Settings
from desflow.mining.week import HOUR, HOURS, Clocks, overlap

Piece = Tuple[float, float]

CAUSES = ("closed", "busy", "priority", "batching", "unexplained")
# One kind goes first when it does so in this share of at least this many contests
_FIRST = 0.8
_CONTESTS = 20
# The most waiting activities that are looked at when one starts
_LOOKED_AT = 50
_ROUNDING = 1e-3
# An activity and an attribute together must explain this much more than one alone
_MORE = 1.05


@dataclass(frozen=True)
class Priority:
    """Which activities of a pool are served first.

    Attributes:
        key: The case attribute that decides, or None when only the activity does.
        by_activity: Whether the activity decides, alone or with the attribute.
        levels: The level of each pair of an activity and a value of the attribute; None
            stands for the one that does not decide. The lowest is served first.
    """

    key: Optional[str]
    by_activity: bool
    levels: Mapping[Tuple[Optional[str], Any], int]

    def level(self, activity: str, value: Any = None) -> int:
        """The level of an activity for a case.

        Args:
            activity: The activity's name.
            value: The case's value of the attribute that decides, or None.
        """
        name = activity if self.by_activity else None
        return self.levels.get((name, value), max(self.levels.values()))


@dataclass(frozen=True)
class Waits:
    """The waits of a log.

    Attributes:
        causes: The seconds that each activity waited, by cause.
        delays: The distribution of the unexplained wait of each activity in which it is
            long enough to matter.
        priorities: How each pool with priorities orders its queue.
    """

    causes: Mapping[str, Mapping[str, float]]
    delays: Mapping[str, Times]
    priorities: Mapping[str, Priority]


@dataclass(frozen=True)
class _Wait:
    activity: Activity
    pool: str
    ready: float
    start: float
    end: float
    # When each case was ready, and when its batch was. Without a batch there is one
    cases: Tuple[Tuple[float, float], ...]


def measure_waits(
    log: EventLog,
    pools: Pools,
    parallel: FrozenSet[FrozenSet[str]],
    *,
    guessed: FrozenSet[int] = frozenset(),
    attributes: Optional[Attributes] = None,
    settings: Settings = Settings(),
    batches: Optional[Mapping[str, Batch]] = None,
    groups: Collection[str] = (),
) -> Waits:
    """
    Splits each wait by its cause, and finds the delays and the priorities.

    Args:
        log: The log, with start times.
        pools: Its pools.
        parallel: The pairs of activities that do not wait for each other.
        guessed: The places of the activities whose start is not known.
        attributes: The attributes of the cases, which can decide who is served first.
        settings: The limits of the delays.
        batches: The rule of each activity that is done for several cases at once.
        groups: The activities that stand for all items of a case. Others wait for them,
            and they wait for nothing.

    Returns:
        Waits: The causes, delays and priorities.
    """
    clocks = Clocks(log.zone)
    waits: List[_Wait] = []
    unknown: Dict[str, List[Activity]] = defaultdict(list)
    batches = batches or {}
    known = ready_times(log, parallel)
    grouped = group_batches(log, batches).members
    others = {place for group in grouped.values() for place in group[1:]}
    for place, each in enumerate(log.activities):
        pool = pools.of.get(each.name, "")
        if each.start is None or place in others or each.name in groups:
            continue
        begin = each.start
        cases = [
            min(ready, begin)
            for at in grouped.get(place, (place,))
            if (ready := known[at]) is not None and at not in guessed
        ]
        if not cases:
            unknown[pool].append(each)
            continue
        # A batch joins the queue when it is complete. One that takes all who wait when
        # its resource is free has them in the queue from the start.
        rule = batches.get(each.name)
        whole = min(cases)
        if rule is not None and rule.rule != FREE:
            whole = min(rule.ready(min(cases), max(cases), len(cases)), begin)
        start = clocks.local(begin)
        shift = start - begin
        waits.append(
            _Wait(
                each,
                pool,
                whole + shift,
                start,
                start + each.end - begin,
                tuple((ready + shift, max(ready, whole) + shift) for ready in cases),
            )
        )
    by_pool: Dict[str, List[_Wait]] = defaultdict(list)
    for wait in waits:
        by_pool[wait.pool].append(wait)
    causes: Dict[str, Dict[str, float]] = {}
    unexplained: Dict[str, List[float]] = defaultdict(list)
    priorities = {}
    for pool, group in by_pool.items():
        rest = [
            (clocks.local(each.began), clocks.local(each.began) + each.end - each.began)
            for each in unknown[pool]
        ]
        busy = [(wait.start, wait.end) for wait in group] + rest
        capacity = pools.pools[pool].capacity if pool else None
        free, closed = _free_and_closed(busy, capacity, min(w.ready for w in group))
        inside = [_inside(free, wait.ready, wait.start) for wait in group]
        # A case that was mostly delayed was not in the queue until the delay ended
        queued = [
            replace(wait, ready=pieces[-1][1])
            if sum(end - start for start, end in pieces) > (wait.start - wait.ready) / 2
            else wait
            for wait, pieces in zip(group, inside, strict=True)
        ]
        for wait, pieces, overtaken in zip(
            group, inside, _overtaken(queued), strict=True
        ):
            split = causes.setdefault(wait.activity.name, dict.fromkeys(CAUSES, 0.0))
            for ready, whole in wait.cases:
                split["batching"] += whole - ready
                _split(whole, wait.start, overtaken, free, closed, split)
            rule = batches.get(wait.activity.name)
            if rule is not None and rule.rule == ABOUT:
                continue  # the wait of its rule is an average, so some wait longer
            # The pool did other work during a long delay, and the delay went on. When most
            # of the wait was in the queue, only the time with a free unit is a delay.
            alone = sum(end - start for start, end in pieces)
            all_of_it = pieces[-1][1] - pieces[0][0] if pieces else 0.0
            unexplained[wait.activity.name].append(
                all_of_it if alone > (wait.start - wait.ready) / 2 else alone
            )
        if pool:
            found = _priority(queued, attributes, free)
            if found is not None:
                priorities[pool] = found
    cycles = [
        max(each.end for each in case) - min(each.arrived for each in case)
        for case in log.whole_cases().values()
    ]
    share = math.inf if settings.long_delay is None else settings.long_delay
    long = share * statistics.fmean(cycles) if any(cycles) else 0.0
    delays = {
        name: fit_times([value * settings.delay_size for value in values])
        for name, values in sorted(unexplained.items())
        if statistics.median(values) > 0 and statistics.fmean(values) > long
    }
    return Waits(causes, delays, priorities)


def ready_times(
    log: EventLog, parallel: FrozenSet[FrozenSet[str]]
) -> List[Optional[float]]:
    """When each activity could have started, or None when the log does not show it.

    Args:
        log: The log.
        parallel: The pairs of activities that do not wait for each other.
    """
    return [
        each.enabled if ready is None else ready
        for each, ready in zip(
            log.activities, enabled_times(log, set(parallel)), strict=True
        )
    ]


def _free_and_closed(
    busy: List[Piece], capacity: Optional[List[int]], first: float
) -> Tuple[List[Piece], List[Piece]]:
    """The times in which a pool had a free unit, and those in which nobody worked."""
    last = max(end for _, end in busy)
    if capacity is None:
        return [(first, last)], []
    changes = [(start, 1) for start, _ in busy] + [(end, -1) for _, end in busy]
    first = min(first, min(start for start, _ in busy))
    begin, stop = int(first // HOUR), int(last // HOUR)
    for hour in range(begin + 1, stop + 1):
        # Zero, because the step only marks that the capacity can change here
        if capacity[hour % HOURS] != capacity[(hour - 1) % HOURS]:
            changes.append((hour * HOUR, 0))
    changes.sort()
    free: List[Piece] = []
    closed: List[Piece] = []
    running, before = 0, first
    for moment, step in changes:
        if moment > before:
            # The hour of the middle, because both ends can be on the hour
            units = capacity[int((before + moment) / 2 // HOUR) % HOURS]
            if units == 0:
                _extend(closed, before, moment)
            elif running < units:
                _extend(free, before, moment)
            before = moment
        running += step
    # The times of a log are rounded, so one that ends as the next starts can leave less
    return [piece for piece in free if piece[1] - piece[0] > _ROUNDING], closed


def _extend(pieces: List[Piece], start: float, end: float) -> None:
    if pieces and pieces[-1][1] == start:
        pieces[-1] = pieces[-1][0], end
    else:
        pieces.append((start, end))


def _inside(pieces: List[Piece], start: float, end: float) -> List[Piece]:
    """The parts of the pieces between two times, without those of no length."""
    found = []
    first = max(bisect_right(pieces, (start, float("inf"))) - 1, 0)
    for at in range(first, len(pieces)):
        a, b = pieces[at]
        if a >= end:
            break
        if min(b, end) > max(a, start):
            found.append((max(a, start), min(b, end)))
    return found


def _overtaken(group: List[_Wait]) -> List[List[Piece]]:
    """For each wait, the times in which the pool worked on what came after it."""
    order = sorted(group, key=lambda wait: wait.start)
    # A queue can be as long as the log, so what is done for each pair is done in NumPy
    starts, ends, ready = (
        np.array([getattr(wait, name) for wait in order], dtype=float)
        for name in ("start", "end", "ready")
    )
    found = []
    for wait in group:
        first, stop = np.searchsorted(starts, (wait.ready, wait.start))
        came_after = first + np.flatnonzero(ready[first:stop] > wait.ready)
        pieces: List[Piece] = []
        if len(came_after):
            until = ends[came_after]
            # Each piece begins where the work before it had not reached yet
            reached = np.maximum.accumulate(np.concatenate(([wait.ready], until[:-1])))
            begin = np.maximum(starts[came_after], reached)
            end = np.minimum(until, wait.start)
            longer = end > begin
            for a, b in zip(begin[longer].tolist(), end[longer].tolist(), strict=True):
                _extend(pieces, a, b)
        found.append(pieces)
    return found


def _split(
    ready: float,
    begin: float,
    overtaken: List[Piece],
    free: List[Piece],
    closed: List[Piece],
    split: Dict[str, float],
) -> None:
    whole = begin - ready
    off = overlap(closed, ready, begin)
    unexplained = overlap(free, ready, begin)
    later = sum(
        end - start - overlap(closed, start, end) - overlap(free, start, end)
        for start, end in ((max(a, ready), b) for a, b in overtaken)
        if end > start
    )
    split["closed"] += off
    split["unexplained"] += unexplained
    split["priority"] += max(later, 0.0)
    split["busy"] += max(whole - off - unexplained - max(later, 0.0), 0.0)


def _priority(
    group: List[_Wait], attributes: Optional[Attributes], free: List[Piece]
) -> Optional[Priority]:
    """The key whose values are most clearly served in one order, or None."""
    keys: List[Tuple[Optional[str], bool]] = [(None, True)]
    names = () if attributes is None else tuple(attributes.shares)
    keys += [(name, False) for name in names]
    keys += [(name, True) for name in names]
    contests = _contests(group, free)
    best: Optional[Tuple[float, Priority]] = None
    for key, by_activity in keys:

        def value_of(wait: _Wait) -> Tuple[Optional[str], Any]:
            return (
                wait.activity.name if by_activity else None,  # noqa: B023
                None
                if attributes is None or key is None  # noqa: B023
                else attributes.cases[wait.activity.case].get(key),  # noqa: B023
            )

        # How often one value started while another had waited longer, and how often it
        # could have
        won: Dict[Tuple[Any, Any], int] = defaultdict(int)
        met: Dict[Tuple[Any, Any], int] = defaultdict(int)
        for later, earlier, went_first in contests:
            pair = value_of(later), value_of(earlier)
            if pair[0] != pair[1]:
                met[pair] += 1
                won[pair] += went_first
        levels = _levels(met, won)
        if levels is None:
            continue
        explained = sum(count for (a, b), count in won.items() if levels[a] < levels[b])
        needed = 0.0 if best is None else best[0]
        if key is not None and by_activity:
            needed *= _MORE
        if explained > needed:
            best = explained, Priority(key, by_activity, levels)
    return None if best is None else best[1]


def _contests(group: List[_Wait], free: List[Piece]) -> List[Tuple[_Wait, _Wait, bool]]:
    """Pairs that waited at the same time: the later one, the earlier one, and whether
    the later one started first."""
    order = sorted(group, key=lambda wait: wait.ready)
    ready = [wait.ready for wait in order]
    begins = [start for start, _ in free]

    def had_free(moment: float) -> bool:
        """Whether the pool had a free unit just before."""
        at = bisect_left(begins, moment) - 1
        return at >= 0 and free[at][1] >= moment

    found = []
    for place, wait in enumerate(order):
        # Those that became ready while this one waited
        stop = bisect_left(ready, wait.start)
        for later in order[place + 1 : min(stop, place + 1 + _LOOKED_AT)]:
            if later.ready > wait.ready and later.start != wait.start:
                # The later one can take a unit in the moment it becomes ready. That is a
                # win, unless the unit was free already.
                if later.start > later.ready or not had_free(later.ready):
                    found.append((later, wait, later.start < wait.start))
    return found


def _levels(
    met: Mapping[Tuple[Any, Any], int], won: Mapping[Tuple[Any, Any], int]
) -> Optional[Dict[Any, int]]:
    """A level for each value, or None when no value goes before another."""
    values = sorted({value for pair in met for value in pair}, key=repr)

    def goes_before(a: Any, b: Any) -> bool:
        count, back = met.get((a, b), 0), met.get((b, a), 0)
        return (
            count >= _CONTESTS
            and won.get((a, b), 0) >= _FIRST * count
            and won.get((b, a), 0) <= (1 - _FIRST) * back
        )

    before = {
        value: [other for other in values if goes_before(other, value)]
        for value in values
    }
    # One level below the last of those that go before it. A number of them would put a
    # value below another that it was never seen to wait for
    levels = dict.fromkeys(values, 0)
    for _ in values:
        found = {
            value: max((levels[other] + 1 for other in before[value]), default=0)
            for value in values
        }
        if found == levels:
            return levels if any(levels.values()) else None
        levels = found
    return None  # each goes before the next in a circle, which is no order
