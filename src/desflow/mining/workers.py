"""Finds how fast each worker of a pool is, what each can do, and whether they differ.

The logarithm of a service time is a term of the activity minus the logarithm of the
worker's speed, so both are found together by least squares. A worker who does the long
activities is then not taken for a slow one.
"""

import math
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from typing import Dict, FrozenSet, List, Mapping, Optional, Sequence, Tuple

import numpy as np

from desflow.mining.events import EventLog
from desflow.mining.layout import plain_names
from desflow.mining.numbers import short, time_step, worked_times
from desflow.mining.pools import Pool, Pools

# A speed differs from the mean of the pool when it is this many standard errors away
_DIFFERS = 2.0
# A smaller difference changes nothing that a log could show
_SMALLEST = 0.01
# The standard error of a speed from fewer services than this is not trusted
_FEWEST = 20
# A worker can do an activity after this many of them
_SKILLED = 5
# With fewer, the worker cannot do it only when so few would be this rare by chance
_BY_CHANCE = 0.001


@dataclass(frozen=True)
class Worker:
    """A member of a pool as a unit of a resource.

    Attributes:
        name: The name of the unit in the blueprint.
        member: The name in the log.
        speed: How fast the worker is, where 1 is the mean of the pool.
        error: The standard error of the measured speed, or None when it was not
            measured on enough services.
        count: On how many services the speed was measured.
        hours: The hours of the week in which the worker works.
        skills: The activities of the pool that the worker does, or none when every
            worker of the pool does the same ones.
    """

    name: str
    member: str
    speed: float
    error: Optional[float]
    count: int
    hours: FrozenSet[int]
    skills: Tuple[str, ...] = ()


@dataclass(frozen=True)
class Workers:
    """The workers of the pools in which they differ.

    Attributes:
        pools: The workers of each pool that has units with names, by the pool's name.
        kept: Why each other pool keeps a number of units, by the pool's name.
    """

    pools: Mapping[str, Tuple[Worker, ...]] = field(default_factory=dict)
    kept: Mapping[str, str] = field(default_factory=dict)

    @property
    def speeds(self) -> Dict[str, float]:
        """The speed of each worker, by the name in the log."""
        return {
            each.member: each.speed for group in self.pools.values() for each in group
        }

    def needs_skill(self, pool: str, activity: str) -> bool:
        """Whether the task of an activity asks for a worker who can do it.

        Args:
            pool: The name of its pool.
            activity: The activity, as in the log.

        Returns:
            bool: True when a worker of the pool has the activity as a skill.
        """
        return any(activity in each.skills for each in self.pools.get(pool, ()))


def find_workers(
    log: EventLog,
    pools: Pools,
    guessed: FrozenSet[int] = frozenset(),
    *,
    named: bool = False,
    fixed: Optional[Mapping[str, str]] = None,
) -> Workers:
    """
    Finds the pools whose workers differ in their speed, their hours or their activities.

    Args:
        log: The log, with start times.
        pools: Its pools.
        guessed: The places in the log of the activities whose start is not known.
        named: Whether to use the names of the log, or `worker_1`, `worker_2` and so on.
        fixed: Why a pool must keep a number of units, by its name.

    Returns:
        Workers: The workers of these pools, and why each other pool is left as it is.
    """
    step = time_step(log)
    worked, _ = worked_times(log, pools, guessed)
    times: Dict[str, Dict[Tuple[str, str], List[float]]] = defaultdict(
        lambda: defaultdict(list)
    )
    done = Counter(each.resource for each in log.activities)
    for each, seconds in zip(log.activities, worked, strict=True):
        of = pools.of.get(each.name)
        if of is None or seconds is None or each.resource is None:
            continue
        if each.resource in pools.pools[of].members:
            times[of][each.name, each.resource].append(seconds)
    found: Dict[str, List[Tuple[str, float, Optional[float], int]]] = {}
    can: Dict[str, Dict[str, Tuple[str, ...]]] = {}
    kept = {}
    for name, pool in pools.pools.items():
        why = _why_not(pool) or (fixed or {}).get(name)
        if why:
            kept[name] = why
            continue
        speeds = _speeds(pool.members, times[name], step)
        same_hours = len({pool.hours[each] for each in pool.members}) == 1
        can[name] = _skills(log, pools, name)
        if (
            same_hours
            and not can[name]
            and all(speed == 1 for speed, _, _ in speeds.values())
        ):
            kept[name] = (
                "its workers have the same speed, the same hours and the same activities"
            )
            continue
        # The place in this order must not show the place in the alphabet
        order = sorted(pool.members, key=lambda each: (-done[each], each))
        found[name] = [(each, *speeds[each]) for each in order]
    members = [each[0] for group in found.values() for each in group]
    names = (
        plain_names(members)
        if named
        else {each: f"worker_{number}" for number, each in enumerate(members, 1)}
    )
    return Workers(
        {
            name: tuple(
                Worker(
                    names[member],
                    member,
                    speed,
                    error,
                    count,
                    pools.pools[name].hours[member],
                    can[name].get(member, ()),
                )
                for member, speed, error, count in group
            )
            for name, group in found.items()
        },
        kept,
    )


def _why_not(pool: Pool) -> str:
    if not pool.members:
        return "the log does not name its workers"
    if len(pool.members) == 1:
        return "it has one worker"
    if any(units > 1 for units in pool.units.values()):
        return "a worker of it does several activities at once"
    return ""


def _skills(log: EventLog, pools: Pools, name: str) -> Dict[str, Tuple[str, ...]]:
    """The activities that each member of a pool can do, or nothing when they all do
    the same ones."""
    members = pools.pools[name].members
    done: Dict[str, Counter[str]] = {each: Counter() for each in members}
    for each in log.activities:
        if each.resource in done and pools.of.get(each.name) == name:
            done[each.resource][each.name] += 1
    together = sum(done.values(), Counter())
    can = {
        member: tuple(
            sorted(
                each
                for each, count in together.items()
                if counts[each] >= _SKILLED
                or _chance(counts[each], counts.total() * count / together.total())
                >= _BY_CHANCE
            )
        )
        for member, counts in done.items()
    }
    return {} if len(set(can.values())) == 1 else can


def _chance(count: int, expected: float) -> float:
    """The probability of at most `count` where a worker like the rest of the pool does
    `expected`: a sum of Poisson probabilities."""
    return math.exp(-expected) * sum(
        expected**k / math.factorial(k) for k in range(count + 1)
    )


def _speeds(
    members: Sequence[str],
    times: Mapping[Tuple[str, str], List[float]],
    step: float,
) -> Dict[str, Tuple[float, Optional[float], int]]:
    """The speed of each member, its standard error, and the services it is based on."""
    by_activity: Dict[str, List[float]] = defaultdict(list)
    for (activity, _), values in times.items():
        by_activity[activity] += values
    # The times of a short activity are mostly the rounding of the log
    used = sorted(
        name
        for name, values in by_activity.items()
        if np.median(values) > 0 and np.median(values) >= step
    )
    found: Dict[str, Tuple[float, Optional[float], int]] = {
        each: (1.0, None, 0) for each in members
    }
    cells = []
    for row, activity in enumerate(used):
        for column, member in enumerate(members):
            # A time of 0 in a rounded log is less than half a step
            values = [
                math.log(max(each, step / 2))
                for each in times.get((activity, member), ())
                if each > 0 or step > 0
            ]
            if values:
                cells.append((row, len(used) + column, np.asarray(values)))
    if not cells:
        return found
    size = len(used) + len(members)
    normal, right = np.zeros((size, size)), np.zeros(size)
    for row, column, logs in cells:
        # A time is the term of the activity minus the logarithm of the speed
        place = np.ix_((row, column), (row, column))
        normal[place] += len(logs) * np.array([[1, -1], [-1, 1]])
        right[[row, column]] += logs.sum() * np.array([1, -1])
    inverse = np.linalg.pinv(normal, hermitian=True)
    terms = inverse @ right
    # The errors allow activities whose times vary by different amounts
    spread = np.zeros((size, size))
    total = 0
    for row, column, logs in cells:
        squares = float(((logs - terms[row] + terms[column]) ** 2).sum())
        place = np.ix_((row, column), (row, column))
        spread[place] += squares * np.array([[1, -1], [-1, 1]])
        total += len(logs)
    free = max(total - int(np.linalg.matrix_rank(normal, hermitian=True)), 1)
    covariance = inverse @ spread @ inverse * total / free
    counts = np.zeros(size)
    for _, column, logs in cells:
        counts[column] += len(logs)
    # Only members who share an activity, also through others, can be compared
    for group in _linked(cells):
        weights = np.zeros(size)
        weights[group] = counts[group] / counts[group].sum()
        for column in group:
            contrast = -weights
            contrast[column] += 1
            apart = float(contrast @ terms)
            error = math.sqrt(max(float(contrast @ covariance @ contrast), 0.0))
            count = int(counts[column])
            if count < _FEWEST:
                found[members[column - len(used)]] = 1.0, None, count
                continue
            differs = abs(apart) > max(_DIFFERS * error, _SMALLEST)
            speed = float(short(math.exp(apart))) if differs else 1.0
            found[members[column - len(used)]] = (
                speed,
                math.exp(apart) * error,
                count,
            )
    return found


def _linked(cells: Sequence[Tuple[int, int, np.ndarray]]) -> List[List[int]]:
    """The columns of the members in groups that are linked by the activities they do."""
    groups: List[Tuple[set[int], set[int]]] = []
    for row, column, _ in cells:
        rows, columns = {row}, {column}
        others = []
        for each in groups:
            if row in each[0] or column in each[1]:
                rows |= each[0]
                columns |= each[1]
            else:
                others.append(each)
        groups = [*others, (rows, columns)]
    return [sorted(columns) for _, columns in groups]
