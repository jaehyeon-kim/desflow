"""Finds the cases of a log that are open at a time, and where each is in a blueprint.

The blueprint of a discovery then starts with them: what is under way goes on, and what
waits keeps its place in the queue.
"""

import math
from collections import Counter, defaultdict
from dataclasses import dataclass, field, replace
from datetime import tzinfo
from itertools import pairwise
from typing import (
    Any,
    Collection,
    Dict,
    FrozenSet,
    Iterable,
    List,
    Mapping,
    Optional,
    Set,
    Tuple,
    Union,
)

import numpy as np

from desflow.mining.events import Activity, EventLog
from desflow.mining.layout import Layout, free_name
from desflow.mining.numbers import worked_times
from desflow.mining.pools import Pools
from desflow.mining.replay import START, After, At, Busy, Place, Routes, Waiting
from desflow.mining.week import moment_at
from desflow.mining.workers import Workers

DONE = "done"
# A case is still open when its last activity ended so recently that this share of the
# cases took longer to go on
_LONG = 0.99
# An activity ends a case when at least this share of those that did it did no other
_LAST = 0.5
# How many runs give the expected end of each case
RUNS = 10


@dataclass(frozen=True)
class Opened:
    """A log at one time.

    Attributes:
        at: The time, in seconds since 1970.
        done: The activities that had ended, and those that were under way or waiting,
            whose `end` is infinite.
        cases: The cases that are known to be open, because the log has more of them.
    """

    at: float
    done: EventLog
    cases: FrozenSet[str]


@dataclass(frozen=True)
class OpenCases:
    """The start state of a blueprint, and how it was found.

    Attributes:
        at: The time at which the run starts, in seconds since 1970.
        zone: The time zone of the log.
        entities: The open cases, as `start_state` holds them.
        tasks: The tasks that were added for cases whose next activity is not known.
        serving: How many cases each pool serves.
        on: The workers who serve a case, by their pool.
        quiet: How many cases have no activity under way and none that waits.
        misfits: How many are in a place that the blueprint has no route to.
        requeued: How many activities were put back in their queue, by the reason.
        ends: When each case ended in some runs, in seconds since 1970.
    """

    at: float
    zone: tzinfo
    entities: Tuple[Mapping[str, Any], ...]
    tasks: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)
    serving: Mapping[str, int] = field(default_factory=dict)
    on: Mapping[str, FrozenSet[str]] = field(default_factory=dict)
    quiet: int = 0
    misfits: int = 0
    requeued: Mapping[str, int] = field(default_factory=dict)
    ends: Mapping[str, Tuple[float, ...]] = field(default_factory=dict)


def cut(log: EventLog, at: float) -> Opened:
    """
    The log as it was at a time.

    Args:
        log: The log.
        at: The time, in seconds since 1970.

    Raises:
        ValueError: If the log has items with activities of their own, or nothing in it
            had ended by then.
    """
    if log.items.kinds:
        raise ValueError(
            "a start from open cases takes a log in which only the cases have "
            "activities, and this one has "
            f"{', '.join(sorted(set(log.items.kinds.values())))} objects with activities "
            "of their own"
        )
    done, later = [], set()
    for each in log.activities:
        if each.end <= at:
            done.append(each)
            continue
        later.add(each.case)
        # What it recorded at its end was not known yet
        begun = _begun(each.case, each.name, each.start, each.enabled, at)
        if begun is not None:
            pauses = tuple((a, min(b, at)) for a, b in each.pauses if a < at)
            done.append(replace(begun, resource=each.resource, pauses=pauses))
    if all(math.isinf(each.end) for each in done):
        moment = moment_at(at, log.zone).isoformat()
        raise ValueError(f"no activity of the log had ended at {moment}")
    for left in log.unended:
        begun = _begun(left.case, left.name, left.start, left.enabled, at)
        if begun is not None:
            done.append(replace(begun, resource=left.resource, data=left.data))
    begun_cases = {each.case for each in done}
    return Opened(
        at,
        replace(log, activities=tuple(done), unended=(), left_out=_unused(log)),
        frozenset(
            (later | {each.case for each in done if math.isinf(each.end)}) & begun_cases
        ),
    )


def _begun(
    case: str, name: str, start: Optional[float], enabled: Optional[float], at: float
) -> Optional[Activity]:
    """An activity that is under way at a time, or that waits; None for one of which
    nothing is known yet."""
    if start is not None and start <= at:
        return Activity(case, name, math.inf, start, enabled)
    if enabled is not None and enabled <= at:
        return Activity(case, name, math.inf, None, enabled)
    return None


def _unused(log: EventLog) -> Dict[str, int]:
    """What the reader left out, without the activities that did not end."""
    found, used = dict(log.left_out), len(log.unended)
    for reason in ("without an end time", "not finished"):
        if reason in found:
            taken = min(found[reason], used)
            found[reason], used = found[reason] - taken, used - taken
    return found


def parted(log: EventLog) -> Tuple[EventLog, Dict[str, List[Activity]]]:
    """
    The activities that ended, and the others by their case.

    Args:
        log: A log of `cut`.
    """
    begun: Dict[str, List[Activity]] = defaultdict(list)
    ended = []
    for each in log.activities:
        if math.isinf(each.end):
            begun[each.case].append(each)
        else:
            ended.append(each)
    return replace(log, activities=tuple(ended)), begun


def still_open(log: EventLog, at: float, known: Collection[str]) -> Set[str]:
    """
    The cases that are open at a time.

    A case with nothing under way is open when others that did its last activity went on
    after it, and it has not waited for much longer than they did.

    Args:
        log: The activities that had ended.
        at: The time.
        known: The cases that are known to be open.
    """
    cases = {
        case: sorted(group, key=lambda each: each.end)
        for case, group in log.cases().items()
    }
    gaps: Dict[str, List[float]] = defaultdict(list)
    for group in cases.values():
        for before, after in pairwise(group):
            gaps[before.name].append(max(after.arrived - before.end, 0.0))
    longest = {name: float(np.quantile(each, _LONG)) for name, each in gaps.items()}
    seen, last = Counter[str](), Counter[str]()
    for case, group in cases.items():
        for each in group[:-1]:
            seen[each.name] += 1
        final = group[-1]
        if case not in known and at - final.end > longest.get(final.name, 0.0):
            seen[final.name] += 1
            last[final.name] += 1
    found = set(known)
    for case, group in cases.items():
        final = group[-1]
        if final.name not in gaps or at - final.end > longest[final.name]:
            continue
        if last[final.name] < _LAST * seen[final.name]:
            found.add(case)
    return found


@dataclass
class _Case:
    """A case while its position is found."""

    place: Place
    ends: Dict[str, float] = field(default_factory=dict)
    # When each task that waits for its branches was reached
    split: Dict[str, Optional[float]] = field(default_factory=dict)
    latest: Optional[float] = None
    # What is under way or waits, by its task
    busy: Dict[str, Activity] = field(default_factory=dict)
    fits: bool = True


class Positions:
    """Puts the open cases at the tasks of a blueprint.

    Args:
        layout: The tasks.
        services: The activities whose service times were measured.
        batches: The activities that are done for several cases at once.
        pools: The pools.
        workers: The workers with names.
        at: The time at which the run starts.
        zone: The time zone of the log.
    """

    def __init__(
        self,
        layout: Layout,
        services: Collection[str],
        batches: Collection[str],
        pools: Pools,
        workers: Workers,
        at: float,
        zone: tzinfo,
    ):
        self._layout = layout
        self._services = services
        self._batches = batches
        self._pools = pools
        self._at = at
        self._zone = zone
        self._activity_of = {task: name for name, task in layout.names.items()}
        self._activity_after = {task: name for name, task in layout.delays.items()}
        self._routes = Routes(layout.tasks, [layout.first], self._activity_of)
        self._workers = {
            pool: {each.member: each.name for each in group}
            for pool, group in workers.pools.items()
        }
        self._added: Dict[str, Dict[str, Any]] = {}
        self._after: Dict[str, str] = {}
        self._serving: Counter[str] = Counter()
        self._on: Dict[str, Set[str]] = defaultdict(set)
        self._requeued: Counter[str] = Counter()

    def of(
        self,
        ended: Mapping[str, List[Activity]],
        begun: Mapping[str, List[Activity]],
        attributes: Mapping[str, Mapping[str, Any]],
    ) -> OpenCases:
        """
        The start state.

        Args:
            ended: The activities that ended, by each case that is open.
            begun: Those that are under way or wait.
            attributes: What each case carries.
        """
        entities: List[Mapping[str, Any]] = []
        quiet = misfits = 0
        for key in sorted({*ended, *begun}, key=lambda key: _first(key, ended, begun)):
            case = self._follow(ended.get(key, ()), begun.get(key, ()))
            state = self._state(case.place, case, None)
            misfits += not case.fits
            if isinstance(state, str):
                continue  # nothing follows in the blueprint
            quiet += key not in begun
            entity = {"key": key, **state}
            if attributes.get(key):
                entity["attributes"] = dict(attributes[key])
            entities.append(entity)
        return OpenCases(
            self._at,
            self._zone,
            tuple(entities),
            self._added,
            dict(self._serving),
            {pool: frozenset(names) for pool, names in self._on.items()},
            quiet,
            misfits,
            dict(self._requeued),
        )

    def _follow(self, ended: Iterable[Activity], begun: Iterable[Activity]) -> _Case:
        """The position of a case after what it did, with what is under way in it."""
        case = _Case(After(START))
        for each in ended:  # in the order they began
            self._go(case, each.name)
            case.ends[each.name] = each.end
            case.latest = max(each.end, case.latest or each.end)
        for each in begun:
            task = self._layout.names.get(each.name)
            if task is None:
                case.fits = False
                continue
            busy = Busy(task)
            case.busy[task] = each
            if self._go(case, each.name):
                case.place = _with(case.place, After(task), busy)
            else:
                case.place = self._around(task, busy, set(case.ends))
        return case

    def _go(self, case: _Case, name: str) -> bool:
        """Moves a case past an activity; False when no route leads there."""
        way = self._routes.step(case.place, name)
        if way is None:
            case.fits = False
            return False
        case.fits &= not way.skips
        before = _waits(case.place)
        case.place = way.place
        for task in _waits(case.place) - before:
            case.split[task] = case.latest
        return True

    def _around(self, task: str, place: Place, done: Set[str]) -> Place:
        """A position in the branches that hold a task, for a case that came there on
        no route of the blueprint. A branch of which it did something has ended."""
        for name, body in self._layout.tasks.items():
            for branch in self._branches(name):
                if task in self._within(branch):
                    others = tuple(
                        place
                        if other == branch
                        else None
                        if done & self._activities(other)
                        else At(other)
                        for other in self._branches(name)
                    )
                    return self._around(name, Waiting(name, others), done)
        return place

    def _branches(self, task: str) -> List[str]:
        return self._routes.branches_of(task)

    def _within(self, first: str) -> Set[str]:
        """The tasks that follow one, without the branches that they wait for."""
        found, left = set(), [first]
        while left:
            name = left.pop()
            if name not in found:
                found.add(name)
                left += self._routes.targets_of(name)
        return found

    def _activities(self, first: str) -> Set[str]:
        found: Set[str] = set()
        for name in self._within(first):
            if name in self._activity_of:
                found.add(self._activity_of[name])
            for branch in self._branches(name):
                found |= self._activities(branch)
        return found

    # The state

    def _state(
        self, place: Place, case: _Case, since: Optional[float]
    ) -> Union[str, Dict[str, Any]]:
        """A position as `start_state` holds it.

        Args:
            place: The position.
            case: The case.
            since: When a branch that has not begun could have.
        """
        if place is None:
            return DONE
        if isinstance(place, Busy):
            return self._busy(place.task, case.busy[place.task])
        if isinstance(place, At):
            return self._begin(place.task, case, since)
        if isinstance(place, After):
            return self._go_on(place.task, case)
        assert isinstance(place, Waiting)
        since = case.split.get(place.task)
        states = {
            name: self._state(branch, case, since)
            for name, branch in zip(
                self._branches(place.task), place.branches, strict=True
            )
        }
        if all(state == DONE for state in states.values()):
            return self._go_on(place.task, case)
        return {"task": place.task, "branches": states}

    def _go_on(self, task: str, case: _Case) -> Union[str, Dict[str, Any]]:
        """What follows a task that has ended."""
        if task == START:
            return {"task": self._layout.first}
        following = self._layout.tasks[task].get("next")
        if following is None:
            return DONE
        if isinstance(following, str):
            since = case.ends.get(self._activity_of.get(task, ""), case.latest)
            return self._begin(following, case, since)
        # The run chooses, as it does for a case that ends the task
        if task not in self._after:
            taken = {*self._layout.tasks, *self._added}
            name = self._after[task] = free_name(f"after_{task}", taken)
            self._added[name] = {"payload": None, "next": following}
        return {"task": self._after[task]}

    def _begin(
        self, task: str, case: _Case, since: Optional[float]
    ) -> Union[str, Dict[str, Any]]:
        """A task that the case could have begun at a time."""
        body = self._layout.tasks[task]
        if since is None:
            return {"task": task}
        if self._branches(task):
            states = {
                name: self._begin(name, case, since) for name in self._branches(task)
            }
            return {"task": task, "branches": states}
        waited = _exact(self._at - since)
        if task in self._activity_after:
            return {"task": task, "in_service": waited}
        activity = self._activity_of.get(task)
        if activity is None:
            following = body.get("next")
            if isinstance(following, str):
                return self._begin(following, case, since)
            return DONE if following is None else {"task": task}
        if activity in self._pools.of or activity in self._batches:
            return {"task": task, "waiting": waited}
        return {"task": task}

    def _busy(self, task: str, each: Activity) -> Dict[str, Any]:
        """An activity that is under way, or that waits."""
        pool = self._pools.of.get(each.name)
        if each.start is None:
            assert each.enabled is not None  # one of the two is known
            waited = _exact(self._at - each.enabled)
            delay = self._layout.delays.get(each.name)
            if delay is not None:
                return {"task": delay, "in_service": waited}
            if pool is None and each.name not in self._batches:
                return {"task": task}
            return {"task": task, "waiting": waited}
        since = each.start if each.enabled is None else each.enabled
        queued = {"task": task, "waiting": _exact(self._at - since)}
        if each.name in self._batches:
            self._requeued[
                "members of a batch that was under way. The batch is served again from "
                "its start, so their expected ends are late by up to one service"
            ] += 1
            return queued
        if each.name not in self._services:
            return {"task": task}
        # As the services were measured: without its pauses and the closed hours
        so_far = EventLog((replace(each, end=self._at),), self._zone)
        [worked], _ = worked_times(so_far, self._pools)
        assert worked is not None  # it has a start
        served = {"task": task, "in_service": _exact(worked)}
        if pool is None:
            return served
        if pool in self._workers:
            name = self._workers[pool].get(each.resource or "")
            if name is None or name in self._on[pool]:
                self._requeued["whose worker has another case or is not known"] += 1
                return queued
            self._on[pool].add(name)
            return {**served, "unit": name}
        self._serving[pool] += 1
        return served


def _exact(seconds: float) -> float:
    """Seconds without the error of the subtraction, as a whole number if they are one."""
    found = round(seconds, 3)
    return int(found) if found == int(found) else found


def _first(
    key: str,
    ended: Mapping[str, List[Activity]],
    begun: Mapping[str, List[Activity]],
) -> Tuple[float, str]:
    group = ended.get(key) or begun[key]
    return min(each.arrived for each in group), key


def _with(place: Place, old: Place, new: Place) -> Place:
    """The position with one part of it replaced."""
    if place == old:
        return new
    if isinstance(place, Waiting):
        inside = tuple(_with(branch, old, new) for branch in place.branches)
        return Waiting(place.task, inside)
    return place


def _waits(place: Place) -> Set[str]:
    if not isinstance(place, Waiting):
        return set()
    return {place.task}.union(*map(_waits, place.branches))


def open_tasks(state: Mapping[str, Any]) -> List[str]:
    """The tasks at which a case is: its own, or those of its branches.

    Args:
        state: The case, as `start_state` holds it.
    """
    if "branches" not in state:
        return [state["task"]]
    inside = [each for each in state["branches"].values() if each != DONE]
    return [name for each in inside for name in open_tasks(each)]


def with_ends(found: OpenCases, runs: Iterable[EventLog]) -> OpenCases:
    """
    The open cases with the times at which they ended in some runs. A case that had not
    ended when a run did has no time from it.

    Args:
        found: The open cases.
        runs: The records of the runs.
    """
    ends: Dict[str, List[float]] = {each["key"]: [] for each in found.entities}
    for run in runs:
        last: Dict[str, float] = {}
        for each in run.activities:
            if each.case in ends:
                last[each.case] = max(last.get(each.case, found.at), each.end)
        unended = {each.case for each in run.unended}
        for key, end in last.items():
            if key not in unended:
                ends[key].append(end)
    return replace(found, ends={key: tuple(each) for key, each in ends.items()})
