"""Replays the cases of a log on the routes of a blueprint.

A case has one position for each branch that is open, so a branch that waits for no
activity is passed only when the case needs it, and a task that waits for its branches is
left only when every one of them has ended.
"""

from dataclasses import dataclass
from typing import (
    Any,
    Callable,
    Dict,
    List,
    Mapping,
    NamedTuple,
    Optional,
    Sequence,
    Tuple,
    Union,
)

# What a task costs that the blueprint has on the way and the log does not show. No way
# through tasks that publish nothing is as long.
_NOT_SHOWN = 100_000
START = ""


@dataclass(frozen=True)
class At:
    """Before a task."""

    task: str


@dataclass(frozen=True)
class After:
    """A task has ended, and what follows it is not known yet."""

    task: str


@dataclass(frozen=True)
class Waiting:
    """In a task that waits, with the position in each of its branches."""

    task: str
    branches: Tuple["Place", ...]


@dataclass(frozen=True)
class Busy:
    """In a task whose activity is under way, or waits, when a log is cut at a time. No
    route leads on from it."""

    task: str


# None is a flow that has ended
Place = Optional[Union[At, After, Waiting, Busy]]


class _Way(NamedTuple):
    cost: int
    choices: Tuple[Tuple[str, str], ...]
    place: Place

    @property
    def skips(self) -> bool:
        """Whether the way passes a task that publishes, and the log does not show."""
        return self.cost >= _NOT_SHOWN


_Table = Mapping[str, _Way]


class Routes:
    """The routes of a blueprint, on which the activities of a case are followed.

    Args:
        tasks: The tasks of the blueprint.
        first: The tasks that the arrivals start.
        shown: The name in the log of each task that publishes under another name.
    """

    def __init__(
        self, tasks: Mapping[str, Any], first: List[str], shown: Mapping[str, str]
    ):
        self._targets = {name: _targets(task) for name, task in tasks.items()}
        self._targets[START] = [(name, False) for name in first]
        self._branches = {
            name: tuple(At(each) for each in branches(task))
            for name, task in tasks.items()
        }
        self._shown = {
            name: shown.get(name, name)
            for name, task in tasks.items()
            if task.get("payload") is not None
        }
        self._ends = self._table(
            lambda name, table: self._end_from(name, self._branches[name], table)
        )
        self._tables: Dict[str, _Table] = {}
        self._found: Dict[Tuple[Place, str], Optional[_Way]] = {}

    def replay(self, names: Sequence[str]) -> Tuple[List[Tuple[str, str]], bool]:
        """
        Follows one case.

        Args:
            names: Its activities, in order.

        Returns:
            Tuple[List[Tuple[str, str]], bool]: Each weighted choice that it took, as the
                task that chooses and the task it chose, and whether the blueprint has
                every step of the case. A choice next to a step that it does not have is
                left out, because the log does not show it.
        """
        place: Place = After(START)
        choices: List[Tuple[str, str]] = []
        fits = True
        for name in names:
            way = self.step(place, name)
            if way is None:
                fits = False
                continue
            place = way.place
            if way.skips:
                fits = False
            else:
                choices += way.choices
        end = self._end(place, self._ends)
        if end is None or end.cost >= _NOT_SHOWN:
            return choices, False
        return [*choices, *end.choices], fits

    def step(self, place: Place, activity: str) -> Optional[_Way]:
        """The shortest way from a position to an activity, with the position after it.

        Args:
            place: The position.
            activity: The activity, by its name in the log.
        """
        if (place, activity) not in self._found:
            table = self._table_to(activity)
            self._found[place, activity] = self._to(place, activity, table)
        return self._found[place, activity]

    def branches_of(self, task: str) -> List[str]:
        """The tasks that a task starts and waits for.

        Args:
            task: The task.
        """
        return [each.task for each in self._branches[task]]

    def targets_of(self, task: str) -> List[str]:
        """The tasks that can follow a task.

        Args:
            task: The task.
        """
        return [name for name, _ in self._targets[task]]

    def _table_to(self, activity: str) -> _Table:
        """The shortest way to an activity from before each task."""
        if activity not in self._tables:
            self._tables[activity] = self._table(
                lambda name, table: self._to_from(
                    name, self._branches[name], activity, table
                )
            )
        return self._tables[activity]

    def _table(self, way_of: Callable[[str, _Table], Optional[_Way]]) -> _Table:
        """The shortest way from before each task, which is read again until no way gets
        shorter, because a loop leads back to a task."""
        found: Dict[str, _Way] = {}
        shorter = True
        while shorter:
            shorter = False
            for name in self._branches:
                way = way_of(name, found)
                if way and (name not in found or way.cost < found[name].cost):
                    found[name] = way
                    shorter = True
        return found

    def _end(self, place: Place, table: _Table) -> Optional[_Way]:
        """The shortest way to the end of a flow, without another activity."""
        if place is None:
            return _Way(0, (), None)
        if isinstance(place, Busy):
            return None
        if isinstance(place, At):
            return table.get(place.task)
        if isinstance(place, After):
            return self._leave(place.task, table) or self._last(place.task)
        return self._end_from(place.task, place.branches, table)

    def _end_from(
        self, name: str, inside: Tuple[Place, ...], table: _Table
    ) -> Optional[_Way]:
        ended = self._all_ended(inside, table)
        after = self._leave(name, table) or self._last(name)
        if ended is None or after is None:
            return None
        cost = ended.cost + self._pass(name) + after.cost
        return _Way(cost, ended.choices + after.choices, None)

    def _to(self, place: Place, activity: str, table: _Table) -> Optional[_Way]:
        """The shortest way to an activity, and the position after it."""
        if place is None or isinstance(place, Busy):
            return None
        if isinstance(place, At):
            return table.get(place.task)
        if isinstance(place, After):
            return self._leave(place.task, table)
        return self._to_from(place.task, place.branches, activity, table)

    def _to_from(
        self, name: str, inside: Tuple[Place, ...], activity: str, table: _Table
    ) -> Optional[_Way]:
        ways = []
        for at, branch in enumerate(inside):
            way = self._to(branch, activity, table)
            if way is not None:
                moved = (*inside[:at], way.place, *inside[at + 1 :])
                ways.append(way._replace(place=Waiting(name, moved)))
        ended = self._all_ended(inside, self._ends)
        if ended is not None:
            if self._shown.get(name) == activity:
                ways.append(ended._replace(cost=ended.cost + 1, place=After(name)))
            after = self._leave(name, table)
            if after is not None:
                cost = ended.cost + self._pass(name) + after.cost
                ways.append(_Way(cost, ended.choices + after.choices, after.place))
        return min(ways, key=lambda way: way.cost, default=None)

    def _all_ended(self, inside: Tuple[Place, ...], ends: _Table) -> Optional[_Way]:
        cost = 0
        choices: Tuple[Tuple[str, str], ...] = ()
        for branch in inside:
            way = self._end(branch, ends)
            if way is None:
                return None
            cost, choices = cost + way.cost, choices + way.choices
        return _Way(cost, choices, None)

    def _leave(self, name: str, table: _Table) -> Optional[_Way]:
        """The shortest way through a task that can follow; None when there is none."""
        ways = [
            table[target]._replace(choices=((name, target), *table[target].choices))
            if weighted
            else table[target]
            for target, weighted in self._targets[name]
            if target in table
        ]
        return min(ways, key=lambda way: way.cost, default=None)

    def _last(self, name: str) -> Optional[_Way]:
        return None if self._targets[name] else _Way(0, (), None)

    def _pass(self, name: str) -> int:
        return _NOT_SHOWN if name in self._shown else 1


def branches(task: Mapping[str, Any]) -> List[str]:
    """The tasks that a task starts and waits for.

    Args:
        task: The task, as a blueprint holds it.
    """
    wait = task.get("wait")
    if not isinstance(wait, dict):
        return []
    if isinstance(wait.get("task"), str):
        return [wait["task"]]
    group = wait.get("all")
    entries = group.values() if isinstance(group, dict) else group or ()
    return [
        entry["task"]
        for entry in entries
        if isinstance(entry, dict) and isinstance(entry.get("task"), str)
    ]


def _targets(task: Mapping[str, Any]) -> List[Tuple[str, bool]]:
    """The tasks that can follow, and whether a weight decides between them."""
    after = task.get("next")
    if isinstance(after, str):
        return [(after, False)]
    if not isinstance(after, dict):
        return []
    if isinstance(after.get("weights"), dict):
        return [(name, True) for name in after["weights"]]
    rules = after.get("when")
    found = [
        (rule["task"], False)
        for rule in (rules if isinstance(rules, list) else ())
        if isinstance(rule, dict) and isinstance(rule.get("task"), str)
    ]
    if isinstance(after.get("default"), str):
        found.append((after["default"], False))
    return found
