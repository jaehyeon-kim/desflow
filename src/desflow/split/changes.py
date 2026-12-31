"""The changes of a run in a window, and how all runs come to hold the same values.

A run notes each change of a shared variable and each row of a shared task. At the end of
the window every run gets the notes of all runs and applies them in one order: by
simulated time, then by the number of the run, then as the run made them. Its own changes
are applied again too, so a later one of its own is not lost to an earlier one of another
run, and sums of floats are added in the same order everywhere.

A run sends the least that gives the others the same values: the last change of each key,
and one sum for each number. A stock that each of a million orders takes from then costs
the other runs one addition in a window.
"""

import ast
import numbers
from typing import (
    TYPE_CHECKING,
    Any,
    Dict,
    Iterable,
    Iterator,
    List,
    Mapping,
    NamedTuple,
    Optional,
    Set,
    Tuple,
)

from desflow.builder.split_checks import _all_expressions, part_of_path, paths_read
from desflow.split.encoding import NotData, pack, unpack
from desflow.values.check import generators_in
from desflow.values.models import Object, Param
from desflow.values.split import SplitValues

if TYPE_CHECKING:
    from desflow.builder.context import SimulationContext
    from desflow.builder.division import Division
    from desflow.core.registry import ParamChange, SimulationRegistry

# What a note says: a row of a task, a value that is set, a key that is removed, and a
# number that is added. A note is (time, kind, task or path, key, value), and the key is
# None for a whole value
ROW, SET, REMOVE, ADD, KEEP = range(5)
Note = Tuple[float, int, str, Any, Any]

# A note of the scenario, which happens in every run and goes before the others of its time
_FIRST = -1

_NOTHING = object()


class Problem(NamedTuple):
    """Why a run cannot go on.

    Attributes:
        at: The simulated time.
        message: What happened.
    """

    at: float
    message: str


class _Sum:
    """What a run added to one number in a window. The part of the newest moment is kept
    apart, because a scenario step of that moment goes before it.

    Attributes:
        before: What was added before the newest moment.
        before_at: When, or None when nothing was.
        newest: What was added at the newest moment.
        at: The newest moment.
    """

    __slots__ = ("before", "before_at", "newest", "at")

    def __init__(self, at: float):
        self.before: Any = 0
        self.before_at: Optional[float] = None
        self.newest: Any = 0
        self.at = at

    def add(self, at: float, difference: Any) -> None:
        """Adds a difference.

        Args:
            at: The time of the change.
            difference: What the change added.
        """
        if at != self.at:
            self.before, self.before_at = self.before + self.newest, self.at
            self.newest, self.at = 0, at
        self.newest += difference


class Changes:
    """Notes the changes of one run, and applies those of all runs.

    Attributes:
        problem: The first change that has no rule in the split, or None.
    """

    def __init__(self, context: "SimulationContext", division: "Division"):
        """
        Args:
            context: The context, before its start: a low-level function can change
                the registry while it builds the model.
            division: Which run it is.
        """
        self.problem: Optional[Problem] = None
        self._context = context
        self._division = division
        self._sim_id = context.sim_id
        # The last change of each shared path and key, the last changed at the end
        self._sets: Dict[Tuple[str, Any], Tuple[float, int, Any]] = {}
        # What was added to each number, and the sums that a scenario step has ended
        self._sums: Dict[Tuple[str, Any], _Sum] = {}
        self._ended_sums: List[Note] = []
        # The scenario's changes, which happen in every run, and how many there were. A
        # value that a step computes can differ, and then that of one run holds
        self._common: List[Note] = []
        self._steps = 0
        # By path, the value before its first change in the window
        self._base: Dict[str, Any] = {}
        # The start of the run, until the scenario has made its first step
        self._begin: Any = context.initial_time or 0
        # What the split says of each path that changed: `share`, `add`, `own` or None
        self._rules: Dict[str, Optional[str]] = {}
        context.on_change.append(self._note)

    @property
    def _registry(self) -> "SimulationRegistry":
        return self._context.env.registry

    # ------------------------------------------------- noting

    def _rule(self, path: str) -> Optional[str]:
        """What the split says of a path."""
        if path not in self._rules:
            split = self._division.split
            part = part_of_path(self._sim_id, path)
            rule = None
            if part in split.share:
                rule = "share"
            elif part in split.add:
                rule = "add"
            elif split.owns(part):
                rule = "own"
            self._rules[path] = rule
        return self._rules[path]

    def _note(self, change: "ParamChange") -> None:
        """Notes an accepted change of the registry, as its `on_change` callback."""
        if change.source == "split":
            return
        rule = self._rule(change.path)
        if rule == "own":
            return
        everywhere = change.source == "scenario"
        if rule is None and not everywhere:
            part = part_of_path(self._sim_id, change.path)
            shared = part.startswith("variables.")
            lists = "in none of share, add and own" if shared else "not in own"
            self._refuse(
                change.at, f"{part} was changed at {change.at:g} s and is {lists}"
            )
            return
        path, at = change.path, change.at
        # At the start of the run a change can come before the scenario's first step
        if everywhere:
            self._begin = None
        elif at == self._begin:
            at = float("-inf")
        self._base.setdefault(path, change.old)
        # A step that starts from the value itself keeps what the other runs changed
        fields = None
        goes_on = (
            everywhere and rule is not None and self._reads_itself(path, change.key)
        )
        if goes_on and change.key is None:
            fields = _fields(self._context.env._step_value)
        self._steps += everywhere
        if fields is not None:
            self._common.append((at, KEEP, path, None, list(change.new)))
        for key, old, new in _pairs(
            change, whole=everywhere and not goes_on, every=fields is not None
        ):
            if fields is not None and not self._reads_itself(
                path, key, fields.get(key)
            ):
                self._note_step(path, key, at, new)  # also for a key that it drops
                continue
            if fields is not None and rule == "share" and _same(old, new):
                continue
            if rule == "add" and not _numbers(new, everywhere):
                part = part_of_path(self._sim_id, path)
                did = f"{part} was set to {new!r:.40}"
                if new is _NOTHING:
                    did = f"the key {key!r:.40} of {part} was removed"
                self._refuse(
                    at,
                    f"{did} at {at:g} s, and add takes numbers only. Name it in share",
                )
                return
            place = (path, key)
            if everywhere:
                adds = goes_on and rule == "add" and _is_number(new)
                if adds and (old is _NOTHING or _is_number(old)):
                    difference = _number(new) - _number(old)
                    self._common.append((at, ADD, path, key, difference))
                else:
                    self._note_step(path, key, at, new)
            elif rule == "add":
                total = self._sums.get(place)
                if total is None:
                    total = self._sums[place] = _Sum(at)
                total.add(at, _number(new) - _number(old))
                if key is None and at != float("-inf"):
                    # The registry adds what follows itself, without this callback.
                    # It does not know which additions go before the first step
                    self._registry._window_sums[path] = total
            else:
                # Taken out first, so the last one that changed is the last one here
                self._sets.pop(place, None)
                kind = REMOVE if new is _NOTHING else SET
                self._sets[place] = (at, kind, None if kind == REMOVE else new)

    def _refuse(self, at: float, message: str) -> None:
        """Ends the run, for a change that has no rule or that its rule cannot take."""
        if self.problem is None:
            self.problem = Problem(at, message)
            self._context._stop_run()

    def _reads_itself(self, path: str, key: Any = None, value: Any = _NOTHING) -> bool:
        """Whether the scenario step of now computes the value of a path, or of one key of
        it, from the value that it has, such as 10 more."""
        if value is _NOTHING:
            value = getattr(self._context.env, "_step_value", None)
        if path not in paths_read(value):
            return False
        if key is None:
            return True
        if any(each.path == path for _, each in generators_in(value, (Param,))):
            return True
        keys: Set[Any] = set()
        for expression in _all_expressions(value):
            keys |= _keys_read(expression.text, path)
        return None in keys or key in keys

    def _note_step(self, path: str, key: Any, at: float, new: Any) -> None:
        """Notes a value that the scenario sets. It ends the sums of the path: what came
        before the step is lost to it, and what comes after is added."""
        if self._rule(path) == "add":
            self._registry._window_sums.pop(path, None)
            for place in [each for each in self._sums if each[0] == path]:
                total = self._sums.pop(place)
                if total.at != at:
                    total.add(at, 0)
                if total.before_at is not None:
                    note = (total.before_at, ADD, path, place[1], total.before)
                    self._ended_sums.append(note)
                if total.newest:
                    after = self._sums[place] = _Sum(at)
                    after.add(at, total.newest)
        kind = REMOVE if new is _NOTHING else SET
        value = None if kind == REMOVE else new
        self._common.append((at, kind, path, key, value))

    def _take_notes(self) -> List[Note]:
        """The notes of the window, and nothing for the next one."""
        notes = self._ended_sums
        notes += [
            (at, kind, path, key, value)
            for (path, key), (at, kind, value) in self._sets.items()
        ]
        notes += [
            (total.at, ADD, path, key, total.before + total.newest)
            for (path, key), total in self._sums.items()
        ]
        self._ended_sums, self._sets, self._sums = [], {}, {}
        self._registry._window_sums.clear()
        return notes

    def take(self) -> bytes:
        """The notes of the window as bytes, for all runs; no bytes when there are none.

        Raises:
            NotData: If a value is not plain data. The message names where it is.
        """
        values = self._context.values
        assert isinstance(values, SplitValues)  # the run has a division
        # The order of rows and changes at one time means nothing: neither reads the other
        notes = self._take_notes()
        notes += [(at, ROW, task, None, row) for at, task, row in values.take_rows()]
        common, self._common = self._common, []
        steps, self._steps = self._steps, 0
        if not notes and not steps:
            return b""
        try:
            return pack(((steps, common), notes))
        except NotData as error:
            raise NotData(self._not_data([*common, *notes], error)) from None

    @staticmethod
    def _not_data(notes: List[Note], error: NotData) -> str:
        """Names the task or the variable whose value cannot be sent."""
        for note in notes:
            try:
                pack(note)
            except NotData as found:
                what = f"task {note[2]}" if note[1] == ROW else note[2]
                return (
                    f"a value of {what} cannot go to the other runs: {found}, and only "
                    f"numbers, texts, times, lists and mappings can"
                )
        return str(error)

    # ------------------------------------------------- applying

    def apply(self, taken: Iterable[Tuple[int, bytes]]) -> None:
        """Applies the changes of the window that all runs made, this one included.

        Args:
            taken: The number of each run, from 0, and what its `take` gave.
        """
        ordered: List[Tuple[float, int, int, Note]] = []
        most, common = 0, []
        for index, data in taken:
            if data:
                (steps, theirs), notes = unpack(data)
                # Those of the first run that has them all: a run whose drain ended in
                # the window has only the first ones
                if steps > most:
                    most, common = steps, theirs
                ordered += [(each[0], index, i, each) for i, each in enumerate(notes)]
        ordered += [(each[0], _FIRST, i, each) for i, each in enumerate(common)]
        base, self._base = self._base, {}
        ordered.sort(key=lambda each: each[:3])
        rows: List[Tuple[str, Mapping[str, Any]]] = []
        # Also what only a step of this run changed, which goes back to what it was
        found = {path: _Value(before) for path, before in base.items()}
        for _, _, _, (_, kind, name, key, value) in ordered:
            if kind == ROW:
                rows.append((name, value))
                continue
            if name not in found:
                found[name] = _Value(self._registry.get(name).value)
            found[name].change(kind, key, value)
        values = self._context.values
        assert isinstance(values, SplitValues)  # the run has a division
        if rows:
            values.merge_rows(rows)
        for path in sorted(found):
            value = found[path].value
            if not _same(value, self._registry.get(path).value):
                self._registry._take_over(path, value)


class _Value:
    """The value of one path while the changes of a window are applied to it, from what it
    was at the start of the window, the same in every run.

    Args:
        start: The value at the start of the window.
    """

    def __init__(self, start: Any):
        self.value = start
        self._is_copy = False

    def change(self, kind: int, key: Any, value: Any) -> None:
        """Applies one note.

        Args:
            kind: What it does.
            key: The key, or None for the whole value.
            value: The value that is set, the number that is added, or the keys that stay.
        """
        if key is None and kind != KEEP:
            self.value = _number(self.value) + value if kind == ADD else value
            self._is_copy = False
            return
        if not self._is_copy:
            held = self.value if isinstance(self.value, Mapping) else {}
            self.value, self._is_copy = dict(held), True
        if kind == KEEP:
            self.value = {k: v for k, v in self.value.items() if k in value}
        elif kind == REMOVE:
            self.value.pop(key, None)
        elif kind == ADD:
            self.value[key] = _number(self.value.get(key)) + value
        else:
            self.value[key] = value


def _same(one: Any, other: Any) -> bool:
    """Whether two values are the same, where 1 and 1.0 are not."""
    if one is other:
        return True
    if type(one) is not type(other):
        return False
    if isinstance(one, Mapping):
        return list(one) == list(other) and all(_same(one[k], other[k]) for k in one)
    if isinstance(one, (list, tuple)):
        return len(one) == len(other) and all(map(_same, one, other))
    return bool(one == other)


def _fields(value: Any) -> Optional[Mapping[Any, Any]]:
    """The value of each key of a mapping that a step gives, or None when one generator
    makes the whole of it."""
    if isinstance(value, Mapping):
        return value
    return value.fields if isinstance(value, Object) else None


def _keys_read(text: str, path: str) -> Set[Any]:
    """The keys of a mapping that an expression reads, with None for the whole of it."""
    found: Set[Any] = set()
    tree = ast.parse(text.strip(), mode="eval")
    keyed = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Subscript) and isinstance(node.slice, ast.Constant):
            keyed[id(node.value)] = node.slice.value
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.Subscript)
            and isinstance(node.value, ast.Name)
            and node.value.id == "registry"
            and isinstance(node.slice, ast.Constant)
            and node.slice.value == path
        ):
            found.add(keyed.get(id(node)))
    return found


def _numbers(value: Any, everywhere: bool) -> bool:
    """Whether `add` takes a value: a number, and for a step also a mapping of numbers or a
    key that is removed."""
    if everywhere and value is _NOTHING:
        return True
    if everywhere and isinstance(value, Mapping):
        return all(map(_is_number, value.values()))
    return _is_number(value)


def _number(value: Any) -> Any:
    """A number to add to, which is 0 for a key that is not there."""
    return 0 if value is _NOTHING or value is None else value


def _is_number(value: Any) -> bool:
    if type(value) in (int, float):
        return True
    return isinstance(value, numbers.Number) and not isinstance(value, bool)


def _pairs(
    change: "ParamChange", whole: bool, every: bool = False
) -> Iterator[Tuple[Any, Any, Any]]:
    """Each key that a change set or removed, with the value before and after, or None as
    the key of a whole value: one that is no mapping, or any with `whole`, where a key that
    the change leaves as it is here may have another value in another run."""
    old, new = change.old, change.new
    if not (isinstance(old, Mapping) and isinstance(new, Mapping)) or (
        whole and change.key is None
    ):
        yield None, old, new
        return
    if change.key is not None:
        # Also a key that is set to the value it has: another run may have changed it
        yield change.key, old.get(change.key, _NOTHING), new.get(change.key, _NOTHING)
        return
    for key in {**old, **new}:
        before, after = old.get(key, _NOTHING), new.get(key, _NOTHING)
        if every or not _same(before, after):
            yield key, before, after
