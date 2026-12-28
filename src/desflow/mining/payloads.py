"""Places the columns of a log in a model: on the case, on the task that changes them, or
in the payload of one task.
"""

import keyword
import re
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from dataclasses import dataclass, field, replace
from enum import Enum
from typing import (
    Any,
    Collection,
    Dict,
    Iterator,
    List,
    Mapping,
    Optional,
    Sequence,
    Set,
    Tuple,
)

from desflow.core.expressions import RESERVED_NAMES
from desflow.mining.events import Activity, EventLog
from desflow.mining.fields import (
    ABSENT,
    OUTSIDE,
    Field,
    Kind,
    Limits,
    Path,
    Records,
    describe,
    has_value,
    shared_columns,
    type_of,
    words_of,
)
from desflow.mining.generators import Row, Written, write_fields
from desflow.mining.layout import plain_name
from desflow.mining.links import Column
from desflow.mining.rules import Attributes, Changing, Rule, Test, holds

# Every record of an activity has these
OWN = ("activity", "resource")
_CASES = 5
_RECORDS = 20
# An activity keeps a value when it changes it in fewer of its records than this
_KEEPS = 0.01
_MOST = 0.95
_FEW = (Kind.CATEGORY, Kind.BOOLEAN, Kind.LABEL)
_DECIDES = (*_FEW, Kind.NUMBER)
# A number with fewer values than this is compared with each of them, not with a limit
_VALUES = 6


class Where(str, Enum):
    """Where a column is written."""

    CASE = "case"
    STATE = "state"
    FIELD = "field"


@dataclass(frozen=True)
class Spot:
    """A column, and where it is written.

    Attributes:
        column: Its name in the log.
        where: Where it is written.
        name: The name of its attribute.
        kind: What it holds in the whole log.
        on: The activities whose records have it.
        setters: The activities that give it a value.
        gaps: Whether a record without a value lacks the column, rather than having null.
        once: Whether each case has it on one record, so it is an attribute only when a
            condition or a priority reads it.
    """

    column: str
    where: Where
    name: str
    kind: Kind
    on: Tuple[str, ...]
    setters: Tuple[str, ...] = ()
    gaps: bool = False
    once: bool = False


@dataclass(frozen=True)
class Payloads:
    """What a blueprint needs for the columns of a log.

    Attributes:
        arrival: The `vars` and the `attributes` of the arrival.
        tasks: The `attributes`, `vars`, `payload` and `set` of the task of each activity.
        rows: Each field, for the report.
        notes: What the reader must know.
    """

    arrival: Mapping[str, Any]
    tasks: Mapping[str, Mapping[str, Any]]
    rows: Tuple[Row, ...] = ()
    notes: Tuple[str, ...] = ()


# The values of each case, with the time from which it had each
_Held = Dict[str, List[Tuple[float, Any]]]
# One record of a column: when it was made, by which activity, and its value or a mark
_Entry = Tuple[float, str, Any]


class Places:
    """Decides where each column of a log is written, and writes them.

    Args:
        log: The log, with its types.
        attributes: The attributes of its cases.
    """

    def __init__(self, log: EventLog, attributes: Attributes):
        self._log = log
        self._cases = log.cases()
        self._by_name: Dict[str, List[Activity]] = defaultdict(list)
        for each in log.activities:
            self._by_name[each.name].append(each)
        self._entries = self._all_entries()
        self._holds: Dict[str, Optional[_Held]] = {}
        names = _names(self._entries)
        self.spots = [
            self._spot(column, names[column], column in attributes.shares)
            for column in self._entries
        ]
        # A payload has these fields already, so they can only be read as attributes
        self.skipped = [each.column for each in self.spots if each.column in OWN]
        self.spots = [
            replace(each, once=each.once or each.column in OWN)
            for each in self.spots
            if each.column not in OWN or each.where is Where.CASE
        ]
        kinds = {spot.column: spot.kind for spot in self.spots}
        # What cannot be drawn by its share can decide nothing
        self.attributes = replace(
            attributes,
            shares={
                name: counts
                for name, counts in attributes.shares.items()
                if kinds.get(name) in _DECIDES
            },
        )

    def _all_entries(self) -> Dict[str, Dict[str, List[_Entry]]]:
        """The records of each column by case, of the activities that have it at all."""
        on: Dict[str, Set[str]] = defaultdict(set)
        columns: Dict[str, None] = {}
        for each in self._log.activities:
            for column in each.data:
                columns[column] = None
                on[column].add(each.name)
        found: Dict[str, Dict[str, List[_Entry]]] = {name: {} for name in columns}
        for case, group in self._cases.items():
            for each in sorted(group, key=lambda activity: activity.end):
                for column in columns:
                    if each.name in on[column]:
                        value = each.data.get(column, ABSENT)
                        entry = (each.end, each.name, value)
                        found[column].setdefault(case, []).append(entry)
        return found

    def _spot(self, column: str, name: str, shared: bool) -> Spot:
        cases = self._entries[column]
        entries = [entry for case in cases.values() for entry in case]
        on = tuple(dict.fromkeys(activity for _, activity, _ in entries))
        kind = self._kind(column, entries)
        gaps = any(value is ABSENT for *_, value in entries) and not any(
            value is None for *_, value in entries
        )
        spot = Spot(column, Where.FIELD, name, kind, on, on, gaps)
        if kind in (Kind.KEY, Kind.CONSTANT, Kind.DATA_KEYS):
            return spot
        values = [
            [value for *_, value in case if has_value(value)] for case in cases.values()
        ]
        same = all(each == case[0] for case in values for each in case)
        repeated = sum(1 for case in values if len(case) > 1)
        if not (same and _only_lacks(cases.values())):
            setters = self._setters(cases.values(), on)
            if setters is not None:
                return replace(spot, where=Where.STATE, setters=setters)
        if same and (shared or repeated >= _CASES):
            once = repeated < _CASES
            return replace(spot, where=Where.CASE, setters=(), once=once)
        return spot

    def _kind(self, column: str, entries: Sequence[_Entry]) -> Kind:
        """What a column holds, counted once for each case and value."""
        units, ends, raw = [], [], []
        for case, group in self._entries[column].items():
            before: Any = OUTSIDE
            for end, _, value in group:
                if value != before:
                    units.append(case)
                    ends.append(end)
                    raw.append(value)
                before = value
        if len({type_of(value) for value in raw if has_value(value)}) > 1:
            # A condition cannot compare values of several types
            return Kind.TEXT
        records = Records(units, ends, self._log.zone, owners=self._log.items.cases)
        return describe((column,), raw, records).kind

    def _setters(
        self, cases: Collection[List[_Entry]], on: Sequence[str]
    ) -> Optional[Tuple[str, ...]]:
        """The activities that change a value which others keep, or None when the column
        is not of that sort."""
        seen: "Counter[str]" = Counter()
        changed: Dict[str, int] = Counter()
        cases_of: Dict[str, int] = Counter()
        values: Dict[str, List[Any]] = defaultdict(list)
        for case in cases:
            here = set()
            for (_, _, before), (_, name, after) in zip(case, case[1:], strict=False):
                seen[name] += 1
                if not _same(before, after):
                    changed[name] += 1
                    here.add(name)
            for name in here:
                cases_of[name] += 1
            for _, name, value in case:
                if len(values[name]) < 2 and value not in values[name]:
                    values[name].append(value)
        if not changed or all(len(each) < 2 for each in values.values()):
            return None
        keepers = [
            name
            for name in on
            if seen[name] >= _RECORDS and changed[name] < _KEEPS * seen[name]
        ]
        setters = tuple(name for name in on if cases_of[name] >= _CASES)
        keeps = set(keepers) - set(setters)
        # An activity that changes it now and then neither keeps it nor sets it
        if not keeps or len(keeps) + len(setters) < sum(1 for n in on if seen[n]):
            return None
        return setters or None

    # What decides a route

    def changing(self) -> Changing:
        """The values that a choice can read, by the names of their attributes."""
        values: Dict[str, Dict[str, List[Tuple[float, Any]]]] = {
            case: {} for case in self._cases
        }
        numbers, nullable, first, set_by = set(), set(), set(), {}
        for spot in self.spots:
            if spot.kind not in _DECIDES:
                continue
            held = self._held(spot)
            if held is None:
                continue
            distinct = {value for case in held.values() for _, value in case}
            known = [value for value in distinct if value is not None]
            if len(known) >= _VALUES and not isinstance(known[0], (str, bool)):
                numbers.add(spot.name)
            for case, entries in held.items():
                values[case][spot.name] = entries
            if any(value is None for case in held.values() for _, value in case):
                nullable.add(spot.name)
            if len(held) == len(self._cases) and all(
                case[0][0] == float("-inf") for case in held.values()
            ):
                first.add(spot.name)
            if spot.setters:
                set_by[spot.name] = frozenset(spot.setters)
        return Changing(
            values,
            frozenset(numbers),
            set_by,
            frozenset(nullable),
            frozenset(first),
            self._log.items.cases,
        )

    def _held(self, spot: Spot) -> Optional[_Held]:
        """The values that a column has in each case, or None when the model could not
        give them to a condition."""
        if spot.column not in self._holds:
            self._holds[spot.column] = self._hold(spot)
        return self._holds[spot.column]

    def _hold(self, spot: Spot) -> Optional[_Held]:
        found: _Held = {}
        for case, entries in self._entries[spot.column].items():
            values = [(end, name, _or_none(value)) for end, name, value in entries]
            if spot.where is Where.FIELD:
                if any(value is None for *_, value in values):
                    return None
                found[case] = [(end, value) for end, _, value in values]
                continue
            if spot.where is Where.CASE:
                known = [value for *_, value in values if value is not None]
                found[case] = [(float("-inf"), known[0] if known else None)]
                continue
            first = values[0]
            kept = [] if first[1] in spot.setters else [(float("-inf"), first[2])]
            changes = [(end, v) for end, name, v in values if name in spot.setters]
            found[case] = kept + changes
        return found

    # The blueprint

    def write(self, read: Collection[str], tasks: Mapping[str, str]) -> Payloads:
        """
        Writes the columns.

        Args:
            read: The attributes that a condition of a route or a priority reads.
            tasks: The task of each activity that has one.

        Returns:
            Payloads: The parts of the blueprint.
        """
        self.spots = [
            replace(spot, where=Where.FIELD, setters=spot.on)
            if spot.once and spot.name not in read
            else spot
            for spot in self.spots
            if spot.column not in OWN or spot.name in read
        ]
        self._holds = {}
        self._mixed = self._find_mixed()
        references = _References(self, tasks)
        # A field that something outside its record reads is set as an attribute too
        kept = {
            spot.column
            for spot in self.spots
            if spot.where is Where.FIELD
            and (spot.name in read or spot.column in references.own)
        }
        arrival = self._write_cases(kept)
        written, rows = {}, list(arrival.rows)
        for name in tasks:
            body, more = self._write_task(name, kept, references)
            written[name] = body
            rows += more
        notes = [
            f"The column {name} is not in a payload, because every payload has a field "
            "of that name."
            for name in self.skipped
        ]
        return Payloads(
            {"vars": arrival.vars, "attributes": arrival.values},
            written,
            tuple(rows),
            (*notes, *references.notes),
        )

    def carried(
        self, attributes: Collection[str]
    ) -> Tuple[Dict[str, str], Dict[str, str]]:
        """
        The columns that a case carries, and those whose absence has an attribute.

        Args:
            attributes: The attributes that a case arrives with.

        Returns:
            Tuple[Dict[str, str], Dict[str, str]]: The attribute of each column, and the
                attribute that says that a case does not have the column.
        """
        columns = {s.column: s.name for s in self.spots if s.name in attributes}
        return columns, {column: name for column, (name, _) in self._mixed.items()}

    def _find_mixed(self) -> Dict[str, Tuple[str, float]]:
        """The columns that some cases have as null and others do not have at all, each
        with an attribute that tells the two apart, and the share of the second."""
        found = {}
        taken = {spot.name for spot in self.spots}
        for spot in self.spots:
            if spot.where is not Where.CASE:
                continue
            without = [
                all(value is ABSENT for *_, value in case)
                for case in self._entries[spot.column].values()
                if not any(has_value(value) for *_, value in case)
            ]
            gone = sum(without)
            if min(gone, len(without) - gone) >= _CASES:
                name = f"no_{spot.name}"
                while name in taken:
                    name += "_"
                taken.add(name)
                found[spot.column] = (name, float(f"{gone / len(without):.3g}"))
        return found

    def _write_cases(self, kept: Collection[str]) -> Written:
        """The attributes that a case arrives with. One that a task sets later is null."""
        records = Records(
            list(self._cases),
            [min(each.arrived for each in group) for group in self._cases.values()],
            self._log.zone,
            owners=self._log.items.cases,
        )
        fields, later = [], []
        for spot in self.spots:
            if spot.where is Where.FIELD:
                if spot.column in kept:
                    later.append(spot.name)
                continue
            entries = self._entries[spot.column]
            raw: List[Any] = []
            for case in self._cases:
                values = entries.get(case, [])
                if spot.where is Where.STATE and values:
                    values = [] if values[0][1] in spot.setters else values[:1]
                known = [value for *_, value in values if has_value(value)]
                raw.append(known[0] if known else None if values else OUTSIDE)
            if any(has_value(value) for value in raw):
                fields.append((spot.name, describe((spot.column,), raw, records)))
            else:
                later.append(spot.name)
        written = write_fields([each for _, each in fields])
        names = {each.path[-1]: name for name, each in fields}
        written.values = {
            **{names[column]: value for column, value in written.values.items()},
            **dict.fromkeys(later),
            **{name: {"gen": "boolean", "p": p} for name, p in self._mixed.values()},
        }
        return written

    def _write_task(
        self, name: str, kept: Set[str], references: "_References"
    ) -> Tuple[Dict[str, Any], List[Row]]:
        group = self._by_name[name]
        records = Records(
            [each.case for each in group],
            [each.end for each in group],
            self._log.zone,
            owners=self._log.items.cases,
        )
        own, listed, read = [], [], {}
        for spot in self.spots:
            if name not in spot.on or spot.column in OWN:
                continue
            raw = [each.data.get(spot.column, ABSENT) for each in group]
            if spot.where is Where.FIELD:
                own.append((spot, describe((spot.column,), raw, records)))
            elif name in spot.setters:
                raw = [_or_none(value) for value in raw]
                own.append((spot, describe((spot.column,), raw, records)))
            else:
                reader = self._read(spot, group, raw)
                if spot.name != spot.column or len(reader) > 2:
                    read[spot.column] = reader
                else:
                    # An attribute that is listed is written into the record as it is
                    listed.append(spot.name)
        fields = [each for _, each in own]
        changed = [
            spot for spot, _ in own if spot.where is Where.STATE or spot.column in kept
        ]
        named: Dict[Path, str] = {
            (spot.column,): _var_name(spot.name) for spot in changed
        }
        before = [self._before(spot, group, records) for spot in self.spots]
        written = write_fields(
            fields,
            given=[each for each in before if each is not None],
            decided=references.decided(name, fields),
            named=named,
            place=name,
        )
        for spot in changed:
            if spot.where is Where.STATE and spot.gaps:
                var = named[(spot.column,)]
                test = {"omit_when": f"{var} is None"}
                written.values[spot.column] = {"gen": "var", "name": var, **test}
        body = {
            "attributes": listed,
            "vars": written.vars,
            "payload": {**written.values, **read},
            "set": {
                spot.name: {"gen": "var", "name": named[(spot.column,)]}
                for spot in changed
            },
        }
        return {key: part for key, part in body.items() if part}, written.rows

    def _read(
        self, spot: Spot, group: Sequence[Activity], raw: Sequence[Any]
    ) -> Dict[str, Any]:
        """The field of a payload that reads an attribute."""
        found: Dict[str, Any] = {"gen": "attr", "name": spot.name}
        if spot.column in self._mixed:
            mark = self._mixed[spot.column][0]
            found["omit_when"] = f"attr.{spot.name} is None and attr.{mark}"
        elif spot.gaps and not all(has_value(value) for value in raw):
            found["omit_when"] = f"attr.{spot.name} is None"
        if spot.where is not Where.CASE:
            return found
        held = self._held(spot)
        assert held is not None  # only the field of one record gives None
        # Some records do not show the value that their case has
        here = [
            value
            for each, value in zip(group, raw, strict=True)
            if held[each.case][0][1] is not None
        ]
        gone = sum(1 for value in here if value is ABSENT)
        null = sum(1 for value in here if value is None)
        if gone:
            found["omit_rate"] = float(f"{gone / len(here):.3g}")
        if null:
            found["null_rate"] = float(f"{null / (len(here) - gone):.3g}")
        return found

    def _before(
        self, spot: Spot, group: Sequence[Activity], records: Records
    ) -> Optional[Column]:
        """An attribute as the records of an activity could read it."""
        if spot.where is Where.FIELD or spot.kind not in _DECIDES:
            return None
        held = self._held(spot)
        assert held is not None  # only the field of one record gives None
        raw: List[Any] = []
        for each in group:
            values = held.get(each.case, ())
            place = bisect_left(values, each.end, key=lambda entry: entry[0])
            raw.append(values[place - 1][1] if place else None)
        if any(value is None for value in raw):
            return None
        return Column(
            spot.column,
            f"attr.{spot.name}",
            {"gen": "attr", "name": spot.name},
            describe((spot.column,), raw, records),
            given=True,
        )

    # For the references

    def fields(self) -> Iterator[Tuple[Spot, str, List[Activity]]]:
        """Each column that is a field of a payload, with an activity that has it."""
        for spot in self.spots:
            if spot.where is Where.FIELD:
                for name in spot.on:
                    yield spot, name, self._by_name[name]

    def of_cases(
        self, tasks: Collection[str]
    ) -> Iterator[Tuple[Spot, str, List[Activity]]]:
        """Each column that is an attribute of the case, with the first activity that
        has a task and writes it.

        Args:
            tasks: The activities that have a task.
        """
        for spot in self.spots:
            names = [name for name in spot.on if name in tasks]
            if spot.where is Where.CASE and names:
                yield spot, names[0], self._by_name[names[0]]


def _same(first: Any, second: Any) -> bool:
    return bool(type(first) is type(second) and first == second)


def _only_lacks(cases: Collection[List[_Entry]]) -> bool:
    """Whether the cases have a value from the start, and a record without it says
    nothing about the records after it."""
    stays = returns = 0
    for case in cases:
        has = [has_value(value) for *_, value in case]
        if any(has) and not has[0]:
            return False
        for before, after in zip(has, has[1:], strict=False):
            stays += any(has) and not before and not after
            returns += not before and after
    return returns > 0 or stays == 0


def _or_none(value: Any) -> Any:
    return value if has_value(value) else None


def _var_name(name: str) -> str:
    return f"new_{name}" if name in RESERVED_NAMES else name


def _is_taken(name: str) -> bool:
    """Whether a name has a meaning in an expression or in a blueprint."""
    return keyword.iskeyword(name) or name == "gen"


def _names(columns: Collection[str]) -> Dict[str, str]:
    """The attribute of each column: its own name when an expression can read it."""
    readable = [name for name in columns if name.isidentifier() and not _is_taken(name)]
    found, taken = {name: name for name in readable}, set(readable)
    for column in columns:
        if column in found:
            continue
        plain = plain_name(column)
        name, number = f"{plain}_" if _is_taken(plain) else plain, 1
        while name in taken:
            number += 1
            name = f"{plain}_{number}"
        taken.add(name)
        found[column] = name
    return found


# Fields that name a record of another activity

_NO_MEANING = frozenset("id ids no nr num number ref reference key code uuid".split())


@dataclass(frozen=True)
class _Source:
    """A field with a new value in each record, and the record of each value."""

    activity: str
    spot: Spot
    words: Set[str]
    made: Mapping[Any, Tuple[int, float, str]]
    ends: Sequence[float]
    of_case: Mapping[str, Sequence[Tuple[float, Any]]]

    def last(self, case: str, end: float) -> Any:
        """The value that a case had at a time, which is that of its last record."""
        made = self.of_case.get(case, ())
        place = bisect_right(made, end, key=lambda each: each[0])
        return made[place - 1][1] if place else None


@dataclass
class _References:
    """Finds the fields whose values are identifiers that another activity made.

    Attributes:
        places: The columns of the log.
        tasks: The task of each activity.
        own: The columns whose value a later record of the same case repeats.
        notes: What the reader must know.
    """

    places: Places
    tasks: Mapping[str, str]
    own: Set[str] = field(default_factory=set)
    notes: List[str] = field(default_factory=list)
    _found: Dict[Tuple[str, Path], Tuple[Any, str]] = field(default_factory=dict)

    def __post_init__(self) -> None:
        sources = [
            source
            for spot, name, group in (
                *self.places.fields(),
                *self.places.of_cases(self.tasks),
            )
            if name in self.tasks and (source := _source(spot, name, group)) is not None
        ]
        for spot, name, group in self.places.fields():
            # An identifier has more values than a category
            if name in self.tasks and spot.kind not in _FEW:
                self._look(spot, name, group, sources)

    def decided(
        self, activity: str, fields: Sequence[Field]
    ) -> Dict[Path, Tuple[Any, str]]:
        """The generators of the fields of an activity that name another record.

        Args:
            activity: The activity.
            fields: Its fields.
        """
        paths = {each.path for each in fields}
        return {
            path: found
            for (name, path), found in self._found.items()
            if name == activity and path in paths
        }

    def _look(
        self,
        spot: Spot,
        name: str,
        group: Sequence[Activity],
        sources: Sequence[_Source],
    ) -> None:
        values = [
            (value, each.end, each.case)
            for each in group
            if isinstance(value := each.data.get(spot.column), (str, int))
            and not isinstance(value, bool)
        ]
        if len(values) < _RECORDS:
            return
        words = set(words_of(spot.column)) - _NO_MEANING
        for source in sources:
            if source.activity == name:
                continue
            numbers = isinstance(values[0][0], int)
            # Two counters have numbers in common by chance
            if numbers and not words & source.words:
                continue
            places, own, last = [], 0, 0
            misses, allowed = 0, len(values) - _MOST * len(values)
            for value, end, case in values:
                made = source.made.get(value)
                if made is None or made[1] > end:
                    misses += 1
                    if misses > allowed + 1:
                        break  # too few are left for a reference
                    continue
                own += made[2] == case
                last += made[2] == case and source.last(case, end) == value
                earlier = bisect_right(source.ends, end)
                places.append((made[0] + 0.5) / max(earlier, 1))
            if len(places) < _MOST * len(values):
                continue
            text = f"{source.spot.column} of {source.activity}"
            path = (spot.column,)
            if own >= _MOST * len(values):
                if source.spot.where is Where.FIELD:
                    self.own.add(source.spot.column)
                reader = {"gen": "attr", "name": source.spot.name}
                self._found[name, path] = (reader, f"{text}, of the same case")
                if last < _MOST * len(values):
                    self.notes.append(
                        f"{name} takes its {spot.column} from the last {source.activity} "
                        "of its case. In the log it also names earlier ones."
                    )
            else:
                self._found[name, path] = (
                    {
                        "gen": "lookup",
                        "task": self.tasks[source.activity],
                        "path": source.spot.column,
                        **_recent(places),
                    },
                    f"{text}, of an earlier case",
                )
                self.notes.append(
                    f"{name} takes its {spot.column} from an earlier {source.activity}. "
                    "At the start of a run, while there is none, it is not done."
                )
            return


def _source(spot: Spot, name: str, group: Sequence[Activity]) -> Optional[_Source]:
    if spot.kind not in (Kind.SEQUENCE, Kind.UUID, Kind.PATTERN, Kind.NUMBER):
        return None
    ordered = sorted(group, key=lambda each: each.end)
    made: Dict[Any, Tuple[int, float, str]] = {}
    for place, each in enumerate(ordered):
        value = each.data.get(spot.column)
        if spot.where is Where.CASE and (
            not has_value(value) or made.get(value, (0, 0, ""))[2] == each.case
        ):
            continue  # a record can lack the value of its case, or repeat it
        if not isinstance(value, (str, int)) or value in made:
            return None
        made[value] = (place, each.end, each.case)
    if len(made) < _RECORDS:
        return None
    words = (set(words_of(spot.column)) | set(words_of(name))) - _NO_MEANING
    of_case: Dict[str, List[Tuple[float, Any]]] = {}
    for value, (_, end, case) in made.items():
        of_case.setdefault(case, []).append((end, value))
    return _Source(name, spot, words, made, [each.end for each in ordered], of_case)


_BINS = 5


def _recent(places: Sequence[float]) -> Dict[str, Any]:
    """The histogram of a lookup, when new or old records are chosen more often."""
    from scipy.stats import chisquare

    counts = Counter(min(int(place * _BINS), _BINS - 1) for place in places)
    found = [counts[number] for number in range(_BINS)]
    if len(places) < _RECORDS * _BINS or chisquare(found).pvalue >= 0.001:
        return {}
    return {"histogram": [{"bin": 1, "frequency": count} for count in found]}


# The check of what is written


def check_copied(
    parts: Mapping[str, Any],
    log: EventLog,
    labelled: EventLog,
    cases: int,
    keys: int = Limits.keys,
) -> None:
    """
    Refuses a payload that holds a text of the log which too few cases share. The fixed
    part of an identifier and the names in a mapping are looked up too.

    Args:
        parts: The parts of the blueprint that were written from the values of the log:
            for each name its sections, such as `payload`, each with named values.
        log: The log, before names were replaced by labels.
        labelled: The log after that.
        cases: The fewest cases that must share a text.
        keys: The fewest cases that must share the name of a field.

    Raises:
        ValueError: If there is such a text. The message names its place, not the text.
    """
    owners, names = _texts(log)
    shown, _ = _texts(labelled)
    columns = shared_columns(log)
    for place, sort, text in _all_written(parts):
        if sort == "name":
            few = 0 < len(names.get(text, ())) < keys and text not in columns
        elif sort == "form":
            has = re.compile(text).fullmatch
            few = (
                len({c for value, of in owners.items() if has(value) for c in of})
                < cases
            )
        else:
            few = text in owners and (len(owners[text]) < cases or text not in shown)
        if few:
            raise ValueError(
                f"{place} would hold a value of the log that fewer than {cases} cases "
                "share, or the name of a person. This is a defect of desflow; use "
                "--no-payloads, and please report it"
            )


_Cases = Dict[str, Set[str]]


def _texts(log: EventLog) -> Tuple[_Cases, _Cases]:
    """The cases of each text, and of each name of a column or inside a mapping."""
    found: _Cases = defaultdict(set)
    names: _Cases = defaultdict(set)

    def walk(value: Any, case: str) -> None:
        if isinstance(value, str):
            found[value].add(case)
        elif isinstance(value, Mapping):
            for name, each in value.items():
                names[name].add(case)
                walk(each, case)
        elif isinstance(value, list):
            for each in value:
                walk(each, case)

    for each in log.activities:
        for name, value in each.data.items():
            names[name].add(log.owner(each.case))
            walk(value, log.owner(each.case))
    return found, names


# The arguments of a generator that hold values, or generators that do
_HOLDS = ("value", "values", "default", "args", "kwargs", "time", "offset", "times")


# The place of something that was written, `text`, `name` or `form`, and what it is
_Item = Tuple[str, str, str]


def _all_written(parts: Mapping[str, Any]) -> Iterator[_Item]:
    """Each text of the parts, with its place.

    The names in a section are those of columns. One can be `gen`, so a section is never
    read as a generator.
    """
    for part, sections in parts.items():
        if not isinstance(sections, Mapping):
            yield from _written(sections, part)
            continue
        for section, values in sections.items():
            place = f"{part}.{section}"
            if not isinstance(values, Mapping):
                yield from _written(values, place)
                continue
            for name, value in values.items():
                yield from _written(value, f"{place}.{name}")


def _written(value: Any, place: str) -> Iterator[_Item]:
    """Each text that a part of a blueprint can put into a record, with its place."""
    if isinstance(value, str):
        yield place, "text", value
    elif isinstance(value, list):
        for each in value:
            yield from _written(each, place)
    elif isinstance(value, Mapping) and "gen" not in value:
        for name, each in value.items():
            yield place, "name", str(name)
            yield from _written(each, place)
    elif isinstance(value, Mapping):
        for name in ("options", "cases"):
            inside = value.get(name)
            if isinstance(inside, Mapping):
                for key, each in inside.items():
                    yield from _written(key, place)
                    yield from _written(each, place)
        for each in (*value.get("choices", ()), *_ranges(value)):
            yield from _written(each["value"], place)
        for name, each in value.get("fields", {}).items():
            yield place, "name", str(name)
            yield from _written(each, place)
        if form := _form(value):
            yield place, "form", form
        for name in _HOLDS:
            # The form of a pattern has marks in the place of what varies
            if name in value and not (name == "kwargs" and value["gen"] == "fake"):
                yield from _written(value[name], place)


def _form(value: Mapping[str, Any]) -> str:
    """A regular expression for the identifiers of a generator with a fixed part."""
    if value["gen"] == "sequence" and "format" in value:
        before, after = re.split(r"(?<!\{)\{(?::0\d+d)?\}", value["format"], maxsplit=1)
        parts = [each.replace("{{", "{").replace("}}", "}") for each in (before, after)]
        return r"\d+".join(map(re.escape, parts)) if any(parts) else ""
    if value["gen"] == "fake" and value.get("method") == "bothify":
        text = value["kwargs"]["text"]
        if any(each.isalnum() for each in text):
            marks = {"#": r"\d", "?": r"[^\W\d_]"}
            return "".join(marks.get(each) or re.escape(each) for each in text)
    return ""


def _ranges(value: Mapping[str, Any]) -> Sequence[Mapping[str, Any]]:
    cases = value.get("cases")
    return cases if isinstance(cases, list) else ()


# The rules that end a loop


def can_end(
    rules: Sequence[Rule],
    setters: Mapping[str, Collection[str]],
    inside: Collection[str],
    tasks: Mapping[str, Mapping[str, Any]],
) -> bool:
    """
    Whether a case can always leave a loop whose end some rules decide.

    A rule with cases that left has a weight for leaving. Under any other rule, an
    activity of the loop must be able to draw a value with which a case leaves.

    Args:
        rules: The rules. Leaving is the branch 0.
        setters: The activities that change each value.
        inside: The activities of the loop.
        tasks: What the task of each activity has, as `Places.write` gives it.

    Returns:
        bool: Whether it can. False when that cannot be told.
    """
    leaving = [rule.tests for rule in rules if rule.counts.get(0)]

    def draws(name: str) -> bool:
        wanted = [
            tests
            for each in leaving
            if (tests := [test for test in each if test[0] == name])
        ]
        for activity in set(setters.get(name, ())) & set(inside):
            made = tasks.get(activity, {})
            value = made.get("set", {}).get(name)
            if value is not None and any(
                _can_give(value, tests, made.get("vars", {})) for tests in wanted
            ):
                return True
        return False

    return all(
        rule.counts.get(0)
        or any(draws(name) for name in {test[0] for test in rule.tests})
        for rule in rules
    )


def _can_give(value: Any, tests: Sequence[Test], made: Mapping[str, Any]) -> bool:
    """Whether a generator can give a value that passes some tests, whatever it follows."""

    def passes(found: Any) -> bool:
        return all(holds(found, test) for test in tests)

    if not isinstance(value, Mapping):
        return passes(value)
    if value.get("null_rate") and passes(None):
        return True
    gen = value.get("gen")
    if gen == "var":
        return value["name"] in made and _can_give(made[value["name"]], tests, made)
    if gen == "literal":
        return passes(value["value"])
    if gen == "boolean":
        return passes(True) or passes(False)
    if gen == "weighted":
        options = value.get("options") or [each["value"] for each in value["choices"]]
        return any(_can_give(each, tests, made) for each in options)
    if gen == "switch":
        cases = value["cases"]
        each = (
            cases.values()
            if isinstance(cases, Mapping)
            else [c["value"] for c in cases]
        )
        default = [value["default"]] if "default" in value else []
        return all(_can_give(one, tests, made) for one in (*each, *default))
    # The numbers of a distribution are those of the log, among which some passed
    return gen in ("sample", "add", "uniform", "integer")
