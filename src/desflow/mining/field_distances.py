"""How far the fields of two logs are apart, from 0 to 1 for each field."""

import math
from collections import Counter, defaultdict
from dataclasses import dataclass, replace
from typing import Any, Dict, List, Mapping, Optional, Sequence, Set, Tuple

import numpy as np

from desflow.mining.events import Activity, EventLog
from desflow.mining.fields import (
    ABSENT,
    OUTSIDE,
    Field,
    Kind,
    Records,
    describe,
    has_value,
    typed,
)
from desflow.mining.links import Column, Group, find_links

_SHARES = (Kind.CATEGORY, Kind.BOOLEAN, Kind.CONSTANT)
_CASES = 5


@dataclass(frozen=True)
class Apart:
    """The distance of one field.

    Attributes:
        activity: The activity whose records have it, or None for a field of the case.
        field: Its name.
        follows: The field, or the formula, that it follows in the first log, or None.
        distance: The distance, or None when it was not compared.
        reason: Why it was not.
    """

    activity: Optional[str]
    field: str
    follows: Optional[str]
    distance: Optional[float]
    reason: str = ""


@dataclass(frozen=True)
class _Table:
    """The records of one activity, or the cases of a log, with their fields."""

    fields: Mapping[str, Field]
    size: int


@dataclass(frozen=True)
class _Rule:
    """A field that follows another in the first log."""

    activity: str
    child: str
    parent: str
    groups: Tuple[Group, ...] = ()
    sign: str = ""
    parts: Tuple[str, ...] = ()


class FieldRules:
    """The fields of a log that follow another, by which other logs are compared.

    Args:
        log: The first log of a comparison.
    """

    def __init__(self, log: EventLog):
        log = typed(log)
        self.fixed = _fixed(log)
        self.rules: List[_Rule] = []
        cases = _values_of_cases(log, self.fixed)
        for name, group in _by_name(log).items():
            columns = _columns(group, log, self.fixed, cases)
            links = find_links(columns)
            for place, link in links.follows.items():
                self.rules.append(
                    _Rule(
                        name,
                        columns[place].name,
                        columns[link.parent].name,
                        link.groups,
                    )
                )
            for place, formula in links.formulas.items():
                parts = tuple(columns[part].name for part in formula.parts)
                text = f" {formula.sign} ".join(parts)
                self.rules.append(
                    _Rule(name, columns[place].name, text, (), formula.sign, parts)
                )

    def compare(self, first: EventLog, second: EventLog) -> List[Apart]:
        """
        Compares each field of two logs.

        Args:
            first: The log whose fields give the rows. It can be a part of the log of
                these rules.
            second: The other log.

        Returns:
            List[Apart]: The fields of the cases, then those of each activity.
        """
        logs = _alike(typed(first), typed(second))
        # A value that changes in one of the logs is compared for each activity
        fixed = self.fixed - _varying(logs[0]) - _varying(logs[1])
        cases = [_values_of_cases(log, fixed) for log in logs]
        rows = _rows(None, *(_case_table(log, of) for log, of in zip(logs, cases)))
        groups = [_by_name(log) for log in logs]
        for name in dict.fromkeys([*groups[0], *groups[1]]):
            tables = [
                _table(group.get(name, ()), log, fixed)
                for log, group in zip(logs, groups, strict=True)
            ]
            rows += _rows(name, *tables)
            if not (tables[0].size and tables[1].size):
                continue
            rules = [rule for rule in self.rules if rule.activity == name]
            if not rules:
                continue
            wide = [
                {
                    each.name: each.field
                    for each in _columns(group[name], log, fixed, of)
                }
                for log, group, of in zip(logs, groups, cases, strict=True)
            ]
            rows += [each for rule in rules if (each := _given(rule, *wide))]
        return rows


def _alike(first: EventLog, second: EventLog) -> Tuple[EventLog, EventLog]:
    """Two logs that say in the same way that a record has no value. A table cannot tell
    null from absent, so beside one a null of the other log counts as absent."""
    if first.nulls == second.nulls:
        return first, second

    def without(log: EventLog) -> EventLog:
        activities = tuple(
            replace(each, data={k: v for k, v in each.data.items() if v is not None})
            for each in log.activities
        )
        return replace(log, activities=activities, nulls=False)

    return without(first), without(second)


def _by_name(log: EventLog) -> Dict[str, List[Activity]]:
    found: Dict[str, List[Activity]] = defaultdict(list)
    for each in log.activities:
        found[each.name].append(each)
    return dict(sorted(found.items()))


def _fixed(log: EventLog) -> Set[str]:
    """The columns that have one value in each case and are on several of its records."""
    values: Dict[str, Dict[str, List[Any]]] = defaultdict(dict)
    for each in log.activities:
        for column, value in each.data.items():
            values[column].setdefault(each.case, []).append(value)
    return {
        column
        for column, cases in values.items()
        if sum(1 for case in cases.values() if len(case) > 1) >= _CASES
        and all(value == case[0] for case in cases.values() for value in case)
    }


def _varying(log: EventLog) -> Set[str]:
    """The columns that have two values in some case."""
    found: Set[str] = set()
    values: Dict[Tuple[str, str], Any] = {}
    for each in log.activities:
        for column, value in each.data.items():
            if values.setdefault((each.case, column), value) != value:
                found.add(column)
    return found


_Cases = Dict[str, Dict[str, Any]]


def _values_of_cases(log: EventLog, fixed: Set[str]) -> _Cases:
    found: _Cases = {}
    for each in log.activities:
        values = found.setdefault(each.case, {})
        for column in fixed:
            if column in each.data:
                values.setdefault(column, each.data[column])
    return found


def _case_table(log: EventLog, cases: _Cases) -> _Table:
    first: Dict[str, float] = {}
    for each in log.activities:
        first[each.case] = min(first.get(each.case, each.arrived), each.arrived)
    records = Records(
        list(cases),
        [first[case] for case in cases],
        log.zone,
        owners=log.items.cases,
    )
    return _flat(list(cases.values()), records)


def _table(group: Sequence[Activity], log: EventLog, fixed: Set[str]) -> _Table:
    rows = [{k: v for k, v in each.data.items() if k not in fixed} for each in group]
    return _flat(rows, _records(group, log))


def _records(group: Sequence[Activity], log: EventLog) -> Records:
    return Records(
        [each.case for each in group],
        [each.end for each in group],
        log.zone,
        owners=log.items.cases,
    )


def _flat(rows: Sequence[Mapping[str, Any]], records: Records) -> _Table:
    """Every field of some records, with the length and the items of each list."""
    found: Dict[str, Field] = {}

    def add(each: Field) -> None:
        if each.kind is Kind.OBJECT:
            for part in each.fields:
                add(part)
        elif each.kind is Kind.LIST:
            found[f"{each.name}[] length"] = each.detail["length"]
            if each.item is not None:
                add(each.item)
        elif each.kind is not Kind.DATA_KEYS:
            found[each.name] = each

    for column in dict.fromkeys(name for row in rows for name in row):
        add(describe((column,), [row.get(column, ABSENT) for row in rows], records))
    return _Table(found, len(rows))


def _columns(
    group: Sequence[Activity], log: EventLog, fixed: Set[str], cases: _Cases
) -> List[Column]:
    """The fields that can follow each other: those of the case, then the record's own."""
    records = _records(group, log)

    def leaves(names: Sequence[str], rows: Sequence[Mapping[str, Any]]) -> List[Field]:
        return [
            leaf
            for name in names
            for leaf in describe(
                (name,), [row.get(name, ABSENT) for row in rows], records
            ).leaves()
        ]

    own = [{k: v for k, v in each.data.items() if k not in fixed} for each in group]
    names = list(dict.fromkeys(name for row in own for name in row))
    of_case = [cases[each.case] for each in group]
    return [
        *(
            Column(f.name, "", {}, f, given=True)
            for f in leaves(sorted(fixed), of_case)
        ),
        *(Column(f.name, "", {}, f) for f in leaves(names, own)),
    ]


def _rows(activity: Optional[str], first: _Table, second: _Table) -> List[Apart]:
    rows = []
    for name in dict.fromkeys([*first.fields, *second.fields]):
        one, two = first.fields.get(name), second.fields.get(name)
        if one is None or two is None:
            which = "first" if two is None else "second"
            reason = f"only the {which} log has it"
            rows.append(Apart(activity, name, None, None, reason))
        else:
            rows.append(Apart(activity, name, None, distance(one, two)))
    return rows


def _given(
    rule: _Rule, first: Mapping[str, Field], second: Mapping[str, Field]
) -> Optional[Apart]:
    """The distance of a field inside each value of the one it follows."""
    needed = [rule.child, *(rule.parts or [rule.parent])]
    if any(name not in fields for name in needed for fields in (first, second)):
        return None  # the row of the field says so
    if rule.parts:
        shares = [_broken(rule, fields) for fields in (first, second)]
        return Apart(rule.activity, rule.child, rule.parent, abs(shares[0] - shares[1]))
    total = apart = 0.0
    for group in rule.groups:
        parts = []
        for fields in (first, second):
            places = _places(fields[rule.parent], group)
            parts.append(fields[rule.child].within(places) if places else None)
        if parts[0] is None:
            continue
        size = len(parts[0].raw)
        total += size
        apart += size * (1.0 if parts[1] is None else distance(parts[0], parts[1]))
    if not total:
        return None
    return Apart(rule.activity, rule.child, rule.parent, apart / total)


def _places(parent: Field, group: Group) -> List[int]:
    if group.value is not None:
        return [place for place, each in enumerate(parent.raw) if each == group.value]
    return [
        place
        for place, each in enumerate(parent.raw)
        if isinstance(each, (int, float))
        and (group.low is None or each >= group.low)
        and (group.high is None or each < group.high)
    ]


def _broken(rule: _Rule, fields: Mapping[str, Field]) -> float:
    """The share of the records in which a formula does not hold."""
    child = fields[rule.child].raw
    parts = [fields[name].raw for name in rule.parts]
    if not rule.sign:
        pairs = [(a, b) for a, b in zip(child, parts[0], strict=True) if has_value(a)]
        return sum(1 for a, b in pairs if a != b) / max(len(pairs), 1)
    near = 0.5000001 * 10.0 ** -fields[rule.child].detail.get("decimals", 0)
    wrong = known = 0
    for value, *of in zip(child, *parts, strict=True):
        if not all(_is_number(each) for each in (value, *of)):
            continue
        made = of[0] * of[1] if rule.sign == "*" else of[0] + of[1]
        known += 1
        wrong += abs(made - value) > near + 1e-9 * abs(made)
    return wrong / max(known, 1)


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


# The distance of one field


def distance(first: Field, second: Field) -> float:
    """
    How far the values of a field are apart in two logs. The kind that the first log
    gives it decides how.

    Args:
        first: The field in the first log.
        second: The field in the second log.

    Returns:
        float: 0 for the same shares, and 1 when they have nothing in common.
    """
    if first.kind in _SHARES:
        known = set(first.detail.get("counts") or [first.detail.get("value")])
        return _shares_apart(
            *(
                Counter(_as_share(each, known) for each in field.raw if _counts(each))
                for field in (first, second)
            )
        )
    if first.kind is Kind.LABEL:
        # The names differ, because one log can hold labels
        shares = []
        for field in (first, second):
            counts = Counter(
                repr(each) if isinstance(each, (list, dict)) else each
                for each in field.raw
                if _counts(each)
            )
            marks = {
                str(each): counts.pop(each) for each in (ABSENT, None) if each in counts
            }
            for place, count in enumerate(sorted(counts.values(), reverse=True)):
                marks[f"person {place}"] = count
            shares.append(marks)
        return _shares_apart(*shares)
    if first.kind in (Kind.NUMBER, Kind.TIME):
        return _numbers_apart(*(_as_numbers(field, first) for field in (first, second)))
    size = min(len(first.raw), len(second.raw))
    presence, distinct = [], []
    for field in (first, second):
        presence.append(
            Counter(
                "value" if has_value(each) else str(each)
                for each in field.raw
                if _counts(each)
            )
        )
        # The share of different values depends on how many records there are
        values = [each for each in field.raw[:size] if has_value(each)]
        distinct.append(len(set(map(repr, values))) / max(len(values), 1))
    return max(_shares_apart(*presence), abs(distinct[0] - distinct[1]))


def _counts(value: Any) -> bool:
    return value is not OUTSIDE


def _as_share(value: Any, known: Set[Any]) -> Any:
    """The value of a category, with the rare ones as one. True is not the number 1."""
    if not has_value(value):
        return str(value)
    if isinstance(value, (list, dict)) or value not in known:
        return "another value"
    return isinstance(value, bool), value


def _shares_apart(first: Mapping[Any, int], second: Mapping[Any, int]) -> float:
    """The total variation distance."""
    totals = [sum(each.values()) for each in (first, second)]
    if not all(totals):
        return 0.0 if totals[0] == totals[1] else 1.0
    return (
        sum(
            abs(first.get(key, 0) / totals[0] - second.get(key, 0) / totals[1])
            for key in {**first, **second}
        )
        / 2
    )


# Below every number. The last is a value of another type
_LOWEST = {"ABSENT": -3e300, "None": -2e300}
_OTHER = -1e300


def _as_numbers(field: Field, first: Field) -> np.ndarray:
    values: List[Any] = list(field.raw)
    if first.kind is Kind.TIME:
        offsets = iter(field.detail["offsets"] if field.kind is Kind.TIME else ())
        # A second is the smallest part of many times
        values = [
            (0.0 if abs(offset := next(offsets, math.inf)) <= 1 else offset)
            if has_value(each)
            else each
            for each in values
        ]
    return np.sort(
        [
            float(each)
            if _is_number(each) and math.isfinite(each)
            else _LOWEST.get(str(each), _OTHER)
            for each in values
            if _counts(each)
        ]
    )


def _numbers_apart(first: np.ndarray, second: np.ndarray) -> float:
    """The Kolmogorov-Smirnov distance."""
    if not len(first) or not len(second):
        return 0.0 if len(first) == len(second) else 1.0
    points = np.concatenate([first, second])
    below = [
        np.searchsorted(each, points, side="right") / len(each)
        for each in (first, second)
    ]
    return float(np.abs(below[0] - below[1]).max())
