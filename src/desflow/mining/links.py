"""Finds which fields of a record follow another field of it."""

import math
from collections import Counter
from dataclasses import dataclass, field
from typing import Any, Collection, Dict, List, Mapping, Optional, Sequence, Tuple

import numpy as np

from desflow.mining.fields import ABSENT, Field, Kind, decimals_of, has_value
from desflow.mining.rules import limit_between

# A parent's value needs this many records, and a child's value this many to be counted
_RECORDS = 20
_FEW = 5
# Fewer records than this show no field that follows another
_FEWEST = 100
_PARTS = 5
_LEVEL = 0.01
# How far the shares of the child must move with its parent, on average, from 0 to 1
_EFFECT = 0.1
_SURE = 0.99
# The records on which a formula is tried first, and the share it must hold for there
_TRIED = 60
_NEARLY = 0.8
# The records on which a copy is tried first
_LOOKED = 300
_SHARES = (Kind.CATEGORY, Kind.BOOLEAN, Kind.LABEL)
_FIT_EXTRA = (
    "finding which field follows another needs the fit extra: "
    "pip install 'desflow[fit]', or uv tool install 'desflow[fit]' for the command"
)


@dataclass(frozen=True)
class Column:
    """A value that every record has, from the record itself or from its case.

    Attributes:
        name: Its name in the report.
        text: What an expression calls it, such as `attr.tier`.
        read: The generator that reads it.
        field: Its values and their kind.
        given: Whether it is known before the record is made, as an attribute is.
    """

    name: str
    text: str
    read: Mapping[str, Any]
    field: Field
    given: bool = False


@dataclass(frozen=True)
class Group:
    """The records in which a parent has one value, or a number in one range.

    Attributes:
        places: The places of the records.
        value: The value, for a parent that is a category.
        low: The lower end of the range, which is in it, or None.
        high: The upper end, which is not, or None.
    """

    places: Tuple[int, ...]
    value: Any = None
    low: Optional[float] = None
    high: Optional[float] = None


@dataclass(frozen=True)
class Link:
    """A field that follows another.

    Attributes:
        parent: The place of the parent among the columns.
        groups: The records of each value of the parent that has enough of them.
        ranges: Whether the groups are ranges of a number.
    """

    parent: int
    groups: Tuple[Group, ...]
    ranges: bool


@dataclass(frozen=True)
class Formula:
    """A number that two others give, or a value that is a copy of another.

    Attributes:
        sign: `*` or `+`, or empty for a copy.
        parts: The places of the columns that it reads.
    """

    sign: str
    parts: Tuple[int, ...]


@dataclass
class Links:
    """What was found among some columns, by the place of the field that follows.

    Attributes:
        follows: The fields that follow one other.
        formulas: The fields that others give exactly.
        left_out_when: For a field that some records do not have, the parent and its
            values for which it is not there.
        second: The name of a second parent, which no generator reads.
        parents: The groups of each column that another one can follow.
    """

    follows: Dict[int, Link] = field(default_factory=dict)
    formulas: Dict[int, Formula] = field(default_factory=dict)
    left_out_when: Dict[int, Tuple[int, Tuple[Any, ...]]] = field(default_factory=dict)
    second: Dict[int, str] = field(default_factory=dict)
    parents: Dict[int, Tuple[List[Group], bool]] = field(default_factory=dict)

    def read_by(self, place: int) -> List[int]:
        """The places of the columns that a field reads.

        Args:
            place: The place of the field.
        """
        found = list(self.formulas[place].parts) if place in self.formulas else []
        if place in self.follows:
            found.append(self.follows[place].parent)
        if place in self.left_out_when:
            found.append(self.left_out_when[place][0])
        return found

    def reaches(self, start: int, target: int) -> bool:
        """Whether a field reads another, itself or through others.

        Args:
            start: The place of the field.
            target: The place of the other one.
        """
        waiting, seen = [start], set[int]()
        while waiting:
            place = waiting.pop()
            if place == target:
                return True
            if place not in seen:
                seen.add(place)
                waiting += self.read_by(place)
        return False


def find_links(columns: Sequence[Column], fixed: Collection[int] = ()) -> Links:
    """
    Finds the fields that follow another one.

    Args:
        columns: The columns, each with a value or a mark for the same records.
        fixed: The places of the columns that follow no other, because their value is
            already decided.

    Returns:
        Links: What was found. No field reads itself through others.
    """
    found = Links()
    size = len(columns[0].field.raw) if columns else 0
    if size < _FEWEST:
        return found
    free = [
        place
        for place, each in enumerate(columns)
        if not each.given and place not in fixed
    ]
    _find_formulas(columns, free, found)
    parents = {
        place: groups
        for place, each in enumerate(columns)
        if (groups := groups_of(each.field)) is not None
    }
    found.parents = parents
    for place in free:
        left_out = left_out_when(columns, columns[place].field, found, place)
        if left_out is not None:
            found.left_out_when[place] = left_out
    _find_follows(columns, [p for p in free if p not in found.formulas], parents, found)
    return found


def groups_of(field: Field) -> Optional[Tuple[List[Group], bool]]:
    """
    The records of each value of a field that another one can follow.

    Args:
        field: The field.

    Returns:
        Optional[Tuple[List[Group], bool]]: The groups with enough records, and whether
            they are ranges, or None when no field can follow this one.
    """
    if not field.complete:
        return None
    if field.kind in _SHARES:
        # The labels of a field are not in its records, so it cannot be read by them
        counts = Counter(each for each in field.raw if has_value(each))
        known = field.detail["counts"]
        places: Dict[Any, List[int]] = {value: [] for value in counts if value in known}
        for place, each in enumerate(field.raw):
            if has_value(each) and each in places:
                places[each].append(place)
        order = sorted(places.items(), key=lambda pair: str(pair[0]))
        groups = [Group(tuple(p), value=v) for v, p in order if len(p) >= _RECORDS]
        return (groups, False) if len(groups) > 1 or len(places) > 1 else None
    if field.kind is not Kind.NUMBER:
        return None
    here = [place for place, each in enumerate(field.raw) if has_value(each)]
    values = np.asarray([field.raw[place] for place in here], dtype=float)
    limits = _limits(values)
    if not limits:
        return None
    ends = [None, *limits, None]
    part = np.searchsorted(limits, values, side="right")
    groups = [
        Group(
            tuple(here[n] for n in np.flatnonzero(part == at)),
            low=ends[at],
            high=ends[at + 1],
        )
        for at in range(len(limits) + 1)
    ]
    return [each for each in groups if len(each.places) >= _RECORDS], True


def _limits(values: np.ndarray) -> List[float]:
    """Limits that cut numbers into parts of about the same size. None is one of the
    numbers, apart from a whole one."""
    distinct = np.unique(values)
    if len(distinct) < 2:
        return []
    found = []
    for share in range(1, _PARTS):
        middle = np.quantile(values, share / _PARTS)
        above = min(int(np.searchsorted(distinct, middle, "right")), len(distinct) - 1)
        found.append(limit_between(distinct[above - 1], distinct[above]))
    return sorted(set(found))


# Numbers that others give


def _find_formulas(columns: Sequence[Column], free: List[int], found: Links) -> None:
    size = len(columns[0].field.raw)
    for place in free:
        _find_copy(columns, place, found)
    numbers = [
        place
        for place, each in enumerate(columns)
        if each.field.kind in (Kind.NUMBER, Kind.CATEGORY)
        and _is_number(next((v for v in each.field.raw if has_value(v)), None))
    ]
    data = {
        place: np.asarray(
            [v if _is_number(v) else math.nan for v in columns[place].field.raw],
            dtype=float,
        )
        for place in numbers
    }
    for place in numbers:
        if place not in free or place in found.formulas:
            continue
        near = 0.5000001 * 10.0 ** -_decimals(data[place])
        parts = [p for p in numbers if p != place and columns[p].field.complete]
        for sign, first, second in _likely(data, place, parts, near):
            if not (found.reaches(first, place) or found.reaches(second, place)):
                a, b = data[first], data[second]
                given = a * b if sign == "*" else a + b
                here = ~np.isnan(data[place]) & ~np.isnan(given)
                gap = np.abs(given[here] - data[place][here])
                close = gap <= near + 1e-9 * np.abs(given[here])
                if here.sum() >= _RECORDS and close.sum() >= _SURE * min(
                    size, (~np.isnan(data[place])).sum()
                ):
                    found.formulas[place] = Formula(sign, (first, second))
                    break


def _likely(
    data: Mapping[int, np.ndarray], place: int, parts: Sequence[int], near: float
) -> List[Tuple[str, int, int]]:
    """The formulas that hold for most of a few records, so that only these are tried on
    all of them."""
    known = np.flatnonzero(~np.isnan(data[place]))
    if len(known) < _RECORDS or len(parts) < 2:
        return []
    few = known[np.linspace(0, len(known) - 1, min(_TRIED, len(known))).astype(int)]
    goal = data[place][few][:, None]
    table = np.column_stack([data[part][few] for part in parts])
    found = []
    for first in range(len(parts) - 1):
        one, others = table[:, first : first + 1], table[:, first + 1 :]
        for sign, given in (("*", one * others), ("+", one + others)):
            close = np.abs(given - goal) <= near + 1e-9 * np.abs(given)
            for second in np.flatnonzero(close.mean(axis=0) >= _NEARLY):
                found.append((first, first + 1 + int(second), sign))
    return [(sign, parts[a], parts[b]) for a, b, sign in sorted(found)]


def _find_copy(columns: Sequence[Column], place: int, found: Links) -> None:
    raw = columns[place].field.raw
    here = [n for n, each in enumerate(raw) if _is_scalar(each)]
    if len(here) < _RECORDS or len({raw[n] for n in here}) < 2:
        return
    # Most columns differ in nearly every record, which a few show
    few = here[:: max(1, len(here) // _LOOKED)]
    for other, each in enumerate(columns):
        if other == place or not (each.given or other < place):
            continue
        if not each.field.complete or found.reaches(other, place):
            continue
        alike = sum(1 for n in few if _same(raw[n], each.field.raw[n]))
        if alike < _NEARLY * len(few):
            continue
        same = sum(1 for n in here if _same(raw[n], each.field.raw[n]))
        if same >= _SURE * len(here):
            found.formulas[place] = Formula("", (other,))
            return


def _same(first: Any, second: Any) -> bool:
    return type(first) is type(second) and first == second


def _is_scalar(value: Any) -> bool:
    return isinstance(value, (str, int, float))


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _decimals(values: np.ndarray) -> int:
    return decimals_of([float(each) for each in values if not math.isnan(each)])


# Fields that are there for some values of another


_Parents = Mapping[int, Tuple[List[Group], bool]]


def left_out_when(
    columns: Sequence[Column],
    field: Field,
    links: Links,
    place: Optional[int] = None,
    mark: Any = ABSENT,
) -> Optional[Tuple[int, Tuple[Any, ...]]]:
    """
    Finds a category that decides whether a field is there, or whether it is null.

    Args:
        columns: The columns.
        field: The field. It can be a mapping, which is no column.
        links: What was found among the columns before.
        place: The place of the field, when it is a column.
        mark: What a record without the field holds: `ABSENT`, or None for null.

    Returns:
        Optional[Tuple[int, Tuple[Any, ...]]]: The place of the category and its values
            for which the field has the mark, or None when no category decides it.
    """
    if not 0 < (field.absent if mark is ABSENT else field.null) < 1:
        return None
    for parent, (groups, ranges) in links.parents.items():
        if ranges or parent == place:
            continue
        if place is not None and links.reaches(parent, place):
            continue
        shares = {}
        for group in groups:
            # A record without the mapping that the field is in says nothing, and one
            # without the field nothing about null
            inside = [
                n
                for n in group.places
                if field.raw[n] is mark or not isinstance(field.raw[n], type(ABSENT))
            ]
            if inside:
                gone = sum(1 for n in inside if field.raw[n] is mark)
                shares[group.value] = gone / len(inside)
        without = tuple(value for value, s in shares.items() if s >= _SURE)
        always = [value for value, s in shares.items() if s <= 1 - _SURE]
        if without and always and len(without) + len(always) == len(shares):
            return parent, without
    return None


# Fields whose shares move with another


def _find_follows(
    columns: Sequence[Column], free: List[int], parents: _Parents, found: Links
) -> None:
    codes = {
        place: _parent_codes(groups, len(columns[place].field.raw))
        for place, (groups, _) in parents.items()
    }
    children = {
        place: made
        for place in free
        if (made := codes_of(columns[place].field)) is not None
    }
    ranks = {place: _rank(columns, place) for place in {*children, *parents}}
    pairs = [
        (parent, child)
        for child in children
        for parent in parents
        if parent != child and _before(columns, parent, child, ranks)
    ]
    scores: Dict[int, List[Tuple[float, int]]] = {}
    for parent, child in pairs:
        effect, chance = moved(codes[parent], children[child])
        if effect >= _EFFECT and chance < _LEVEL / len(pairs):
            scores.setdefault(child, []).append((effect, parent))
    for child, options in sorted(scores.items()):
        options.sort(key=lambda each: (-each[0], each[1]))
        usable = [each for each in options if not found.reaches(each[1], child)]
        if not usable:
            continue
        parent = usable[0][1]
        groups, ranges = parents[parent]
        found.follows[child] = Link(parent, tuple(groups), ranges)
        for _, other in usable[1:]:
            effect, chance = moved(codes[other], children[child], codes[parent])
            if effect >= _EFFECT and chance < _LEVEL / len(pairs):
                found.second[child] = columns[other].name
                break


def _rank(columns: Sequence[Column], place: int) -> Tuple[int, int]:
    """How many values a column has, and its place."""
    raw = columns[place].field.raw
    return len({each for each in raw if _is_scalar(each)}), place


def _before(
    columns: Sequence[Column],
    parent: int,
    child: int,
    ranks: Mapping[int, Tuple[int, int]],
) -> bool:
    """Whether a column can be the parent of another: it is known earlier, or it has
    fewer values, or it comes first in the record."""
    if columns[parent].given:
        return True

    if columns[child].field.kind is Kind.LIST:
        return True
    return ranks[parent] < ranks[child]


def _parent_codes(groups: Sequence[Group], size: int) -> np.ndarray:
    codes = np.full(size, -1)
    for number, group in enumerate(groups):
        codes[list(group.places)] = number
    return codes


def codes_of(field: Field) -> Optional[np.ndarray]:
    """
    A number for the value of each record, by which two fields are compared.

    Args:
        field: The field.

    Returns:
        Optional[np.ndarray]: The numbers, -1 where the record does not have the field,
            or None when the field cannot follow another.
    """
    raw = field.raw
    values: List[Any]
    if field.kind is Kind.NUMBER:
        values = list(raw)
    elif field.kind is Kind.LIST:
        values = [len(each) if isinstance(each, list) else each for each in raw]
    elif field.kind is Kind.TIME:
        offsets = iter(field.detail["offsets"])
        values = [next(offsets) if has_value(each) else each for each in raw]
    elif field.kind in (*_SHARES, Kind.PATTERN, Kind.TEXT):
        return _numbered(raw)
    elif field.kind is Kind.CONSTANT and 0 < field.null < 1:
        return _numbered(raw)
    else:
        return None
    numbers = np.asarray([v for v in values if has_value(v)], dtype=float)
    limits = _limits(numbers)
    if not limits and not 0 < field.null < 1:
        return None
    part = iter(np.searchsorted(limits, numbers, side="right"))
    return np.asarray(
        [
            next(part) + 1 if has_value(each) else (0 if each is None else -1)
            for each in values
        ]
    )


def _numbered(raw: Sequence[Any]) -> Optional[np.ndarray]:
    counts = Counter(each for each in raw if has_value(each))
    common = {
        value: number
        for number, (value, count) in enumerate(counts.most_common(20), start=2)
        if count >= _FEW
    }
    # 1 stands for every rare value, and 0 for null
    found = [
        common.get(each, 1) if has_value(each) else (0 if each is None else -1)
        for each in raw
    ]
    return np.asarray(found) if len(set(found) - {-1}) > 1 else None


def moved(
    parent: np.ndarray, child: np.ndarray, within: Optional[np.ndarray] = None
) -> Tuple[float, float]:
    """
    How far the shares of one field move with another.

    Args:
        parent: The group of each record, or -1.
        child: The value of each record, as `codes_of` gives it.
        within: Groups inside each of which the two are compared, for the effect of a
            second parent.

    Returns:
        Tuple[float, float]: The mean distance between the shares in a group and those of
            all its records, less what chance gives, and the probability of the
            chi-square test.

    Raises:
        ImportError: If the fit extra is not installed.
    """
    try:
        from scipy.stats import chi2, chi2_contingency
    except ImportError:
        raise ImportError(_FIT_EXTRA) from None

    known = (parent >= 0) & (child >= 0)
    parts = [known]
    if within is not None:
        parts = [known & (within == each) for each in np.unique(within[within >= 0])]
    statistic = degrees = effect = total = 0.0
    for part in parts:
        table = _table(parent[part], child[part])
        if table is None:
            continue
        result = chi2_contingency(table, correction=False)
        statistic += float(result.statistic)
        degrees += float(result.dof)
        rows = table.sum(axis=1)
        shares = table.sum(axis=0) / rows.sum()
        apart = np.abs(table / rows[:, None] - shares).sum(axis=1) / 2
        spread = np.sqrt(shares * (1 - shares)).sum()
        # Half the mean of the absolute error of a share, 0.8 standard errors
        chance = 0.4 * spread * np.sqrt(np.maximum(1 / rows - 1 / rows.sum(), 0))
        effect += float((rows * np.maximum(apart - chance, 0)).sum())
        total += float(rows.sum())
    if not degrees:
        return 0.0, 1.0
    return effect / total, float(chi2.sf(statistic, degrees))


def _table(parent: np.ndarray, child: np.ndarray) -> Optional[np.ndarray]:
    """How often each value of the child occurs in each group, with the rare ones as
    one value."""
    if not len(parent):
        return None
    width = int(child.max()) + 1
    counts = np.bincount(parent * width + child).astype(float)
    table = np.zeros((int(parent.max()) + 1) * width)
    table[: len(counts)] = counts
    table = table.reshape(-1, width)
    table = table[:, table.sum(axis=0) > 0]
    table = table[table.sum(axis=1) >= _RECORDS]
    if len(table) < 2:
        return None
    rare = table.sum(axis=0) < _FEW
    if rare.any():
        table = np.column_stack([table[:, ~rare], table[:, rare].sum(axis=1)])
    table = table[:, table.sum(axis=0) > 0]
    return table if table.shape[1] > 1 else None
