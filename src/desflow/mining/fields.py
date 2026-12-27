"""Finds what the fields of records hold: numbers, categories, identifiers, times and so on.

`describe` looks at the values of one field in every record and gives its kind, with what
a generator needs to make such values. It writes nothing, so `compare` uses it too.
"""

import math
import re
from collections import Counter, defaultdict
from dataclasses import dataclass, field, replace
from datetime import date, datetime, timedelta, timezone, tzinfo
from decimal import Decimal
from enum import Enum
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Set, Tuple

import numpy as np

from desflow.mining.events import EventLog
from desflow.mining.week import moment_at

Path = Tuple[str, ...]


class _Mark:
    """A value that stands for no value."""

    def __init__(self, name: str):
        self._name = name

    def __repr__(self) -> str:
        return self._name


# The record does not have the field
ABSENT = _Mark("ABSENT")
# The record does not have the mapping that the field is in, or is not of interest
OUTSIDE = _Mark("OUTSIDE")


class Kind(str, Enum):
    """What a field holds, in the words of the report."""

    KEY = "the case"
    UUID = "UUID"
    SEQUENCE = "numbered identifier"
    TIME = "time"
    PERSONAL = "personal"
    LABEL = "personal, as labels"
    CONSTANT = "constant"
    BOOLEAN = "true or false"
    CATEGORY = "category"
    NUMBER = "number"
    PATTERN = "pattern"
    TEXT = "text"
    OBJECT = "mapping"
    LIST = "list"
    DATA_KEYS = "mapping with data as its keys"


@dataclass(frozen=True)
class Limits:
    """How often a value must occur before it is written.

    Attributes:
        cases: The fewest cases that share a value which is copied.
        values: The most values of a category.
        rare: The largest share of the records whose value a category can leave out.
        keys: The fewest cases that share a key of a mapping which is written.
    """

    cases: int = 5
    values: int = 20
    rare: float = 0.05
    keys: int = 5


@dataclass(frozen=True)
class Records:
    """What is known of the records beside their fields. Each list has one entry for
    each record.

    Attributes:
        units: The case of each record. A value counts once for each case.
        ends: When each record was made, in seconds since 1970, or None when the records
            have no time of their own.
        zone: The time zone of the times that have none.
        limits: How often a value must occur.
        owners: The case of each unit that is an item of one. The items of one case
            count once for the limits.
    """

    units: Sequence[str]
    ends: Optional[Sequence[float]] = None
    zone: tzinfo = timezone.utc
    limits: Limits = field(default_factory=Limits)
    owners: Mapping[str, str] = field(default_factory=dict)

    @property
    def whole(self) -> List[str]:
        """The case of each record, for an item too."""
        return [self.owners.get(unit, unit) for unit in self.units]

    def at(self, places: Sequence[int]) -> "Records":
        """Some of the records.

        Args:
            places: The places of the records. One that is named twice comes twice.
        """
        ends = self.ends
        return replace(
            self,
            units=[self.units[place] for place in places],
            ends=None if ends is None else [ends[place] for place in places],
        )


@dataclass(frozen=True)
class Field:
    """A field of records.

    Attributes:
        path: The names that lead to it. `[]` stands for the items of a list.
        kind: What it holds.
        raw: Its value in each record, with `ABSENT`, `OUTSIDE` or None where it has none.
        records: The records.
        absent: The share of the records without it, among those with its mapping.
        null: The share of null among those that have it.
        detail: What its kind needs, such as the counts of a category.
        fields: The fields of a mapping.
        item: The items of a list, all together.
        notes: What the reader of the report must know.
    """

    path: Path
    kind: Kind
    raw: Sequence[Any]
    records: Records
    absent: float = 0.0
    null: float = 0.0
    detail: Mapping[str, Any] = field(default_factory=dict)
    fields: Tuple["Field", ...] = ()
    item: Optional["Field"] = None
    notes: Tuple[str, ...] = ()

    @property
    def complete(self) -> bool:
        """Whether every record has a value."""
        return all(has_value(each) for each in self.raw)

    @property
    def name(self) -> str:
        """The path as text, such as `customer.city`."""
        return ".".join(self.path).replace(".[]", "[]")

    def leaves(self) -> List["Field"]:
        """The fields inside it that hold no other field, or itself. A record can have
        any number of the items of a list, so a list is one of them."""
        if self.kind is not Kind.OBJECT:
            return [self]
        return [leaf for each in self.fields for leaf in each.leaves()]

    def within(self, places: Sequence[int]) -> "Field":
        """The field as it is in some of the records. A category stays one, with only
        the values that enough cases among these records share.

        Args:
            places: The places of the records.
        """
        records = self.records.at(places)
        if self.kind is Kind.CATEGORY:
            records = replace(records, limits=replace(records.limits, rare=1.0))
        return describe(self.path, [self.raw[place] for place in places], records)


def has_value(value: Any) -> bool:
    """Whether a value of `Field.raw` is one, and not a mark or null.

    Args:
        value: The value.
    """
    return value is not None and not isinstance(value, _Mark)


# The columns of a log with their types


def typed(log: EventLog) -> EventLog:
    """
    Gives the columns of a log their types.

    A log from a file that holds only text gets true and false, whole numbers and
    numbers in each column in which every value is one. A file that has every column in
    every row does not tell null from absent, so its nulls are left out.

    Args:
        log: The log.

    Returns:
        EventLog: The log with its columns changed.
    """
    readers = _column_readers(log) if log.texts else {}
    activities = []
    for each in log.activities:
        data = {}
        for name, value in each.data.items():
            value = plain(value)
            if log.texts and isinstance(value, str):
                value = value.strip() or None
                if value is not None and name in readers:
                    value = readers[name](value)
            if value is not None or log.nulls:
                data[name] = value
        activities.append(replace(each, data=data))
    return replace(log, activities=tuple(activities), texts=False)


def plain(value: Any) -> Any:
    """A value as JSON holds it: a time as ISO text, a decimal as a number, and null for
    a number that is not finite.

    Args:
        value: A value of a file.
    """
    if isinstance(value, Mapping):
        return {str(name): plain(each) for name, each in value.items()}
    if isinstance(value, (list, tuple)):
        return [plain(each) for each in value]
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Decimal) and value.is_finite():
        value = int(value) if value == value.to_integral_value() else float(value)
    if isinstance(value, (float, Decimal)) and not math.isfinite(value):
        return None
    return value


# At most 18 digits, which every reader of whole numbers can hold
_WHOLE = re.compile(r"[+-]?(0|[1-9]\d{0,17})")
_DECIMAL = re.compile(r"[+-]?((0|[1-9]\d*)(\.\d*)?|\.\d+)([eE][+-]?\d{1,3})?")


def _column_readers(log: EventLog) -> Dict[str, Callable[[str], Any]]:
    """What turns the text of each column into its value, for those that are not text."""
    texts: Dict[str, Set[str]] = defaultdict(set)
    for each in log.activities:
        for name, value in each.data.items():
            if isinstance(value, str) and value.strip():
                texts[name].add(value.strip())
    readers: Dict[str, Callable[[str], Any]] = {}
    for name, found in texts.items():
        if any(each.startswith("+") for each in found):
            continue  # a phone number
        if all(each.lower() in ("true", "false") for each in found):
            readers[name] = lambda text: text.lower() == "true"
        elif all(_WHOLE.fullmatch(each) for each in found):
            readers[name] = int
        elif all(_DECIMAL.fullmatch(each) for each in found) and all(
            math.isfinite(float(each)) for each in found
        ):
            # A whole number too long to be one is an identifier
            if not any(
                each.lstrip("+-").isdigit() and len(each) > 18 for each in found
            ):
                readers[name] = float
    return readers


def shared_columns(log: EventLog) -> Set[str]:
    """
    The columns whose names can be written. A file whose rows each name their columns, as
    JSON Lines does, can have one that only a few cases have, and its name then says
    something about them.

    Args:
        log: The log.

    Returns:
        Set[str]: Every column of a table. Of the others, those that 5 cases have, or all.
    """
    cases: Dict[str, Set[str]] = defaultdict(set)
    for each in log.activities:
        for name in each.data:
            cases[name].add(log.owner(each.case))
    size = len({log.owner(each.case) for each in log.activities})
    return {
        name
        for name, of in cases.items()
        if not log.nulls or len(of) >= min(Limits.keys, size)
    }


def with_columns(log: EventLog, names: Set[str]) -> EventLog:
    """
    A log with some of its columns.

    Args:
        log: The log.
        names: The columns that stay.
    """
    return replace(
        log,
        activities=tuple(
            replace(each, data={k: v for k, v in each.data.items() if k in names})
            for each in log.activities
        ),
    )


def labelled(log: EventLog) -> EventLog:
    """
    Puts a label in the place of each person's name, such as `person_1`, in the columns
    in which a few names are shared by many cases.

    Args:
        log: The log, with its types.

    Returns:
        EventLog: The log. One name has one label in every row.
    """
    columns: Dict[str, List[Any]] = defaultdict(list)
    cases: Dict[Tuple[str, Any], Set[str]] = defaultdict(set)
    for each in log.activities:
        for name, value in each.data.items():
            if _can_name(value):
                columns[name].append(value)
                cases[name, value].add(log.owner(each.case))
    labels = {}
    for name, values in columns.items():
        counts = Counter(values)
        few = len(counts) <= Limits.values and all(
            len(cases[name, value]) >= Limits.cases for value in counts
        )
        if few and personal_method((name,), values) is not None:
            labels[name] = labels_of(counts)
    if not labels:
        return log
    return replace(
        log,
        activities=tuple(
            replace(
                each,
                data={
                    name: labels[name].get(value, value)
                    if name in labels and _can_name(value)
                    else value
                    for name, value in each.data.items()
                },
            )
            for each in log.activities
        ),
    )


def _can_name(value: Any) -> bool:
    """Whether a value can name a person: a text, or a phone number."""
    return isinstance(value, (str, int)) and not isinstance(value, bool)


# The kind of a field


def describe(path: Path, raw: Sequence[Any], records: Records) -> Field:
    """
    Finds the kind of a field.

    Args:
        path: The names that lead to it.
        raw: Its value in each record: `ABSENT` where the record does not have it, and
            `OUTSIDE` where it does not have the mapping that it is in.
        records: The records.

    Returns:
        Field: The field, with the fields inside it.
    """
    inside = sum(1 for each in raw if each is not OUTSIDE)
    here = sum(1 for each in raw if not isinstance(each, _Mark))
    nulls = sum(1 for each in raw if each is None)
    notes = []
    groups = Counter(type_of(each) for each in raw if has_value(each))
    if len(groups) > 1:
        main = max(sorted(groups), key=lambda name: groups[name])
        others = sum(groups.values()) - groups[main]
        notes.append(f"{others} values of another type are not used")
        raw = [
            each if not has_value(each) or type_of(each) == main else OUTSIDE
            for each in raw
        ]
    base = Field(
        path,
        Kind.CONSTANT,
        raw,
        records,
        absent=1 - here / inside if inside else 0.0,
        null=nulls / here if here else 0.0,
        detail={"value": None},
        notes=tuple(notes),
    )
    places = [place for place, each in enumerate(raw) if has_value(each)]
    if not places:
        return base
    group = type_of(raw[places[0]])
    if group == "mapping":
        return _mapping(base)
    if group == "list":
        return _list(base)
    return _scalar(base, _Values(base, places))


def type_of(value: Any) -> str:
    """The type of a value as JSON names it, with whole numbers as numbers.

    Args:
        value: The value.
    """
    if isinstance(value, Mapping):
        return "mapping"
    if isinstance(value, list):
        return "list"
    if isinstance(value, bool):
        return "truth"
    return "number" if isinstance(value, (int, float)) else "text"


# A mapping with more keys than this that are each in few records has data as its keys
_MOST_KEYS = 20
_FEW_RECORDS = 0.05
_DEEPEST = 8


def _mapping(base: Field) -> Field:
    counts: "Counter[str]" = Counter()
    cases: Dict[str, Set[str]] = defaultdict(set)
    for each, unit in zip(base.raw, base.records.whole, strict=True):
        if isinstance(each, Mapping):
            counts.update(each.keys())
            for name in each:
                cases[name].add(unit)
    size = sum(1 for each in base.raw if isinstance(each, Mapping))
    seldom = sum(1 for count in counts.values() if count < _FEW_RECORDS * size)
    shared = [name for name in counts if len(cases[name]) >= base.records.limits.keys]
    if (
        seldom > _MOST_KEYS
        or any(_is_personal_key(name) for name in counts)
        or (counts and not shared)
        or len(base.path) >= _DEEPEST
    ):
        return replace(base, kind=Kind.DATA_KEYS, detail={})
    if left := len(counts) - len(shared):
        note = f"{left} of its names are in too few cases, so they are not written"
        base = replace(base, notes=(*base.notes, note))
    fields = tuple(
        describe(
            (*base.path, name),
            [
                each.get(name, ABSENT) if isinstance(each, Mapping) else OUTSIDE
                for each in base.raw
            ],
            base.records,
        )
        for name in shared
    )
    return replace(base, kind=Kind.OBJECT, detail={}, fields=fields)


def _is_personal_key(name: str) -> bool:
    """Whether a key of a mapping is an email address, an identifier or a full name."""
    return any(each.fullmatch(name) for each in (_EMAIL, _IP, _UUID)) or (
        _FULL_NAME.fullmatch(name) is not None and name.istitle()
    )


def _list(base: Field) -> Field:
    items, places = [], []
    lengths = [len(each) if isinstance(each, list) else each for each in base.raw]
    for place, each in enumerate(base.raw):
        if isinstance(each, list):
            items += each
            places += [place] * len(each)
    path = (*base.path, "[]")
    return replace(
        base,
        kind=Kind.LIST,
        detail={"length": describe((*path, "length"), lengths, base.records)},
        item=describe(path, items, base.records.at(places)) if items else None,
    )


class _Values:
    """The values of a field that holds no other, with the record of each."""

    def __init__(self, base: Field, places: Sequence[int]):
        records = base.records.at(places)
        self.path = base.path
        self.limits = records.limits
        self.zone = records.zone
        self.units = records.units
        self.whole = records.whole
        self.ends = records.ends
        self.values = [base.raw[place] for place in places]
        self.texts = isinstance(self.values[0], str)
        self.counts = Counter(self.values)
        cases: Dict[Any, Set[str]] = defaultdict(set)
        for value, unit in zip(self.values, self.whole, strict=True):
            cases[value].add(unit)
        self.cases = {value: len(units) for value, units in cases.items()}

    @property
    def distinct(self) -> bool:
        """Whether no value occurs twice."""
        return len(self.counts) == len(self.values)

    @property
    def shared(self) -> bool:
        """Whether few values are there, and enough cases have each."""
        return (
            len(self.counts) <= self.limits.values
            and min(self.cases.values()) >= self.limits.cases
        )


def _scalar(base: Field, found: _Values) -> Field:
    for test in (
        _key,
        _uuid,
        _personal,
        _constant,
        _sequence,
        _time,
        _truth,
        _category,
        _number,
        _pattern,
    ):
        result = test(found)
        if result is not None:
            kind, detail, *notes = result
            return replace(base, kind=kind, detail=detail, notes=(*base.notes, *notes))
    words = sum(1 for each in found.values if " " in each.strip())
    return replace(
        base, kind=Kind.TEXT, detail={"words": words > len(found.values) / 10}
    )


# A kind, its detail, and what the reader of the report must know
_Result = Optional[Tuple[Any, ...]]


def _key(found: _Values) -> _Result:
    if found.ends is None or len(set(found.units)) < 2:
        return None
    pairs = zip(found.values, found.units, strict=True)
    return (Kind.KEY, {}) if all(str(v) == unit for v, unit in pairs) else None


_UUID = re.compile(r"[0-9a-fA-F]{8}(-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}")


def _uuid(found: _Values) -> _Result:
    if not found.texts or not all(_UUID.fullmatch(each) for each in found.counts):
        return None
    versions = {each[14] for each in found.counts}
    return Kind.UUID, {"version": 7 if versions == {"7"} else 4}


_EMAIL = re.compile(r"[^@\s]+@[^@\s]+\.[^@\s]+")
_IP = re.compile(r"\d{1,3}(\.\d{1,3}){3}")
_LABEL = re.compile(r"person_\d+")
_MOST = 0.95
_PEOPLE = frozenset(
    "agent assigned assignee author buyer client clerk contact customer doctor driver "
    "employee guest member nurse owner passenger patient person recipient seller staff "
    "student technician user worker".split()
)
# A name with one of these holds people only when the values look like full names
_GROUPS = frozenset(("by", "crew", "team"))
_NAME_WORDS = frozenset("name first last given family full surname".split())
_NOT_NAMES = frozenset(
    "yes no true false none unknown other email mail phone sms post web".split()
)
_PHONES = frozenset("phone mobile telephone tel fax".split())
_PHONE = re.compile(r"[+(]?\d[\d\s()./-]{5,}")
# A word such as `handler`, `operator` or `physician` names a person when the values
# look like names
_ROLE = re.compile(r"\w{3,}(er|or|ee|ist|ian|by)")
_ONE_NAME = r"[^\W\d_][\w'.-]*"
# `Mia Moor` or `Moor, Mia`
_FULL_NAME = re.compile(rf"{_ONE_NAME}(,? {_ONE_NAME}){{1,3}}")


def words_of(name: str) -> List[str]:
    """The words of a name such as `customerName` or `customer_name`, in lower case.

    Args:
        name: The name.
    """
    split = re.sub(r"([a-z0-9])([A-Z])", r"\1 \2", name)
    return [each for each in re.split(r"[\W_]+", split.lower()) if each]


def personal_method(path: Path, values: Sequence[Any]) -> Optional[str]:
    """
    The method of `fake` that makes the kind of personal text in a field.

    An email and an IP address are known by their form. A name, a phone number and an
    address are known by the names of the field and of the mapping that it is in, and a
    name and a phone number by their form too.

    Args:
        path: The names that lead to the field.
        values: Its values.

    Returns:
        Optional[str]: The method, or None when the field holds nothing personal.
    """
    texts = [each for each in values if isinstance(each, str)]
    names = [each for each in path if each != "[]"]
    words = words_of(names[-1]) if names else []
    # `nurses` holds a nurse in each item
    single = {*words, *(each.rstrip("s") for each in words)}
    if _PHONES & single:
        numbers = texts or [str(each) for each in values if _can_name(each)]
        if _most(numbers, lambda each: _PHONE.fullmatch(each) is not None):
            return "phone_number"
    if not texts:
        return None
    for pattern, method in ((_EMAIL, "email"), (_IP, "ipv4")):
        if sum(1 for each in texts if pattern.fullmatch(each)) >= _MOST * len(texts):
            return method
    full = _most(texts, lambda each: _FULL_NAME.fullmatch(each) is not None)
    titled = _most(texts, lambda each: each.istitle())
    if "username" in words or "login" in words:
        return "user_name"
    if {"street", "address"} & set(words) and not {"ip", "mac", "web"} & set(words):
        return "street_address"
    if words[-1:] in (["name"], ["surname"]):
        if {"last", "family", "surname"} & set(words):
            return "last_name"
        if {"first", "given"} & set(words):
            return "first_name"
        above = words_of(names[-2]) if len(names) > 1 else []
        around = {*single, *above, *(each.rstrip("s") for each in above)}
        if "full" in words or around & _PEOPLE or (full and _has_role(around)):
            return "name"
        if words == ["name"] and len(names) == 1 and full and titled:
            return "name"
    people = single & _PEOPLE
    if full and (people or (titled and (single & _GROUPS or _has_role(single)))):
        return "name"
    # One word is a name when nothing else of the field is described, as in `customer`
    # and `customer_first`, and not in `customer_city`
    alone = bool(people) and (
        words[-1].rstrip("s") in _PEOPLE
        or all(each in _NAME_WORDS or each.rstrip("s") in _PEOPLE for each in words)
    )
    if alone and _most(texts, _is_one_name):
        return "first_name" if {"first", "given"} & single else "name"
    return None


def _most(texts: Sequence[str], test: Callable[[str], bool]) -> bool:
    return bool(texts) and sum(map(test, texts)) >= 0.8 * len(texts)


def _has_role(words: Set[str]) -> bool:
    return any(_ROLE.fullmatch(each) for each in words)


def _is_one_name(text: str) -> bool:
    return (
        re.fullmatch(_ONE_NAME, text) is not None
        and text[0].isupper()
        and not text.isupper()
        and text.lower() not in _NOT_NAMES
    )


def is_label(value: Any) -> bool:
    """Whether a value is a label that stands for a person, such as `person_1`.

    Args:
        value: The value.
    """
    return isinstance(value, str) and _LABEL.fullmatch(value) is not None


def _personal(found: _Values) -> _Result:
    if all(is_label(each) for each in found.counts):
        # A label is made up, so it does not matter how rare it is
        return Kind.LABEL, {"counts": dict(sorted(found.counts.items()))}
    method = personal_method(found.path, found.values)
    if method is None:
        return None
    if not found.shared:
        return Kind.PERSONAL, {"method": method}
    labels = labels_of(found.counts)
    return Kind.LABEL, {"counts": {labels[k]: n for k, n in found.counts.items()}}


def labels_of(counts: Mapping[Any, int]) -> Dict[Any, str]:
    """A label for each person, from the one that occurs most.

    Args:
        counts: How often each name occurs.
    """
    order = sorted(counts, key=lambda each: (-counts[each], str(each)))
    return {name: f"person_{place}" for place, name in enumerate(order, start=1)}


def is_telling(value: Any) -> bool:
    """Whether a value can say something about one case: a text, or a number other than
    a whole one of one digit.

    Args:
        value: The value.
    """
    if isinstance(value, (int, float)):
        return abs(value) >= 10 or value != int(value)
    return isinstance(value, str)


def _constant(found: _Values) -> _Result:
    if len(found.counts) > 1:
        return None
    value = found.values[0]
    if is_telling(value) and found.cases[value] < found.limits.cases:
        return None
    return Kind.CONSTANT, {"value": value}


_NUMBERED = re.compile(r"(.*?)(\d{1,18})(\D*)", re.DOTALL)
# An identifier rises with time: the least correlation of the ranks
_RISES = 0.9
# The numbers of a counter are this close together on average, or closer
_GAP = 10


def _sequence(found: _Values) -> _Result:
    count = len(found.values)
    if not found.distinct or count < found.limits.cases:
        return None
    detail = {"before": "", "after": "", "width": 0, "text": found.texts}
    if found.texts:
        parts = [_NUMBERED.fullmatch(each) for each in found.values]
        split = [each.groups() for each in parts if each is not None]
        if len(split) < count or len({(a, c) for a, _, c in split}) > 1:
            return None
        numbers = [int(number) for _, number, _ in split]
        widths = {len(number) for _, number, _ in split}
        padded = any(number.startswith("0") for _, number, _ in split)
        if padded and len(widths) > 1:
            return None
        detail |= {"before": split[0][0], "after": split[0][2]}
        fixed = split[0][0] + split[0][2]
        if fixed and len(set(found.whole)) < found.limits.cases:
            return None
        detail["width"] = widths.pop() if padded else 0
    elif all(isinstance(each, int) for each in found.values):
        if _moments(found)[0]:
            return None  # seconds since 1970 rise with time too
        numbers = list(found.values)
    else:
        return None
    if len(set(numbers)) < count or max(numbers) - min(numbers) >= _GAP * count:
        return None
    moments = found.ends if found.ends is not None else range(count)
    if _rank_correlation(moments, numbers) < _RISES:
        return None
    return Kind.SEQUENCE, detail


def _rank_correlation(first: Sequence[float], second: Sequence[float]) -> float:
    ranks = [
        np.argsort(np.argsort(np.asarray(each), kind="stable"))
        for each in (first, second)
    ]
    return float(np.corrcoef(ranks[0], ranks[1])[0, 1])


# Forms of a time as text, with the format that writes each
_TIME_FORMS = (
    (re.compile(r"\d{4}-\d\d-\d\d"), "%Y-%m-%d"),
    (re.compile(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d"), "%Y-%m-%dT%H:%M:%S"),
    (re.compile(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d"), "%Y-%m-%d %H:%M:%S"),
    (re.compile(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ"), "%Y-%m-%dT%H:%M:%SZ"),
    (re.compile(r"\d{4}-\d\d-\d\d[T ]\d\d:\d\d:\d\d(\.\d+)?Z"), "iso_utc"),
    (re.compile(r"\d{4}-\d\d-\d\d[T ]\d\d:\d\d(:\d\d(\.\d+)?)?[+-]\d\d:?\d\d"), "iso"),
    (re.compile(r"\d{4}-\d\d-\d\d[T ]\d\d:\d\d:\d\d\.\d+"), "%Y-%m-%dT%H:%M:%S.%f"),
)
DATE = "%Y-%m-%d"
_YEAR = 366 * 86400.0
_TIME_WORDS = frozenset("at date day time timestamp ts when".split())


def _time(found: _Values) -> _Result:
    seconds, form = _moments(found)
    if not seconds:
        return None
    if found.ends is None:
        # The records have no time of their own. A time in the year before the newest one
        # is taken as the time of its record, and an older one, such as a birthday, is not
        newest = max(seconds)
        offsets = [each - newest for each in seconds]
        near = min(offsets) > -_YEAR
        offsets = [0.0] * len(offsets) if near else offsets
    else:
        offsets = [each - end for each, end in zip(seconds, found.ends, strict=True)]
        near = _at_the_end(offsets, seconds, found, form)
    # Only a number of seconds can have a fraction and keep its form
    decimals = min(decimals_of(found.values), 3) if form == "epoch_s" else 0
    return Kind.TIME, {
        "format": form,
        "near": near,
        "offsets": offsets,
        "decimals": decimals,
    }


def _at_the_end(
    offsets: Sequence[float], seconds: Sequence[float], found: _Values, form: str
) -> bool:
    if form != DATE:
        same = sum(1 for each in offsets if abs(each) <= 1)
        return same >= _MOST * len(offsets)
    assert found.ends is not None
    pairs = zip(seconds, found.ends, strict=True)
    days = [[moment_at(each, found.zone).date() for each in pair] for pair in pairs]
    return sum(1 for own, end in days if own == end) >= _MOST * len(offsets)


def _moments(found: _Values) -> Tuple[List[float], str]:
    """The seconds since 1970 of each value and the format, or none for no time."""
    if found.texts:
        for pattern, form in _TIME_FORMS:
            if all(pattern.fullmatch(each) for each in found.counts):
                try:
                    of = {
                        each: _parsed(each, form, found.zone) for each in found.counts
                    }
                except (ValueError, OverflowError):
                    return [], ""
                return [of[each] for each in found.values], form
        return [], ""
    if isinstance(found.values[0], bool):
        return [], ""
    named = bool(_TIME_WORDS & set(words_of(found.path[-1])))
    for scale, form in ((1.0, "epoch_s"), (1000.0, "epoch_ms")):
        seconds = [each / scale for each in found.values]
        if found.ends is None:
            if named and 9e8 < min(seconds) and max(seconds) < 4.2e9:
                return seconds, form
        elif all(
            # An amount can be near by chance only when it is about 1.7 thousand million
            abs(each - end) < (10 if named else 1) * _YEAR
            for each, end in zip(seconds, found.ends, strict=True)
        ):
            return (seconds, form) if min(seconds) > 9e8 else ([], "")
    return [], ""


def _parsed(text: str, form: str, zone: tzinfo) -> float:
    moment = datetime.fromisoformat(text)
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=zone)
    if form == DATE:
        # Noon, so that a small offset does not change the day
        moment += timedelta(hours=12)
    return moment.timestamp()


def _truth(found: _Values) -> _Result:
    if not isinstance(found.values[0], bool):
        return None
    return Kind.BOOLEAN, {"counts": dict(found.counts)}


# Text longer than this is not a category, however often it occurs
_LONGEST = 100


def _category(found: _Values) -> _Result:
    limits = found.limits
    often = {
        value: count
        for value, count in found.counts.items()
        if found.cases[value] >= limits.cases
        and not (isinstance(value, str) and len(value) > _LONGEST)
    }
    left = len(found.counts) - len(often)
    if not often or len(often) > limits.values or (left and not found.texts):
        return None
    if sum(often.values()) < (1 - limits.rare) * len(found.values):
        return None
    ordered = dict(sorted(often.items(), key=lambda pair: str(pair[0])))
    if not left:
        return Kind.CATEGORY, {"counts": ordered}
    rare = len(found.values) - sum(often.values())
    note = f"{rare} records have a rare value, which is not written"
    return Kind.CATEGORY, {"counts": ordered, "rare": rare}, note


def _number(found: _Values) -> _Result:
    if found.texts:
        return None
    whole = all(isinstance(each, int) for each in found.counts)
    return Kind.NUMBER, {"decimals": decimals_of(list(found.counts)), "whole": whole}


def decimals_of(values: Sequence[float]) -> int:
    """The most decimals that a value has, up to 6, or as many as the smallest value
    needs for three digits.

    Args:
        values: The numbers. The first thousand are looked at.
    """
    most, limit = 0, 6
    for each in values[:1000]:
        if isinstance(each, float) and not each.is_integer():
            number = Decimal(repr(each))
            most = max(most, -int(number.as_tuple().exponent))
            limit = max(limit, 2 - number.adjusted())
    return min(most, limit)


def _pattern(found: _Values) -> _Result:
    forms = Counter(
        re.sub(r"[^\W\d_]", "?", re.sub(r"\d", "#", value)) for value in found.values
    )
    form, count = forms.most_common(1)[0]
    if count < _MOST * len(found.values) or len(form) > 40:
        return None
    if not {"?", "#"} & set(form) or " " in form.strip():
        return None
    same = [each for each in found.counts if len(each) == len(form)]
    if any(mark in each for each in same for mark in "?#%!@"):
        return None
    pairs = zip(found.values, found.whole, strict=True)
    cases = {unit for value, unit in pairs if len(value) == len(form)}
    enough = len(cases) >= found.limits.cases and len(same) > 1
    fixed = [
        next(iter(column)) if enough and len(column) == 1 else mark
        for mark, column in zip(form, map(set, zip(*same, strict=True)), strict=False)
    ]
    letters = "".join(sorted({c for each in same for c in each if c.isalpha()}))
    choices = 1
    for mark in fixed:
        choices *= {"#": 10, "?": 26}.get(mark, 1)
    return Kind.PATTERN, {
        "form": "".join(fixed),
        "upper": letters.isupper(),
        "lower": letters.islower(),
        "unique": found.distinct and choices >= 100 * len(found.values),
    }
