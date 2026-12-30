"""Writes the fields of records as generators."""

import keyword
import math
import re
from collections import Counter
from dataclasses import dataclass, field
from typing import (
    Any,
    Collection,
    Dict,
    Iterator,
    List,
    Mapping,
    Optional,
    Sequence,
    Tuple,
)

import numpy as np

from desflow.core.expressions import RESERVED_NAMES
from desflow.mining.fields import (
    DATE,
    Field,
    Kind,
    Path,
    decimals_of,
    has_value,
    is_label,
    is_telling,
)
from desflow.mining.layout import plain_name
from desflow.mining.links import Column, Group, Link, Links, find_links, left_out_when
from desflow.mining.numbers import fit_times, short
from desflow.mining.rules import limit_between
from desflow.models.distributions import get_distribution
from desflow.models.params import DistributionConfig

# Fewer numbers than this give a uniform generator, because no family can be checked
_FEWEST = 20
# A family is fitted to this many numbers at most
_MOST_FITTED = 5000
_CASES = 5
# The share of the draws that may lie outside the numbers of the log
_OUTSIDE = 0.01
# A number that this share of the records has gets a weight of its own
_OFTEN = 0.1
_MOST_VALUES = 100
_UPPER = "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
# An end of a histogram is reported when it is this many times as wide as the rest
_WIDE = 10
RECORD_TIME = "the time of the record"


@dataclass(frozen=True)
class Row:
    """A field as the report lists it.

    Attributes:
        place: The activity whose record has it, or empty for a case.
        name: Its name.
        kind: What it holds.
        written: How it is written.
        follows: The field that it follows, or empty.
        copied: Whether its generator holds values of the log.
        labels: Whether it holds the shares of people, who have labels.
        fixed: Whether it holds the fixed part of an identifier.
        histogram: Whether it holds a histogram.
        notes: What the reader must know.
    """

    place: str
    name: str
    kind: str
    written: str
    follows: str = ""
    copied: bool = False
    labels: bool = False
    fixed: bool = False
    histogram: bool = False
    notes: Tuple[str, ...] = ()


@dataclass
class Written:
    """The fields of one kind of record as a blueprint holds them.

    Attributes:
        vars: The values that others are made from, in the order they are needed.
        values: The value of each field.
        rows: The fields, for the report.
    """

    vars: Dict[str, Any] = field(default_factory=dict)
    values: Dict[str, Any] = field(default_factory=dict)
    rows: List[Row] = field(default_factory=list)


def write_fields(
    fields: Sequence[Field],
    *,
    given: Sequence[Column] = (),
    decided: Optional[Mapping[Path, Tuple[Any, str]]] = None,
    named: Optional[Mapping[Path, str]] = None,
    place: str = "",
) -> Written:
    """
    Writes the fields of one kind of record.

    Args:
        fields: The fields at the top of the record.
        given: What is known before the record is made, which a field can follow.
        decided: The generator of a field that is not made from its values, such as a
            `lookup`, with the text of the report.
        named: The var of a field that something outside the record reads.
        place: The activity, for the report.

    Returns:
        Written: The fields. One that cannot be written is in the rows only.
    """
    return _Writer(fields, given, decided or {}, named or {}, place).written()


class _Writer:
    def __init__(
        self,
        fields: Sequence[Field],
        given: Sequence[Column],
        decided: Mapping[Path, Tuple[Any, str]],
        named: Mapping[Path, str],
        place: str,
    ):
        self._fields = fields
        self._place = place
        self._decided = decided
        self._found = Written()
        leaves = [leaf for each in fields for leaf in each.leaves()]
        self._places = {
            leaf.path: number for number, leaf in enumerate(leaves, start=len(given))
        }
        names = _var_names(
            [leaf.path for leaf in leaves],
            named,
            {each.text for each in given},
        )
        self._columns = [
            *given,
            *(
                Column(
                    leaf.name,
                    names[leaf.path],
                    {"gen": "var", "name": names[leaf.path]},
                    leaf,
                )
                for leaf in leaves
            ),
        ]
        fixed = [self._places[path] for path in decided if path in self._places]
        self._links: Links = find_links(self._columns, fixed)
        # A mapping is no column, but a category can decide whether it is there or null
        self._left_out: Dict[Path, Tuple[int, Tuple[Any, ...]]] = {}
        self._null: Dict[Path, Tuple[int, Tuple[Any, ...]]] = {}
        for each in _mappings(fields):
            decides = left_out_when(self._columns, each, self._links)
            if decides is not None:
                self._left_out[each.path] = decides
            decides = left_out_when(self._columns, each, self._links, mark=None)
            if decides is not None:
                self._null[each.path] = decides
        read = {
            part for number in self._places.values() for part in self._parts(number)
        } | {
            parent
            for found in (self._left_out, self._null)
            for parent, _ in found.values()
        }
        self._as_var = {
            number
            for path, number in self._places.items()
            if number in read or path in named
        }

    def _parts(self, number: int) -> List[int]:
        return self._links.read_by(number)

    def written(self) -> Written:
        for number in sorted(self._as_var):
            self._write_var(number)
        for each in self._fields:
            value = self._value(each)
            if value is not NOTHING:
                self._found.values[each.path[-1]] = value
        return self._found

    def _write_var(self, number: int) -> None:
        """Writes a var after those that it reads."""
        name = self._columns[number].text
        if name in self._found.vars:
            return
        for part in self._parts(number):
            if part in self._as_var:
                self._write_var(part)
        value = self._made(number)
        self._found.vars[name] = None if value is NOTHING else value

    def _value(self, each: Field) -> Any:
        if each.kind is Kind.OBJECT:
            inside = {}
            for part in each.fields:
                value = self._value(part)
                if value is not NOTHING:
                    inside[part.path[-1]] = value
            value = {"gen": "object", "fields": inside} if "gen" in inside else inside
            decides = self._left_out.get(each.path)
            notes = list(each.notes)
            if decides is not None:
                notes.append(self._not_there(decides))
            nulls = self._null.get(each.path)
            if nulls is not None:
                notes.append(self._not_there(nulls, "null"))
                value = {
                    "gen": "switch",
                    "on": dict(self._columns[nulls[0]].read),
                    "cases": dict.fromkeys(nulls[1]),
                    "default": value,
                }
            if notes:
                self._found.rows.append(
                    Row(self._place, each.name, each.kind.value, "", notes=tuple(notes))
                )
            if decides is None:
                return with_rates(value, each, null=nulls is None)
            value = with_rates(value, each, absent=False, null=nulls is None)
            return {**_as_generator(value), "omit_when": self._test(decides)}
        number = self._places[each.path]
        if number in self._as_var:
            value = dict(self._columns[number].read)
        else:
            value = self._made(number)
        self._row(number, value)
        return value if value is NOTHING else self._presence(number, value)

    def _made(self, number: int) -> Any:
        """The generator of a field, without the share of the records that lack it."""
        column = self._columns[number]
        each = column.field
        if each.path in self._decided:
            return with_rates(self._decided[each.path][0], each, absent=False)
        if number in self._links.formulas:
            formula = self._links.formulas[number]
            parts = [self._columns[part] for part in formula.parts]
            if not formula.sign:
                return with_rates(dict(parts[0].read), each, absent=False)
            decimals = 0 if each.detail.get("whole") else _decimals(each)
            text = f" {formula.sign} ".join(part.text for part in parts)
            made = {"gen": "expr", "expr": text, "decimals": decimals}
            return with_rates(made, each, absent=False)
        if number in self._links.follows:
            made = self._switch(each, self._links.follows[number])
            if made is not NOTHING:
                return made
        value = generator(each)
        return value if value is NOTHING else with_rates(value, each, absent=False)

    def _switch(self, each: Field, link: Link) -> Any:
        """A generator for each value of the parent, as long as they hold few enough
        values of the log. NOTHING when one of them cannot be written."""
        size = 0
        cases: List[Tuple[Group, Any]] = []
        for group in sorted(link.groups, key=lambda group: -len(group.places)):
            places = [n for n in group.places if not _missing(each.raw[n])]
            if not places:
                continue
            part = each.within(places)
            value = generator(part)
            if value is NOTHING:
                return NOTHING
            value = with_rates(value, part, absent=False)
            size += _size(value)
            if cases and size > _MOST_VALUES:
                break
            cases.append((group, value))
        parent = self._columns[link.parent]
        written = {
            "gen": "switch",
            "on": dict(parent.read),
            "cases": [
                {
                    **({} if group.low is None else {"min": group.low}),
                    **({} if group.high is None else {"max": group.high}),
                    "value": value,
                }
                for group, value in sorted(
                    cases,
                    key=lambda case: -math.inf if case[0].low is None else case[0].low,
                )
            ]
            if link.ranges
            else {
                group.value: value
                for group, value in sorted(cases, key=lambda case: str(case[0].value))
            },
        }
        known = {n for group, _ in cases for n in group.places}
        others = [
            n
            for n, value in enumerate(each.raw)
            if n not in known and not _missing(value)
        ]
        if others:
            whole = each.within(others) if len(others) >= _FEWEST else each
            value = generator(whole)
            if value is NOTHING:
                return NOTHING
            written["default"] = with_rates(value, whole, absent=False)
        return written

    def _presence(self, number: int, value: Any) -> Any:
        each = self._columns[number].field
        if number not in self._links.left_out_when:
            return with_rates(value, each, null=False)
        tests = self._test(self._links.left_out_when[number])
        return {**_as_generator(value), "omit_when": tests}

    def _test(self, decides: Tuple[int, Tuple[Any, ...]]) -> str:
        parent, without = decides
        text = self._columns[parent].text
        return " or ".join(f"{text} == {value!r}" for value in without)

    def _not_there(
        self, decides: Tuple[int, Tuple[Any, ...]], what: str = "not there"
    ) -> str:
        parent, without = decides
        values = ", ".join(str(value) for value in without)
        return f"{what} when {self._columns[parent].name} is {values}"

    def _row(self, number: int, value: Any) -> None:
        column = self._columns[number]
        each = column.field
        links, notes = self._links, list(_all_notes(each))
        follows = ""
        if number in links.formulas:
            names = [self._columns[part].name for part in links.formulas[number].parts]
            written = f" {links.formulas[number].sign} ".join(names)
        elif each.path in self._decided:
            written = self._decided[each.path][1]
        else:
            written = described(each)
            if number in links.follows:
                follows = self._columns[links.follows[number].parent].name
        if number in links.left_out_when:
            notes.append(self._not_there(links.left_out_when[number]))
        if number in links.second:
            notes.append(f"it also moves with {links.second[number]}")
        if value is NOTHING:
            written = "not in the blueprint"
        notes += _wide_ends(self._found.vars.get(column.text, value))
        parts = held(self._found.vars.get(column.text, value))
        self._found.rows.append(
            Row(
                self._place,
                each.name,
                each.kind.value,
                written,
                follows,
                copied="values" in parts,
                labels="labels" in parts,
                fixed="fixed" in parts,
                histogram="histogram" in parts,
                notes=tuple(notes),
            )
        )


# A field that cannot be written
NOTHING = object()


def _missing(value: Any) -> bool:
    return value is not None and not has_value(value)


def _mappings(fields: Sequence[Field]) -> Iterator[Field]:
    for each in fields:
        if each.kind is Kind.OBJECT:
            yield each
            yield from _mappings(each.fields)


def _all_notes(each: Field) -> Tuple[str, ...]:
    """The notes of a field, and of the fields of its items."""
    found = each.notes
    for part in (*each.fields, *([] if each.item is None else [each.item])):
        found += tuple(f"{part.name}: {note}" for note in _all_notes(part))
    return found


def _wide_ends(value: Any) -> List[str]:
    """What the reader must know about a histogram that a few far numbers make wide."""
    shift = 0
    if isinstance(value, Mapping) and value.get("gen") == "add":
        value, shift = value["args"]
    if not isinstance(value, Mapping) or value.get("dist") != "empirical":
        return []
    edges = [short(each + shift) for each in value["edges"]]
    counts = value["counts"]
    ends = (
        (edges[0], edges[1], counts[0], edges[1:]),
        (edges[-2], edges[-1], counts[-1], edges[:-1]),
    )
    found = []
    for first, last, count, rest in ends:
        if len(rest) > 1 and last - first > _WIDE * (rest[-1] - rest[0]):
            share = count / sum(counts)
            found.append(
                f"{share:.1%} of the numbers are drawn evenly from {first} to {last}, "
                "because a few of the log are far from the others"
            )
    return found


def held(value: Any) -> Collection[str]:
    """
    What of a log a generator holds.

    Args:
        value: The generator, or a value.

    Returns:
        Collection[str]: Any of `values`, `labels` for the shares of people with labels,
            `fixed` for the fixed part of an identifier, and `histogram`.
    """
    if isinstance(value, list):
        return {part for each in value for part in held(each)}
    if not isinstance(value, Mapping):
        if is_label(value):
            return {"labels"}
        return {"values"} if is_telling(value) else set()
    gen = value.get("gen")
    if not isinstance(gen, str):
        return {part for each in value.values() for part in held(each)}
    if gen == "weighted" and "options" in value:
        return {"labels" if all(map(is_label, value["options"])) else "values"}
    found = set()
    if "histogram" in value or value.get("dist") == "empirical":
        found.add("histogram")
    text = str(value.get("format", "")) if gen == "sequence" else ""
    if gen == "fake" and value.get("method") == "bothify":
        text = value["kwargs"]["text"].replace("?", "")
    if any(each.isalnum() for each in re.sub(r"(?<!\{)\{(:0\d+d)?\}", "", text)):
        found.add("fixed")
    inside = [value[name] for name in _INSIDE if name in value]
    if gen == "weighted":
        inside += [each["value"] for each in value["choices"]]
    if gen == "object":
        inside += list(value["fields"].values())
    cases = value.get("cases", ())
    if isinstance(cases, Mapping):
        inside += list(cases.values())
    else:
        inside += [each["value"] for each in cases]
    # A number of a sum or a product, such as the lowest value, is rounded
    inside += [each for each in value.get("args", ()) if isinstance(each, Mapping)]
    return found.union(*map(held, inside))


# The arguments that hold a value or a generator
_INSIDE = ("value", "default", "times", "time", "offset")


def _size(value: Any) -> int:
    """How many values of the log a generator holds."""
    if isinstance(value, Mapping):
        if value.get("gen") == "weighted":
            return len(value.get("options") or value["choices"])
        return sum(_size(each) for each in value.values())
    if isinstance(value, list):
        return sum(_size(each) for each in value)
    return 0


def _var_names(
    paths: Sequence[Path], named: Mapping[Path, str], taken: Collection[str]
) -> Dict[Path, str]:
    """A name for the var of each field, which an expression can read."""
    used = {*RESERVED_NAMES, *taken, *named.values()}
    found = dict(named)
    for path in paths:
        if path in found:
            continue
        # A name of ASCII letters is read as it is written
        plain = plain_name(path[-1]).encode("ascii", "ignore").decode().strip("_")
        longer = plain_name("_".join(path)).encode("ascii", "ignore").decode()
        for name in (plain, longer.strip("_")):
            if name.isidentifier() and not keyword.iskeyword(name) and name not in used:
                break
        else:
            stem = plain or "field"
            stem = stem if f"{stem}_2".isidentifier() else f"field_{stem}"
            number = 2
            while f"{stem}_{number}" in used:
                number += 1
            name = f"{stem}_{number}"
        used.add(name)
        found[path] = name
    return found


def with_rates(
    value: Any, each: Field, *, absent: bool = True, null: bool = True
) -> Any:
    """
    Adds the share of the records without a field, and the share with null.

    Args:
        value: The generator, or the value, of the field.
        each: The field.
        absent: Whether to add the first share.
        null: Whether to add the second.

    Returns:
        Any: The generator, which is the value itself when no share is added.
    """
    rates = {}
    if null and 0 < each.null < 1:
        rates["null_rate"] = float(f"{each.null:.3g}")
    if absent and 0 < each.absent < 1:
        rates["omit_rate"] = float(f"{each.absent:.3g}")
    return rated(value, rates)


def rated(value: Any, rates: Mapping[str, float]) -> Any:
    """A value with the keys that every generator takes, such as `null_rate`.

    Args:
        value: The generator, or the value.
        rates: The keys. With none, the value stays as it is.
    """
    return {**_as_generator(value), **rates} if rates else value


def _as_generator(value: Any) -> Dict[str, Any]:
    if isinstance(value, dict):
        return value if "gen" in value else {"gen": "object", "fields": value}
    return {"gen": "literal", "value": value}


# One generator for each kind


def generator(each: Field) -> Any:
    """
    The generator that makes the values of a field.

    Args:
        each: The field.

    Returns:
        Any: The generator, or a value for a constant.
    """
    kind, detail = each.kind, each.detail
    if kind is Kind.CONSTANT:
        return detail["value"]
    if kind in (Kind.CATEGORY, Kind.LABEL):
        if len(detail["counts"]) == 1:
            return next(iter(detail["counts"]))
        return {"gen": "weighted", "options": dict(detail["counts"])}
    if kind is Kind.BOOLEAN:
        share = detail["counts"][True] / sum(detail["counts"].values())
        return {"gen": "boolean", "p": float(f"{share:.4g}")}
    if kind is Kind.NUMBER:
        places = [n for n, value in enumerate(each.raw) if has_value(value)]
        values = [each.raw[n] for n in places]
        units = [each.records.units[n] for n in places]
        return number_generator(values, units, detail["decimals"], detail["whole"])
    if kind is Kind.TIME:
        return _time(each)
    if kind is Kind.OBJECT:
        inside = {part.path[-1]: _part(part) for part in each.fields}
        inside = {name: v for name, v in inside.items() if v is not NOTHING}
        return {"gen": "object", "fields": inside} if "gen" in inside else inside
    if kind is Kind.LIST:
        if each.item is None:
            return []
        times = generator(detail["length"])
        item = _part(each.item)
        return NOTHING if item is NOTHING else repeated(times, item)
    return _identifier(each)


def _part(each: Field) -> Any:
    value = generator(each)
    return value if value is NOTHING else with_rates(value, each)


def repeated(times: Any, item: Any) -> Dict[str, Any]:
    """A list.

    Args:
        times: How many items it has.
        item: The value of each.
    """
    if isinstance(item, dict) and "gen" not in item:
        # Only `object` lets an item leave a field out
        item = {"gen": "object", "fields": item} if "'omit_" in repr(item) else item
    return {"gen": "repeat", "times": times, "value": item}


def _identifier(each: Field) -> Any:
    kind, detail = each.kind, each.detail
    if kind is Kind.KEY:
        return {"gen": "entity"}
    if kind is Kind.UUID:
        return {"gen": "uuid", **({"version": 7} if detail["version"] == 7 else {})}
    if kind is Kind.SEQUENCE:
        if not detail["text"]:
            return {"gen": "sequence", "start": 1}
        before, after = (
            detail[part].replace("{", "{{").replace("}", "}}")
            for part in ("before", "after")
        )
        number = f"{{:0{detail['width']}d}}" if detail["width"] else "{}"
        return {"gen": "sequence", "start": 1, "format": before + number + after}
    if kind is Kind.PERSONAL:
        return {"gen": "fake", "method": detail["method"]}
    if kind is Kind.PATTERN:
        form = {"text": detail["form"]}
        if "?" in detail["form"] and (detail["upper"] or detail["lower"]):
            form["letters"] = _UPPER if detail["upper"] else _UPPER.lower()
        found = {"gen": "fake", "method": "bothify", "kwargs": form}
        return {**found, "unique": True} if detail["unique"] else found
    if kind is Kind.TEXT:
        return {"gen": "fake", "method": "sentence" if detail["words"] else "word"}
    return NOTHING


def _time(each: Field) -> Dict[str, Any]:
    form, offset = each.detail["format"], None
    if not each.detail["near"]:
        units = [
            unit
            for unit, value in zip(each.records.units, each.raw, strict=True)
            if has_value(value)
        ]
        offsets = [round(value) for value in each.detail["offsets"]]
        if form == DATE:
            offsets = [round(value / 3600) * 3600 for value in offsets]
        offset = number_generator(offsets, units, 0, True)
    now = {"gen": "now", **({} if offset is None else {"offset": offset})}
    if decimals := each.detail["decimals"]:
        time = {} if offset is None else {"time": now}
        thousandths = {"gen": "format_time", **time, "format": "epoch_ms"}
        return {"gen": "multiply", "args": [thousandths, 0.001], "decimals": decimals}
    if form == "iso":
        return now
    found = {"gen": "format_time", **({} if offset is None else {"time": now})}
    if form == "%Y-%m-%dT%H:%M:%SZ":
        return {**found, "format": form, "tz": "UTC"}
    return {**found, "format": form}


# Numbers


def number_generator(
    values: Sequence[float], units: Sequence[str], decimals: int, whole: bool
) -> Any:
    """
    The generator of some numbers.

    Args:
        values: The numbers.
        units: The case of each.
        decimals: How many decimals they have.
        whole: Whether they are whole numbers.

    Returns:
        Any: A distribution, a histogram, or a number when all are equal.
    """
    counts = Counter(values)
    if len(counts) == 1:
        value = values[0]
        if not is_telling(value) or len(set(units)) >= _CASES:
            return value
        ends = (value / 2, value * 3 / 2)
        low, high = _around(min(ends), max(ends), whole)
        return _uniform(low, high, decimals, whole)
    often = {
        value: count
        for value, count in counts.most_common(3)
        if count >= max(_OFTEN * len(values), 2 * _FEWEST)
        and len({u for u, v in zip(units, values, strict=True) if v == value}) >= _CASES
    }
    if often and len(counts) > len(often):
        rest = [n for n, value in enumerate(values) if value not in often]
        other = number_generator(
            [values[n] for n in rest], [units[n] for n in rest], decimals, whole
        )
        choices = [{"value": value, "weight": n} for value, n in often.items()]
        choices.append({"value": other, "weight": len(rest)})
        return {"gen": "weighted", "choices": choices}
    data = np.asarray(values, dtype=float)
    low, high = _around(float(data.min()), float(data.max()), whole, (values, units))
    if not low < high:
        return low  # numbers that differ only in the last digits a float keeps
    if len(data) < _FEWEST:
        return _uniform(low, high, decimals, whole)
    # How much of the range was added because its ends are rare
    ends = _around(float(data.min()), float(data.max()), whole)
    beyond = (ends[0] - low + high - ends[1]) / (high - low)
    # The families are of times, so none of them can go below 0
    shift = low if low < 0 else 0
    if len(data) > _MOST_FITTED:
        step = len(data) / _MOST_FITTED
        data = data[(np.arange(_MOST_FITTED) * step).astype(int)]
        units = [units[int(n * step)] for n in range(_MOST_FITTED)]
    settings = _fitted(data - shift, low - shift, high - shift, beyond)
    if settings is None:
        settings = _histogram(data - shift, units, low - shift, high - shift, whole)
    if settings["dist"] == "uniform":
        return _uniform(low, high, decimals, whole)
    found = {"gen": "sample", **settings, "decimals": decimals}
    if not shift:
        return found
    del found["decimals"]
    return {"gen": "add", "args": [found, shift], "decimals": decimals}


# The ends of a share and of a percentage
_ENDS = (0, 1, 100)


def _around(
    low: float,
    high: float,
    whole: bool,
    found: Tuple[Sequence[float], Sequence[str]] = ((), ()),
) -> Tuple[float, float]:
    """Bounds with few digits outside two numbers, so that neither is copied. A round
    number is one of the bounds only when enough of the cases that are given have it, or
    when it is the end of a share or a percentage."""
    step = 10.0 ** (math.floor(math.log10(high - low)) - 1)
    if whole:
        step = max(step, 1)
    lower, upper = math.floor(low / step) * step, math.ceil(high / step) * step

    def rare(bound: float) -> bool:
        if bound in _ENDS or not is_telling(bound):
            return False
        cases = {unit for value, unit in zip(*found, strict=True) if value == bound}
        return 0 < len(cases) < _CASES

    # A smaller step, so that few of the numbers that are drawn are outside the log's
    small = max(step / 10, 1) if whole else step / 10
    lower -= small * rare(low) * (lower == low)
    upper += small * rare(high) * (upper == high)
    lower = max(lower, 0) if low >= 0 else lower
    if short(lower) <= low and high <= short(upper) and short(lower) < short(upper):
        return short(lower), short(upper)
    # The numbers are close together for their size, so they need all their digits
    if whole:
        return int(lower), int(upper)
    return float(f"{lower:.12g}"), float(f"{upper:.12g}")


def _uniform(low: float, high: float, decimals: int, whole: bool) -> Dict[str, Any]:
    if whole:
        return {"gen": "integer", "bounds": [int(low), int(high)]}
    return {"gen": "uniform", "low": low, "high": high, "decimals": decimals}


def _fitted(
    data: np.ndarray, low: float, high: float, beyond: float
) -> Optional[Dict[str, Any]]:
    """The settings of the best family, or None when a histogram is closer. `beyond` is
    the share of the range from `low` to `high` that no number of the log is near."""
    settings = dict(fit_times(list(data)).settings)
    if settings["dist"] == "empirical":
        return None
    if settings["dist"] in ("uniform", "triangular"):
        return None if beyond > _OUTSIDE else {**settings, "low": low, "high": high}
    config = DistributionConfig(**settings)
    draw = get_distribution(settings["dist"]).draw
    rng = np.random.default_rng(1)
    drawn = np.asarray([draw(config, rng) for _ in range(2000)])
    outside = float(((drawn < low) | (drawn > high)).mean())
    return settings if outside <= max(_OUTSIDE, 10 / len(data)) else None


def _histogram(
    data: np.ndarray, units: Sequence[str], low: float, high: float, whole: bool
) -> Dict[str, Any]:
    """The numbers in parts of the same size, with smaller ones at the ends. A part at
    the end holds the numbers of 5 cases or more."""
    distinct = np.unique(data)
    shares = [0.01, *(step / 20 for step in range(1, 20)), 0.99]
    limits = set()
    for middle in np.quantile(data, shares):
        above = int(np.searchsorted(distinct, middle, "right"))
        if 0 < above < len(distinct):
            limits.add(limit_between(distinct[above - 1], distinct[above]))
    edges = [low, *sorted(each for each in limits if low < each < high), high]
    names = np.asarray(units)

    def few(first: float, last: float) -> bool:
        inside = (data >= first) & (data <= last)
        return len(set(names[inside])) < _CASES

    while len(edges) > 2 and few(edges[0], edges[1]):
        del edges[1]
    while len(edges) > 2 and few(edges[-2], edges[-1]):
        del edges[-2]
    counts = np.histogram(data, bins=edges)[0]
    if whole:
        # A drawn number is rounded, so each part begins half a number earlier
        edges = [max(math.ceil(edge) - 0.5, 0) for edge in edges]
        edges[-1] += 1
    limits_of = [short(edge) for edge in edges]
    if limits_of[0] == limits_of[-1]:
        # The numbers are close together for their size, so they need all their digits
        limits_of = [float(f"{edge:.12g}") for edge in edges]
    # Two limits can be the same number after they are rounded
    parts, sizes = [limits_of[0]], [0]
    for limit, count in zip(limits_of[1:], counts, strict=True):
        sizes[-1] += int(count)
        if limit > parts[-1]:
            parts.append(limit)
            sizes.append(0)
    last = sizes.pop()
    sizes[-1] += last
    return {"dist": "empirical", "edges": parts, "counts": sizes}


def _decimals(each: Field) -> int:
    return decimals_of([value for value in each.raw if has_value(value)])


# The report


def described(each: Field) -> str:
    """How a field is written, for the report.

    Args:
        each: The field.
    """
    kind, detail = each.kind, each.detail
    if kind in (Kind.CATEGORY, Kind.LABEL, Kind.BOOLEAN):
        counts = detail["counts"]
        total = sum(counts.values())
        text = ", ".join(
            f"{value} {count / total:.1%}"
            for value, count in Counter(counts).most_common(5)
        )
        return text + (f" and {len(counts) - 5} more" if len(counts) > 5 else "")
    if kind is Kind.CONSTANT:
        return "null" if detail["value"] is None else f"always {detail['value']}"
    if kind is Kind.NUMBER:
        found = [
            (value, unit)
            for value, unit in zip(each.raw, each.records.units, strict=True)
            if has_value(value)
        ]
        if len({unit for _, unit in found}) < _CASES:
            return "too few cases to show"
        values = [value for value, _ in found]
        return f"mean {np.mean(values):.4g}, standard deviation {np.std(values):.4g}"
    if kind is Kind.TIME:
        return RECORD_TIME if detail["near"] else "a time near the record"
    if kind is Kind.LIST:
        lengths = [len(value) for value in each.raw if isinstance(value, list)]
        return f"{np.mean(lengths):.3g} items on average"
    return {
        Kind.KEY: "the case",
        Kind.UUID: "a new UUID",
        Kind.SEQUENCE: "a counter from 1",
        Kind.PERSONAL: "invented",
        Kind.PATTERN: f"invented, like {detail.get('form')}",
        Kind.TEXT: "invented",
    }.get(kind, "")
