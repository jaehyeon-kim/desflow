"""Writes the records of a JSON Schema or an Avro schema as generators."""

import json
import math
from dataclasses import dataclass, field
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal
from typing import (
    Any,
    Callable,
    Dict,
    FrozenSet,
    Iterable,
    List,
    Mapping,
    NamedTuple,
    Optional,
    Sequence,
    Tuple,
)

from desflow.mining.fields import personal_method, words_of
from desflow.mining.generators import NOTHING, Row, rated, repeated

# The share of the records without an optional field, and the share with null
_RATE = 0.1
_NUMBERS = 100
_ITEMS = 3
# How many fields a note names
_NAMED = 20
_DEEPEST = 12
# More fields than a person reads. Definitions that name each other multiply the fields
# at each level, so a schema with more of them is written with fewer levels
_MOST_FIELDS = 5_000
# The digits that a float keeps
_DIGITS = 15

# The method of `fake` for the words of a field's name
_BY_NAME = {
    "email": "email",
    "city": "city",
    "country": "country",
    "company": "company",
    "currency": "currency_code",
    "url": "uri",
    "uri": "uri",
}
_SENTENCES = frozenset("comment description message note notes reason summary".split())


@dataclass
class Kinds:
    """The kinds of record that a schema describes.

    Attributes:
        payloads: The payload of each kind, by its name.
        rows: The fields, for the report.
        notes: What was assumed, and what was not followed.
    """

    payloads: Dict[str, Any] = field(default_factory=dict)
    rows: List[Row] = field(default_factory=list)
    notes: List[str] = field(default_factory=list)


def is_json_schema(content: Any) -> bool:
    """Whether some JSON is a JSON Schema of an object, and not a record.

    Args:
        content: The JSON.
    """
    if not isinstance(content, Mapping):
        return False
    if "$schema" in content or isinstance(content.get("$ref"), str):
        return True
    if _all_schemas((content.get("$defs") or {"": None}).values()):
        return True
    if any(_all_schemas(content.get(word)) for word in ("allOf", "oneOf", "anyOf")):
        return True
    return isinstance(content.get("properties"), Mapping) and (
        "type" not in content or "object" in _types(content)
    )


def _all_schemas(found: Any) -> bool:
    if isinstance(found, (str, Mapping)) or not isinstance(found, Iterable):
        return False
    each = list(found)
    return bool(each) and all(isinstance(part, Mapping) for part in each)


def is_avro_schema(content: Any) -> bool:
    """Whether some JSON is the Avro schema of a record, or of several.

    Args:
        content: The JSON.
    """
    if isinstance(content, list):
        return bool(content) and all(is_avro_schema(each) for each in content)
    return (
        isinstance(content, Mapping)
        and content.get("type") == "record"
        and isinstance(content.get("fields"), list)
    )


class _TooManyError(Exception):
    """A schema has more fields than a payload can hold.

    Args:
        level: The deepest level of the fields that were read.
    """

    def __init__(self, level: int) -> None:
        super().__init__(level)
        self.level = level


def _with_fewer_levels(read: Callable[[int], Kinds]) -> Kinds:
    """What `read` gives with the most levels that keep the number of fields small."""
    deepest = _DEEPEST
    while True:
        try:
            return read(deepest)
        except _TooManyError as error:
            # A limit that leaves out none of these fields would end in the same way
            deepest = max(1, min(deepest, error.level) - 1)


class _Reader:
    """What the readers of both kinds of schema share."""

    def __init__(self, deepest: int = _DEEPEST) -> None:
        self.found = Kinds()
        self._place = ""
        self._ignored: Dict[str, List[str]] = {}
        self._deepest = deepest
        self._fields = 0
        self._level = 0

    def _enter(self, path: Tuple[str, ...]) -> None:
        """Counts a field.

        Args:
            path: Where it is.

        Raises:
            _TooManyError: If there are too many, and fewer levels would help.
        """
        self._fields += 1
        self._level = max(self._level, len(path))
        if self._fields > _MOST_FIELDS and self._deepest > 1:
            raise _TooManyError(self._level)

    def _row(
        self, path: Sequence[str], kind: str, written: str, note: str = ""
    ) -> None:
        name = ".".join(path).replace(".[]", "[]")
        notes = (note,) if note else ()
        self.found.rows.append(Row(self._place, name, kind, written, notes=notes))

    def _ignore(self, what: str, path: Sequence[str]) -> None:
        name = ".".join(path).replace(".[]", "[]") or "the record"
        self._ignored.setdefault(what, []).append(name)

    def _finish(self) -> Kinds:
        for what, names in self._ignored.items():
            each = list(dict.fromkeys(names))
            shown = ", ".join(each[:_NAMED])
            if len(each) > _NAMED:
                shown += f" and {len(each) - _NAMED} more"
            self.found.notes.append(f"Not followed: {what} of {shown}.")
        self.found.notes.append(
            "The schema has no counts, so these are assumptions: an optional field is "
            f"left out of {_RATE:.0%} of the records, one that can be null is null in "
            f"{_RATE:.0%}, and every value of a list of values is as frequent."
        )
        return self.found

    def _text(self, path: Sequence[str]) -> Any:
        """A generator for a text of which only the name is known."""
        name = next((each for each in reversed(path) if each != "[]"), "")
        words = words_of(name)
        method = personal_method(tuple(path), ["0123456789"])
        for word in words:
            method = method or _BY_NAME.get(word)
        if method is None and words[-1:] in (["id"], ["uuid"], ["guid"]):
            self._row(path, "UUID", "a new UUID", "by its name")
            return {"gen": "uuid"}
        if method is None and (words[-1:] == ["at"] or "timestamp" in words):
            self._row(path, "time", "the time of the record", "by its name")
            return {"gen": "now"}
        note = "by its name" if method else ""
        if method is None:
            method = "sentence" if _SENTENCES & set(words) else "word"
        self._row(path, "text", f"invented with {method}", note)
        return {"gen": "fake", "method": method}

    def _one_of(self, path: Sequence[str], values: Sequence[Any]) -> Any:
        shown = ", ".join(str(each) for each in values[:5])
        more = f" and {len(values) - 5} more" if len(values) > 5 else ""
        self._row(path, "category", f"one of {shown}{more}")
        return {"gen": "one_of", "choices": [_literal(each) for each in values]}

    def _number(
        self,
        path: Sequence[str],
        whole: bool,
        low: "Optional[_Bound]" = None,
        high: "Optional[_Bound]" = None,
        step: Optional[int] = None,
    ) -> Any:
        note = "assumed bounds" if low is None or high is None else ""
        span = max(_NUMBERS, 10 * (step or 0))
        if low is None:
            low = _Bound(0 if high is None or high.at > 0 else high.at - span)
        if high is None:
            high = _Bound(low.at + span)
        if not whole:
            made = _between(low, high)
            if made is None:
                raise ValueError(f"no number fits the bounds of {'.'.join(path)}")
            self._row(path, "number", f"from {made['low']} to {made['high']}", note)
            return made
        first = math.floor(low.at) + 1 if low.open else math.ceil(low.at)
        last = math.ceil(high.at) - 1 if high.open else math.floor(high.at)
        if step is not None:
            first, last = -(-first // step), last // step
        if first > last:
            raise ValueError(f"no whole number fits the bounds of {'.'.join(path)}")
        size = step or 1
        self._row(path, "number", f"from {first * size} to {last * size}", note)
        made = {"gen": "integer", "bounds": [first, last]}
        return made if step is None else {"gen": "multiply", "args": [made, step]}


class _Bound(NamedTuple):
    """An end of a range of numbers, which an open range does not reach."""

    at: float
    open: bool = False


def _between(low: _Bound, high: _Bound) -> Optional[Dict[str, Any]]:
    """The generator of the numbers in a range, or None when there is none.

    A drawn number is rounded, so both ends are numbers with as many decimals, and the
    range has at least a hundred of them.
    """
    if low.at > high.at or (low.at == high.at and (low.open or high.open)):
        return None
    if low.at == high.at:
        return {"gen": "uniform", "low": low.at, "high": high.at}
    size = high.at - low.at
    if math.isinf(size):
        return {"gen": "uniform", "low": low.at / 2, "high": high.at / 2}
    decimals = max(2, 2 - math.floor(math.log10(size)))
    largest = max(abs(low.at), abs(high.at))
    if decimals + math.log10(largest) > _DIGITS:
        # A float has too few digits to be rounded there
        first = math.nextafter(low.at, high.at) if low.open else low.at
        last = math.nextafter(high.at, low.at) if high.open else high.at
        return {"gen": "uniform", "low": first, "high": last}
    step = Decimal(1).scaleb(-decimals)
    begin = Decimal(repr(low.at)).quantize(step, ROUND_CEILING)
    end = Decimal(repr(high.at)).quantize(step, ROUND_FLOOR)
    begin += step * (low.open and begin == Decimal(repr(low.at)))
    end -= step * (high.open and end == Decimal(repr(high.at)))
    ends = [
        int(each) if each == each.to_integral_value() else float(each)
        for each in (begin, end)
    ]
    return {"gen": "uniform", "low": ends[0], "high": ends[1], "decimals": decimals}


def _literal(value: Any) -> Any:
    """A value that is not read as a generator."""
    if isinstance(value, (list, dict)):
        return {"gen": "literal", "value": value}
    return value


def _object(inside: Dict[str, Any]) -> Any:
    return {"gen": "object", "fields": inside} if "gen" in inside else inside


# JSON Schema

_FORMATS = {
    "email": "email",
    "idn-email": "email",
    "hostname": "hostname",
    "ipv4": "ipv4",
    "ipv6": "ipv6",
    "uri": "uri",
}
_TIMES: Dict[str, Dict[str, Any]] = {
    "date-time": {"gen": "now"},
    "date": {"gen": "format_time", "format": "%Y-%m-%d"},
    "time": {"gen": "format_time", "format": "%H:%M:%SZ", "tz": "UTC"},
}
# What a value can break when it is not read. `additionalProperties: false` cannot be
_NOT_READ = (
    "not",
    "if",
    "dependentRequired",
    "dependentSchemas",
    "dependencies",
    "patternProperties",
    "propertyNames",
    "unevaluatedProperties",
    "minProperties",
    "maxProperties",
    "contains",
    "unevaluatedItems",
    "uniqueItems",
    "prefixItems",
    "pattern",
    "contentEncoding",
    "contentMediaType",
    "nullable",  # OpenAPI 3.0 has it, and JSON Schema does not
)


# The words that say nothing about a value, or are read where they stand
_SILENT = frozenset(
    "title description default examples example deprecated readOnly writeOnly "
    "$schema $id $anchor $comment $defs definitions".split()
)
# The types that a value of Python has
_TYPES: Dict[str, Callable[[Any], bool]] = {
    "null": lambda value: value is None,
    "boolean": lambda value: isinstance(value, bool),
    "integer": lambda value: _is_number(value) and float(value).is_integer(),
    "number": lambda value: _is_number(value),
    "string": lambda value: isinstance(value, str),
    "array": lambda value: isinstance(value, list),
    "object": lambda value: isinstance(value, Mapping),
}
# The lengths of a value, of each of the types that have one
_SIZES = (
    (str, "minLength", "maxLength"),
    (list, "minItems", "maxItems"),
    (Mapping, "minProperties", "maxProperties"),
)


@dataclass(frozen=True)
class _Part:
    """A schema inside another, with the definitions that hold it."""

    schema: Any
    inside: FrozenSet[int]


class _EndlessError(Exception):
    """A definition is used inside itself."""


class _JsonSchema(_Reader):
    def __init__(self, root: Mapping[str, Any], deepest: int = _DEEPEST):
        super().__init__(deepest)
        self._root = root

    def read(self, name: str) -> Kinds:
        """The one kind of record of the schema."""
        self._place = name
        try:
            schema = self._whole(_Part(self._root, frozenset()), ())
        except _EndlessError:
            raise ValueError("the JSON Schema refers only to itself") from None
        if self._type(schema) != "object":
            raise ValueError("the JSON Schema does not describe an object")
        self._report_unread(schema, ())
        if "const" in schema or "enum" in schema:
            self.found.payloads[name] = self._made(schema, ())
        else:
            self.found.payloads[name] = self._properties(schema, ())
        return self._finish()

    # One schema of several that hold

    def _whole(self, part: _Part, path: Sequence[str]) -> Dict[str, Any]:
        """A schema with its `$ref`, its `allOf` and one alternative in it. Each schema
        inside it becomes a part, which knows the definitions around it.

        Raises:
            _EndlessError: If it is inside a definition that it refers to.
        """
        if not isinstance(part.schema, Mapping):
            return {}  # `true` allows any value
        if id(part.schema) in part.inside:
            raise _EndlessError
        inside = part.inside | {id(part.schema)}
        found = _closed(part.schema)
        ref, every = found.pop("$ref", None), found.pop("allOf", ())
        choices = {
            word: found.pop(word) for word in ("oneOf", "anyOf") if word in found
        }
        found = _with_parts(found, inside)
        for each in ([] if ref is None else [self._target(ref)], every):
            for schema in each:
                more = schema if isinstance(schema, _Part) else _Part(schema, inside)
                found = self._merged(self._whole(more, path), found, path)
        for word, options in choices.items():
            parts = [_Part(each, inside) for each in options]
            found = self._merged(found, self._chosen(word, parts, path), path)
        return found

    def _chosen(
        self, word: str, parts: Sequence[_Part], path: Sequence[str]
    ) -> Dict[str, Any]:
        """The first alternative that has a value and does not use itself."""
        with_value = [each for each in parts if not self._is_null(each)]
        null = {_NULL: True} if len(with_value) < len(parts) else {}
        if not with_value:
            return {"type": "null"} if parts else {}
        if len(with_value) > 1:
            self._ignore(f"{word} after its first alternative", path)
        for each in with_value:
            try:
                return {**self._whole(each, path), **null}
            except _EndlessError:
                continue
        if null:
            self._ignore("the part that holds itself", path)
            return {"type": "null"}
        raise _EndlessError

    def _is_null(self, part: _Part) -> bool:
        schema, seen = part.schema, set()
        while isinstance(schema, Mapping) and "$ref" in schema:
            if id(schema) in seen:
                return False
            seen.add(id(schema))
            schema = self._target(schema["$ref"])
        return isinstance(schema, Mapping) and (
            _types(schema) == ["null"]
            or ("const" in schema and schema["const"] is None)
            or schema.get("enum") == [None]
        )

    def _target(self, ref: str) -> Any:
        if not ref.startswith("#"):
            raise ValueError(f"the reference {ref} is to another file; put it into one")
        target: Any = self._root
        for part in ref[1:].strip("/").split("/") if ref != "#" else ():
            part = part.replace("~1", "/").replace("~0", "~")
            if not isinstance(target, Mapping) or part not in target:
                raise ValueError(f"the reference {ref} names nothing in the schema")
            target = target[part]
        return target

    def _merged(
        self, first: Mapping[str, Any], second: Mapping[str, Any], path: Sequence[str]
    ) -> Dict[str, Any]:
        """A schema of the values that two schemas both allow."""
        found = {**first, **second}
        for word in first.keys() & second.keys():
            if first[word] == second[word]:
                continue
            both = _both(word, first[word], second[word])
            if both is not None:
                found[word] = both
            elif word not in _SILENT and word not in _NOT_READ:
                self._ignore(f"one of the two values of {word}", path)
        for one, other in ((first, second), (second, first)):
            # A schema says what it allows beside the properties that it names itself
            more = one.get("additionalProperties", _ANY)
            if "properties" in other and "patternProperties" not in one:
                known = one.get("properties", {})
                found["properties"] = {
                    **found["properties"],
                    **{
                        name: _of_both(each, more)
                        for name, each in other["properties"].items()
                        if name not in known
                    },
                }
        null = _allows_null(first) and _allows_null(second)
        found.pop(_NULL, None)
        if null and (_NULL in first or _NULL in second):
            found[_NULL] = True
        kinds = [_types(first), _types(second)]
        if all(kinds):
            shared = [
                "integer" if "integer" in (one, other) else one
                for one in kinds[0]
                for other in kinds[1]
                if one == other or {one, other} == {"integer", "number"}
            ]
            found["type"] = list(dict.fromkeys(shared)) or ["null"] * null
        if found.get("type") == [] or found.get("enum") == []:
            raise ValueError(f"no value fits every part of {'.'.join(path)}")
        return found

    # What a schema says

    def _report_unread(self, schema: Mapping[str, Any], path: Sequence[str]) -> None:
        for word in _NOT_READ:
            if schema.get(word, False) is not False:
                self._ignore(word, path)

    def _type(self, schema: Mapping[str, Any]) -> Optional[str]:
        types = [each for each in _types(schema) if each != "null"]
        for each in types:
            if each not in _TYPES:
                raise ValueError(f"{each} is not a type of JSON Schema")
        if types:
            return types[0]
        for kind, words in (
            ("object", ("properties", "required", "additionalProperties")),
            ("array", ("items", "prefixItems", "minItems", "maxItems")),
            ("number", (*_LIMITS, "multipleOf")),
        ):
            if any(word in schema for word in words):
                return kind
        return "null" if _types(schema) else None

    def _properties(self, schema: Mapping[str, Any], path: Tuple[str, ...]) -> Any:
        required = schema.get("required", ())
        known = dict(schema.get("properties", {}))
        for name in required:
            if name not in known:
                self._ignore("the missing description", (*path, name))
                known[name] = schema.get("additionalProperties", _ANY)
        inside: Dict[str, Any] = {}
        for name, each in known.items():
            if each.schema is False:
                if name in required:
                    raise ValueError(f"{name} is required, and no value is allowed")
                continue
            value = self._value(each, (*path, name))
            if value is NOTHING:
                continue
            optional = {} if name in required else {"omit_rate": _RATE}
            inside[name] = rated(value, optional)
        if not inside:
            self._ignore("the fields, which it does not name,", path)
        return _object(inside)

    def _value(self, part: _Part, path: Tuple[str, ...]) -> Any:
        self._enter(path)
        if len(path) > self._deepest:
            self._ignore(f"what is more than {self._deepest} levels deep", path)
            return NOTHING
        try:
            schema = self._whole(part, path)
        except _EndlessError:
            self._ignore("the part that holds itself", path)
            return NOTHING
        self._report_unread(schema, path)
        value = self._made(schema, path)
        if value is None or value is NOTHING:
            return value
        return rated(value, {"null_rate": _RATE} if _may_be_null(schema) else {})

    def _made(self, schema: Mapping[str, Any], path: Tuple[str, ...]) -> Any:
        if "const" in schema:
            if not self._fits(schema["const"], schema):
                raise ValueError(f"the const of {'.'.join(path)} does not fit it")
            self._row(path, "constant", f"always {schema['const']}")
            return _literal(schema["const"])
        kind = self._type(schema)
        if "enum" in schema:
            fitting = [each for each in schema["enum"] if self._fits(each, schema)]
            if not fitting:
                raise ValueError(f"no value of the enum of {'.'.join(path)} fits it")
            values = [each for each in fitting if each is not None]
            return self._one_of(path, values) if values else None
        if len([each for each in _types(schema) if each != "null"]) > 1:
            self._ignore("the types after the first", path)
        if kind == "object":
            return self._properties(schema, path)
        if kind == "array":
            return self._list(schema, path)
        if kind == "boolean":
            self._row(path, "true or false", "True 50%")
            return {"gen": "boolean"}
        if kind in ("integer", "number"):
            return self._of_number(schema, path, kind == "integer")
        if kind == "null":
            self._row(path, "constant", "null")
            return None
        if kind is None:
            self._ignore("the type, which it does not give,", path)
        return self._of_text(schema, path)

    def _fits(self, value: Any, schema: Mapping[str, Any]) -> bool:
        """Whether a value that a schema names fits it, with what is inside the value. A
        part that has alternatives or a reference is taken as one that fits."""
        if not _fits(value, schema):
            return False
        parts: List[Tuple[Any, _Part]] = []
        if isinstance(value, Mapping):
            if any(name not in value for name in schema.get("required", ())):
                return False
            known = schema.get("properties", {})
            more = _ANY
            if "patternProperties" not in schema:
                more = schema.get("additionalProperties", _ANY)
            parts = [(each, known.get(name, more)) for name, each in value.items()]
        elif isinstance(value, list) and "prefixItems" not in schema:
            parts = [(each, schema.get("items", _ANY)) for each in value]
        for each, part in parts:
            if part.schema is False:
                return False
            if isinstance(part.schema, Mapping) and not _JOINED & part.schema.keys():
                whole = _with_parts(_closed(part.schema), part.inside)
                if "const" in whole and _key(each) != _key(whole["const"]):
                    return False
                if not self._fits(each, whole):
                    return False
        return True

    def _list(self, schema: Mapping[str, Any], path: Tuple[str, ...]) -> Any:
        low = schema.get("minItems", 1)
        high = schema.get("maxItems", max(low, _ITEMS))
        if "minItems" in schema and low > high:
            raise ValueError(f"no list fits the lengths of {'.'.join(path)}")
        low = min(low, high)
        items = schema.get("items", _ANY)
        if isinstance(items.schema, list):
            self._ignore("items as a list", path)
            items = _ANY
        if items.schema is False:
            return []
        self._row(path, "list", f"{low} to {high} items")
        item = self._value(items, (*path, "[]"))
        if item is NOTHING:
            return []
        return repeated({"gen": "integer", "bounds": [low, high]}, item)

    def _of_number(
        self, schema: Mapping[str, Any], path: Tuple[str, ...], whole: bool
    ) -> Any:
        step = schema.get("multipleOf")
        if step is not None and float(step).is_integer():
            whole, step = True, int(step)
        elif step is not None:
            self._ignore("multipleOf", path)
            step = None
        low, high = _bounds(schema)
        ids = words_of(path[-1])[-1:] == ["id"]
        if whole and step is None and low is None and high is None and ids:
            self._row(path, "numbered identifier", "a counter from 1", "by its name")
            return {"gen": "sequence", "start": 1}
        return self._number(path, whole, low, high, step)

    def _of_text(self, schema: Mapping[str, Any], path: Tuple[str, ...]) -> Any:
        form = schema.get("format")
        least, most = schema.get("minLength", 0), schema.get("maxLength")
        if most is not None and least > most:
            raise ValueError(f"no text fits the lengths of {'.'.join(path)}")
        if form in _TIMES or form in _FORMATS or form == "uuid":
            if least > _SHORTEST or (most is not None and most < _LONGEST):
                self._ignore("the length beside a format", path)
        if form in _TIMES:
            self._row(path, "time", "the time of the record")
            return dict(_TIMES[form])
        if form == "uuid":
            self._row(path, "UUID", "a new UUID")
            return {"gen": "uuid"}
        if form in _FORMATS:
            self._row(path, "text", f"invented with {_FORMATS[form]}")
            return {"gen": "fake", "method": _FORMATS[form]}
        if form is not None:
            self._ignore(f"format {form}", path)
        if least > 1 or most is not None:
            most = least + 10 if most is None else most
            least = min(max(least, 1), most)
            self._row(path, "text", f"{least} to {most} letters")
            sizes = {"min_chars": least, "max_chars": min(most, least + 20)}
            return {"gen": "fake", "method": "pystr", "kwargs": sizes}
        return self._text(path)


# The words that join a schema with others
_JOINED = frozenset(("$ref", "allOf", "anyOf", "oneOf"))
# Set where one alternative is null, beside the other alternative
_NULL = "$null"
_ANY = _Part(True, frozenset())
# An invented text of a format is not shorter or longer than these
_SHORTEST, _LONGEST = 5, 100
_LIMITS = {
    "minimum": max,
    "exclusiveMinimum": max,
    "maximum": min,
    "exclusiveMaximum": min,
}
_STRICTER: Dict[str, Callable[..., Any]] = {
    **_LIMITS,
    **{word: max for _, word, _ in _SIZES},
    **{word: min for _, _, word in _SIZES},
}


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _types(schema: Mapping[str, Any]) -> List[str]:
    kind = schema.get("type", [])
    return [kind] if isinstance(kind, str) else list(kind)


def _closed(schema: Mapping[str, Any]) -> Dict[str, Any]:
    """A schema whose exclusive bounds are numbers. Those of draft 4 are true or false."""
    found = dict(schema)
    for word in ("minimum", "maximum"):
        other = f"exclusive{word.capitalize()}"
        if isinstance(found.get(other), bool):
            if found.pop(other) and word in found:
                found[other] = found.pop(word)
    return found


def _with_parts(schema: Dict[str, Any], inside: FrozenSet[int]) -> Dict[str, Any]:
    if "properties" in schema:
        schema["properties"] = {
            name: each if isinstance(each, _Part) else _Part(each, inside)
            for name, each in schema["properties"].items()
        }
    for word in ("items", "additionalProperties"):
        if word in schema and not isinstance(schema[word], _Part):
            schema[word] = _Part(schema[word], inside)
    return schema


def _both(word: str, first: Any, second: Any) -> Any:
    """The value of a word that holds what both say, or None when there is none."""
    if word in _STRICTER:
        return _STRICTER[word](first, second)
    if word == "required":
        return list(dict.fromkeys([*first, *second]))
    if word == "enum":
        others = {_key(each) for each in second}
        return [each for each in first if _key(each) in others]
    if word == "properties":
        shared = {
            name: _of_both(each, second[name])
            for name, each in first.items()
            if name in second
        }
        return {**first, **second, **shared}
    if word in ("items", "additionalProperties"):
        return _of_both(first, second)
    if word == "multipleOf" and all(
        float(each).is_integer() for each in (first, second)
    ):
        return math.lcm(int(first), int(second))
    if word == "type":
        return first  # `_merged` finds the shared ones
    return None


def _of_both(first: _Part, second: _Part) -> _Part:
    if first == second or second.schema is True or first.schema is False:
        return first
    if first.schema is True or second.schema is False:
        return second
    return _Part({"allOf": [first, second]}, frozenset())


def _key(value: Any) -> str:
    """The same text for equal values of JSON, in which 1 is 1.0 and is not true."""
    if _is_number(value) and float(value).is_integer():
        value = int(value)
    return json.dumps(value, sort_keys=True)


def _allows_null(schema: Mapping[str, Any]) -> bool:
    if "const" in schema:
        return schema["const"] is None
    if "enum" in schema and None not in schema["enum"]:
        return False
    return _NULL in schema or "null" in _types(schema) or not _types(schema)


def _may_be_null(schema: Mapping[str, Any]) -> bool:
    """Whether a schema names null as a value."""
    if "const" in schema:
        return False
    if "enum" in schema:
        return None in schema["enum"] and _allows_null(schema)
    return _NULL in schema or "null" in _types(schema)


def _bounds(
    schema: Mapping[str, Any],
) -> Tuple[Optional[_Bound], Optional[_Bound]]:
    """The two ends of the numbers of a schema."""
    low = [_Bound(schema["minimum"])] if "minimum" in schema else []
    if "exclusiveMinimum" in schema:
        low.append(_Bound(schema["exclusiveMinimum"], True))
    high = [_Bound(schema["maximum"])] if "maximum" in schema else []
    if "exclusiveMaximum" in schema:
        high.append(_Bound(schema["exclusiveMaximum"], True))
    return (
        max(low, default=None),
        min(high, key=lambda each: (each.at, not each.open), default=None),
    )


def _fits(value: Any, schema: Mapping[str, Any]) -> bool:
    """Whether a value that a schema names has its type, bounds and length."""
    if value is None:
        return _allows_null(schema)
    types = [each for each in _types(schema) if each in _TYPES]
    if types and not any(_TYPES[each](value) for each in types):
        return False
    if "enum" in schema and _key(value) not in map(_key, schema["enum"]):
        return False
    if _is_number(value):
        low, high = _bounds(schema)
        step = schema.get("multipleOf")
        return (
            (low is None or value > low.at or (value == low.at and not low.open))
            and (
                high is None or value < high.at or (value == high.at and not high.open)
            )
            and (step is None or Decimal(str(value)) % Decimal(str(step)) == 0)
        )
    for kind, least, most in _SIZES:
        if isinstance(value, kind):
            return bool(
                schema.get(least, 0) <= len(value) <= schema.get(most, len(value))
            )
    return True


def read_json_schema(schema: Mapping[str, Any], name: str) -> Kinds:
    """
    Writes the records that a JSON Schema describes.

    Args:
        schema: The schema, of any draft from 4 to 2020-12.
        name: The name of the kind of record.

    Returns:
        Kinds: The payload, and what was assumed.

    Raises:
        ValueError: If the schema is not of an object, or refers to another file.
    """
    return _with_fewer_levels(lambda deepest: _JsonSchema(schema, deepest).read(name))


# Avro

_EPOCH_MS = {"gen": "format_time", "format": "epoch_ms"}
_AVRO_TIMES: Dict[str, Any] = {
    # Fastavro and desflow's own codec take a date as text
    "date": {"gen": "format_time", "format": "%Y-%m-%d"},
    "timestamp-millis": _EPOCH_MS,
    "timestamp-micros": {"gen": "multiply", "args": [_EPOCH_MS, 1000]},
    "timestamp-nanos": {"gen": "multiply", "args": [_EPOCH_MS, 1000000]},
    "time-millis": {"gen": "expr", "expr": "ms % 86400000", "names": {"ms": _EPOCH_MS}},
    "time-micros": {
        "gen": "expr",
        "expr": "ms % 86400000 * 1000",
        "names": {"ms": _EPOCH_MS},
    },
}
_PRIMITIVES = frozenset(
    "null boolean int long float double bytes string fixed enum array map record".split()
)


class _Avro(_Reader):
    def __init__(self, deepest: int = _DEEPEST) -> None:
        super().__init__(deepest)
        self._named: Dict[str, Mapping[str, Any]] = {}

    def read(self, records: Iterable[Mapping[str, Any]]) -> Kinds:
        records = list(records)
        for each in records:
            self._learn(each, "")
        shorts = [
            str(each.get("name", "record")).rpartition(".")[2] for each in records
        ]
        for each, name in zip(records, shorts, strict=True):
            space = _space_of(each, "")
            if shorts.count(name) > 1 and space:
                name = f"{space}.{name}"
            self._place = name
            self.found.payloads[name] = self._record(each, (), space, ())
        return self._finish()

    def _learn(self, schema: Any, space: str) -> None:
        """Finds every named type, which can be used before or after its place."""
        if isinstance(schema, list):
            for each in schema:
                self._learn(each, space)
        elif isinstance(schema, Mapping):
            if "name" in schema and schema.get("type") in ("record", "enum", "fixed"):
                space = _space_of(schema, space)
                short = str(schema["name"]).rpartition(".")[2]
                self._named[f"{space}.{short}" if space else short] = schema
            for part in ("type", "items", "values"):
                self._learn(schema.get(part), space)
            for each in schema.get("fields", ()):
                self._learn(each.get("type"), space)

    def _record(
        self,
        schema: Mapping[str, Any],
        path: Tuple[str, ...],
        space: str,
        inside: Tuple[int, ...],
    ) -> Any:
        found = {}
        for each in schema["fields"]:
            name = each["name"]
            self._enter((*path, name))
            value = self._value(
                each["type"], (*path, name), space, (*inside, id(schema))
            )
            if value is not NOTHING:
                found[name] = value
        return _object(found)

    def _value(
        self, schema: Any, path: Tuple[str, ...], space: str, inside: Tuple[int, ...]
    ) -> Any:
        if isinstance(schema, list):
            return self._union(schema, path, space, inside)
        if isinstance(schema, str):
            if schema in _PRIMITIVES:
                return self._made({"type": schema}, path, space, inside)
            full = schema if "." in schema or not space else f"{space}.{schema}"
            found = self._named.get(full, self._named.get(schema))
            if found is None:
                raise ValueError(
                    f"the type {schema} of {'.'.join(path)} is not defined"
                )
            schema = found
        if not isinstance(schema.get("type"), str):
            return self._value(schema["type"], path, space, inside)
        if schema["type"] not in _PRIMITIVES:
            return self._value(schema["type"], path, space, inside)
        return self._made(schema, path, space, inside)

    def _union(
        self,
        schema: Sequence[Any],
        path: Tuple[str, ...],
        space: str,
        inside: Tuple[int, ...],
    ) -> Any:
        others = [each for each in schema if each not in ("null", {"type": "null"})]
        if not others:
            return self._made({"type": "null"}, path, space, inside)
        if len(others) > 1:
            self._ignore("the types of the union after the first", path)
        value = self._value(others[0], path, space, inside)
        null = len(others) < len(schema)
        if value is NOTHING:
            # Null is a value that the union allows
            return None if null else NOTHING
        return rated(value, {"null_rate": _RATE} if null else {})

    def _made(
        self,
        schema: Mapping[str, Any],
        path: Tuple[str, ...],
        space: str,
        inside: Tuple[int, ...],
    ) -> Any:
        kind, logical = schema["type"], schema.get("logicalType")
        form = str(logical).removeprefix("local-")
        if form in _AVRO_TIMES and kind in ("int", "long"):
            self._row(path, "time", "the time of the record")
            return _AVRO_TIMES[form]
        if logical == "uuid" and kind == "string":
            self._row(path, "UUID", "a new UUID")
            return {"gen": "uuid"}
        if logical == "decimal":
            return self._decimal(schema, path)
        if logical is not None:
            self._ignore(f"logicalType {logical}", path)
        if kind == "record":
            if id(schema) in inside:
                self._ignore("the part that holds itself", path)
                return NOTHING
            if len(path) > self._deepest:
                self._ignore(f"what is more than {self._deepest} levels deep", path)
                return NOTHING
            return self._record(schema, path, _space_of(schema, space), inside)
        if kind in ("array", "map"):
            return self._many(schema, path, space, inside)
        return self._plain(schema, path)

    def _plain(self, schema: Mapping[str, Any], path: Tuple[str, ...]) -> Any:
        kind = schema["type"]
        if kind == "enum":
            return self._one_of(path, schema["symbols"])
        if kind == "null":
            self._row(path, "constant", "null")
            return None
        if kind == "boolean":
            self._row(path, "true or false", "True 50%")
            return {"gen": "boolean"}
        if kind in ("bytes", "fixed"):
            self._row(path, str(kind), "not in the blueprint", "add it by hand")
            return NOTHING
        if kind == "string":
            return self._text(path)
        if kind in ("int", "long") and words_of(path[-1])[-1:] == ["id"]:
            self._row(path, "numbered identifier", "a counter from 1", "by its name")
            return {"gen": "sequence", "start": 1}
        return self._number(path, kind in ("int", "long"))

    def _decimal(self, schema: Mapping[str, Any], path: Tuple[str, ...]) -> Any:
        scale = schema.get("scale", 0)
        # With as many decimals as digits, every number is below 1
        high = min(_NUMBERS, 10 ** (schema.get("precision", 9) - scale) - 1) or 0.9
        note = "a number; a writer of Avro needs a decimal"
        self._row(path, "number", f"from 0 to {high}", note)
        return {"gen": "uniform", "low": 0, "high": high, "decimals": scale}

    def _many(
        self,
        schema: Mapping[str, Any],
        path: Tuple[str, ...],
        space: str,
        inside: Tuple[int, ...],
    ) -> Any:
        if schema["type"] == "map":
            self._row(path, "mapping", "the keys key_1 and key_2", "invented keys")
            names = ("key_1", "key_2")
            values = [
                self._value(schema["values"], (*path, name), space, inside)
                for name in names
            ]
            pairs = zip(names, values, strict=True)
            return {name: value for name, value in pairs if value is not NOTHING}
        self._row(path, "list", f"1 to {_ITEMS} items")
        item = self._value(schema["items"], (*path, "[]"), space, inside)
        if item is NOTHING:
            return []
        times = {"gen": "integer", "bounds": [1, _ITEMS]}
        return repeated(times, item)


def _space_of(schema: Mapping[str, Any], space: str) -> str:
    """The namespace of a named type, which a name with dots or the type around gives."""
    before, dot, _ = str(schema.get("name", "")).rpartition(".")
    return before if dot else str(schema.get("namespace", space))


def read_avro_schema(schema: Any) -> Kinds:
    """
    Writes the records that an Avro schema describes.

    Args:
        schema: The schema of a record, or a list with those of several.

    Returns:
        Kinds: The payload of each record, and what was assumed.

    Raises:
        ValueError: If a type is used and not defined.
    """
    records = schema if isinstance(schema, list) else [schema]
    return _with_fewer_levels(lambda deepest: _Avro(deepest).read(records))
