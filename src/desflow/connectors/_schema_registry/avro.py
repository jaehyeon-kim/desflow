"""The Avro codec: schema strings, schemas with references, and record bytes."""

import io
import json
import math
from collections.abc import Callable, Iterable, Mapping
from datetime import datetime
from typing import Any

import fastavro

from desflow.connectors._schema_registry.errors import SerializationError

_INTEGER_RANGES = {"int": (-(2**31), 2**31 - 1), "long": (-(2**63), 2**63 - 1)}
# The other types whose values hold no number to check
_NO_INTEGERS = {
    "null",
    "boolean",
    "float",
    "double",
    "bytes",
    "string",
    "enum",
    "fixed",
}
# The types fastavro names by their `name` in a union's tuple notation.
_NAMED_TYPES = {"record", "enum", "fixed", "error"}
# The types of values that `_check_integers` has nothing to say about in a union
_NO_TUPLES = frozenset({str, int, float, bool, type(None), bytes, dict, list, datetime})
# The quick check of each schema in use, with the schema, by the schema's id. The
# schema is held so that no other object gets its id
_QUICK_CHECKS: dict[int, tuple[Any, Callable[[Any], bool]]] = {}
_MOST_QUICK_CHECKS = 100


def load_schema_str(schema_str: str) -> str:
    """Strips a schema string and wraps a bare primitive as a schema object.

    Args:
        schema_str (str): An Avro schema as JSON. A primitive may be written as
            `"string"`, which becomes `{"type":"string"}`.

    Returns:
        str: The schema string that the registry stores and the codec parses.
    """
    schema_str = schema_str.strip()
    if schema_str[:1] not in ("{", "["):
        schema_str = '{"type":' + schema_str + "}"
    return schema_str


def parse_writer_schema(
    schema_str: str,
    references: Iterable[Mapping[str, Any]],
    fetch_reference: Callable[[str, int], dict[str, Any]],
) -> Any:
    """Parses a schema together with the named schemas it references.

    Args:
        schema_str (str): The Avro schema as JSON.
        references (Iterable[Mapping[str, Any]]): The registry's `references` of the
            schema: dicts with `name`, `subject` and `version`.
        fetch_reference (Callable[[str, int], dict[str, Any]]): Returns the registry
            response for a subject and version, with `schema` and `references`.

    Returns:
        Any: The schema parsed by fastavro, which holds the schemas it references.
    """
    named_schemas: dict[str, Any] = {}
    _parse_references(references, fetch_reference, named_schemas, set())
    schema = json.loads(load_schema_str(schema_str))
    return fastavro.parse_schema(schema, named_schemas)


def _parse_references(
    references: Iterable[Mapping[str, Any]],
    fetch_reference: Callable[[str, int], dict[str, Any]],
    named_schemas: dict[str, Any],
    seen: set[tuple[str, int]],
) -> None:
    """Parses each referenced schema, depth first, into `named_schemas`."""
    for reference in references:
        key = (reference["subject"], reference["version"])
        if key in seen:
            # Two schemas can reference the same one; parsing it twice is an error.
            continue
        seen.add(key)
        response = fetch_reference(*key)
        _parse_references(
            response.get("references") or [], fetch_reference, named_schemas, seen
        )
        schema = json.loads(load_schema_str(response["schema"]))
        parsed = fastavro.parse_schema(schema, named_schemas)
        named_schemas.setdefault(reference["name"], parsed)


def _is_bytes_schema(parsed: Any) -> bool:
    """Tells whether a parsed schema is the primitive `bytes`, as confluent-kafka does."""
    return parsed == "bytes" or (
        isinstance(parsed, dict) and parsed.get("type") == "bytes"
    )


def encode(parsed: Any, record: Any) -> bytes:
    """Writes a record as Avro binary, with no framing, as confluent-kafka does.

    A key that the schema does not declare is dropped without an error, because
    `strict` is off. A fraction, or a number outside the range of its field, for an
    `int` or `long` field is refused. For a `bytes` schema the value is returned as it is, with no
    length prefix, and a `str` is encoded as UTF-8. `encode_standard` is the
    function for AWS Glue, which writes the length prefix.

    Args:
        parsed (Any): A schema from `parse_writer_schema`.
        record (Any): The value to write, usually a dict.

    Returns:
        bytes: The Avro binary encoding of the record.

    Raises:
        SerializationError: An `int` or `long` field holds a fraction, `nan` or
            infinity, or a whole number outside its range.
    """
    if _is_bytes_schema(parsed):
        return record if isinstance(record, bytes) else record.encode()
    return encode_standard(parsed, record)


def make_writer(parsed: Any) -> Callable[[bytes, Any], bytes]:
    """Returns a function that writes a prefix and what `encode` returns for a record.

    What depends only on the schema is found once here, and not for each record.

    Args:
        parsed (Any): A schema from `parse_writer_schema`.

    Returns:
        Callable[[bytes, Any], bytes]: The function. It takes the prefix and the
            record, and raises what `encode` raises.
    """
    if _is_bytes_schema(parsed):
        return lambda prefix, record: prefix + encode(parsed, record)
    named = parsed.get("__named_schemas", {}) if isinstance(parsed, dict) else {}
    write = fastavro.schemaless_writer
    # An array takes a tuple as its items, so only without one does the writer refuse
    # every tuple when the notation is off
    refuses = '"array"' not in json.dumps([parsed, named], default=str)
    passes = _made_check(parsed, named, tuples=not refuses)

    def with_tuples(prefix: bytes, record: Any) -> bytes:
        if not passes(record):
            _check_integers(parsed, record, named, "the value")
        buffer = io.BytesIO()
        buffer.write(prefix)
        # fastavro's `strict` options are off unless they are given
        write(buffer, parsed, record)
        return buffer.getvalue()

    def written(prefix: bytes, record: Any) -> bytes:
        """Encodes a record as Avro with the library `fastavro`."""
        if passes is _nothing_to_check or passes(record):
            buffer = io.BytesIO()
            buffer.write(prefix)
            try:
                write(buffer, parsed, record, disable_tuple_notation=True)
                return buffer.getvalue()
            except Exception:
                pass  # a tuple that names its branch, or a value to refuse
        _check_integers(parsed, record, named, "the value")
        buffer = io.BytesIO()
        buffer.write(prefix)
        write(buffer, parsed, record)
        return buffer.getvalue()

    return written if refuses else with_tuples


def encode_standard(parsed: Any, record: Any) -> bytes:
    """Writes a record as Avro binary for every schema, as the Avro specification says.

    A `bytes` schema is written with its length prefix, as aws-glue-schema-registry
    does. A key that the schema does not declare is dropped without an error. A
    fraction, or a number outside the range of its field, for an `int` or `long`
    field is refused.

    Args:
        parsed (Any): A schema from `parse_writer_schema`.
        record (Any): The value to write, usually a dict.

    Returns:
        bytes: The Avro binary encoding of the record.

    Raises:
        SerializationError: An `int` or `long` field holds a fraction, `nan` or
            infinity, or a whole number outside its range.
    """
    named = parsed.get("__named_schemas", {}) if isinstance(parsed, dict) else {}
    if not _quick_check(parsed, named)(record):
        _check_integers(parsed, record, named, "the value")
    buffer = io.BytesIO()
    fastavro.schemaless_writer(
        buffer, parsed, record, strict=False, strict_allow_default=False
    )
    return buffer.getvalue()


def _check_integers(schema: Any, value: Any, named: Mapping[str, Any], at: str) -> None:
    """Refuses a number that an `int` or `long` field would write as another number.

    `fastavro` writes 1.5 into a `long` field as 1, and 2**40 into an `int` field
    without an error. A whole float such as 3.0 is written as 3, as the Iceberg sink
    does. A union value in fastavro's tuple notation, such as `("int", 2)`, names its
    branch, and the writer does not check it, so it is checked against that branch.
    Any other union value is left to the writer, which refuses a value that no branch
    takes.

    Args:
        schema (Any): The parsed schema, or one part of it.
        value (Any): The value for that part.
        named (Mapping[str, Any]): The named schemas of the parsed schema.
        at (str): Where `value` sits, for the message.

    Raises:
        SerializationError: `value` is not a whole number in the range of the type.
    """
    if isinstance(schema, str) and schema in named:
        schema = named[schema]
    if isinstance(schema, list):
        branch = _named_branch(schema, value)
        if branch is not None:
            _check_integers(branch, value[1], named, at)
        return
    kind = schema.get("type") if isinstance(schema, dict) else schema
    if not isinstance(kind, str):
        return
    if kind in _INTEGER_RANGES:
        if isinstance(value, float) and not math.isfinite(value):
            raise SerializationError(
                f"{at} holds {value!r} for a field of the Avro type {kind}, "
                f"which an integer cannot hold"
            )
        if isinstance(value, float) and not value.is_integer():
            raise SerializationError(
                f"{at} holds {value!r} for a field of the Avro type {kind}, "
                f"which would lose its fraction"
            )
        low, high = _INTEGER_RANGES[kind]
        if isinstance(value, (int, float)) and not low <= value <= high:
            raise SerializationError(
                f"{at} holds {value!r}, outside the range of the Avro type {kind}"
            )
    elif kind == "record" and isinstance(value, Mapping):
        for field in schema["fields"]:
            if field["name"] in value:
                _check_integers(
                    field["type"],
                    value[field["name"]],
                    named,
                    f"field {field['name']!r}",
                )
    elif kind == "array" and isinstance(value, list):
        for item in value:
            _check_integers(schema["items"], item, named, at)
    elif kind == "map" and isinstance(value, Mapping):
        for item in value.values():
            _check_integers(schema["values"], item, named, at)


def _quick_check(parsed: Any, named: Mapping[str, Any]) -> Callable[[Any], bool]:
    """Returns the quick check of a schema, made at its first record.

    Args:
        parsed (Any): The parsed schema.
        named (Mapping[str, Any]): The named schemas of the parsed schema.

    Returns:
        Callable[[Any], bool]: Whether a value certainly passes `_check_integers`.
    """
    known = _QUICK_CHECKS.get(id(parsed))
    if known is None:
        if len(_QUICK_CHECKS) >= _MOST_QUICK_CHECKS:
            _QUICK_CHECKS.clear()
        known = _QUICK_CHECKS[id(parsed)] = (parsed, _made_check(parsed, named))
    return known[1]


def _nothing_to_check(value: Any) -> bool:
    """The check of a schema without a field that can hold a refused number."""
    return True


def _made_check(
    schema: Any,
    named: Mapping[str, Any],
    above: tuple[str, ...] = (),
    tuples: bool = True,
) -> Callable[[Any], bool]:
    """Returns a function that says whether a value certainly passes `_check_integers`.

    `_check_integers` visits every field of every record, which takes longer than the
    writer. This looks only at the fields that can hold a refused number. It says False
    when it is not sure.

    Args:
        schema (Any): The parsed schema, or one part of it.
        named (Mapping[str, Any]): The named schemas of the parsed schema.
        above (tuple[str, ...]): The named schemas that this part is in.
        tuples (bool): Whether to look for a tuple in a union. Without it, the writer
            has to refuse one.

    Returns:
        Callable[[Any], bool]: The function.
    """
    if isinstance(schema, str) and schema in named:
        if schema in above:  # a schema that holds itself
            return lambda value: False
        above = (*above, schema)
        schema = named[schema]
    if isinstance(schema, list):
        if not tuples:
            return _nothing_to_check
        return lambda value: type(value) in _NO_TUPLES
    kind = schema.get("type") if isinstance(schema, dict) else schema
    if kind in ("array", "map", "record"):
        if kind != "record":
            return lambda value: False
        if schema.get("name") in above:
            return lambda value: False
        above = (*above, str(schema.get("name")))
        integers, unions, others = [], False, []
        for field in schema["fields"]:
            name, of = field["name"], field["type"]
            inner = of.get("type") if isinstance(of, dict) else of
            if isinstance(of, list):
                unions = tuples
            elif isinstance(inner, str) and inner in _INTEGER_RANGES:
                integers.append((name, *_INTEGER_RANGES[inner]))
            elif not isinstance(inner, str) or inner not in _NO_INTEGERS:
                inside = _made_check(of, named, above, tuples)
                if inside is not _nothing_to_check:
                    others.append((name, inside))
        if not (integers or unions or others):
            return _nothing_to_check

        def record_passes(value: Any) -> bool:
            if type(value) is not dict:
                return False
            if unions and not _NO_TUPLES.issuperset(map(type, value.values())):
                return False
            for name, low, high in integers:
                number = value.get(name, 0)
                if type(number) is not int or not low <= number <= high:
                    return False
            for name, passes in others:
                if name in value and not passes(value[name]):
                    return False
            return True

        return record_passes
    if isinstance(kind, str) and kind in _INTEGER_RANGES:
        low, high = _INTEGER_RANGES[kind]
        return lambda value: type(value) is int and low <= value <= high
    return lambda value: isinstance(kind, str)


def _named_branch(union: list, value: Any) -> Any:
    """Returns the branch of a union that a value in tuple notation names.

    fastavro reads a two-item tuple for a union as the branch's name and the value,
    and writes the value with that branch. A named type is named by its full name,
    any other type by its type, as fastavro matches them.

    Args:
        union (list): The branches of the union.
        value (Any): The value for the union.

    Returns:
        Any: The branch `value` names, or None when `value` is not in tuple notation
            or names no branch, which the writer then refuses.
    """
    if not (isinstance(value, tuple) and len(value) == 2):
        return None
    for branch in union:
        kind = branch.get("type") if isinstance(branch, dict) else branch
        named_type = isinstance(kind, str) and kind in _NAMED_TYPES
        name = branch["name"] if named_type else kind
        if name == value[0]:
            return branch
    return None


def decode(parsed: Any, data: bytes | memoryview) -> Any:
    """Reads one record of Avro binary, with the writer schema as the reader schema.

    Args:
        parsed (Any): The writer's schema from `parse_writer_schema`.
        data (bytes | memoryview): The Avro binary, with no framing.

    Returns:
        Any: The record, a dict for a record schema. For a `bytes` schema, all of
            `data` as `bytes`, as confluent-kafka reads it. `decode_standard` is
            the function for AWS Glue, which reads the length prefix.
    """
    if _is_bytes_schema(parsed):
        return bytes(data)
    return decode_standard(parsed, data)


def decode_standard(parsed: Any, data: bytes | memoryview) -> Any:
    """Reads one record of Avro binary for every schema, as the Avro specification says.

    A `bytes` schema is read after its length prefix, as aws-glue-schema-registry
    does.

    Args:
        parsed (Any): The writer's schema from `parse_writer_schema`.
        data (bytes | memoryview): The Avro binary, with no framing.

    Returns:
        Any: The record, a dict for a record schema.
    """
    return fastavro.schemaless_reader(
        io.BytesIO(data), parsed, parsed, return_record_name=False
    )
