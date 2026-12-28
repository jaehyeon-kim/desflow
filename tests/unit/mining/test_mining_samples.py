"""`desflow payload`: a blueprint from sample records or a schema."""

import json
import random
import uuid
from datetime import date, datetime, timezone

import fastavro
import jsonschema
import pytest
from typer.testing import CliRunner

from desflow.blueprint.loader import read_plain
from desflow.cli import app
from desflow.connectors._schema_registry.avro import encode_standard
from desflow.mining import schemas
from desflow.mining.blueprint import simulate, to_yaml
from desflow.mining.report import table
from desflow.mining.samples import write_payload


def written(tmp_path, name, content, by=None):
    path = tmp_path / name
    path.write_text(content if isinstance(content, str) else json.dumps(content))
    return write_payload(path, by)


def made(found, count=200):
    """The payloads of the first records of a run."""
    return [dict(each.data) for each in activities(found)][:count]


def activities(found):
    # The records of a payload need no activity, and a log does
    model = read_plain(found.text)
    model["run"] = {"until": 300}
    return simulate(to_yaml(model), timezone.utc, 3).activities


def test_sample_records_give_a_task_for_each_kind(tmp_path):
    rng = random.Random(1)
    rows = []
    for number in range(400):
        rows.append(
            {
                "type": "click" if number % 4 else "Buy now",
                "id": f"e-{number:05d}",
                "page": rng.choice(["home", "cart"]),
                "note": f"private {rng.random()}",
            }
        )
        if rows[-1]["type"] == "Buy now":
            rows[-1]["amount"] = round(rng.uniform(1, 90), 2)
    text = "".join(json.dumps(row) + "\n" for row in rows)
    found = written(tmp_path, "events.jsonl", text, by="type")
    tasks = read_plain(found.text)["tasks"]
    assert tasks["choose"]["next"]["weights"] == {"buy_now": 100, "click": 300}
    assert tasks["buy_now"]["payload"]["type"] == "Buy now"
    assert "amount" not in tasks["click"]["payload"]
    assert "private" not in found.text
    records = made(found)
    assert {row["type"] for row in records} == {"click", "Buy now"}
    assert all(row["id"].startswith("e-") for row in records)


def test_one_record_is_not_copied(tmp_path):
    record = {
        "name": "Zoe Quinn",
        "status": "shipped",
        "total": 1234.56,
        "size": 2,
        "at": "2026-03-04T10:00:00Z",
        "lines": [{"sku": "AB-1234", "price": 19.99}],
    }
    found = written(tmp_path, "order.json", record)
    for value in ("Zoe", "shipped", "1234.56", "AB-1234", "19.99", "2026-03-04"):
        assert value not in found.text
    (row, *_) = made(found)
    assert row.keys() == record.keys() and row["lines"][0].keys() == {"sku", "price"}
    assert "fewer than 100" in found.notes[0]


def test_the_names_of_kinds_may_be_in_one_record_only(tmp_path):
    rows = [{"kind": "a", "x": 1}, {"kind": "b", "x": 2}]
    tasks = read_plain(written(tmp_path, "k.json", rows, by="kind").text)["tasks"]
    assert tasks["b"]["payload"]["kind"] == "b"


SCHEMA = {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "type": "object",
    "required": ["order_id", "state", "total", "lines", "customer", "seats", "code"],
    "properties": {
        "order_id": {"type": "string", "format": "uuid"},
        "state": {"enum": ["new", "paid", None]},
        "version": {"const": 3},
        "total": {"type": "number", "exclusiveMinimum": 0, "maximum": 50},
        "seats": {"type": "integer", "multipleOf": 4, "minimum": 5, "maximum": 21},
        "code": {"type": "string", "minLength": 3, "maxLength": 3},
        "placed_at": {"type": "string", "format": "date-time"},
        "day": {"type": "string", "format": "date"},
        "gift": {"type": ["string", "null"]},
        "paid": {"type": "boolean"},
        "customer": {"$ref": "#/$defs/person"},
        "lines": {
            "type": "array",
            "minItems": 2,
            "maxItems": 4,
            "items": {
                "allOf": [
                    {"type": "object", "properties": {"sku": {"type": "string"}}},
                    {"properties": {"n": {"type": "integer"}}, "required": ["n"]},
                ]
            },
        },
        "ship_to": {"oneOf": [{"type": "null"}, {"$ref": "#/$defs/place"}]},
    },
    "$defs": {
        "person": {
            "type": "object",
            "required": ["email"],
            "properties": {
                "email": {"type": "string", "format": "email"},
                "friend": {"$ref": "#/$defs/person"},
            },
        },
        "place": {"type": "object", "properties": {"city": {"type": "string"}}},
    },
}


def test_records_of_a_json_schema_are_valid(tmp_path):
    found = written(tmp_path, "order.json", SCHEMA)
    records = made(found)
    for record in records:
        jsonschema.validate(record, SCHEMA)
        # The library checks no format
        assert str(uuid.UUID(record["order_id"])) == record["order_id"]
        assert "@" in record["customer"]["email"]
        if "placed_at" in record:
            assert datetime.fromisoformat(record["placed_at"]).tzinfo is not None
        if "day" in record:
            assert date.fromisoformat(record["day"])
    assert len(records) == 200
    assert {row["state"] for row in records} == {"new", "paid", None}
    assert {row["seats"] for row in records} == {8, 12, 16, 20}
    assert any("gift" not in row for row in records)
    assert any(row.get("ship_to", 1) is None for row in records)
    assert any("holds itself of customer.friend" in note for note in found.notes)


@pytest.mark.parametrize(
    "schema, message",
    [
        ({"$schema": "x", "type": "string"}, "does not describe an object"),
        ({"properties": {"a": {"$ref": "other.json"}}}, "to another file"),
        ({"properties": {"a": {"$ref": "#/$defs/b"}}}, "names nothing"),
        (
            {"properties": {"a": {"type": "integer", "minimum": 3, "maximum": 2}}},
            "no whole number fits",
        ),
    ],
)
def test_a_schema_that_cannot_be_followed_is_refused(tmp_path, schema, message):
    with pytest.raises(ValueError, match=message):
        written(tmp_path, "s.json", schema)


def test_what_is_not_followed_is_named(tmp_path):
    schema = {"properties": {"zip": {"type": "string", "pattern": "^[0-9]{5}$"}}}
    assert "Not followed: pattern of zip." in written(tmp_path, "s.json", schema).notes


AVRO = {
    "type": "record",
    "name": "Order",
    "namespace": "shop",
    "fields": [
        {"name": "id", "type": "long"},
        {"name": "ref", "type": {"type": "string", "logicalType": "uuid"}},
        {
            "name": "state",
            "type": {"type": "enum", "name": "State", "symbols": ["A", "B"]},
        },
        {"name": "before", "type": ["null", "State"]},
        {"name": "day", "type": {"type": "int", "logicalType": "date"}},
        {"name": "at", "type": {"type": "long", "logicalType": "timestamp-micros"}},
        {"name": "clock", "type": {"type": "int", "logicalType": "time-millis"}},
        {"name": "score", "type": "double"},
        {"name": "ok", "type": "boolean"},
        {"name": "tags", "type": {"type": "array", "items": "string"}},
        {"name": "counts", "type": {"type": "map", "values": "int"}},
        {"name": "parent", "type": ["null", "Order"]},
        {
            "name": "place",
            "type": {
                "type": "record",
                "name": "Place",
                "fields": [{"name": "city", "type": "string"}],
            },
        },
    ],
}


def test_an_avro_writer_takes_the_records_of_an_avro_schema(tmp_path):
    parsed = fastavro.parse_schema(AVRO)
    records = made(written(tmp_path, "order.avsc", AVRO))
    for record in records:
        encode_standard(parsed, record)
    assert {row["state"] for row in records} == {"A", "B"}
    assert {row["parent"] for row in records} == {None}
    today = datetime.now(timezone.utc).date()
    assert abs((date.fromisoformat(records[0]["day"]) - today).days) <= 1


def test_bytes_and_decimals_of_avro_are_reported(tmp_path):
    fields = [
        {"name": "raw", "type": "bytes"},
        {
            "name": "price",
            "type": {
                "type": "bytes",
                "logicalType": "decimal",
                "precision": 6,
                "scale": 2,
            },
        },
    ]
    schema = {"type": "record", "name": "R", "fields": fields}
    found = written(tmp_path, "r.avsc", [schema, {**schema, "name": "S"}])
    tasks = read_plain(found.text)["tasks"]
    assert set(tasks) == {"choose", "r", "s"} and set(tasks["r"]["payload"]) == {
        "price"
    }
    notes = {row.name: row.notes for row in found.rows}
    assert "add it by hand" in notes["raw"][0] and "decimal" in notes["price"][0]


def test_the_command_writes_the_file_and_shows_each_field(tmp_path):
    path = tmp_path / "order.json"
    path.write_text(json.dumps([{"x": n % 3} for n in range(40)]))
    out = tmp_path / "out.yaml"
    arguments = ["payload", str(path), "--out", str(out)]
    result = CliRunner().invoke(app, arguments)
    assert result.exit_code == 0, result.output
    assert "| order | x | category |" in result.output and out.exists()
    again = CliRunner().invoke(app, arguments)
    assert again.exit_code == 2 and "--force" in again.output


@pytest.mark.parametrize(
    "name, content, options, message",
    [
        ("a.proto", "message A {}", [], "is not a file that is read here"),
        ("a.json", "{", [], "is not JSON"),
        ("a.json", "[]", [], "has no records"),
        ("a.json", "[1]", [], "must hold records"),
        ("a.avsc", "{}", [], "does not hold the Avro schema"),
        ("a.json", '{"properties": {}}', ["--by", "x"], "this file is a schema"),
        ("a.json", '[{"y": 1}]', ["--by", "x"], "has no text in x"),
    ],
)
def test_the_command_refuses(tmp_path, name, content, options, message):
    path = tmp_path / name
    path.write_text(content)
    out = ["--out", str(tmp_path / "out.yaml")]
    result = CliRunner().invoke(app, ["payload", str(path), *out, *options])
    assert result.exit_code == 2
    assert message in " ".join(result.output.replace("│", " ").split())


# Schemas whose records were once not valid

NODE = {
    "type": "object",
    "required": ["v", "next"],
    "properties": {
        "v": {"type": "integer"},
        "next": {"oneOf": [{"type": "null"}, {"$ref": "#/$defs/node"}]},
    },
}
BASE = {"type": "object", "properties": {"id": {"type": "string"}}, "required": ["id"]}
LINE = {
    "allOf": [{"$ref": "#/$defs/base"}],
    "properties": {"n": {"type": "integer"}},
    "required": ["n"],
}
ORDER = {
    "allOf": [{"$ref": "#/$defs/base"}],
    "properties": {"line": {"$ref": "#/$defs/line"}},
    "required": ["line"],
}
DEFS = {
    "node": NODE,
    "base": BASE,
    "line": LINE,
    "order": ORDER,
    "tens": {"type": "integer", "minimum": 50, "maximum": 60},
    "e": {"anyOf": [{"type": "integer"}, {"allOf": [{"$ref": "#/$defs/e"}]}]},
}


@pytest.mark.parametrize(
    "part",
    [
        # The bounds of numbers
        {"type": "number", "minimum": 0.001, "maximum": 0.004},
        {"type": "number", "minimum": 0.125, "maximum": 0.128},
        {"type": "number", "exclusiveMinimum": 0, "maximum": 0.005},
        {"type": "number", "minimum": 0, "exclusiveMaximum": 0.01},
        {"type": "number", "minimum": 5, "maximum": 5},
        {"type": "number", "minimum": 1e300, "maximum": 1.7e308},
        {"type": "number", "minimum": 1e9, "exclusiveMaximum": 1000000000.000001},
        {"type": "integer", "exclusiveMinimum": 0.5, "exclusiveMaximum": 1.5},
        {"type": "integer", "multipleOf": 200, "minimum": 1},
        {
            "type": "integer",
            "multipleOf": 3,
            "minimum": 9007199254740993,
            "maximum": 9007199254741100,
        },
        # Schemas that both hold
        {
            "allOf": [
                {"type": "integer", "minimum": 10, "maximum": 20},
                {"type": "number", "minimum": 5, "maximum": 15},
            ]
        },
        {"$ref": "#/$defs/tens", "minimum": 0},
        {"allOf": [{"enum": ["a", "b", "c"]}, {"enum": ["b", "c", "d"]}]},
        {
            "allOf": [
                {"type": "string", "minLength": 4},
                {"maxLength": 6, "minLength": 2},
            ]
        },
        {"allOf": [{"type": "integer", "multipleOf": 4}, {"multipleOf": 6}]},
        {
            "type": "object",
            "allOf": [
                {"properties": {"a": {"type": "integer", "minimum": 7}}},
                {"properties": {"a": {"maximum": 9}}, "required": ["a"]},
            ],
        },
        {"type": ["object", "null"], "allOf": [{"$ref": "#/$defs/base"}]},
        # Definitions that hold themselves, or are used twice
        {"$ref": "#/$defs/e"},
        {"$ref": "#/$defs/node"},
        {"$ref": "#/$defs/order"},
        # Values that are named
        {"enum": [{"gen": "uuid"}, [1, {"gen": "now"}], "x"]},
        {"type": "string", "enum": ["a", 1]},
        {"type": "integer", "enum": [1, 2, 30], "maximum": 10},
        {"type": ["string", "null"], "const": "a"},
        {"type": ["string", "null"], "enum": ["a", "b"]},
        {"type": "string", "nullable": True},
        {
            "type": "object",
            "required": ["k"],
            "additionalProperties": {"type": "integer"},
        },
    ],
)
def test_the_records_are_valid(tmp_path, part):
    schema = {"type": "object", "properties": {"x": part}, "required": ["x"]}
    schema["$defs"] = DEFS
    records = made(written(tmp_path, "s.json", schema))
    assert len(records) == 200
    for record in records:
        jsonschema.validate(record, schema)


def test_small_numbers_are_not_all_the_same(tmp_path):
    part = {"type": "number", "minimum": 0.001, "maximum": 0.004}
    found = written(tmp_path, "s.json", {"properties": {"x": part}})
    assert len({row["x"] for row in made(found) if "x" in row}) > 50


def test_an_open_bound_is_not_reached(tmp_path):
    part = {"type": "number", "exclusiveMinimum": 0, "exclusiveMaximum": 0.01}
    found = written(tmp_path, "s.json", {"properties": {"x": part}, "required": ["x"]})
    assert read_plain(found.text)["tasks"]["s"]["payload"]["x"] == {
        "gen": "uniform",
        "low": 0.0001,
        "high": 0.0099,
        "decimals": 4,
    }


@pytest.mark.parametrize(
    "root",
    [
        {"$defs": DEFS, "$ref": "#/$defs/base"},
        {"title": "A", "type": "object", "allOf": [BASE]},
        {"title": "A", "oneOf": [BASE]},
        {**BASE, "type": ["object", "null"]},
    ],
)
def test_a_schema_is_known_by_its_words(tmp_path, root):
    (record, *_) = made(written(tmp_path, "s.json", root))
    assert record.keys() == {"id"}


def test_a_record_with_a_word_of_a_schema_stays_a_record(tmp_path):
    rows = {"type": "sale", "anyOf": "x", "allOf": [1, 2], "$defs": {}}
    (record, *_) = made(written(tmp_path, "s.json", rows))
    assert record.keys() == rows.keys()


@pytest.mark.parametrize(
    "schema, note",
    [
        ({"required": ["a"]}, "the missing description of a"),
        ({"not": {}}, "not of the record"),
        ({"patternProperties": {"x": {}}}, "patternProperties of the record"),
        ({"minProperties": 1}, "minProperties of the record"),
        ({"maxProperties": 1}, "maxProperties of the record"),
        ({"propertyNames": {"maxLength": 3}}, "propertyNames of the record"),
        (
            {"unevaluatedProperties": {"type": "integer"}},
            "unevaluatedProperties of the record",
        ),
        (
            {"properties": {"a": {"type": "string", "contentEncoding": "base64"}}},
            "contentEncoding of a",
        ),
        (
            {"properties": {"a": {"type": ["integer", "string"]}}},
            "after the first of a",
        ),
        (
            {
                "properties": {
                    "a": {"type": "string", "format": "email", "maxLength": 9}
                }
            },
            "the length beside a format of a",
        ),
        (
            {"properties": {"a": {"type": "array", "items": [{"type": "integer"}]}}},
            "items as a list of a",
        ),
        (
            {"properties": {"a": {"allOf": [{"format": "email"}, {"format": "uri"}]}}},
            "one of the two values of format of a",
        ),
    ],
)
def test_each_word_that_is_not_followed_is_named(tmp_path, schema, note):
    schema = {"$schema": "x", "type": "object", "properties": {}, **schema}
    notes = written(tmp_path, "s.json", schema).notes
    assert any(note in each for each in notes), notes


@pytest.mark.parametrize(
    "part, message",
    [
        ({"type": "number", "minimum": 5, "maximum": 3}, "no number fits"),
        ({"type": "integer", "minimum": "3"}, "a value of the wrong type"),
        ({"type": "strnig"}, "not a type of JSON Schema"),
        ({"type": "array", "minItems": 5, "maxItems": 2}, "no list fits"),
        ({"type": "string", "minLength": 5, "maxLength": 2}, "no text fits"),
        ({"type": "integer", "enum": ["a"]}, "no value of the enum"),
        ({"type": "integer", "const": "a"}, "does not fit"),
        ({"allOf": [{"type": "integer"}, {"type": "string"}]}, "no value fits every"),
        (False, "no value is allowed"),
    ],
)
def test_a_part_that_no_value_fits_is_refused(tmp_path, part, message):
    schema = {"properties": {"x": part}, "required": ["x"]}
    with pytest.raises(ValueError, match=message):
        written(tmp_path, "s.json", schema)


def test_a_schema_that_is_malformed_is_refused(tmp_path):
    with pytest.raises(ValueError, match="a value of the wrong type"):
        written(
            tmp_path, "s.json", {"$schema": "x", "type": "object", "properties": []}
        )
    with pytest.raises(ValueError, match="refers only to itself"):
        written(tmp_path, "s.json", {"$ref": "#"})


def test_a_definition_that_is_only_itself_is_named(tmp_path):
    schema = {"properties": {"a": {"$ref": "#/$defs/a"}, "b": {"type": "integer"}}}
    schema["$defs"] = {"a": {"$ref": "#/$defs/a"}}
    found = written(tmp_path, "s.json", schema)
    assert any("holds itself of a" in note for note in found.notes)


def test_a_uuid_of_avro_is_written_for_a_text_only(tmp_path):
    kind = {"type": "fixed", "name": "U", "size": 16, "logicalType": "uuid"}
    fields = [{"name": "u", "type": kind}, {"name": "n", "type": "int"}]
    schema = {"type": "record", "name": "R", "fields": fields}
    found = written(tmp_path, "r.avsc", schema)
    assert "u" not in read_plain(found.text)["tasks"]["r"]["payload"]
    assert {row.name: row.written for row in found.rows}["u"] == "not in the blueprint"


def test_two_records_of_avro_with_one_short_name_are_both_written(tmp_path):
    schema = [
        {
            "type": "record",
            "name": "Event",
            "namespace": space,
            "fields": [{"name": field, "type": "int"}],
        }
        for space, field in (("sales", "price"), ("support", "wait"))
    ]
    found = written(tmp_path, "r.avsc", schema)
    fields = {key for each in made(found) for key in each}
    assert fields == {"price", "wait"}
    assert len({row.place for row in found.rows}) == 2


def test_a_schema_can_name_its_whole_records(tmp_path):
    ready = {"status": "ready", "n": 1}
    schema = {"$schema": "x", "type": "object", "const": ready}
    assert made(written(tmp_path, "s.json", schema))[0] == ready
    schema = {"$schema": "x", "type": "object", "enum": [ready, {"status": "no"}]}
    records = made(written(tmp_path, "s.json", schema))
    assert ready in records and {"status": "no"} in records


def test_a_value_that_a_schema_names_fits_inside_too(tmp_path):
    inside = {
        "type": "object",
        "required": ["n"],
        "properties": {"n": {"type": "integer"}, "of": {"items": {"maximum": 3}}},
        "additionalProperties": False,
        "enum": [{"n": "bad"}, {"n": 1}, {}, {"n": 2, "x": 1}, {"n": 3, "of": [9]}],
    }
    schema = {"required": ["a"], "properties": {"a": inside}}
    records = made(written(tmp_path, "s.json", schema))
    assert all(each == {"a": {"n": 1}} for each in records)


def test_a_part_of_all_of_keeps_what_it_allows_beside_its_own(tmp_path):
    closed = {"properties": {"a": {"type": "integer"}}, "additionalProperties": False}
    number = {"properties": {"b": {}}, "additionalProperties": {"type": "integer"}}
    more = {"properties": {"a": {}, "b": {"type": "string"}}, "required": ["a"]}
    schema = {"type": "object", "allOf": [closed, more]}
    records = made(written(tmp_path, "s.json", schema))
    assert all(each.keys() == {"a"} for each in records)
    schema = {"type": "object", "allOf": [number, {**more, "properties": {"a": {}}}]}
    assert isinstance(made(written(tmp_path, "s.json", schema))[0]["a"], int)
    schema = {"type": "object", "allOf": [closed, {**more, "required": ["b"]}]}
    with pytest.raises(ValueError, match="b is required, and no value is allowed"):
        written(tmp_path, "s.json", schema)


def test_a_number_and_its_text_are_not_one_kind(tmp_path):
    rows = [{"kind": 1, "x": 1}, {"kind": "1", "x": 2}]
    with pytest.raises(ValueError, match="has 1 as a text and as another type"):
        written(tmp_path, "k.json", rows, by="kind")


def test_the_row_of_a_decimal_shows_its_bounds(tmp_path):
    kind = {"type": "bytes", "logicalType": "decimal", "precision": 4, "scale": 4}
    schema = {"type": "record", "name": "R", "fields": [{"name": "p", "type": kind}]}
    assert written(tmp_path, "r.avsc", schema).rows[0].written == "from 0 to 0.9"


# Samples


def lines(rows):
    return "".join(json.dumps(row) + "\n" for row in rows)


def test_very_small_numbers_stay_above_0(tmp_path):
    rng = random.Random(1)
    rows = [{"x": rng.uniform(1e-9, 9e-9)} for _ in range(300)]
    values = {row["x"] for row in made(written(tmp_path, "s.jsonl", lines(rows)))}
    assert len(values) > 50 and 0 < min(values) and max(values) < 1e-8


def test_a_number_of_few_records_is_not_shown(tmp_path):
    found = written(tmp_path, "s.json", {"pin": 4821})
    assert found.rows[0].written == "too few cases to show"
    rows = [{"pin": each} for each in (4821, 17, 903, 5500, 64)]
    assert "mean 2261" in written(tmp_path, "s.json", rows).rows[0].written


def test_the_reader_is_told_of_a_far_number_and_of_times_that_become_one(tmp_path):
    rng = random.Random(2)
    rows = [
        {
            "score": 98765.4 if n == 7 else round(rng.random(), 3),
            "made": f"2026-01-{1 + n // 20:02d}T10:00:00Z",
            "due": f"2026-02-{1 + n // 20:02d}T10:00:00Z",
        }
        for n in range(400)
    ]
    found = written(tmp_path, "s.jsonl", lines(rows))
    notes = {row.name: " ".join(row.notes) for row in found.rows}
    assert "are drawn evenly from" in notes["score"] and "98765" not in notes["score"]
    assert any(note.startswith("made and due of s are all") for note in found.notes)


def test_a_line_break_does_not_end_a_row_of_the_table():
    assert table(("a", "b"), [("x\ny|z", 1)]).splitlines()[-1] == "| x y\\|z | 1 |"


def test_json_lines_may_begin_with_a_byte_order_mark(tmp_path):
    path = tmp_path / "s.jsonl"
    path.write_text('{"a": 1}\n', encoding="utf-8-sig")
    assert [row.name for row in write_payload(path).rows] == ["a"]


@pytest.mark.parametrize("nested", [False, True])
def test_a_schema_with_too_many_fields_is_read_twice_at_most(monkeypatch, nested):
    """A limit of depth that leaves out no field ends in the same way, so the next one
    is below the deepest field read."""
    counted = []
    real = schemas._Reader._enter
    monkeypatch.setattr(
        schemas._Reader, "_enter", lambda *given: counted.append(1) or real(*given)
    )
    fields = [{"name": f"f{n}", "type": "int"} for n in range(5001)]
    schema = {"type": "record", "name": "r", "fields": fields}
    if nested:
        inner = {**schema, "name": "inner"}
        schema = {**schema, "fields": [{"name": "deep", "type": inner}]}
    schemas.read_avro_schema(schema)
    assert len(counted) <= 2 * 5002
