"""`flat_groups` gives the rows that `drop_reserved_keys` and `group_rows` give, or None for
a batch that it leaves to them."""

import copy
import json
import logging
from collections import Counter
from datetime import date, datetime

import pytest

pa = pytest.importorskip("pyarrow")

from desflow import JsonlStorageEgress  # noqa: E402
from desflow.connectors.egress._flat_rows import flat_groups  # noqa: E402
from desflow.connectors.egress.base import (  # noqa: E402
    BaseEgress,
    drop_reserved_keys,
    group_rows,
    parse_iso_columns,
    rows_table,
)
from desflow.connectors.egress.iceberg import (  # noqa: E402
    _flat_to_table,
    _rows_to_table,
    _time_columns,
)

NOW = "2026-01-01T00:00:01.500+00:00"


def _record(value, key="orders-1", stream_type="event", **more):
    return {
        "stream_type": stream_type,
        "sim_ts": 1.5,
        "timestamp": NOW,
        "key": key,
        "value": value,
        **more,
    }


FLAT = {
    "one set of keys": [_record({"x": i, "y": "a"}, f"k{i}") for i in range(3)],
    "a column that comes later": [
        _record({"x": 1}),
        _record({"y": 2.5, "x": 2}),
        _record({"z": None}),
    ],
    "an empty value": [_record({}), _record({"x": 1})],
    "a payload field named as a record field": [
        _record({"key": "mine", "x": 1}),
        _record({"x": 2}),
    ],
    "records with different fields": [
        _record({"x": 1}, task="pack"),
        _record({"y": 1}),
        _record({"task": "own"}, instance=3),
    ],
    "reserved keys": [
        _record({"__topic__": "orders", "x": 1}),
        _record({"x": 2, "__stream__": "s", "__topic__": "orders"}),
    ],
    "paths": [
        _record({"__path__": "b", "x": 1}),
        _record({"x": 2, "__topic__": "t"}),
        _record({"__path__": "a", "y": 3}),
        _record({"__path__": "", "x": 4}),
        _record({"__path__": None, "x": 5}),
        _record({"__path__": "b", "x": 6}),
    ],
    "one path": [_record({"__path__": "b", "x": 1}), _record({"__path__": "b"})],
    "telemetry between events": [
        _record(3, "load", "telemetry"),
        _record({"x": 1}),
        _record(None, "load", "telemetry"),
    ],
    "telemetry alone": [_record(3, "load", "telemetry")],
    "a preempted event": [
        _record({"status": "preempted", "usage_since": 3}),
        _record({"status": "finished", "x": [1, 2], "y": {"a": 1}}),
    ],
}

# Each of these holds something that only `group_rows` decides
LEFT = {
    "nothing": [],
    "a value that is no mapping": [_record({"x": 1}), _record(None)],
    "a field named value": [_record({"value": 1})],
    "a reading with a mapping": [_record({"__x__": 1}, "run", "telemetry")],
    "a path that is no text": [_record({"__path__": 5, "x": 1})],
    "a path that cannot be hashed": [_record({"__path__": ["a"], "x": 1})],
    "a key that is no text": [_record({1: 2})],
    "a reserved field of the record": [_record({"__a__": 1}, __a__=2)],
    "a record with no value": [{"stream_type": "event", "key": "a"}],
    "a record that is no dict": [object()],
}


def _by_rows(batch, sink, default):
    """The groups as `base.py` makes them."""
    return group_rows(
        drop_reserved_keys(batch, sink, keep=("__path__",)),
        None,
        default,
        sink.envelope,
        route_key="__path__",
        skipped=Counter(),
    )


def _sink(envelope=True):
    sink = BaseEgress()
    sink.envelope = envelope
    return sink


@pytest.mark.parametrize("envelope", [True, False])
@pytest.mark.parametrize("batch", FLAT.values(), ids=FLAT)
def test_the_rows_and_the_table_are_those_of_group_rows(batch, envelope, caplog):
    before = copy.deepcopy(batch)
    expected = _by_rows(batch, _sink(envelope), "all")
    warnings = [record.getMessage() for record in caplog.records]
    caplog.clear()
    sink = _sink(envelope)
    groups = flat_groups(batch, sink, "all", "__path__")
    assert [record.getMessage() for record in caplog.records] == warnings
    assert groups is not None
    assert list(groups) == list(expected)
    for target, rows in expected.items():
        flat = groups[target]
        assert len(flat) == len(rows)
        # The text also compares the order of the keys
        assert json.dumps(flat.rows()) == json.dumps(rows)
        assert flat.table(pa).equals(rows_table(rows, pa), check_metadata=True)
    caplog.clear()
    flat_groups(batch, sink, "all", "__path__")
    assert not caplog.records  # each key is warned about once
    assert batch == before  # other sinks hold the same records


@pytest.mark.parametrize("batch", LEFT.values(), ids=LEFT)
def test_a_batch_that_needs_a_decision_for_each_record_is_left(batch):
    assert flat_groups(batch, _sink(), "all", "__path__") is None


def test_an_event_with_no_destination_and_a_label_without_the_envelope_are_left():
    routed, bare = _record({"__path__": "a"}), _record({"x": 1})
    assert flat_groups([routed, bare], _sink(), None, "__path__") is None
    assert flat_groups([bare], _sink(), None, "__path__") is None
    assert list(flat_groups([routed], _sink(), None, "__path__")) == ["a"]
    label = _record({"x": 1}, stream_type="label")
    assert flat_groups([label], _sink(envelope=False), "all", "__path__") is None
    assert flat_groups([label], _sink(), "all", "__path__") is not None


SCHEMA = pa.schema(
    [
        ("key", pa.large_string()),
        ("missing", pa.float64()),
        ("whole", pa.int64()),
        ("small", pa.int32()),
        ("number", pa.float64()),
        ("timestamp", pa.timestamp("us")),
        ("zoned", pa.timestamp("us", "UTC")),
        ("day", pa.date32()),
        ("nested", pa.struct([("a", pa.int64()), ("b", pa.large_list(pa.int64()))])),
    ]
)


def _iceberg_rows(**change):
    first = {
        "whole": 1,
        "small": 2.0,
        "number": 3,
        "zoned": "2026-01-01T10:00:00+10:00",
        "day": "2026-01-02",
        "nested": {"a": 1, "b": [1, 2]},
        "left_out": "x",
    }
    second = {
        "whole": None,
        "small": 4,
        "number": 2.5,
        "zoned": datetime(2026, 1, 1),
        "day": date(2026, 1, 3),
        "nested": None,
    }
    return [_record({**first, **change}), _record(second), _record({"whole": 7})]


@pytest.mark.parametrize("inferred", [True, False])
@pytest.mark.parametrize("small", [2, 2.0])
def test_the_iceberg_table_is_that_of_the_rows(inferred, small):
    batch = _iceberg_rows(small=small)
    if inferred:  # a mix of texts and dates has no type to infer
        for record in batch:
            for name in ("zoned", "day"):
                record["value"].pop(name, None)
    flat = flat_groups(batch, _sink(), "all", "__path__")["all"]
    rows = parse_iso_columns(flat.rows(), _time_columns(SCHEMA, pa))
    built = _flat_to_table(flat, SCHEMA, inferred, pa)
    assert built.equals(_rows_to_table(rows, SCHEMA, pa), check_metadata=True)


@pytest.mark.parametrize(
    "change",
    [
        {"whole": 1.5},
        {"small": float("nan")},
        {"nested": {"a": 1.5, "b": []}},
        {"nested": {"a": 1, "b": [0.5]}},
        {"whole": "text"},
        {"small": 2**40},
        {"day": "no day"},
    ],
)
def test_a_value_that_does_not_fit_is_left_to_the_rows(change):
    flat = flat_groups(_iceberg_rows(**change), _sink(), "all", "__path__")["all"]
    assert _flat_to_table(flat, SCHEMA, False, pa) is None
    rows = parse_iso_columns(flat.rows(), _time_columns(SCHEMA, pa))
    with pytest.raises((pa.ArrowException, ValueError, TypeError, OverflowError)):
        _rows_to_table(rows, SCHEMA, pa)


def test_jsonl_lines_are_the_same_with_and_without_a_router(tmp_path, caplog):
    """A router makes the sink write row by row through `group_rows`."""
    from pyarrow import fs

    from desflow.connectors.egress.base import default_row

    caplog.set_level(logging.ERROR)
    batch = [r for name in FLAT for r in FLAT[name] if "__path__" not in str(r)]
    plain = JsonlStorageEgress(default_path=str(tmp_path / "plain" / "a.jsonl"))
    routed = JsonlStorageEgress(path_router=lambda _: str(tmp_path / "routed" / "a"))
    plain.filesystem = routed.filesystem = fs.LocalFileSystem()
    assert plain._write_batch(batch) == 1
    clean = drop_reserved_keys(batch, _sink())
    assert routed._write_batch([r for r in map(default_row, clean) if r]) == 1
    (one,), (two,) = (list((tmp_path / n).iterdir()) for n in ("plain", "routed"))
    assert one.read_bytes() == two.read_bytes()
    assert one.read_bytes().endswith(b"}\n")


def test_events_with_no_value_and_no_envelope_stay_empty_rows():
    groups = flat_groups([_record({})] * 3, _sink(False), "all", "__path__")
    assert groups is not None
    (flat,) = groups.values()
    flat.keep_columns()
    assert len(flat) == 3 and flat.rows() == [{}, {}, {}]
