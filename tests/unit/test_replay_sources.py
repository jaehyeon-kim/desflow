"""A replay's other sources, `fraction`, and what follows its last row."""

import logging
from datetime import datetime, timezone
from decimal import Decimal

import numpy as np
import pytest

from desflow import Row, SimulationContext, read_trace, replay_rows
from desflow.analysis.runner import replicate
from desflow.blueprint.build import check
from desflow.blueprint.loader import BlueprintError
from desflow.connectors.egress.memory import InMemoryEgress
from desflow.core import replay

ROWS = [{"time": 1, "sku": "a"}, {"time": 2, "sku": "b"}, {"time": 4, "sku": "c"}]

MODEL = """
simulation: {{sim_id: Shop, factor: 0, random_seed: 7{extra}}}
arrivals:
  orders:
    replay: {replay}
{beside}
    attributes: {{sku: none}}
    spawn: pack
tasks:
  pack:
    service_time: 0
    payload: {{event_type: packed, sku: {{gen: attr, name: sku}}}}
"""


def _yaml(tmp_path, replay_text, beside="", extra=""):
    (tmp_path / "rows.csv").write_text("time,sku\n1,a\n2,b\n4,c\n")
    path = tmp_path / "model.yaml"
    path.write_text(MODEL.format(replay=replay_text, beside=beside, extra=extra))
    return path


def _packed(context, until):
    """The time and the sku of each order the run packs."""
    sink = InMemoryEgress()
    context.add_egress(sink)
    context.run(until=until)
    return [
        (row["sim_ts"], row["sku"])
        for row in sink.table().to_pylist()
        if row.get("event_type") == "packed"
    ]


def _builder(source=None, **settings):
    context = SimulationContext("Shop", factor=0, random_seed=7)
    context.add_arrival_replay(
        "orders", source, attributes={"sku": "none"}, spawn="pack", **settings
    )

    @context.task(service_time=0)
    def pack(instance, entity):
        return {"event_type": "packed", "sku": entity.attributes["sku"]}

    return context


def test_a_loop_starts_the_rows_again_after_their_span_and_mean_gap(tmp_path):
    """The rows span 3 s with a mean gap of 1.5 s, so each pass is 4.5 s later."""
    expected = [
        (1.0, "a"),
        (2.0, "b"),
        (4.0, "c"),
        (5.5, "a"),
        (6.5, "b"),
        (8.5, "c"),
        (10.0, "a"),
        (11.0, "b"),
    ]
    path = _yaml(tmp_path, "{path: rows.csv, on_end: loop}")
    assert _packed(SimulationContext.from_yaml(path), 12) == expected
    assert _packed(_builder(ROWS, on_end="loop"), 12) == expected
    rows = replay_rows(read_trace(ROWS), loop=True)
    assert [(row.time, row.fields["sku"]) for row, _ in zip(rows, range(8))] == expected


@pytest.mark.parametrize("rows", [[], ROWS[:1], [{"time": 3}, {"time": 3}]])
def test_a_loop_needs_rows_at_different_times(rows):
    with pytest.raises(ValueError, match="orders.*a loop needs two rows or more"):
        _builder(rows, on_end="loop").run(until=5)


def test_a_loop_with_no_end_is_warned_about(tmp_path, caplog):
    path = _yaml(tmp_path, "{path: rows.csv, on_end: loop}")
    with caplog.at_level(logging.WARNING):
        check(path)
    assert "orders" in caplog.text and "max_events" in caplog.text


def test_a_fraction_keeps_a_share_of_the_rows_and_changes_no_other_draw():
    """The rows that stay carry the draws of a run of those rows alone."""
    rows = [{"time": t, "sku": t} for t in range(1, 2001)]

    def run(source, **settings):
        context = SimulationContext("Shop", factor=0, random_seed=7)
        context.add_arrival_replay("orders", source, spawn="pack", **settings)
        context.add_service("pack", "exponential", rate=5)
        found = []

        @context.task(service_id="pack")
        def pack(instance, entity):
            found.append((entity.attributes["sku"], context.env.now))
            return {}

        context.run(until=3000)
        return found

    kept = run(rows, fraction=0.3)
    assert 520 < len(kept) < 680
    assert run(rows, fraction=0.3) == kept
    assert run([rows[sku - 1] for sku, _ in sorted(kept)]) == kept


def test_each_pass_of_a_loop_draws_its_fraction_again():
    rows = [Row(float(t), t, {}) for t in range(100)]
    given = replay_rows(
        rows, fraction=0.5, generator=np.random.default_rng(1), loop=True
    )
    passes = {0: set(), 1: set()}
    for row in given:
        number, at = divmod(row.time, 100)
        if number > 1:
            break
        passes[number].add(at)
    assert 30 < len(passes[0]) < 70 and 30 < len(passes[1]) < 70
    assert passes[0] != passes[1]


def test_a_switch_goes_on_with_the_distribution_from_the_last_row(tmp_path, caplog):
    expected = [(1.0, "a"), (2.0, "b"), (4.0, "c"), (7.0, "none"), (10.0, "none")]
    beside = "    dist: constant\n    value: 3"
    path = _yaml(tmp_path, "{path: rows.csv, on_end: switch}", beside)
    with caplog.at_level(logging.INFO, logger="desflow.builder.context"):
        assert _packed(SimulationContext.from_yaml(path), 12) == expected
    assert "replayed its last row at 4 s; it goes on with its dist." in caplog.text
    dist = {"dist": "constant", "value": 3}
    assert _packed(_builder(ROWS, on_end="switch", dist=dist), 12) == expected


def test_a_switch_counts_from_the_last_row_when_that_row_is_left_out():
    dist = {"dist": "constant", "value": 3}
    context = _builder(ROWS, on_end="switch", dist=dist, fraction=1e-9)
    assert _packed(context, 12) == [(7.0, "none"), (10.0, "none")]


def test_a_live_change_of_the_rate_holds_after_the_switch():
    context = _builder(
        ROWS, on_end="switch", dist={"dist": "exponential", "rate": 0.001}
    )
    context.add_step(3, "Shop.arrival.orders.rate", 1000)
    assert len(_packed(context, 5)) > 500


def test_messages_that_come_before_the_last_row_wait_for_the_switch():
    from tests.unit.test_stream_arrivals import Messages

    context = SimulationContext("Shop", factor=0.1, random_seed=7, strict=False)
    context.add_ingress(Messages({"sku": "m1"}, {"sku": "m2"}))
    context.add_arrival_replay(
        "orders", ROWS, on_end="switch", stream={}, spawn="pack", fraction=1
    )

    @context.task(service_time=0)
    def pack(instance, entity):
        return {"event_type": "packed", "sku": entity.attributes["sku"]}

    found = _packed(context, 8)
    assert [sku for _, sku in found] == ["a", "b", "c", "m1", "m2"]
    assert all(4 <= at < 4.5 for at, _ in found[3:])


def test_explain_shows_a_switch_as_one_node_with_no_rate(tmp_path):
    from desflow.explain.arrivals import arrival_results
    from desflow.explain.graph import build_graph

    beside = "    dist: constant\n    value: 3"
    path = _yaml(tmp_path, "{path: rows.csv, on_end: switch}", beside)
    graph = build_graph(SimulationContext.from_yaml(path))
    nodes = [node for node in graph.nodes if node.kind == "arrival"]
    assert [(node.label, node.distribution) for node in nodes] == [("orders", None)]
    [result] = arrival_results(graph)
    assert "replayed rows" in result.reason


@pytest.mark.parametrize(
    "replay_text, beside, message",
    [
        ("{}", "", "a replay reads a path or a query, and neither is given"),
        ("{path: rows.csv, query: q, dsn: d}", "", "a path or a query, not both"),
        ("{query: SELECT 1}", "", "query and dsn go together"),
        ("{path: rows.csv, dsn: d}", "", "query and dsn go together"),
        ("{query: q, dsn: d, filesystem: {type: s3}}", "", "needs the path of a file"),
        ("{path: rows.csv, filesystem: {type: ftp}}", "", "Unknown filesystem type"),
        ("{path: rows.csv, fraction: 0}", "", "fraction is above 0 and at most 1"),
        ("{path: rows.csv, fraction: 1.5}", "", "fraction is above 0 and at most 1"),
        ("{path: rows.csv, on_end: switch}", "", "write one of them beside replay"),
        (
            "{path: rows.csv}",
            "    dist: constant\n    value: 3",
            "not dist and replay; to go on with the other after the last row, give "
            "replay on_end: switch",
        ),
        (
            "{path: rows.csv, on_end: switch}",
            "    dist: constant\n    value: 3\n    key: {gen: attr, name: order}",
            "reads attribute 'order', which an entity with no row or message does not",
        ),
    ],
)
def test_malformed_replays_are_refused_at_load(tmp_path, replay_text, beside, message):
    path = _yaml(tmp_path, replay_text, beside)
    with pytest.raises(BlueprintError) as refused:
        SimulationContext.from_yaml(path)
    assert message in str(refused.value)
    assert f"{path}:" in str(refused.value)


@pytest.mark.parametrize(
    "settings, message",
    [
        ({}, "neither is given"),
        ({"source": ROWS, "query": "q", "dsn": "d"}, "not both"),
        ({"source": ROWS, "filesystem": {"type": "s3"}}, "needs the path of a file"),
        ({"source": ROWS, "fraction": True}, "fraction is above 0"),
        ({"source": ROWS, "on_end": "again"}, "on_end must be stop, loop or switch"),
        ({"source": ROWS, "on_end": "switch"}, "it needs one of them"),
        ({"source": ROWS, "stream": {}}, "no other on_end takes one"),
        (
            {"source": ROWS, "on_end": "switch", "stream": {"on_late": "drop"}},
            "they need time",
        ),
    ],
)
def test_malformed_replays_are_refused_by_the_builder(settings, message):
    with pytest.raises(ValueError, match=message):
        _builder(**settings)


def test_replay_rows_refuses_a_fraction_with_nothing_to_draw_from():
    with pytest.raises(ValueError, match="needs a generator"):
        replay_rows([], fraction=0.5)


def test_a_file_on_a_filesystem_gives_the_rows_of_the_local_file(tmp_path):
    fs = pytest.importorskip("pyarrow.fs")
    import pyarrow as pa
    import pyarrow.parquet as pq

    store = fs.SubTreeFileSystem(str(tmp_path), fs.LocalFileSystem())
    (tmp_path / "rows.csv").write_bytes(
        "time,sku\r\n1,a\r\n2,b\r\n".encode("utf-8-sig")
    )
    pq.write_table(pa.Table.from_pylist(ROWS[:2]), tmp_path / "rows.parquet")
    for name in ("rows.csv", "rows.parquet"):
        rows = read_trace(name, filesystem=store)
        assert rows == read_trace(tmp_path / name)
        assert [row.time for row in rows] == [1.0, 2.0]
    with pytest.raises(ValueError, match="'orders' replays gone.csv: the file could"):
        _builder("gone.csv", filesystem=store).run(until=3)


def test_a_local_filesystem_reads_beside_the_blueprint(tmp_path):
    pytest.importorskip("pyarrow")
    path = _yaml(tmp_path, "{path: rows.csv, filesystem: {type: local}}")
    assert len(_packed(SimulationContext.from_yaml(path), 5)) == 3


def _query_model():
    """A builder model whose orders come from a query; at the top of the module, so
    worker processes can import it."""
    return _builder(query="SELECT time, sku FROM orders ORDER BY time", dsn="d")


@pytest.mark.parametrize("workers", [1, 2])
def test_every_replication_replays_the_rows_read_once(monkeypatch, workers):
    """The table gains a row at each read, and a worker process cannot read it."""
    reads = []

    def read(query, dsn):
        reads.append(query)
        return ROWS + [{"time": 4 + len(reads), "sku": "late"}]

    monkeypatch.setattr(replay, "_query_records", read)
    result = replicate(
        _query_model,
        n=4,
        seed=1,
        until=20,
        workers=workers,
        measures=["tasks.pack.finished"],
    )
    assert result.values["tasks.pack.finished"] == [4.0] * 4
    assert len(reads) == 1
    # A later study reads the table again
    replicate(_query_model, n=2, seed=1, until=20, measures=["tasks.pack.finished"])
    assert len(reads) == 2


def test_text_of_a_query_stays_text(monkeypatch):
    rows = [{"time": 1, "sku": "00123"}, {"time": 2, "sku": "1e5"}]
    monkeypatch.setattr(replay, "_query_records", lambda query, dsn: rows)
    found = replay.read_trace(query="SELECT", dsn="d")
    assert [row.fields["sku"] for row in found] == ["00123", "1e5"]
    # A file has no type for a column of text, so a list and a CSV file read numbers
    assert [row.fields["sku"] for row in replay.read_trace(rows)] == [123, 1e5]


def test_a_query_that_cannot_run_is_refused_without_its_password():
    pytest.importorskip("asyncpg")
    for dsn in (
        "postgresql://user:s3cret@127.0.0.1:1/shop",
        "postgresql://user:s3/cret@127.0.0.1/shop",
        "s3cret",
    ):
        with pytest.raises(ValueError, match="orders.*could not be read") as refused:
            _builder(query="SELECT 1 AS time", dsn=dsn).run(until=3)
        assert "cret" not in str(refused.value)


def test_values_of_a_query_are_ones_a_record_can_carry():
    pytest.importorskip("asyncpg")
    from uuid import UUID

    from desflow.connectors._postgres import _plain

    at = datetime(2026, 1, 1, tzinfo=timezone.utc)
    given = [Decimal("1.5"), UUID(int=1), at, None, "x"]
    assert [_plain(value) for value in given] == [1.5, str(UUID(int=1)), at, None, "x"]
