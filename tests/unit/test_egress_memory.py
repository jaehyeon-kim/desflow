"""`InMemoryEgress`: the tables it returns after a run, and the YAML refusal.

The shared sink tests cover the rest: a sink without its extra
(`test_egress_storage.py`), the libraries it loads before the run (the same file),
and a second run of every regression model (`test_connector_second_run.py`).
"""

import textwrap

import pyarrow as pa
import pytest
from typer.testing import CliRunner

from desflow import DynamicRealtimeEnvironment, InMemoryEgress, SimulationContext
from desflow.cli import app as cli

SHOP = """\
simulation: {sim_id: Shop, factor: 0, random_seed: 7}
resources:
  packers: {current_cap: 1, max_cap: 1}
services:
  packing: {dist: constant, value: 2}
arrivals:
  orders: {dist: constant, value: 5, spawn: pack_order}
tasks:
  pack_order:
    service: packing
    resource: packers
    payload: {event_type: packed}
stats: {level: minimal, interval: 10}
run: {until: 21}
"""

REFUSAL = (
    "InMemoryEgress keeps the records in the Python program that runs the model, so "
    "a blueprint cannot name it: desflow run has no program to hand them to. Remove "
    "this entry, load the blueprint in Python with SimulationContext.from_yaml(path), then attach "
    "the sink with add_egress(InMemoryEgress())"
)


def _shop(tmp_path, text=SHOP):
    path = tmp_path / "shop.yaml"
    path.write_text(text, encoding="utf-8")
    return path


def _event(value, key="orders-1"):
    return {
        "stream_type": "event",
        "sim_ts": 1.0,
        "timestamp": "2026-01-01T00:00:01.000+00:00",
        "key": key,
        "value": value,
    }


def _telemetry(value, path_id="Shop.stats.resources.packers.in_use"):
    return {
        "stream_type": "telemetry",
        "sim_ts": 1.0,
        "timestamp": "2026-01-01T00:00:01.000+00:00",
        "path_id": path_id,
        "value": value,
    }


def test_a_yaml_model_with_the_sink_added_gives_an_events_and_a_telemetry_table(
    tmp_path,
):
    """`from_yaml()` then `add_egress()` runs the blueprint into the sink: each event
    is a flat row with its payload as columns, and each statistic keeps its `value`,
    as a double."""
    sink = InMemoryEgress()
    app = SimulationContext.from_yaml(str(_shop(tmp_path))).add_egress(sink)
    app.run()
    tables = sink.tables()
    assert sorted(tables) == ["events", "telemetry"]
    events = tables["events"]
    assert "value" not in events.column_names
    finished = [row for row in events.to_pylist() if row["event_type"] == "packed"]
    # Orders arrive at 5, 10, 15 and 20 and take 2 seconds, so three finish by 21
    assert [row["key"] for row in finished] == ["orders-1", "orders-2", "orders-3"]
    assert events.schema.field("timestamp").type == pa.string()
    telemetry = sink.table("telemetry")
    assert telemetry.schema.field("value").type == pa.float64()
    assert "Shop.stats.resources.packers.in_use" in telemetry["path_id"].to_pylist()


def test_a_low_level_run_fills_the_sink(tmp_path):
    """`setup_egress` takes the sink as it takes any other."""
    sink = InMemoryEgress()
    env = DynamicRealtimeEnvironment(factor=0)
    env.setup_egress([sink])

    def orders():
        for number in range(3):
            yield env.timeout(1)
            env.publish_event(f"orders-{number}", {"order_id": number}, "pack", number)

    env.process(orders())
    try:
        env.run(until=5)
    finally:
        env.teardown()
    assert sink.table()["order_id"].to_pylist() == [0, 1, 2]


def test_a_key_that_first_appears_later_gets_its_column():
    """The columns come from every row of every batch, so a key the first batch lacks
    gets a column that holds null in the rows without it."""
    sink = InMemoryEgress()
    sink._keep([_event({"order_id": 1})])
    sink._keep([_event({"order_id": 2, "coupon": "SAVE"})])
    events = sink.table("events")
    assert events["order_id"].to_pylist() == [1, 2]
    assert events["coupon"].to_pylist() == [None, "SAVE"]


def test_envelope_false_keeps_the_value_alone_and_skips_a_value_not_a_mapping(caplog):
    sink = InMemoryEgress()
    sink.envelope = False
    sink._keep([_event({"order_id": 1}), _event(7)])
    assert sink.table("events").to_pylist() == [{"order_id": 1}]
    assert "1 had a value that is not a mapping" in caplog.text


def test_labels_go_to_their_own_table(tmp_path):
    """A sink added with `when="labels"` receives only the ground-truth records."""
    labels = InMemoryEgress()
    shop = SHOP.replace(
        "run: {until: 21}",
        "scenario:\n"
        "  - at: 6\n"
        "    path: Shop.resources.packers.current_cap\n"
        "    value: 1\n"
        "    record: {fault: none}\n"
        "run: {until: 21}",
    )
    app = SimulationContext.from_yaml(str(_shop(tmp_path, shop)))
    app.add_egress(labels, when="labels").run()
    assert list(labels.tables()) == ["labels"]
    [row] = labels.table("labels").to_pylist()
    assert row["stream_type"] == "label" and row["label"] == {"fault": "none"}


def test_a_reserved_key_is_dropped():
    sink = InMemoryEgress()
    sink._keep([_event({"order_id": 1, "__table__": "orders"})])
    assert sink.table("events").column_names[-1] == "order_id"


def test_an_empty_destination_gives_an_empty_table_and_an_unknown_one_is_refused():
    sink = InMemoryEgress()
    assert sink.table("events").num_rows == 0 and sink.tables() == {}
    with pytest.raises(ValueError, match="no destination 'event'. Use one of events"):
        sink.table("event")


@pytest.mark.parametrize(
    "run, path_id",
    [
        ("run: {until: 21, steps: true}", "system.simulation.step"),
        ("run: {until: 21, segments: {every: 10}}", "system.simulation.segment"),
    ],
    ids=["steps", "segments"],
)
def test_step_and_segment_readings_are_kept_apart_from_the_statistics(
    tmp_path, run, path_id
):
    """A reading of `run.steps` or `run.segments` has a mapping as its `value`, so it
    is kept in `steps`, and the `telemetry` table of a model with statistics still
    holds a double `value`."""
    sink = InMemoryEgress()
    shop = SHOP.replace("run: {until: 21}", run)
    app = SimulationContext.from_yaml(str(_shop(tmp_path, shop))).add_egress(sink)
    app.run()
    assert sorted(sink.tables()) == ["events", "steps", "telemetry"]
    telemetry = sink.table("telemetry")
    assert telemetry.schema.field("value").type == pa.float64()
    assert path_id not in telemetry["path_id"].to_pylist()
    steps = sink.table("steps")
    assert set(steps["path_id"].to_pylist()) == {path_id}
    assert pa.types.is_struct(steps.schema.field("value").type)


def test_a_number_and_a_mapping_in_one_value_column_are_refused():
    """A telemetry value of the model's own that is a mapping cannot share the
    statistics' column; the message does not advise routing, which this sink
    cannot do."""
    sink = InMemoryEgress()
    sink._keep([_telemetry(1.0), _telemetry({"now": 1.0}, "Shop.custom")])
    with pytest.raises(ValueError, match="cannot make the telemetry table") as refused:
        sink.table("telemetry")
    assert "route" not in str(refused.value)


@pytest.mark.parametrize(
    "entry", ["type: InMemory", "type: !python desflow.InMemoryEgress"]
)
def test_a_blueprint_that_names_the_sink_is_refused(tmp_path, entry):
    """By its short name or as a class, at load, with the line of the entry."""
    path = _shop(tmp_path, SHOP + f"egress:\n  - {entry}\n")
    with pytest.raises(ValueError) as refused:
        SimulationContext.from_yaml(str(path))
    assert str(refused.value) == f"{path}:16: {REFUSAL}"


@pytest.mark.parametrize(
    "command",
    [["check"], ["run", "--sample", "2"]],
    ids=["check", "run --sample"],
)
def test_the_commands_load_a_builder_file_with_the_sink(tmp_path, command):
    """`desflow check` and `run --sample` import a builder file without running its
    main block, so the file's `sink.table()` there is not reached, and each ends
    with exit 0."""
    _shop(tmp_path)
    builder = tmp_path / "shop.py"
    builder.write_text(
        textwrap.dedent(
            f"""\
            from desflow import InMemoryEgress, SimulationContext

            sink = InMemoryEgress()
            app = SimulationContext.from_yaml({str(tmp_path / "shop.yaml")!r})
            app.add_egress(sink)

            if __name__ == "__main__":
                app.run()
                print(sink.table("events").num_rows)
            """
        ),
        encoding="utf-8",
    )
    result = CliRunner().invoke(cli, [command[0], str(builder), *command[1:]])
    assert result.exit_code == 0, result.output
