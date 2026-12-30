"""A run whose sink did not write every record does not end as a success."""

import asyncio
import contextlib
import queue
import time
from unittest.mock import MagicMock

import pytest
from typer.testing import CliRunner

from desflow import InMemoryEgress, SimulationContext, replicate
from desflow.analysis.spec import Check
from desflow.blueprint.models import Distribution
from desflow.cli import app
from desflow.connectors.egress.base import BaseEgress
from desflow.connectors.egress.storage import JsonlStorageEgress
from desflow.core.sinks import lost_text


class Refusing(BaseEgress):
    """A sink of a user that stops at its first batch."""

    async def run(self, egress_queue):
        while True:
            try:
                egress_queue.get_nowait()
            except queue.Empty:
                await asyncio.sleep(0.01)
                continue
            raise ValueError("the service said no")


class Writing(BaseEgress):
    """A sink that takes every batch."""

    async def run(self, egress_queue):
        while True:
            try:
                egress_queue.get_nowait()
            except queue.Empty:
                await asyncio.sleep(0.01)


def _shop(*sinks, batch_size=100):
    context = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
    context.add_resource("packers", current_cap=1)
    context.add_service("packing", dist="constant", value=1)
    context.add_arrival("orders", dist="exponential", rate=1, spawn="pack")

    @context.task(service_id="packing", resource_id="packers")
    def pack(task_id):
        return {"event_type": "packed"}

    context.with_batching(batch_size, 1.0e9, drain_stall_seconds=0.5)
    for sink in sinks:
        context.add_egress(sink)
    return context


def _run_on(context):
    """Runs a model whose sink stops with an error. A short run can end before the
    sink has stopped, and a longer one ends with the sink's error."""
    with contextlib.suppress(RuntimeError):
        context.run(until=20)


@pytest.mark.parametrize("stops_first", [True, False])
@pytest.mark.parametrize("labels", [False, True])
def test_a_sink_that_stops_ends_the_run_with_its_error(stops_first, labels):
    kept = InMemoryEgress()
    sinks = [Refusing(), kept] if stops_first else [kept, Refusing()]
    context = _shop(*sinks, batch_size=5)
    if labels:  # the records then go to the sinks another way
        context.add_egress(Writing(), when="labels")
    with pytest.raises(
        RuntimeError, match="Refusing stopped with an error: the service said no"
    ) as ended:
        context.run(until=1e7)
    # SimPy raises a copy of an error that leaves a process
    causes, error = [], ended.value
    while error is not None:
        causes.append(type(error))
        error = error.__cause__
    assert causes[-1] is ValueError
    assert context.env.now < 1e7
    # The other sink has every record, the one that ended the run too
    given = sum(table.num_rows for table in kept.tables().values())
    assert context.env.lost_records == {"Refusing": given}


def test_a_live_run_ends_at_the_next_flush_after_its_sink_stopped():
    context = _shop(Refusing())
    context.factor = 0.01
    context.strict = False
    context.with_batching(10**6, 1.0, drain_stall_seconds=30)
    began = time.monotonic()
    with pytest.raises(RuntimeError, match="Refusing stopped with an error"):
        context.run(until=6000)
    assert time.monotonic() - began < 30


def test_a_sink_that_writes_everything_loses_nothing():
    context = _shop(Writing())
    context.run(until=20)
    assert context.env.lost_records == {}


def test_a_sink_that_stops_is_named_with_what_still_waited_for_it():
    """The first batch is gone with the sink, and the others still wait in its queue."""
    context = _shop(Refusing(), Writing(), batch_size=5)
    _run_on(context)
    lost = context.env.lost_records
    assert list(lost) == ["Refusing"]
    assert lost["Refusing"] > 0


def test_nothing_waits_for_a_sink_that_stopped():
    """The run waited 30 seconds for a queue that nobody reads any more."""
    kept = InMemoryEgress()
    context = _shop(Refusing(), kept)
    context.with_batching(1000, 1.0e9, drain_stall_seconds=30)
    began = time.monotonic()
    context.start(until=20)
    context.advance(10)
    with pytest.raises(RuntimeError, match="Refusing stopped with an error"):
        context.flush()
    # The other sink has written what was published until now
    assert kept.table("events").num_rows > 0
    context.finish()
    assert time.monotonic() - began < 10
    assert list(context.env.lost_records) == ["Refusing"]


def test_the_batch_a_sink_held_when_it_stopped_is_counted():
    """Both sinks receive the same records, and the one that stops wrote none."""
    kept = InMemoryEgress()
    context = _shop(Refusing(), kept, batch_size=10)
    _run_on(context)
    given = sum(table.num_rows for table in kept.tables().values())
    assert context.env.lost_records == {"Refusing": given}


def test_a_second_run_counts_from_the_start(tmp_path):
    """The count belongs to a run, as the sink's other settings of a run do."""
    sink = JsonlStorageEgress(default_path=str(tmp_path / "out.jsonl"))
    sink.lost_records = 7
    context = _shop(sink)
    context.run(until=5)
    assert context.env.lost_records == {}


def test_rows_a_file_sink_cannot_write_are_lost(tmp_path):
    """A file stands where the folder should be, so no path below it can be made."""
    (tmp_path / "data").write_text("in the way")
    context = _shop(
        JsonlStorageEgress(default_path=str(tmp_path / "data" / "out.jsonl"))
    )
    context.run(until=20)
    assert context.env.lost_records["JsonlStorageEgress"] > 0


@pytest.mark.parametrize("server", [False, True])
def test_the_command_and_the_server_fail_and_name_the_sink(
    tmp_path, monkeypatch, server
):
    (tmp_path / "data").write_text("in the way")
    (tmp_path / "shop.yaml").write_text(
        """
simulation: {sim_id: Shop, factor: 0, random_seed: 42}
resources: {packers: {current_cap: 1}}
services: {packing: {dist: constant, value: 1}}
arrivals: {orders: {dist: exponential, rate: 1, spawn: pack}}
tasks: {pack: {service: packing, resource: packers, payload: {event_type: packed}}}
egress:
  - {type: Jsonl, config: {default_path: data/out.jsonl}}
run: {until: 20}
"""
    )
    monkeypatch.chdir(tmp_path)
    if server:
        from desflow.server.child.hosted import HostedRun, RecordsLost

        link = MagicMock(commands=[], stop_requested=False)
        spec = dict.fromkeys(
            ("until", "seed", "source", "actor", "reason", "factor"), None
        )
        spec.update(
            folder=str(tmp_path),
            entry="shop.yaml",
            params=[],
            now="2026-12-26T00:00:00+00:00",
            logical_start_time=None,
            go_live_at=None,
            scheduled_for=None,
            evaluation=None,
        )
        with pytest.raises(RecordsLost, match="JsonlStorageEgress did not write"):
            HostedRun(spec, link).run()
        return
    result = CliRunner().invoke(app, ["run", "shop.yaml", "--summary", "s.json"])
    assert result.exit_code == 1
    assert "Records of this run are lost: JsonlStorageEgress did not write" in (
        result.stderr
    )
    # The run itself went well, so its figures are kept
    assert (tmp_path / "s.json").is_file()


def test_the_text_names_each_sink():
    assert lost_text({"KafkaEgress": 1, "HttpEgress": 20, "Mine": 0}) == (
        "Records of this run are lost: KafkaEgress did not write 1 record; "
        "HttpEgress did not write 20 records; Mine did not finish its "
        "last write. The log says why"
    )


def test_one_name_in_place_of_a_list_of_measures_is_refused():
    """It was read letter by letter, and each letter was no statistic."""
    with pytest.raises(ValueError, match="measures is a list of statistic names"):
        replicate(_shop, 2, seed=1, until=5, measures="tasks.pack.wait_mean")


def test_an_infinite_mean_is_refused_by_its_own_name():
    context = SimulationContext(sim_id="Shop")
    with pytest.raises(ValueError, match="mean must be a finite number, got inf"):
        context.add_service("packing", dist="exponential", mean=float("inf"))


def test_the_builder_takes_events_and_telemetry_as_a_blueprint_does():
    events, telemetry = InMemoryEgress(), InMemoryEgress()
    context = _shop()
    context.with_stats("basic")
    context.add_egress(events, when="events").add_egress(telemetry, when="telemetry")
    context.run(until=20)
    assert set(events.tables()) == {"events"}
    assert set(telemetry.tables()) == {"telemetry"}


def test_a_check_takes_a_time_with_a_unit():
    check = Check(measure="tasks.pack.wait_mean", max="10 min")
    assert check.max == 600
    with pytest.raises(ValueError, match="max is seconds or a duration, got 'soon'"):
        Check(measure="tasks.pack.wait_mean", max="soon")


def test_a_rate_with_a_unit_is_refused_with_what_to_write():
    with pytest.raises(ValueError, match="events per second, without a unit"):
        Distribution(dist="exponential", rate="15 per hour")
    assert Distribution(dist="exponential", rate="0.5").rate == 0.5


def test_the_server_takes_a_time_with_a_unit():
    pytest.importorskip("fastapi")
    from desflow.server.domain import check_params
    from desflow.server.errors import Invalid

    paths = [
        {"path": f"Clinic.{name}", "type": kind, "nullable": False, "value": 1}
        for name, kind in (
            ("service.visit.mode", "int"),
            ("resources.nurses.current_cap", "int"),
        )
    ]
    assert check_params(paths, {"Clinic.service.visit.mode": "10 min"}) == {
        "Clinic.service.visit.mode": 600
    }
    for path, value in (
        ("Clinic.service.visit.mode", "soon"),
        ("Clinic.resources.nurses.current_cap", "10 min"),
    ):
        with pytest.raises(Invalid, match=path):
            check_params(paths, {path: value})


def test_a_record_refused_before_a_registry_error_is_counted_once(monkeypatch):
    from desflow import KafkaEgress

    sink = KafkaEgress(bootstrap_servers="127.0.0.1:1", telemetry_topic="t")
    failed = []

    def message(record):
        if record == "refused":
            sink.lost_records += 1
            return None
        if not failed:
            failed.append(record)
            raise TimeoutError("the registry does not answer")
        return "topic", None, b"sent"

    monkeypatch.setattr(sink, "_message", message)
    with pytest.raises(TimeoutError):
        sink._messages(["refused", "good"])
    assert sink.lost_records == 0
    assert sink._messages(["refused", "good"]) == [("topic", None, b"sent")]
    assert sink.lost_records == 1
