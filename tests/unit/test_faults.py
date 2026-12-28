"""The delivery faults of a sink: their settings and what the stage sends."""

import asyncio
import queue
import threading
from dataclasses import replace
from datetime import datetime, timezone

import numpy as np
import pytest
from pydantic import ValidationError
from typer.testing import CliRunner

from desflow import PythonDecisions, SimulationContext, SinkFaults
from desflow.blueprint.loader import BlueprintError
from desflow.builder.context import parts_of
from desflow.cli import app as cli
from desflow.connectors.egress.base import BaseEgress
from desflow.connectors.ingress.base import BaseIngress
from desflow.core.environment import DynamicRealtimeEnvironment
from desflow.core.faults import FaultStage
from desflow.explain.render import render_terminal
from desflow.models.faults import Faults

START = datetime(2026, 1, 1, tzinfo=timezone.utc)


def _stage(rates=None, seed=1, **settings):
    """A stage with a list of what it sends."""
    env = DynamicRealtimeEnvironment(factor=0)
    env.start_datetime = START
    faults = Faults(**settings)
    given = dict(faults.given())
    reads = {
        name: (lambda name=name: (rates or {}).get(name, given[name].rate))
        for name in given
    }
    sent = []
    rng = np.random.default_rng(seed)
    return env, FaultStage(env, faults, reads, sent.append, rng), sent


def _record(number, stream="event", **value):
    return {
        "stream_type": stream,
        "sim_ts": float(number),
        "timestamp": START.isoformat(timespec="milliseconds"),
        "key": f"k{number}",
        "value": {"amount": number, **value},
    }


def test_each_fault_gets_its_share_and_the_counters_add_up():
    env, stage, sent = _stage(
        drop={"rate": 0.02},
        repeat={"rate": 0.05, "times": 2},
        delay={"rate": 0.1, "seconds": 30},
    )
    for number in range(20_000):
        stage.receive(_record(number))
    held = len(stage.held)
    stage.release_all()
    counts = stage.counts
    for name, rate, times in (
        ("dropped", 0.02, 1),
        ("repeated", 0.05, 2),
        ("delayed", 0.1, 1),
    ):
        spread = 4 * (rate * (1 - rate) / 20_000) ** 0.5
        assert counts[name] / times / 20_000 == pytest.approx(rate, abs=spread)
    assert held == counts["delayed"]
    assert len(sent) == 20_000 - counts["dropped"] + counts["repeated"]


def test_a_delayed_record_leaves_on_the_simulation_clock():
    env, stage, sent = _stage(delay={"rate": 1, "seconds": "1 min"})
    stage.receive(_record(0))
    env.run(until=59)
    assert sent == []
    env.run(until=61)
    assert sent == [_record(0)]
    stage.release_all()
    assert len(sent) == 1


def test_held_records_leave_in_the_order_of_their_release_at_the_end():
    waits = iter([50, 10, 10])
    env, stage, sent = _stage(delay={"rate": 1, "seconds": lambda rng: next(waits)})
    for number in range(3):
        stage.receive(_record(number))
    stage.release_all()
    assert [record["key"] for record in sent] == ["k1", "k2", "k0"]


def test_a_value_fault_changes_a_copy_only():
    record = _record(5, name="a")
    env, stage, sent = _stage(null_field={"rate": 1, "fields": ["amount", "none"]})
    stage.receive(record)
    assert sent[0]["value"] == {"amount": None, "name": "a"}
    env, stage, sent = _stage(shift_time={"rate": 1, "seconds": "-1 h"})
    stage.receive(record)
    assert sent[0]["timestamp"] == "2025-12-31T23:00:05.000+00:00"
    assert sent[0]["sim_ts"] == 5.0
    env, stage, sent = _stage(change_value={"rate": 1, "fields": {"amount": 9}})
    stage.receive(record)
    assert [one["value"]["amount"] for one in sent] == [5, 9]
    assert sent[0]["key"] == sent[1]["key"]
    assert record == _record(5, name="a")


def test_a_value_without_the_field_is_not_counted():
    env, stage, sent = _stage(null_field={"rate": 1, "fields": ["none"]})
    stage.receive(_record(1))
    stage.receive({**_record(2), "value": None})
    assert len(sent) == 2 and stage.counts == {"nulled": 0}


def test_only_the_named_streams_and_matching_records_are_faulted():
    env, stage, sent = _stage(
        drop={"rate": 1}, where=lambda record: record["value"]["amount"] > 1
    )
    for record in (_record(1), _record(2), _record(3, stream="telemetry")):
        stage.receive(record)
    assert [record["key"] for record in sent] == ["k1", "k3"]


def test_a_changed_rate_counts_from_the_next_record():
    rates = {"drop": 0.0}
    env, stage, sent = _stage(rates, drop={"rate": 0.5})
    stage.receive(_record(1))
    rates["drop"] = 1.0
    stage.receive(_record(2))
    rates["drop"] = 0.0
    stage.receive(_record(3))
    assert [record["key"] for record in sent] == ["k1", "k3"]


def test_rates_above_one_together_are_scaled_with_one_warning(caplog):
    rates = {"drop": 1.0, "repeat": 1.0}
    env, stage, sent = _stage(rates, drop={"rate": 0}, repeat={"rate": 0})
    for number in range(4_000):
        stage.receive(_record(number))
    assert stage.counts["dropped"] + stage.counts["repeated"] == 4_000
    assert stage.counts["dropped"] / 4_000 == pytest.approx(0.5, abs=0.04)
    assert caplog.text.count("scaled") == 1


def test_the_same_seed_gives_the_same_faults():
    results = []
    for seed in (1, 1, 2):
        env, stage, sent = _stage(seed=seed, drop={"rate": 0.5})
        for number in range(200):
            stage.receive(_record(number))
        results.append([record["key"] for record in sent])
    assert results[0] == results[1] != results[2]


@pytest.mark.parametrize(
    "settings, message",
    [
        ({}, "give at least one fault"),
        ({"drop": {"rate": 1.5}}, "less than or equal to 1"),
        (
            {"drop": {"rate": 0.7}, "repeat": {"rate": 0.5}},
            "drop and repeat add up to 1.2",
        ),
        ({"repeat": {"rate": 0.1, "times": 0}}, "greater than or equal to 1"),
        ({"delay": {"rate": 0.1, "seconds": 0}}, "above 0"),
        ({"delay": {"rate": 0.1, "seconds": "soon"}}, "seconds or a duration"),
        ({"delay": {"rate": 0.1, "seconds": float("inf")}}, "must end"),
        ({"drop": {"rate": 0.1}, "streams": ["events"]}, "'event' or 'telemetry'"),
        ({"drop": {"rate": 0.1}, "jitter": 1}, "Extra inputs"),
    ],
)
def test_a_wrong_setting_is_refused(settings, message):
    with pytest.raises(ValidationError, match=message):
        Faults(**settings)


class _Capture(BaseEgress):
    """Keeps every record it receives."""

    def __init__(self):
        self.records = []

    async def run(self, egress_queue):
        while True:
            try:
                self.records += egress_queue.get_nowait()
            except queue.Empty:
                await asyncio.sleep(0.01)

    def events(self):
        return [r for r in self.records if r["stream_type"] == "event"]


def _shop(faults=None, steps=(), seed=7, until=2000, **options):
    """What a sink with the faults, one without and one for the labels receive."""
    sinks = [_Capture(), _Capture(), _Capture()]
    app = (
        SimulationContext(
            sim_id="Shop", factor=0, random_seed=seed, logical_start_time=START
        )
        .add_resource("desk", 1, 1)
        .add_arrival("orders", "exponential", rate=1.0)
        .add_service("serve", "exponential", rate=2.0)
        .add_egress(sinks[0], faults=faults, **options)
        .add_egress(sinks[1])
        .add_egress(sinks[2], when="labels")
        .add_scenario(list(steps))
    )

    @app.arrival_loop("orders")
    def orders(context):
        number = 0
        while True:
            entity = yield context.wait_for_arrival("orders")
            context.spawn(order(number, entity=entity))
            number += 1

    @app.task(service_id="serve", resource_id="desk")
    def order(number):
        return {"number": number, "amount": number % 10}

    app.run(until=until)
    return sinks


def _counts(records, name="0"):
    prefix = f"system.faults.{name}."
    return {
        r["path_id"].removeprefix(prefix): r["value"]
        for r in records
        if r.get("path_id", "").startswith(prefix)
    }


def test_a_clean_sink_receives_what_it_receives_without_faults():
    faults = {
        "drop": {"rate": 0.1},
        "repeat": {"rate": 0.1},
        "delay": {"rate": 0.1, "seconds": 90},
    }
    faulty, clean, _ = _shop(faults)
    _, plain, _ = _shop()
    assert [
        r for r in clean.records if "system.faults" not in r.get("path_id", "")
    ] == plain.records
    counts = _counts(clean.records)
    assert min(counts.values()) > 0
    assert len(faulty.events()) == (
        len(clean.events()) - counts["dropped"] + counts["repeated"]
    )
    times = [r["sim_ts"] for r in faulty.events()]
    assert times != sorted(times)


def test_a_scenario_step_opens_a_window_with_one_label_for_each_change():
    path = "Shop.faults.kafka.drop.rate"
    steps = [
        {"at": 500, "path": path, "value": 1.0},
        {"at": 1000, "path": path, "value": 0.0, "record": {"note": "over"}},
    ]
    faulty, clean, labels = _shop({"drop": {"rate": 0}}, steps, name="kafka")
    times = [r["sim_ts"] for r in faulty.events()]
    assert not [t for t in times if 500 < t < 1000]
    assert [r for r in faulty.events()] == [
        r for r in clean.events() if not 500 <= r["sim_ts"] < 1000
    ]
    assert [(r["sim_ts"], r["label"], r["old"], r["new"]) for r in labels.records] == [
        (500.0, {"fault": "drop", "sink": "kafka"}, 0.0, 1.0),
        (1000.0, {"note": "over"}, 1.0, 0.0),
    ]


def test_a_rate_above_zero_at_the_start_is_labelled():
    _, _, labels = _shop({"drop": {"rate": 0.2}}, until=50)
    assert [(r["sim_ts"], r["new"], r["path"]) for r in labels.records] == [
        (0.0, 0.2, "Shop.faults.0.drop.rate")
    ]


def test_records_that_are_held_at_the_end_are_sent():
    faulty, clean, _ = _shop({"delay": {"rate": 0.5, "seconds": 10_000}}, until=100)
    key = str
    assert sorted(faulty.events(), key=key) == sorted(clean.events(), key=key)
    assert faulty.events() != clean.events()


def test_the_readings_of_the_run_itself_are_never_faulted():
    faulty, clean, _ = _shop({"drop": {"rate": 1}, "streams": ["event", "telemetry"]})
    assert faulty.events() == []
    assert _counts(faulty.records) == _counts(clean.records) != {}


def test_a_run_repeats_its_faults_with_the_same_seed():
    faults = {"drop": {"rate": 0.3}}
    first, second, other = (_shop(faults, seed=s)[0].records for s in (7, 7, 8))
    assert first == second != other


def test_telemetry_is_faulted_only_when_it_is_named():
    app = SimulationContext(sim_id="Shop", factor=0, random_seed=1)
    sinks = [_Capture(), _Capture()]
    app.add_resource("desk", 1, 1).with_stats("minimal")
    app.add_egress(sinks[0], faults={"drop": {"rate": 1}})
    app.add_egress(sinks[1], faults={"drop": {"rate": 1}, "streams": ["telemetry"]})
    app.run(until=100)
    readings = [
        [r for r in sink.records if r["path_id"].startswith("Shop.stats.")]
        for sink in sinks
    ]
    assert readings[0] != [] and readings[1] == []


def test_faults_start_when_the_warmup_ends():
    sinks = [_Capture(), _Capture(), _Capture()]
    app = SimulationContext(sim_id="Shop", factor=0, random_seed=1, warmup=100)
    app.add_egress(sinks[0], faults={"drop": {"rate": 1}}).add_egress(sinks[1])
    app.add_egress(sinks[2], when="labels")

    @app.add_process
    def tick(context):
        while True:
            yield context.env.timeout(10)
            context.env.publish_event("tick", {"n": 1})

    app.run(until=200)
    assert sinks[0].events() == []
    assert [r["sim_ts"] for r in sinks[1].events()] == list(range(100, 200, 10))
    assert _counts(sinks[1].records) == {"dropped": 10}
    assert [r["sim_ts"] for r in sinks[2].records] == [100.0]


def test_the_record_of_a_decision_is_never_faulted():
    sink = _Capture()
    app = SimulationContext(sim_id="Shop", factor=0)
    app.add_decision("clerk", PythonDecisions(lambda request: "accept"))
    app.add_egress(sink, faults={"drop": {"rate": 1}})

    @app.task(name="review", decide={"from": "clerk", "into": "verdict"})
    def review(_number, entity):
        return {}

    @app.add_process
    def start(context):
        context.spawn(review(1))
        yield context.env.timeout(1)

    app.run()
    assert [r["value"]["status"] for r in sink.events()] == ["decided"]


def test_a_run_without_until_ends_at_the_same_time():
    def ends(faults):
        app = SimulationContext(sim_id="Shop", factor=0)
        sink = _Capture()
        app.add_egress(sink, faults=faults)

        @app.add_process
        def once(context):
            yield context.env.timeout(5)
            context.env.publish_event("k", {"n": 1})

        app.run()
        assert len(sink.events()) == 1
        return app.env.now

    assert ends({"delay": {"rate": 1, "seconds": 500}}) == ends(None) == 5


class _Change(BaseIngress):
    """Sends one parameter change at once."""

    def __init__(self):
        self.sent = threading.Event()

    async def run(self, ingress_queue):
        change = {"path": "Shop.faults.0.drop.rate", "value": 1.0}
        ingress_queue.put(self.queue_item(change))
        self.sent.set()


def test_a_message_from_outside_changes_a_rate():
    sink, labels = _Capture(), _Capture()
    app = SimulationContext(sim_id="Shop", factor=0.001, strict=False)
    change = _Change()
    app.add_ingress(change)
    app.add_egress(sink, faults={"drop": {"rate": 0}})
    app.add_egress(labels, when="labels")

    @app.add_process
    def tick(context):
        assert change.sent.wait(10)  # the connector's thread may start late
        while True:
            yield context.env.timeout(1)
            context.env.publish_event("tick", {"n": 1})

    app.run(until=1000)
    (label,) = labels.records
    assert (label["label"], label["new"]) == ({"fault": "drop", "sink": "0"}, 1.0)
    assert len(sink.events()) < 999
    assert max((r["sim_ts"] for r in sink.events()), default=0) <= label["sim_ts"]


def test_the_low_level_api_takes_faults_for_each_sink():
    sinks = [_Capture(), _Capture()]
    env = DynamicRealtimeEnvironment(factor=0)
    faults = SinkFaults("tail", {"drop": {"rate": 0.5}}, sim_id="Shop", seed=1)
    env.setup_egress(sinks, faults=[faults, None])
    for number in range(100):
        env.publish_event(f"k{number}", {"n": number})
    env.run(until=1)
    env.teardown()
    dropped = _counts(sinks[1].records, "tail")["dropped"]
    assert 30 < dropped < 70
    assert len(sinks[0].events()) == 100 - dropped
    assert env.registry.get("Shop.faults.tail.drop.rate").value == 0.5


@pytest.mark.parametrize(
    ("second", "options", "message"),
    [
        ("tail", {}, "two egress providers have faults under 'tail'"),
        ("other", {"labels": [False, True]}, "faults act on event records"),
    ],
)
def test_the_low_level_api_refuses_a_wrong_sink(second, options, message):
    env = DynamicRealtimeEnvironment(factor=0)
    faults = [SinkFaults(name, {"drop": {"rate": 0.5}}) for name in ("tail", second)]
    with pytest.raises(ValueError, match=message):
        env.setup_egress([_Capture(), _Capture()], faults=faults, **options)


class _Dead(BaseEgress):
    """Takes nothing."""

    async def run(self, egress_queue):
        return


def test_a_sink_that_stopped_does_not_keep_the_last_records_from_another(caplog):
    clean = _Capture()
    env = DynamicRealtimeEnvironment(factor=0)
    delay = {"delay": {"rate": 1, "seconds": 100}}
    env.setup_egress(
        [_Dead(), clean],
        batch_size=1,
        batch_sizes=[1, 500],
        max_queued_batches=3,
        drain_stall_seconds=0.2,
        faults=[SinkFaults("dead", delay), None],
    )
    for number in range(10):
        env.publish_event(f"k{number}", {"n": number})
    env.run(until=1)
    env.teardown()
    assert len(clean.events()) == 10
    assert "a sink is not consuming" in caplog.text


@pytest.mark.parametrize("warmup", [0, 100])
def test_a_step_with_its_own_record_when_the_faults_start_has_one_label(warmup):
    path = "Shop.faults.0.drop.rate"
    step = {"at": warmup, "path": path, "value": 1.0, "record": {"note": "on"}}
    labels = _Capture()
    app = SimulationContext(sim_id="Shop", factor=0, warmup=warmup or None)
    app.add_egress(_Capture(), faults={"drop": {"rate": 0}})
    app.add_egress(labels, when="labels").add_scenario([step])
    app.run(until=200)
    assert [r["label"] for r in labels.records] == [{"note": "on"}]


def test_a_rate_that_changes_before_the_start_has_one_label():
    labels = _Capture()
    env = DynamicRealtimeEnvironment(factor=0)
    faults = SinkFaults("tail", {"drop": {"rate": 0.5}}, sim_id="Shop", seed=1)
    env.setup_egress([_Capture(), labels], faults=[faults, None], labels=[False, True])
    env.registry.update("Shop.faults.tail.drop.rate", 0.7)
    env.run(until=1)
    env.teardown()
    assert [(r["old"], r["new"]) for r in labels.records] == [(0.0, 0.7)]


def test_explain_names_the_faults_and_keeps_its_estimates():
    app = SimulationContext(sim_id="Shop").add_resource("desk", 1, 1)
    app.add_arrival("orders", "exponential", rate=1.0, spawn="order")
    app.add_service("serve", "exponential", rate=2.0)
    app.add_egress(_Capture(), name="kafka", faults={"drop": {"rate": 0}})
    path = "Shop.faults.kafka.drop.rate"
    app.add_scenario([{"at": 10, "path": path, "value": 0.5}])

    @app.task(service_id="serve", resource_id="desk")
    def order(number):
        return {"number": number}

    found = app.analyze()
    assert found.graph.delivery_faults == ["drop of sink kafka"]
    assert found.graph.features == []
    assert found.resources[0].utilization == pytest.approx(0.5)
    assert "Delivery faults: drop of sink kafka." in render_terminal(found)


def test_a_wrong_sink_is_refused():
    app = SimulationContext(sim_id="Shop")
    with pytest.raises(ValueError, match="faults act on event records"):
        app.add_egress(_Capture(), when="labels", faults={"drop": {"rate": 1}})
    app.add_egress(_Capture(), name="a")
    with pytest.raises(ValueError, match="two egress providers"):
        app.add_egress(_Capture(), name="a")
    with pytest.raises(ValueError, match="starts with a letter"):
        app.add_egress(_Capture(), name="a.b")


SHOP = """
simulation: {sim_id: Shop, factor: 0, random_seed: 7, logical_start_time: 2026-01-01T00:00:00Z}
resources: {desk: {current_cap: 1}}
services: {serve: {dist: exponential, rate: 2}}
arrivals: {orders: {dist: exponential, rate: 1, spawn: order}}
tasks:
  order: {service: serve, resource: desk, payload: {amount: {gen: integer, bounds: [0, 9]}}}
SCENARIO
run: {until: 500}
egress:
  - type: Console
    ENTRY
"""


def _file(tmp_path, entry, scenario=""):
    file = tmp_path / "shop.yaml"
    file.write_text(SHOP.replace("ENTRY", entry).replace("SCENARIO", scenario))
    return file


def _received(app):
    """Runs a context with each sink replaced by a list of what it receives."""
    sinks = parts_of(app).sinks
    sinks.egress = [replace(sink, provider=_Capture()) for sink in sinks.egress]
    app.run()
    return [sink.provider for sink in sinks.egress]


def test_a_blueprint_sets_faults_with_generators_and_an_expression(tmp_path):
    entry = """name: tail
    faults:
      delay: {rate: 0.3, seconds: {gen: uniform, low: 10, high: 50}}
      change_value: {rate: 0.3, fields: {amount: {gen: integer, bounds: [100, 200]}}}
      where: record.value.amount != None"""
    (sink,) = _received(SimulationContext.from_yaml(_file(tmp_path, entry)))
    changed = [r for r in sink.events() if r["value"].get("amount", 0) >= 100]
    assert len(changed) == _counts(sink.records, "tail")["changed"] > 50
    started = [
        r["sim_ts"] for r in sink.events() if r["value"].get("status") == "started"
    ]
    assert started == sorted(started) != []


def test_a_step_on_a_fault_works_in_a_preview_and_a_wrong_one_is_refused(tmp_path):
    step = "scenario: [{at: 10, path: Shop.faults.0.drop.rate, value: VALUE}]"
    entry = "faults: {drop: {rate: 0}}"
    file = _file(tmp_path, entry, step.replace("VALUE", "1"))
    app = SimulationContext.from_yaml(file)
    assert app.registry_paths()["Shop.faults.0.drop.rate"] == 0
    result = CliRunner().invoke(cli, ["run", str(file), "--sample", "3"])
    assert result.exit_code == 0, result.output
    with pytest.raises(BlueprintError, match="from 0 to 1"):
        SimulationContext.from_yaml(_file(tmp_path, entry, step.replace("VALUE", "2")))


@pytest.mark.parametrize(
    "faults, message",
    [
        ("{}", "give at least one fault"),
        ("{drop: {rate: 1.5}}", "drop.rate"),
        ("{drop: {rate: 0.7}, repeat: {rate: 0.5}}", "add up to 1.2"),
        ("{delay: {rate: 0.1, seconds: soon}}", "seconds or a duration"),
        ("{drop: {rate: 0.1}, where: 'amount >'}", "where"),
        ("{drop: {rate: 0.1}, jitter: 1}", "jitter"),
        ("{delay: {rate: 0.1, seconds: {gen: uniform, low: 1}}}", "high"),
        ("{drop: {rate: 0.1}}\n    when: labels", "when: labels sends none"),
    ],
)
def test_a_wrong_fault_in_a_blueprint_names_its_line(tmp_path, faults, message):
    with pytest.raises(BlueprintError, match=message) as error:
        SimulationContext.from_yaml(_file(tmp_path, f"faults: {faults}"))
    assert "shop.yaml:12: " in str(error.value)


@pytest.mark.parametrize(
    "first, second, message",
    [
        ("name: tail", "name: tail", "shop.yaml:14: two egress"),
        ("name: tail", "name: a.b", "shop.yaml:14: an egress name"),
        (
            "name: tail",
            "faults: {drop: {rate: 1}}",
            "shop.yaml:14: faults act on event records",
        ),
    ],
)
def test_a_preview_refuses_a_wrong_sink_too(tmp_path, first, second, message):
    file = _file(tmp_path, first)
    kind = "Otlp" if "faults" in second else "Console"
    file.write_text(file.read_text() + f"  - type: {kind}\n    {second}\n")
    result = CliRunner().invoke(cli, ["run", str(file), "--sample", "1"])
    assert result.exit_code != 0
    assert message in " ".join(result.output.split())
