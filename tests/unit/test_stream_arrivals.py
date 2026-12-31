"""Arrivals whose entities the messages of an ingress connector start."""

import asyncio
import logging
import queue
import re
import threading
from datetime import datetime, timedelta, timezone

import pytest

from desflow import DynamicRealtimeEnvironment, SimulationContext
from desflow.analysis.models import run_once
from desflow.analysis.runner import run_replications
from desflow.blueprint.build import Preview, preview_builder
from desflow.builder.arrivals import ArrivalPlan
from desflow.builder.context import warn_of_streams
from desflow.connectors.ingress.base import BaseIngress, StreamMessage, parse_change
from desflow.connectors.ingress.kafka import KafkaIngress
from desflow.connectors.ingress.redis import RedisIngress
from desflow.explain.graph import build_graph
from desflow.values.models import Attr

START = datetime(2026, 1, 1, tzinfo=timezone.utc)
FAST = 0.01  # real seconds in a simulation second


@pytest.fixture(autouse=True)
def _warnings_not_given():
    warn_of_streams.cache_clear()


class Messages(BaseIngress):
    """An ingress that sends messages, each a dict or a real delay and a dict. One with
    a `path` is a parameter change."""

    def __init__(self, *sends, arrival="orders"):
        self.sends = sends
        self.stream_arrival = arrival
        self.all_sent = False
        self.one_sent = threading.Event()

    async def run(self, ingress_queue: queue.Queue) -> None:
        try:
            for send in self.sends:
                delay, data = send if isinstance(send, tuple) else (0, send)
                if delay:
                    await asyncio.sleep(delay)
                if isinstance(data, dict) and "path" in data:
                    ingress_queue.put(parse_change(data))
                else:
                    ingress_queue.put(self.queue_item(data))
                self.one_sent.set()
        finally:
            # After a failure too, or `Shop.run` would wait for ever
            self.all_sent = True


class Shop:
    """A shop whose orders come from messages, and what each order's task saw."""

    def __init__(self, *messages, factor=FAST, seconds=0.0, last=None, **stream):
        given = {"logical_start_time": START, "factor": factor, "strict": False}
        given.update(
            {k: stream.pop(k) for k in ("go_live_at", "initial_time") if k in stream}
        )
        self.context = SimulationContext(sim_id="Shop", **given)
        self.context.add_service("pack", "constant", value=seconds)
        self.context.add_arrival_stream("orders", spawn="pack", **stream)
        self.messages = Messages(*messages)
        self.context.add_ingress(self.messages)
        self.seen = []
        self.last = last

        @self.context.task(service_id="pack", name="pack")
        def pack(_instance, entity):
            self.seen.append((entity.key, entity.attributes, self.context.env.now))
            if self.last is not None and entity.attributes.get("id") == self.last:
                self.end.succeed()
            return {"id": entity.attributes.get("id")}

    def until_last(self):
        """Runs with no `until`, to the end of the task of the order `last`."""

        def end(context):
            self.end = context.env.event()
            return self.end

        self.context.run(stop=end)
        return self

    def wait_for_the_first(self):
        """Holds the model at its start until the first message is sent, because
        the connector's thread starts when the machine lets it."""

        @self.context.add_process
        def hold(context):
            assert self.messages.one_sent.wait(10)
            yield context.env.timeout(0)

    def run(self, **kwargs):
        """Runs until every message has been sent and read, then for 1 s, or to an
        `until`. The connector's thread starts when the machine lets it."""

        def read(context):
            while not self.messages.all_sent:
                yield context.env.timeout(0.1)
            yield context.env.timeout(1)

        if "until" not in kwargs:
            kwargs["stop"] = lambda context: context.env.process(read(context))
        self.context.run(**kwargs)
        return self

    @property
    def ids(self):
        return [attributes["id"] for _, attributes, _ in self.seen]


def test_a_message_starts_its_entity_before_the_time_0():
    shop = Shop({"id": 1}, initial_time=-1000)
    shop.run()
    assert shop.ids == [1] and shop.seen[0][2] < 0


def test_a_gap_counts_from_an_initial_time_below_0():
    context = SimulationContext("Shop", factor=0, initial_time=-100)
    context.add_arrival("orders", dist="constant", value=30, spawn="pack")
    seen = []

    @context.task(service_time=0)
    def pack(_instance):
        seen.append(context.env.now)
        return {}

    context.run(until=0)
    assert seen == [-70, -40, -10]


def test_each_message_starts_an_entity_in_the_order_it_came():
    shop = Shop(*({"id": n, "amount": n / 2} for n in range(5)))
    shop.run()
    assert shop.ids == [0, 1, 2, 3, 4]
    key, attributes, _ = shop.seen[1]
    assert (key, attributes) == ("orders-2", {"id": 1, "amount": 0.5})


def test_a_run_with_no_until_goes_on_for_the_next_message():
    shop = Shop({"id": 1}, (0.1, {"id": 2}), (0.1, {"id": 3}), last=3).until_last()
    assert shop.ids == [1, 2, 3]
    # two real waits of 0.1 s, at 100 simulation seconds to the real second
    assert shop.seen[-1][2] >= 19


def test_a_change_behind_a_message_is_applied_in_order():
    change = {"path": "Shop.variables.limit", "value": 9}
    shop = Shop({"id": 1}, change, {"id": 2}, last=2)
    shop.context.add_variable("limit", 5)
    shop.until_last()
    assert shop.ids == [1, 2]
    assert shop.context.env.registry.get("Shop.variables.limit").value == 9


def test_the_fields_the_attributes_the_key_and_the_vars():
    shop = Shop(
        {"id": "a7", "amount": 3, "note": "x"},
        {"id": "a8"},
        fields=["id", "amount"],
        attributes={"channel": "web", "amount": 0},
        key=Attr(gen="attr", name="id"),
        vars={"size": 2},
    )
    shop.run()
    assert [(key, attributes) for key, attributes, _ in shop.seen] == [
        ("a7", {"channel": "web", "amount": 3, "id": "a7"})
    ]


def test_a_key_still_in_the_model_is_skipped():
    shop = Shop(
        {"id": 1, "n": 1},
        {"id": 1, "n": 2},
        {"id": 2, "n": 3},
        seconds=1.0,
        key=Attr(gen="attr", name="id"),
    )
    shop.run()
    assert [attributes["n"] for _, attributes, _ in shop.seen] == [1, 3]


@pytest.mark.parametrize(
    "message, reason",
    [
        ([1], "it is a list, not an object"),
        ({"id": 1}, "its at is missing or not a date and time"),
        ({"id": 1, "at": "soon"}, "its at is missing or not a date and time"),
        ({"id": 1, "at": "0001-01-01T00:00:00+10:00"}, "its at is missing or not"),
    ],
)
def test_a_message_that_cannot_start_an_entity_is_skipped(caplog, message, reason):
    shop = Shop(message, {"id": 2, "at": START.isoformat()}, time="at").run()
    assert shop.ids == [2]
    assert reason in caplog.text


@pytest.mark.parametrize("on_late, ids", [("keep", [1, 2]), ("drop", [2])])
def test_a_late_message(caplog, on_late, ids):
    caplog.set_level(logging.INFO)
    hour_ago = (START - timedelta(hours=1)).isoformat()
    shop = Shop(
        {"id": 1, "at": hour_ago},
        {"id": 2, "at": START.isoformat()},
        time="at",
        max_lateness="10 min",
        on_late=on_late,
    ).run()
    assert shop.ids == ids
    if on_late == "drop":
        # The clock runs on until the message is read
        found = re.search(r"dropped a message that is (\S+) s late", caplog.text)
        assert found is not None and float(found[1]) >= 3600
    did = "kept" if on_late == "keep" else "dropped"
    assert f"{did} 1 messages that were more than 600 s late" in caplog.text


@pytest.mark.parametrize("off_mode", ["drop", "restart"])
def test_a_message_while_the_source_is_off_starts_nobody(off_mode):
    shop = Shop({"id": 1}, (0.6, {"id": 2}), active=False, off_mode=off_mode)
    shop.context.add_step(at=40, activate="orders")
    shop.wait_for_the_first()
    shop.run()
    assert shop.ids == [2]


@pytest.mark.parametrize("off_mode", ["drop", "restart"])
def test_messages_read_with_the_one_that_turns_the_source_off_start_nobody(off_mode):
    """The five are read at once, and the second order's task turns the source off."""
    shop = Shop(*({"id": n} for n in range(5)), (0.4, {"id": 99}), off_mode=off_mode)

    def turn(on):
        shop.context._run.arrivals.set_arrivals(["orders"], on)

    @shop.context.add_process
    def switch(context):
        while len(shop.seen) < 2:
            yield context.env.timeout(0.1)
        yield context.env.timeout(5)
        turn(True)

    class Seen(list):
        def append(self, item):
            super().append(item)
            if len(self) == 2:
                turn(False)

    shop.seen = seen = Seen()
    shop.run()
    assert shop.ids[:2] == [0, 1] and shop.ids[-1] == 99
    assert all(when < 6 or number == 99 for number, when in zip(shop.ids, _times(seen)))


def _times(seen):
    first = seen[0][2]
    return [when - first for _, _, when in seen]


@pytest.mark.parametrize(
    "bad, reason",
    [
        ({"id": None}, "key gave None, which is not an integer or text"),
        ({"id": 1.5}, "key gave 1.5"),
        ({"n": 1}, "no attribute 'id'"),
    ],
)
@pytest.mark.parametrize("off_mode", ["drop", "restart"])
def test_a_message_whose_key_cannot_be_read_is_skipped(caplog, bad, reason, off_mode):
    shop = Shop(
        {"id": 1}, bad, {"id": 3}, key=Attr(gen="attr", name="id"), off_mode=off_mode
    )
    shop.run()
    assert shop.ids == [1, 3]
    assert "skipped a message because of an error" in caplog.text
    assert reason in caplog.text


def test_max_events_ends_a_run_with_no_until():
    context = SimulationContext(sim_id="Shop", factor=FAST, strict=False)
    context.add_arrival_stream("orders", spawn="pack")
    context._arrivals.plans["orders"] = ArrivalPlan(max_events=2)
    context.add_ingress(Messages(*({"id": n} for n in range(4))))
    seen = []

    @context.task(service_time=0)
    def pack(_instance, entity):
        seen.append(entity.attributes["id"])
        return {}

    context.run()
    assert seen == [0, 1]


def test_each_segment_takes_the_messages_that_come_in_it():
    shop = Shop({"id": 1}, (0.8, {"id": 2}))
    shop.wait_for_the_first()
    shop.context.run(until=250, segments=[{"until": 40}, {}])
    assert shop.ids == [1, 2]
    assert shop.seen[0][2] < 40 <= shop.seen[1][2]


def test_a_wait_that_is_given_up_leaves_nothing_behind():
    env = DynamicRealtimeEnvironment(factor=1)
    for _ in range(3):
        env.stream("orders").cancel()
    assert not env._message_stream("orders")._waits


def test_a_connector_with_an_arrival_of_its_own_is_left_alone():
    """One written for 1.6.0 may keep an `arrival`, for the paths it changes."""
    context = SimulationContext(sim_id="Shop", factor=0)
    provider = Messages()
    del provider.stream_arrival
    provider.arrival = ["orders"]
    context.add_ingress(provider)
    context.run(until=1)


def test_turning_a_source_off_and_on_loses_no_later_message():
    shop = Shop((0.3, {"id": 1}), off_mode="restart")
    shop.context.add_step(at=2, deactivate="orders")
    shop.context.add_step(at=4, activate="orders")
    shop.run()
    assert [key for key, _, _ in shop.seen] == ["orders-1"]


def test_a_drain_starts_no_message_that_comes_later(caplog):
    shop = Shop({"id": 1}, (0.6, {"id": 2}), seconds=100.0)
    shop.wait_for_the_first()
    shop.run(until=40, drain=True)
    assert shop.ids == [1]
    assert "ended with 1 messages for arrival 'orders'" in caplog.text


def test_a_backfill_holds_the_messages_until_the_run_is_live():
    live = START + timedelta(seconds=1000)
    shop = Shop({"id": 1}, factor=0, go_live_at=live, last=1)
    shop.until_last()
    assert shop.ids == [1]
    assert 1000 <= shop.seen[0][2] < 1010


def test_wait_for_arrival_gives_the_entities_of_a_stream():
    context = SimulationContext(sim_id="Shop", factor=FAST, strict=False)
    context.add_arrival_stream("orders")
    context.add_ingress(Messages({"id": 1}, {"id": 2}))
    context.start(until=200)
    taken = []

    def loop():
        while len(taken) < 2:
            entity = yield context.wait_for_arrival("orders")
            taken.append((entity.key, entity.attributes))

    context.env.process(loop())
    context.finish()
    assert taken == [("orders-1", {"id": 1}), ("orders-2", {"id": 2})]


def test_a_low_level_process_reads_the_messages():
    env = DynamicRealtimeEnvironment(factor=FAST, strict=False)
    cancelled, taken = threading.Event(), []

    class AfterCancel(Messages):
        async def run(self, ingress_queue):
            # A wait that has a message already keeps it when it is cancelled
            while not cancelled.is_set():
                await asyncio.sleep(0.001)
            await super().run(ingress_queue)

    env.setup_ingress([AfterCancel({"id": 1}, (0.05, {"id": 2}))])

    def loop():
        given_up = env.stream("orders")
        given_up.cancel()
        cancelled.set()
        while len(taken) < 2:
            taken.append((yield env.stream("orders")))

    try:
        env.run(until=env.process(loop()))
    finally:
        env.teardown()
    assert taken == [{"id": 1}, {"id": 2}]


def test_a_replication_starts_nobody_and_says_so_once(caplog):
    shops = []

    def model():
        shops.append(Shop({"id": 1}, factor=0))
        shops[-1].context.add_arrival("walk_ins", "constant", value=1, spawn="pack")
        return shops[-1].context

    for seed in (1, 2):
        run_once(model, until=3, seed=seed)
        keys = {key.partition("-")[0] for key, _, _ in shops[-1].seen}
        assert keys == {"walk_ins"}
    assert caplog.text.count("has no ingress, so no message") == 1


def _streaming_model():
    return Shop(factor=0).context


def test_replications_in_other_processes_say_so_here(caplog):
    run_replications(_streaming_model, [1, 2], until=3, workers=2)
    assert caplog.text.count("has no ingress, so no message") == 1


def test_a_sample_contacts_no_service(caplog, capsys):
    shop = Shop({"id": 1})
    shop.context.add_arrival("walk_ins", "constant", value=1, spawn="pack")
    preview_builder(shop.context, Preview(sample=2))
    shop.context.run(until=10)
    assert "has no ingress, so no message" in caplog.text
    assert "walk_ins-1" in capsys.readouterr().out


def refused(context, **start):
    with pytest.raises(ValueError) as error:
        context.start(until=5, **start)
    return str(error.value)


def test_the_refusals_of_a_run():
    assert "factor above 0, or go_live_at" in refused(Shop(factor=0).context)
    assert "run.steps cannot be used" in refused(Shop().context, steps=True)
    alone = SimulationContext(sim_id="Shop", factor=1)
    alone.add_arrival_stream("orders")
    assert "no ingress connector has arrival 'orders'" in refused(alone)
    alone.add_ingress(Messages(arrival="order"))
    assert "did you mean 'orders'" in refused(alone).lower()
    env = DynamicRealtimeEnvironment(factor=0)
    with pytest.raises(ValueError, match="needs a paced run"):
        env.setup_ingress([Messages()])


@pytest.mark.parametrize(
    "settings, reason",
    [
        ({"on_late": "drop"}, "they need time"),
        ({"max_lateness": 5}, "they need time"),
        ({"time": "at", "on_late": "wait"}, "on_late must be keep or drop"),
        ({"time": "at", "max_lateness": -1}, "max_lateness"),
        ({"fields": "id"}, "should be 'all'"),
    ],
)
def test_the_refusals_of_the_settings(settings, reason):
    context = SimulationContext(sim_id="Shop", factor=1)
    with pytest.raises(ValueError, match=reason):
        context.add_arrival_stream("orders", **settings)


def test_the_kafka_and_redis_connectors_make_stream_messages():
    for provider in (
        KafkaIngress("orders", "127.0.0.1:9", arrival="orders"),
        RedisIngress("redis://127.0.0.1:9", arrival="orders"),
    ):
        assert provider.queue_item({"id": 1}) == StreamMessage("orders", {"id": 1})
        assert "arrival" not in provider.kwargs


BLUEPRINT = """
simulation: {{sim_id: Shop, factor: 0.01}}
services: {{pack: {{dist: constant, value: 0}}}}
arrivals:
  orders: {{spawn: pack, {arrival}}}
tasks: {{pack: {{service: pack, payload: {{id: {{gen: attr, name: id}}}}}}}}
ingress:
  - {ingress}
"""
KAFKA = "{type: Kafka, arrival: orders, config: {topic: t, bootstrap_servers: b}}"


def load(tmp_path, arrival="stream: {}", ingress=KAFKA):
    path = tmp_path / "shop.yaml"
    path.write_text(BLUEPRINT.format(arrival=arrival, ingress=ingress))
    return SimulationContext.from_yaml(path)


def test_a_blueprint_with_a_stream(tmp_path):
    context = load(tmp_path, "stream: {fields: [id], time: at, max_lateness: 1 min}")
    assert context._arrivals.streams["orders"] == {
        "fields": ["id"],
        "time": "at",
        "max_lateness": 60,
        "on_late": "keep",
    }
    assert context._sinks.ingress[0].stream_arrival == "orders"
    node = build_graph(context).nodes[0]
    assert (node.label, node.features) == ("orders", ["arrivals from a stream"])


@pytest.mark.parametrize(
    "arrival, ingress, reason",
    [
        (
            "dist: constant, value: 1",
            KAFKA,
            "to arrival 'orders', which has no stream",
        ),
        (
            "stream: {}",
            "{type: Kafka, config: {topic: t, bootstrap_servers: b}}",
            "no ingress entry sends messages to arrival 'orders'",
        ),
        (
            "stream: {}",
            "{type: Local, arrival: orders, config: {schedule: []}}",
            "Local sends parameter changes only",
        ),
        (
            "stream: {}",
            KAFKA.replace("arrival: orders", "arrival: order"),
            "did you mean 'orders'",
        ),
        (
            "stream: {}",
            "{type: Kafka, config: {arrival: orders, topic: t, bootstrap_servers: b}}",
            "beside type",
        ),
        ("stream: {}, first_at: 3", KAFKA, "does not apply to a stream"),
        ("stream: {}, stagger: 3", KAFKA, "stagger does not apply to a stream"),
        ("stream: {}, group: 3", KAFKA, "a replay or a stream"),
        ("stream: {}, gap: 3", KAFKA, "not stream and gap"),
        ("stream: {on_late: drop}", KAFKA, "they need time"),
        ("stream: {fields: [id]}, key: {gen: attr, name: idd}", KAFKA, "'idd'"),
        ("stream: {fields: []}, key: {gen: attr, name: idd}", KAFKA, "'idd'"),
        ("stream: {fields: [id]}, key: {gen: expr, expr: attr.idd}", KAFKA, "'idd'"),
        (
            "stream: {fields: [id]}, key: {gen: attr, name: id}, initial: 2",
            KAFKA,
            "'id', which an entity with no row or message does not have",
        ),
        ("stream: {fields: [id]}, attributes: {a: {gen: attr, name: b}}", KAFKA, "'b'"),
    ],
)
def test_the_refusals_of_a_blueprint(tmp_path, arrival, ingress, reason):
    with pytest.raises(ValueError, match="(?i)" + reason):
        load(tmp_path, arrival, ingress)


def test_a_message_whose_key_from_a_function_is_in_the_model_starts_nobody(caplog):
    shop = Shop({"id": 1}, {"id": 2}, seconds=50, key=lambda number: "order")
    shop.run()
    assert shop.ids == [1]
    assert "skipped a start because an entity" in caplog.text


def test_a_message_that_waits_for_the_start_is_handed_over_then():
    env = DynamicRealtimeEnvironment(factor=0)
    stream = env._message_stream("orders")
    stream.starts_at = 10
    got = []

    def take():
        message = yield stream.next()
        got.append((env.now, message))

    env.process(take())
    stream.add("first")
    stream.deliver()
    env.run(until=20)
    assert got == [(10, "first")]
