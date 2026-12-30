"""The steps of the engine that must not slow down with the length of a queue, the number
of waiting tasks or the length of a run, each against the plain way to do the same."""

import asyncio
import gc
import math
import queue
import sys
import threading
import time
from collections import Counter
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import numpy as np
import pytest
import simpy

import desflow.connectors.ingress.kafka as kafka_ingress
import desflow.core.environment as environment
from desflow import (
    ConsoleEgress,
    DynamicRealtimeEnvironment,
    KafkaIngress,
    SimulationContext,
    Unit,
    UnitResource,
)
from desflow.builder.context import parts_of
from desflow.connectors.egress.base import BaseEgress, group_rows, warn_skipped
from desflow.connectors.ingress.base import BaseIngress
from desflow.core import families, statistics
from desflow.core.expressions import Expression
from desflow.core.statistics import _PERCENTILES, _Observations
from desflow.core.streams import MessageStream
from desflow.internal import is_internal
from desflow.models.flow import Entity
from desflow.resources.store import DynamicStore
from desflow.resources.base import RankedQueue
from desflow.values import Template, template
from tests.conformance.harness import run_builder


def events_of(folder, text, until):
    """The events of a blueprint as `(time, key, task, value)`."""
    (folder / "model.yaml").write_text(text)
    app = SimulationContext.from_yaml(folder / "model.yaml")
    records = run_builder(app, until)
    return [
        (r["sim_ts"], r["key"], r["task"], r["value"])
        for r in records
        if r["stream_type"] == "event"
    ]


# Waits on a condition

CONDITIONS = """
simulation: {sim_id: S, factor: 0, random_seed: 3}
variables: {open: 0}
resources: {desk: {current_cap: 1, max_cap: 3}}
containers: {tank: {max_cap: 100, level: 0}}
services: {serve: {dist: exponential, mean: 3}}
arrivals:
  jobs: {dist: exponential, mean: 2, spawn: work}
  fills: {dist: constant, value: 7, spawn: fill}
  waits:
    dist: constant
    value: 5
    attributes: {limit: {gen: integer, bounds: [1, 40]}}
    spawn: wait_here
tasks:
  work: {resource: desk, service: serve, payload: {e: work}}
  fill: {put: {container: tank, amount: 3}, payload: {e: fill}}
  wait_here:
    wait: {condition: "CONDITION"}
    payload: {e: went}
scenario:
  - {at: 60, path: S.variables.open, value: 1}
  - {at: 90, path: S.variables.open, value: 0}
  - {at: 140, path: S.variables.open, value: 1}
"""


@pytest.mark.parametrize(
    "condition, followed",
    [
        ("level.tank >= attr.limit", True),
        ("queue.desk == 0 and users.desk == 0", True),
        ("registry['S.variables.open'] == 1", True),
        ("queue.desk > 2 or level.tank > 30", True),
        ("(level.tank if users.desk else 0) >= attr.limit", True),
        # The clock is not followed, so it is evaluated after each change
        ("level.tank + t / 10 >= attr.limit", False),
    ],
)
def test_a_wait_ends_when_it_would_if_each_change_evaluated_it(
    condition, followed, monkeypatch, tmp_path
):
    text = CONDITIONS.replace("CONDITION", condition)
    evaluated = Counter()
    real = Expression.evaluate

    def counted(self, scope):
        evaluated["times"] += 1
        return real(self, scope)

    # A simulation that an earlier test left midway checks its waits when Python frees
    # it, so it is freed before the count
    gc.collect()

    monkeypatch.setattr(Expression, "evaluate", counted)
    found = events_of(tmp_path, text, 200)
    fewer = evaluated.pop("times")
    monkeypatch.setattr(Expression, "inputs", lambda self, scope: None)
    assert found == events_of(tmp_path, text, 200)
    assert any(value == {"e": "went"} for *_, value in found)
    if followed:
        assert fewer < evaluated["times"]
    else:
        assert fewer == evaluated["times"]


def test_a_wait_sees_an_attribute_that_another_task_changes():
    app = SimulationContext("S", factor=0)
    app.add_variable("tick", 0)
    held = []

    @app.task(name="park", wait={"condition": "attr.ready == 1"})
    def park(task_id):
        return {"e": "went"}

    @app.add_process
    def drive(context):
        from desflow import Entity

        entity = Entity(key="a", arrival="x", attributes={"ready": 0})
        held.append(entity)
        context.spawn(park(0, entity=entity))
        yield context.env.timeout(5)
        entity.attributes["ready"] = 1
        yield context.env.timeout(5)
        context.env.registry.update("S.variables.tick", 1)

    records = run_builder(app, 20)
    went = [r["sim_ts"] for r in records if r["value"] == {"e": "went"}]
    # An attribute alone tells nobody. The next change of the model has it read
    assert went == [10.0]


# The event queue


def test_peek_gives_the_first_event_of_the_model():
    env = DynamicRealtimeEnvironment(factor=0)
    rng = np.random.default_rng(1)
    assert env.peek() == math.inf
    for size in (1, 5, 40, 300):
        for _ in range(size):
            due = float(rng.integers(0, 50))
            (env.internal_timeout if rng.random() < 0.6 else env.timeout)(due)
        while env._queue:
            plain = min(
                (due for due, _, _, event in env._queue if not is_internal(event)),
                default=math.inf,
            )
            assert env.peek() == plain
            simpy.Environment.step(env)


# The ingress


class OneMessage(BaseIngress):
    """Sends one change after a moment of real time."""

    sent = threading.Event()

    async def run(self, ingress_queue):
        await asyncio.sleep(0.2)
        ingress_queue.put(("S.variables.open", 1))
        self.sent.set()
        await asyncio.sleep(999)


def looks(factor, until, extra=None):
    """How often a run looked for messages, and the value of the variable at the end."""
    OneMessage.sent.clear()
    app = SimulationContext("S", factor=factor, strict=False)
    app.add_variable("open", 0)
    app.add_ingress(OneMessage())
    count = Counter()

    @app.add_process
    def watch(context):
        real = context.env.internal_timeout

        def counted(delay, *args, **given):
            count["looks"] += 1
            return real(delay, *args, **given)

        context.env.internal_timeout = counted
        yield context.env.timeout(until / 2)
        if extra is not None:
            extra()
        yield context.env.timeout(until / 2)

    app.run(until=until)
    return count["looks"], app.env.registry.get("S.variables.open").value


def test_an_unpaced_run_looks_for_messages_by_real_time():
    count, _ = looks(0, 100_000)
    # Every 0.1 simulated seconds would be a million
    assert count < 20_000


def test_an_unpaced_run_still_takes_a_message():
    def arrives():
        assert OneMessage.sent.wait(10)
        time.sleep(0.2)  # the model looks again after this much real time

    _, value = looks(0, 100_000, extra=arrives)
    assert value == 1


def test_a_paced_run_looks_every_tenth_of_a_simulated_second():
    count, value = looks(0.05, 10, extra=lambda: OneMessage.sent.wait(10))
    assert value == 1
    assert count >= 95


# Queues, stores and units


class Waiting(simpy.Event):
    """An event of a ranked queue."""

    def __init__(self, env, rank):
        super().__init__(env)
        self._rank = rank


def test_an_event_leaves_a_ranked_queue_as_from_a_list():
    env = simpy.Environment()
    rng = np.random.default_rng(2)
    ranks = [(int(rng.integers(0, 5)), number) for number in range(300)]
    waiting = [Waiting(env, rank) for rank in ranks]
    ranked = RankedQueue()
    plain = sorted(waiting, key=lambda event: event._rank)
    for event in waiting:
        ranked.append(event)
    assert list(ranked) == plain
    for place in rng.permutation(300):
        event = waiting[place]
        ranked.remove(event)
        plain.remove(event)
        assert list(ranked) == plain


@pytest.mark.parametrize("filters", [False, True])
def test_a_store_serves_gets_as_before_and_after_the_first_filter(filters):
    log = []

    def take(env, store, name, wanted):
        item = yield store.get(wanted) if wanted else store.get()
        log.append((env.now, name, item))

    def model(env, store):
        log.clear()
        for number in range(6):
            env.process(take(env, store, f"a{number}", None))
        if filters:
            env.process(take(env, store, "odd", lambda item: item % 2))
            env.process(take(env, store, "large", lambda item: item > 6))
        for number in range(6, 9):
            env.process(take(env, store, f"b{number}", None))

        def fill():
            for item in range(12):
                yield env.timeout(1)
                yield store.put(item)

        env.process(fill())
        env.run(until=30)
        return list(log)

    env = DynamicRealtimeEnvironment(factor=0)
    ours = model(env, DynamicStore(env, "S", "shelf"))
    plain = simpy.Environment()
    assert ours == model(plain, simpy.FilterStore(plain))


def skilled(count, monkeypatch=None):
    """Two units and requests for three skills, one of which few ask for."""
    env = DynamicRealtimeEnvironment(factor=0)
    units = {
        "ana": Unit(skills=["phone", "rare"]),
        "ben": Unit(skills=["phone"]),
        "cat": Unit(skills=["laptop"]),
    }
    techs = UnitResource(env, "S", "techs", units=units)
    rng = np.random.default_rng(4)
    log = []

    def serve(number, skill):
        yield env.timeout(number * 0.5)
        with techs.request(skill=skill, priority=int(rng.integers(0, 2))) as request:
            yield request
            log.append((env.now, number, skill, request.unit.name))
            yield env.timeout(float(rng.integers(1, 6)))

    for number in range(count):
        skill = rng.choice(["phone", "phone", "laptop", "rare", ""])
        env.process(serve(number, str(skill) or None))
    env.run(until=5000)
    return log


def test_units_with_skills_take_the_requests_they_took_before(monkeypatch):
    found = skilled(300)
    assert len(found) == 300

    class Nothing(set):
        """The skills asked for, as before the scan could end at them."""

        def __eq__(self, other):
            return False

        __hash__ = None  # type: ignore[assignment]

    real = UnitResource.__init__

    def whole(self, *args, **given):
        real(self, *args, **given)
        self._asked = Nothing()

    monkeypatch.setattr(UnitResource, "__init__", whole)
    assert skilled(300) == found


# Statistics


def test_the_percentiles_are_those_of_numpy():
    rng = np.random.default_rng(5)
    kept = _Observations(True)
    values = []
    for size in (1, 3, 200, 1, 50):
        for value in rng.exponential(3, size).tolist():
            kept.add(value)
            values.append(value)
        assert kept.percentiles() == np.percentile(values, _PERCENTILES).tolist()
        assert kept.percentiles() == np.percentile(values, _PERCENTILES).tolist()
        # A wait that went on changes a value that was read already
        kept.extend(0, values[0], 2.5)
        values[0] += 2.5
        assert kept.percentiles() == np.percentile(values, _PERCENTILES).tolist()


def test_a_reading_after_a_few_new_values_gives_the_percentiles_of_numpy():
    """A few values are put into the sorted ones, and many are sorted with them."""
    rng = np.random.default_rng(6)
    for scale in (1e-9, 3, 1e12):
        kept, values = _Observations(True), []
        for size in (1, 2, 400, *[3] * 40, 900, 1, 0, 5):
            for value in (rng.exponential(scale, size).round(12)).tolist():
                kept.add(value)
                values.append(value)
            assert kept.percentiles() == np.percentile(values, _PERCENTILES).tolist()


def test_many_new_values_after_a_long_history_are_sorted_with_it(monkeypatch):
    """To put each of many values in its place takes longer than to sort them all."""
    put_in = []
    real = statistics.bisect.insort_right
    monkeypatch.setattr(
        statistics.bisect,
        "insort_right",
        lambda kept, value: put_in.append(value) or real(kept, value),
    )
    rng = np.random.default_rng(7)
    kept, values = _Observations(True), []
    for size, few in ((20_000, 0), (50, 50), (300, 300), (600, 0)):
        for value in rng.exponential(3, size).tolist():
            kept.add(value)
            values.append(value)
        put_in.clear()
        assert kept.percentiles() == np.percentile(values, _PERCENTILES).tolist()
        assert len(put_in) == few


def test_values_put_into_a_long_history_move_only_their_block(monkeypatch):
    """The blocks are split as they grow, and give the percentiles of numpy, also with
    equal values and with new values below and above all the others."""
    monkeypatch.setattr(statistics, "_BLOCK", 8)
    rng = np.random.default_rng(8)
    kept, values = _Observations(True), []
    for low, size in ((5, 900), *[(0, 7), (5, 9), (20, 11)] * 30):
        for value in (low + rng.integers(0, 5, size) / 2).tolist():
            kept.add(value)
            values.append(value)
        assert kept.percentiles() == np.percentile(values, _PERCENTILES).tolist()
    blocks = kept._sorted._blocks
    assert sum(blocks, []) == sorted(values)
    assert max(map(len, blocks)) <= 16


def test_the_readings_of_a_resource_are_made_only_for_an_observer_that_takes_them():
    from desflow.core.observer import RunObserver
    from desflow.core.visits import ObservedVisits, SharedVisits

    def observed(**given):
        visits = ObservedVisits.__new__(ObservedVisits)
        nothing = [lambda *args: None] * 4
        visits._observer, visits._enough = RunObserver(*nothing, **given), False
        return visits

    without, with_levels = observed(), observed(on_level=lambda *args: None)
    assert (without.takes_levels, with_levels.takes_levels) == (False, True)
    assert SharedVisits([without, with_levels]).takes_levels
    assert not SharedVisits([without]).takes_levels
    # The observer has all it takes
    with_levels._enough = True
    assert not with_levels.takes_levels


# Streams


def test_a_closed_stream_counts_late_messages_and_keeps_none():
    env = DynamicRealtimeEnvironment(factor=0)
    stream = MessageStream(env, "orders")
    stream.add("early")
    stream.open = False
    for number in range(1000):
        stream.add(number)
    assert len(stream._held) == 1
    assert stream.unread == 1001


def test_a_burst_of_messages_does_not_look_at_each_event_again():
    env = DynamicRealtimeEnvironment(factor=0)
    stream = MessageStream(env, "orders")
    reads = Counter()

    class Carrier:
        processed = False

        def __getattribute__(self, name):
            if name == "processed":
                reads["processed"] += 1
            return object.__getattribute__(self, name)

    for _ in range(5000):
        stream.carry(Carrier())
    assert reads["processed"] < 20_000
    assert stream.unread == 5000


# Families, templates and rows


def test_a_family_with_very_many_members_is_named_once(monkeypatch, caplog, tmp_path):
    monkeypatch.setattr(families, "_MANY_MEMBERS", 20)
    text = """
simulation: {sim_id: S, factor: 0}
resources: {desk: {family: true, current_cap: 1}}
arrivals: {jobs: {dist: constant, value: 1, attributes: {n: {gen: sequence}}, spawn: work}}
tasks:
  work: {resource: {of: desk, key: "attr.n"}, service_time: 1, payload: {e: 1}}
"""
    events_of(tmp_path, text, 60)
    said = [r.getMessage() for r in caplog.records if "members" in r.getMessage()]
    assert len(said) == 1
    assert "resource family 'desk' has 20 members" in said[0]


@pytest.mark.parametrize("inside", [True, False])
def test_a_template_made_in_a_function_is_named_once(inside, monkeypatch, caplog):
    monkeypatch.setattr(template, "_MANY_TEMPLATES", 20)
    app = SimulationContext("S", factor=0)
    app.add_arrival("jobs", "constant", value=1, spawn="work")
    outside = Template({"n": {"gen": "integer", "bounds": [1, 5]}})

    @app.task()
    def work(task_id):
        if inside:
            return Template({"n": {"gen": "integer", "bounds": [1, 5]}})
        return outside

    run_builder(app, 60)
    said = [r for r in caplog.records if "templates with no name" in r.getMessage()]
    assert len(said) == (1 if inside else 0)


def test_weighted_rows_are_those_numpy_chooses(tmp_path):
    weights = [0, 3, 1, 0, 6.5, 2]
    (tmp_path / "rows.csv").write_text(
        "name,weight\n" + "".join(f"r{i},{w}\n" for i, w in enumerate(weights))
    )
    text = """
simulation: {sim_id: S, factor: 0, random_seed: 8}
arrivals: {jobs: {dist: constant, value: 1, spawn: work}}
tasks:
  work: {payload: {row: {gen: row, file: rows.csv, order: random, weight: weight}}}
"""
    (tmp_path / "shop.yaml").write_text(text)

    def names(choose=None):
        app = SimulationContext.from_yaml(tmp_path / "shop.yaml")
        records = run_builder(app, 500)
        return [r["value"]["row"]["name"] for r in records if "row" in r["value"]]

    found = names()
    from desflow.values import runtime

    class Chosen:
        """What the program did before: one `choice` for each row."""

        def __init__(self, rng):
            self._rng = rng

        def searchsorted(self, drawn, side):
            shares = np.array(weights) / sum(weights)
            return drawn(len(weights), p=shares)

    class Generator:
        def __init__(self, rng):
            self._rng = rng

        def random(self):
            return self._rng.choice

        def __getattr__(self, name):
            return getattr(self._rng, name)

    real = runtime.ValueRuntime.rng
    with (
        patch.object(
            runtime.ValueRuntime, "rng", lambda self, node: Generator(real(self, node))
        ),
        patch.object(runtime._RowCursor, "shares", lambda self, n, r: Chosen(None)),
    ):
        assert names() == found
    assert len(found) >= 499 and set(found) == {"r1", "r2", "r4", "r5"}


# Sinks and connectors


def test_a_router_that_fails_costs_one_record(caplog):
    records = [
        {"stream_type": "event", "key": str(n), "value": {"n": n}} for n in range(5)
    ]

    def route(record):
        if record["value"]["n"] == 2:
            raise KeyError("no table")
        return "orders"

    skipped = Counter()
    rows = group_rows(records, route, None, skipped=skipped)
    assert [row["value"]["n"] for row in rows["orders"]] == [0, 1, 3, 4]
    assert skipped["router_error"] == 1
    sink = SimpleNamespace(lost_records=0)
    warn_skipped(sink, skipped)
    assert sink.lost_records == 1
    assert "The router failed on a record" in caplog.text
    assert "1 made the router fail" in caplog.text


async def _until(true):
    for _ in range(1000):
        if true():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("waited too long")


@pytest.mark.asyncio
async def test_a_reader_that_pauses_the_console_does_not_hold_the_other_sinks(
    monkeypatch,
):
    goes_on = threading.Event()
    lines = []

    class Paused:
        def write(self, text):
            goes_on.wait(10)
            lines.append(text)

        def flush(self):
            pass

    monkeypatch.setattr(sys, "stdout", Paused())
    batches = queue.Queue()
    batches.put([{"stream_type": "event", "key": "a", "value": 1}])
    sink = ConsoleEgress(format="json")
    task = asyncio.create_task(sink.run(batches))
    begin = time.perf_counter()
    await _until(lambda: getattr(sink, "active_tasks", 0) == 1)
    await asyncio.sleep(0.2)
    assert time.perf_counter() - begin < 5
    assert sink.active_tasks == 1 and not lines
    goes_on.set()
    await _until(lambda: not sink.active_tasks)
    assert len(lines) == 1
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)


class Slow(BaseEgress):
    """A sink of a user that keeps no count of its work under way."""

    def __init__(self):
        super().__init__()
        self.written = []

    async def run(self, egress_queue):
        while True:
            try:
                batch = egress_queue.get_nowait()
            except queue.Empty:
                await asyncio.sleep(0.01)
                continue
            await asyncio.sleep(0.4)
            self.written += batch


def test_the_end_of_a_run_waits_for_a_sink_without_a_count_of_its_work():
    app = SimulationContext("S", factor=0)
    sink = Slow()
    assert not hasattr(sink, "active_tasks")
    app.add_egress(sink)
    app.add_arrival("jobs", "constant", value=1, max_events=3, spawn="work")

    @app.task()
    def work(task_id):
        return {"n": task_id}

    app.run(until=10)
    values = [r["value"] for r in sink.written if r["stream_type"] == "event"]
    assert [v for v in values if v and "n" in v] == [{"n": n} for n in range(3)]
    assert not app.env.lost_records


def test_a_sink_that_is_still_closing_is_named(monkeypatch, caplog):
    class Closing(Slow):
        async def run(self, egress_queue):
            try:
                await super().run(egress_queue)
            finally:
                time.sleep(0.6)

    monkeypatch.setattr(environment, "_EGRESS_STOP_SECONDS", 0.1)
    app = SimulationContext("S", factor=0)
    app.add_egress(Closing())
    app.add_arrival("jobs", "constant", value=1)
    app.run(until=5)
    assert "A sink was still closing" in caplog.text


@pytest.mark.asyncio
async def test_kafka_ingress_pauses_while_the_simulation_is_behind(monkeypatch):
    monkeypatch.setattr(kafka_ingress, "_MOST_WAITING", 10)
    given = Counter()
    message = b'{"path": "S.variables.open", "value": 1}'

    class Consumer:
        def __init__(self):
            self.start, self.stop = AsyncMock(), AsyncMock()

        async def __aiter__(self):
            while True:
                given["messages"] += 1
                yield MagicMock(topic="t", value=message)

    waiting = queue.Queue()
    with patch.object(kafka_ingress, "AIOKafkaConsumer", return_value=Consumer()):
        task = asyncio.create_task(
            KafkaIngress("t", bootstrap_servers="b:9092").run(waiting)
        )
        await _until(lambda: given["messages"] == 11)
        await asyncio.sleep(0.1)
        assert waiting.qsize() == 10 and given["messages"] == 11
        for _ in range(4):
            waiting.get_nowait()
        await _until(lambda: given["messages"] == 15)
        await asyncio.sleep(0.1)
        assert waiting.qsize() == 10 and given["messages"] == 15
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.asyncio
async def test_plain_json_is_decoded_without_a_thread(monkeypatch):
    def refuse(*args, **given):
        raise AssertionError("a thread was asked for")

    monkeypatch.setattr(asyncio, "to_thread", refuse)
    sink = KafkaIngress("t", bootstrap_servers="b:9092")
    found = await sink._deserialize(kafka_ingress.JsonDeserializer(), "t", b'{"a": 1}')
    assert found == {"a": 1}


# Conditions and subscriptions


@pytest.mark.parametrize("replaced", [False, True])
def test_a_wait_sees_a_name_that_is_added_and_attributes_that_are_replaced(replaced):
    """`\u03bc` and `\u00b5` are one letter to Python, and two keys of a dictionary."""
    app = SimulationContext(sim_id="S", factor=0)
    entity = Entity(key="e", arrival="a", attributes={"\u00b5s": 0})
    ended = []

    @app.task(wait={"condition": "attr.\u03bcs == 1"})
    def hold(task_id):
        ended.append(app.env.now)
        return {"x": 1}

    @app.add_process
    def start(context):
        parts = parts_of(context)
        parts.tasks.start(context, parts, "hold", entity, None)
        yield context.env.timeout(1)
        if replaced:
            entity.attributes = {"\u03bcs": 1}
        else:
            entity.attributes["\u03bcs"] = 1
        context.env.notify_change()

    run_builder(app, 10, raises=True)
    assert ended == [1]


def test_a_process_that_subscribes_again_and_again_keeps_no_callbacks():
    app = SimulationContext(sim_id="S", factor=0)
    kept = []

    @app.add_process
    def watch(context):
        me = context.env.active_process
        for _ in range(200):
            context.subscribe(context.env.timeout(0.1))
            with pytest.raises(simpy.Interrupt):
                yield context.env.timeout(1)
        yield context.env.timeout(1)
        kept.append(len(me.callbacks))

    run_builder(app, 1000, raises=True)
    assert kept == [0]
