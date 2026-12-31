"""The short ways of the registry and of `expr` do what the general ones do."""

import asyncio
import dataclasses
import math
import queue
import random

import numpy as np
import pytest
import simpy

from desflow import CapacityConfig, SimulationContext
from desflow.builder.flow import LiveScope
from desflow.builder.task import TaskFailed
from desflow.connectors.egress.base import BaseEgress
from desflow.core.expressions import Scope
from desflow.core.registry import ParamRejected, SimulationRegistry
from desflow.resources.resource import DynamicResource, QueueFull
from desflow.resources.units import _ORDERS, CHOICES, UnitResource
from desflow.values import models
from desflow.values.models import Expr

PATHS = {
    "number": "Shop.variables.number",
    "real": "Shop.variables.real",
    "flag": "Shop.variables.flag",
    "text": "Shop.variables.text",
    "table": "Shop.variables.table",
    "nothing": "Shop.variables.nothing",
    "rate": "Shop.arrival.orders.rate",
    "capacity": "Shop.resources.desk.current_cap",
    "level": "Shop.containers.tank.level",
    "missing": "Shop.variables.missing",
}
VALUES = [
    0, 3, 5, 5.0, -2, 9.5, True, None, "7", "words", {"a": 1}, [1],
    math.inf, -math.inf, math.nan, 1e300, 10**400, np.float64(2.5), np.int64(4),
]  # fmt: skip


class Keep(BaseEgress):
    """A sink that keeps the payload of every event, as the object it was given."""

    def __init__(self):
        self.payloads = []

    async def run(self, egress_queue):
        while True:
            try:
                records = egress_queue.get_nowait()
            except queue.Empty:
                await asyncio.sleep(0.01)
                continue
            self.payloads += [
                r["value"] for r in records if r["stream_type"] == "event"
            ]


def payloads(path, until):
    app, sink = SimulationContext.from_yaml(path), Keep()
    app.add_egress(sink)
    app.run(until=until)
    return sink.payloads


def registry_of():
    context = SimulationContext(sim_id="Shop", factor=0)
    held = {"number": 5, "real": 5.5, "flag": True, "text": "a", "table": {"a": 1}}
    for name, value in {**held, "nothing": None}.items():
        context.add_variable(name, value)
    context.add_arrival("orders", "exponential", rate=2, spawn="order")
    context.add_resource("desk", current_cap=2, max_cap=4)
    context.add_container("tank", current_cap=10, level=3)
    context.task(name="order")(lambda task_id: {})
    context.start(until=10)
    return context.env.registry


def outcome(path, value, way, listens):
    """Everything that one change does, as text, because nan is not itself."""
    registry, heard, woken = registry_of(), [], []
    if listens:
        registry.on_change.append(heard.append)
    notify = registry.env.notify_change
    registry.env.notify_change = lambda: (woken.append(1), notify())
    try:
        result = getattr(registry, way)(path, value, source="test", reason="why")
    except ParamRejected as error:
        result = f"refused: {error}"
    held = registry._values.get(path)
    stored = None
    if held is not None:
        kind = registry._kinds[path]
        config = registry._configs.get(kind.config)
        kept = config.get(kind.attr) if isinstance(config, dict) else None
        stored = (type(held.value), held.value, kept, len(held._signal.items))
    return repr((result, heard, len(woken), stored))


@pytest.mark.parametrize("name", PATHS)
@pytest.mark.parametrize("way", ["change", "update"])
def test_a_number_is_stored_as_by_the_general_way(name, way, monkeypatch):
    cases = [(PATHS[name], value, way, each) for value in VALUES for each in (0, 1)]
    short = [outcome(*case) for case in cases]
    monkeypatch.setattr(SimulationRegistry, "_set_number", lambda *_: False)
    assert short == [outcome(*case) for case in cases]


def test_a_number_over_a_number_takes_the_short_way(monkeypatch):
    registry = registry_of()
    monkeypatch.setattr(registry, "check_value", None)
    registry.update(PATHS["number"], 4)
    assert registry.change(PATHS["number"], 2.5).old == 4
    assert registry.get(PATHS["number"]).value == 2.5


EXPRESSIONS = """
simulation: {sim_id: Shop, factor: 0, random_seed: 3}
variables: {stock: 10, table: {a: 1}}
arrivals:
  orders: {dist: constant, value: 1, spawn: order, attributes: {size: 2}}
tasks:
  order:
    vars:
      row: %s
      n: 3
    payload:
      x: {gen: expr, expr: "%s"}
      y: [{gen: expr, expr: "%s"}]
"""
ROW = "{a: 1, b: null, c: [1, 2], d: {e: 5}, f: text}"


@pytest.mark.parametrize(
    "row,expr",
    [
        *((ROW, f"row['{key}']") for key in "abcdfz"),
        *((ROW, text) for text in ("n", "n + 1", "n / 0", "n - row['a']", "row", "nobody")),
        *((ROW, text) for text in ("row['a'] + row['z']", "n < 5", "n == 3", "n // 2")),
        *((ROW, text) for text in ("attr.size + n", "attr.other", "[k for k in row]")),
        (ROW, "[row for row in [1, 2]]"),
        *((ROW, text) for text in ("n * 2", "n * 0.5 + 1", "2 * (n - 1) * n < 13")),
        *((ROW, text) for text in ("row['c'] * 2", "row['f'] * n", "row['b'] * 2")),
        *((ROW, text) for text in ("n * 2 and n * 3", "[n, n * 2]", "-(n * 2)", "(n * 2) % 4")),
        (ROW, "row['f'] * 2000000"),
        (ROW, "nobody * 2"),
        (ROW, "registry['Shop.variables.stock'] - 1"),
        (ROW, "registry['Shop.variables.table']"),
        (ROW, "registry['Shop.variables.none']"),
        ("[4, 5]", "row[1]"),
        ("[4, 5]", "row['a']"),
        ("7", "row['a']"),
        ("word", "row[0]"),
    ],
)  # fmt: skip
def test_an_expression_gives_the_value_or_error_of_the_general_way(
    row, expr, tmp_path, monkeypatch
):
    path = tmp_path / "shop.yaml"
    path.write_text(EXPRESSIONS % (row, expr, expr), encoding="utf-8")

    def result():
        try:
            return payloads(path, 3.5)
        except (ValueError, TaskFailed) as error:
            return type(error), str(error)

    short = result()
    monkeypatch.setattr(models, "direct_reader", lambda _: None)
    monkeypatch.setattr(Expr, "short", lambda *_: None)
    assert short and short == result()


def test_a_field_with_the_name_of_another_column_holds_its_own_column(tmp_path):
    path = tmp_path / "shop.yaml"
    path.write_text(
        """
simulation: {sim_id: Shop, factor: 0, random_seed: 3}
arrivals: {orders: {dist: constant, value: 1, spawn: order}}
tasks:
  order:
    vars:
      customer: {name: Ada, city: Oslo, value: 7, held: 8, key: 9}
    payload:
      name: {gen: expr, expr: "customer['city']"}
      city: {gen: expr, expr: "customer['name']"}
      key: {gen: expr, expr: "customer['value']"}
      value: {gen: expr, expr: "customer['held']"}
      held: {gen: expr, expr: "customer['key']"}
"""
    )
    expected = {"name": "Oslo", "city": "Ada", "key": 7, "value": 8, "held": 9}
    assert payloads(path, 1.5) == [expected]


LATEST = """
simulation: {sim_id: Shop, factor: 0, random_seed: 3}
arrivals:
  makes: {dist: constant, value: 1, spawn: make}
  picks: {dist: constant, value: 1, first_at: 5.5, spawn: pick}
tasks:
  make:
    payload:
      who: {gen: integer, bounds: [1, 3]}
      version: {gen: sequence, start: 1}
      more: {list: [1, 2]}
  pick:
    payload:
      row: {gen: lookup, task: make, latest_by: who}
      part: {gen: lookup, task: make, latest_by: who, path: more.list}
"""


def test_the_newest_row_of_a_value_is_a_copy_and_the_same_as_the_general_way(
    tmp_path, monkeypatch
):
    from desflow.values.runtime import ValueRuntime

    path = tmp_path / "latest.yaml"
    path.write_text(LATEST, encoding="utf-8")

    def picks():
        got = payloads(path, 40)
        return [each for each in got if "part" in each], got

    short, got = picks()
    assert len(short) > 20 and all(each["part"] == [1, 2] for each in short)
    # A sink that changes a record it was given changes no row of the history
    made = {id(each["more"]) for each in got if "more" in each}
    assert not made & {id(each["row"]["more"]) for each in short}
    monkeypatch.setattr(
        ValueRuntime,
        "_lookup_and_kind",
        lambda run, node: (lambda scope: run.lookup(node, scope), False),
    )
    assert short == picks()[0]


class Told:
    """In place of the statistics: what a resource tells them, and when."""

    _averages, visits, on_change = {"all": True}, None, False

    def __init__(self, env):
        self.env, self.calls, self.resource = env, [], None

    def add(self, category, name, resource):
        self.resource = resource

    def changed(self, category, name):
        resource = self.resource
        waiting = [request.priority for request in resource.put_queue]
        self.calls.append((self.env.now, resource.in_use, waiting))


def used(seed, is_ordinary, settings):
    """What happens to 150 users of a resource whose capacity and line limit change."""
    draw = random.Random(seed)
    env = simpy.Environment()
    env.registry = SimulationRegistry(env)
    env.registry.register_resource(
        "Shop", "desk", CapacityConfig(current_cap=2, max_cap=4)
    )
    env.stats = Told(env)
    desk = DynamicResource(env, "Shop", "desk", **settings)
    assert desk._is_ordinary
    desk._is_ordinary = is_ordinary
    seen = []

    def user(n, start, rank, work, patience):
        yield env.timeout(start)
        try:
            request = desk.request(priority=rank, preempt=n % 5 != 0)
        except QueueFull as error:
            seen.append((env.now, n, str(error)))
            return
        try:
            yield request | env.timeout(patience)
            seen.append((env.now, n, request.triggered, request.usage_since))
            if request.triggered:
                yield env.timeout(work)
        except simpy.Interrupt as interrupt:
            seen.append((env.now, n, interrupt.cause.usage_since))
        request.cancel()
        released = desk.release(request)
        seen.append((env.now, n, released.triggered, len(desk.users)))
        yield released
        seen.append((env.now, n, len(desk.users), len(desk.put_queue)))

    def changes():
        for capacity, limit in [(3, None), (0, 2), (1, None), (4, 1), (2, None)]:
            yield env.timeout(12)
            env.registry.update("Shop.resources.desk.current_cap", capacity)
            env.registry.update("Shop.resources.desk.queue_limit", limit)

    def watch(name):
        while True:
            yield getattr(desk, name)()
            seen.append((env.now, name))
            yield env.timeout(0.5)

    ranks = [0, 1, 2, 1.5]
    for n in range(150):
        # Whole times, so that many things happen at one instant
        env.process(
            user(
                n,
                draw.randrange(70),
                draw.choice(ranks),
                draw.randrange(4),
                draw.randrange(1, 9),
            )
        )
    env.process(changes())
    env.process(watch("when_busy"))
    env.process(watch("when_idle"))
    env.run(until=90)
    return seen, env.stats.calls, next(env._eid)


@pytest.mark.parametrize("seed", range(5))
@pytest.mark.parametrize(
    "settings",
    [
        {},
        {"queue": "lifo"},
        {"queue": "priority"},
        {"queue": "priority", "ties": "lifo"},
        {"queue": "priority", "preempt": True},
        {"queue_limit": 3},
    ],
    ids=str,
)
def test_an_ordinary_resource_does_what_a_changed_one_does(seed, settings):
    """`_is_ordinary` takes several steps in one call. The records of the changes, the
    interrupts and the number of events are those of the steps one by one."""
    assert used(seed, True, settings) == used(seed, False, settings)


def test_a_subclass_of_a_resource_takes_every_step():
    class Mine(DynamicResource):
        def _do_put(self, request):
            asked.append(request)
            return super()._do_put(request)

    env, asked = simpy.Environment(), []
    env.registry = SimulationRegistry(env)
    desk = Mine(env, "Shop", "desk")
    request = desk.request()
    assert asked == [request] and not desk._is_ordinary


def test_an_environment_of_another_kind_is_told_of_each_request():
    class Told(simpy.Environment):
        changes = 0

        def notify_change(self):
            self.changes += 1

    env = Told()
    env.registry = SimulationRegistry(env)
    desk = DynamicResource(env, "Shop", "desk")
    env.changes = 0
    desk.request()
    assert env.changes == 2  # it is granted, and the call ends
    desk.request()
    assert env.changes == 3  # it waits


@pytest.mark.parametrize("choose", CHOICES)
def test_the_unit_picked_is_the_first_of_the_sorted_ones(choose):
    env = simpy.Environment()
    env.registry = SimulationRegistry(env)
    units = {name: {"speed": speed} for name, speed in zip("abcd", (1, 2, 2, 0.5))}
    team = UnitResource(env, "Shop", "team", units, choose=choose)
    draw, held = random.Random(3), []
    for _ in range(300):
        path = f"Shop.resources.team.units.{draw.choice('abcd')}.on_duty"
        env.registry.update(path, draw.random() < 0.8)
        env.run(until=env.now + 1)
        free = [unit for unit in team if unit.user is None and unit.on_duty]
        assert team.capacity == sum(unit.on_duty for unit in team)
        if free and draw.random() < 0.6:
            if choose != "in_order":
                free.sort(key=lambda unit: (_ORDERS[choose](unit), unit._idle))
            held.append(team.request())
            assert held[-1].unit is free[0]
        elif held:
            team.release(held.pop(draw.randrange(len(held))))


def test_the_scope_of_an_instance_has_every_field_of_a_scope(monkeypatch, tmp_path):
    """`of_instance` makes the `Scope` that `scope` makes, without its calls."""
    short, compared = LiveScope.of_instance, []

    def both(self, handed, **fields):
        given = {**fields, "upstream_payload": fields["upstream"]}
        del given["upstream"]
        long = self.scope(handed, given.pop("attributes"), **given)
        made = short(self, handed, **fields)
        for field in dataclasses.fields(Scope):
            ours, theirs = getattr(made, field.name), getattr(long, field.name)
            assert ours == theirs, field.name
        compared.append(made)
        return made

    monkeypatch.setattr(LiveScope, "of_instance", both)
    path = tmp_path / "shop.yaml"
    path.write_text(
        """
simulation: {sim_id: Shop, factor: 0, random_seed: 3}
resources: {packer: {current_cap: 1, max_cap: 1}}
stores: {shelf: {}}
arrivals: {orders: {dist: exponential, rate: 1, spawn: make}}
tasks:
  make: {put: {store: shelf}, payload: {id: {gen: sequence}}, next: pack}
  pack:
    get: {store: shelf}
    resource: packer
    vars: {hours: {gen: uniform, low: 0, high: 1}}
    service_time: hours + 0 * t
    payload: {id: {gen: expr, expr: item.id}, users: {gen: expr, expr: users.packer}}
    next: {when: [{condition: "payload.users + level.shelf > 1", task: ship}]}
  ship: {wait: {timeout: 1}, payload: {of: {gen: expr, expr: upstream.id}, waited: {gen: expr, expr: wait.timeout.done}}}
"""
    )
    payloads(str(path), 30)
    assert len(compared) > 50
