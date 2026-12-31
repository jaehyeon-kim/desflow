"""The runs of a split hold the same shared values and rows after each window."""

import datetime
import decimal
import enum
import pickle
import random
import uuid
import zoneinfo

import numpy as np
import pytest

from desflow import SimulationContext, Split
from desflow.loading import load_context
from desflow.models.split import set_part
from desflow.split.changes import ROW, Changes
from desflow.split.encoding import NotData, pack, unpack
from desflow.split.windows import RuleMissing
from desflow.values import Template
from desflow.values.models import Expr
from split_models import Lockstep

VARIABLES = ["status", "total", "sums", "level"]


def busy_model(history=None):
    """A function that makes a model whose runs change the same data at the same times:
    keys of a mapping, a sum of floats, a sum for each key, one value and rows."""

    def make():
        app = SimulationContext(sim_id="S", factor=0, random_seed=1)
        app.add_variable("status", {"c-0": "new", "c-1": "new"})
        app.add_variable("total", 0.1)
        app.add_variable("sums", {"a": 0.1})
        app.add_variable("level", "low")
        # 30 falls on the end of a window, 45 inside one
        app.add_step(30, "S.variables.level", "scenario 30")
        app.add_step(45, "S.variables.level", "scenario 45")
        app.add_arrival("reviews", "constant", value=2, spawn="review")

        @app.task(name="review", history=history)
        def review(task_id):
            draw = random.Random(task_id)
            registry, now = app.env.registry, app.env.now
            key = f"c-{draw.randrange(6)}"
            value = None if draw.random() < 0.2 else f"{task_id}@{now:g}"
            registry.change("S.variables.status", value, key=key)
            total = registry.get("S.variables.total").value
            registry.change("S.variables.total", total + draw.random())
            name = draw.choice("abc")
            old = registry.get("S.variables.sums").value.get(name, 0)
            registry.change("S.variables.sums", old + draw.random(), key=name)
            if draw.random() < 0.3:
                registry.change("S.variables.level", f"{task_id}@{now:g}")
            return {"customer": draw.randrange(6), "by": task_id}

        return app

    return make


SHARED = dict(
    share=["variables.status", "variables.level", "tasks.review"],
    add=["variables.total", "variables.sums"],
)


def state_of(context):
    """The shared values, the rows of the task, the newest row of each customer and the
    column that a lookup reads."""
    rows = context.values._kept["review"]
    latest = {k: row for k, (_, row) in rows.latest("customer")._by_value.items()}
    values = [context.env.registry.get(f"S.variables.{v}").value for v in VARIABLES]
    return values, [row for _, row in rows.entries], latest, list(rows.column("by"))


@pytest.mark.parametrize("history", [None, 7])
def test_every_run_holds_the_same_after_each_window(history):
    runs = Lockstep(busy_model(history), Split(3, 10, **SHARED), 101, look=state_of)
    for context in runs.contexts:
        # An index made before the first window has to stay right
        context.values._kept["review"].latest("customer")
        context.values._kept["review"].column("by")
    runs.run()
    assert runs.seen[0] == runs.seen[1] == runs.seen[2]
    # 10 windows, and one more up to `until`, which is no multiple of the window
    assert len(runs.seen[0]) == 11
    for _, rows, latest, column in runs.seen[0]:
        newest = {row["customer"]: row for row in rows}
        assert latest == newest
        assert len(rows) <= (history or 1000)
        assert column == [row["by"] for row in rows]
    assert len(rows) == (history or 50)
    runs.close()


def test_the_last_change_holds_and_the_numbers_add_up():
    runs = Lockstep(busy_model(), Split(3, 10, **SHARED), 101)
    runs.run()
    status, total, sums, level = {"c-0": "new", "c-1": "new"}, 0.1, {"a": 0.1}, "low"
    scenario = [30, 45]
    runs.close()
    made = sorted(
        (record["sim_ts"], index, record["value"]["by"])
        for index, sink in enumerate(runs.sinks)
        for record in sink.records
        if record["stream_type"] == "event"
    )
    assert len(made) == 50
    # What one run would do with the same draws, in the order of time
    for now, _, task_id in made:
        while scenario and scenario[0] <= now:
            level = f"scenario {scenario.pop(0)}"
        draw = random.Random(task_id)
        key = f"c-{draw.randrange(6)}"
        status[key] = None if draw.random() < 0.2 else f"{task_id}@{now:g}"
        total += draw.random()
        name = draw.choice("abc")
        sums[name] = sums.get(name, 0) + draw.random()
        if draw.random() < 0.3:
            level = f"{task_id}@{now:g}"
    held, *_ = state_of(runs.contexts[0])
    assert held[0] == {k: v for k, v in status.items() if v is not None}
    assert held[1] == pytest.approx(total)
    assert held[2] == pytest.approx(sums)
    assert held[3] == level


def test_a_second_job_gives_the_same_records():
    first = Lockstep(busy_model(), Split(3, 10, **SHARED), 101).finish()
    second = Lockstep(busy_model(), Split(3, 10, **SHARED), 101).finish()
    assert first == second
    assert sum(map(len, first)) == 50


def reading_model(start="old", value="new"):
    """A model whose first run changes a variable at 10, and where every run reads it."""

    def make():
        app = SimulationContext(sim_id="S", factor=0, random_seed=1)
        app.add_variable("level", start)
        app.add_arrival("reads", "constant", value=5, spawn="read")

        @app.task(name="read")
        def read(task_id):
            level = app.env.registry.get("S.variables.level").value
            if app.env.now == 10:
                app.env.registry.change("S.variables.level", value)
            return {"level": level}

        return app

    return make


def test_an_event_at_the_end_of_a_window_sees_the_changes_of_the_others():
    found = Lockstep(
        reading_model(), Split(2, 15, share=["variables.level"]), 40
    ).finish()
    seen = {start.at: start.payload["level"] for run in found for start in run}
    # The change is made at 10 in the second run, and the first one reads at 15
    assert seen == {
        5: "old",
        10: "old",
        15: "new",
        20: "new",
        25: "new",
        30: "new",
        35: "new",
    }


def test_a_change_without_a_rule_ends_the_run():
    runs = Lockstep(reading_model(), Split(2, 15), 40)
    message = (
        r"variables\.level was changed at 10 s and is in none of share, add and own"
    )
    with pytest.raises(RuleMissing, match=message):
        runs.run()
    runs.close()


def test_a_variable_in_own_stays_with_its_run():
    runs = Lockstep(reading_model(), Split(2, 15, own=["variables.level"]), 40)
    runs.run()
    held = [c.env.registry.get("S.variables.level").value for c in runs.contexts]
    assert held == ["old", "new"]
    runs.close()


def test_a_value_that_is_not_data_names_its_place():
    runs = Lockstep(
        reading_model({"a": 1}, {"a": print}),
        Split(2, 15, share=["variables.level"]),
        40,
    )
    with pytest.raises(NotData, match="S.variables.level cannot go to the other runs"):
        runs.run()
    runs.close()


@pytest.mark.parametrize("at", [7, 7.5, 10])
def test_a_scenario_that_sets_a_number_keeps_only_what_is_added_after_it(tmp_path, at):
    path = tmp_path / "shop.yaml"
    path.write_text(
        f"""
simulation: {{sim_id: S, factor: 0, random_seed: 3}}
variables: {{stock: 100}}
arrivals: {{orders: {{dist: constant, value: 1, spawn: sell}}}}
scenario: [{{at: {at}, path: S.variables.stock, value: 1000}}]
tasks:
  sell:
    payload: {{a: 1}}
    on: [{{path: S.variables.stock, value: {{gen: expr, expr: "registry['S.variables.stock'] - 1"}}}}]
"""
    )
    runs = Lockstep(
        lambda: SimulationContext.from_yaml(path),
        Split(3, 10, add=["variables.stock"]),
        20.5,
    )
    runs.run()
    held = [c.env.registry.get("S.variables.stock").value for c in runs.contexts]
    # An order of the same moment as the step comes after it
    sold = sum(1 for order in range(1, 21) if order >= at)
    assert held == [1000 - sold] * 3
    runs.close()


def test_a_run_sends_one_sum_for_each_number_and_the_last_value_of_each_key():
    runs = Lockstep(busy_model(), Split(3, 50, **SHARED), 101)
    sent = [unpack(next(run).changes)[1] for run in runs._runs.values()]
    for notes in sent:
        places = [(path, key) for _, kind, path, key, _ in notes if kind != ROW]
        assert len(places) == len(set(places)) > 5
    assert sum(1 for notes in sent for note in notes if note[1] == ROW) == 24
    runs.close()


def seller(on_change=False):
    """A function that makes a model whose orders take an uneven number from a stock,
    some of them twice at one time, and whose scenario sets and computes it."""

    def make():
        app = SimulationContext(sim_id="S", factor=0, random_seed=1)
        app.add_variable("stock", 100.1)
        app.add_step(33, "S.variables.stock", 500)
        doubled = Expr(gen="expr", expr="registry['S.variables.stock'] * 2")
        app.add_step(35, "S.variables.stock", doubled)
        app.add_arrival("orders", "exponential", rate=2, spawn="sell")
        if on_change:
            app.on_change.append(lambda change: None)

        @app.task(name="sell")
        def sell(task_id):
            path, registry = "S.variables.stock", app.env.registry
            for part in (1, 3):
                registry.update(path, registry.get(path).value - task_id / (7 * part))
            return {"id": task_id}

        return app

    return make


def test_a_sum_is_the_same_when_each_change_is_noted(monkeypatch):
    calls = []
    note = Changes._note
    monkeypatch.setattr(
        Changes, "_note", lambda self, change: (calls.append(1), note(self, change))
    )

    def run(on_change):
        calls.clear()
        split = Split(3, 10, add=["variables.stock"])
        runs = Lockstep(seller(on_change), split, 60)
        runs.run()
        held = [c.env.registry.get("S.variables.stock").value for c in runs.contexts]
        runs.close()
        return held, len(calls)

    held, few = run(False)
    # Another callback has to see each change, so each is noted too
    expected, all_of_them = run(True)
    assert held == expected == held[:1] * 3
    assert few < 60 < 200 < all_of_them


def test_a_scenario_that_computes_a_number_adds_what_it_changed(tmp_path):
    path = tmp_path / "shop.yaml"
    path.write_text(
        """
simulation: {sim_id: S, factor: 0, random_seed: 3}
variables: {stock: 100}
arrivals: {orders: {dist: constant, value: 1, spawn: sell}}
scenario:
  - {at: 5.5, path: S.variables.stock, value: {gen: expr, expr: "registry['S.variables.stock'] + 50"}}
tasks:
  sell:
    payload: {a: 1}
    on: [{path: S.variables.stock, value: {gen: expr, expr: "registry['S.variables.stock'] - 1"}}]
"""
    )
    runs = Lockstep(
        lambda: SimulationContext.from_yaml(path),
        Split(3, 10, add=["variables.stock"]),
        20.5,
    )
    runs.run()
    held = [c.env.registry.get("S.variables.stock").value for c in runs.contexts]
    assert held == [130, 130, 130]
    runs.close()


RESET = """
simulation: {sim_id: S, factor: 0, random_seed: 3}
variables:
  status: {ann: open, bob: open}
  sold: {ann: 0, bob: 0}
arrivals: {orders: {dist: constant, value: 1, max_events: 6, spawn: order}}
scenario:
  - {at: 4.5, path: S.variables.status, value: {ann: open, bob: open}}
  - {at: 4.5, path: S.variables.sold, value: {ann: 0, bob: 0}}
tasks:
  order:
    payload: {a: 1}
    on:
      # Two runs change a key each before the scenario sets the whole mapping
      - {path: S.variables.status, key: ann, value: closed, when: "t == 3"}
      - {path: S.variables.sold, key: ann, value: 3, when: "t == 3"}
      - {path: S.variables.status, key: bob, value: closed, when: "t == 4"}
      - {path: S.variables.sold, key: bob, value: 4, when: "t == 4"}
      - {path: S.variables.sold, key: ann, value: 1, when: "t == 6"}
"""


@pytest.mark.parametrize("runs", [2, 3])
def test_a_scenario_that_sets_a_mapping_undoes_each_key_of_all_runs(tmp_path, runs):
    path = tmp_path / "shop.yaml"
    path.write_text(RESET)
    split = Split(runs, 10, share=["variables.status"], add=["variables.sold"])
    job = Lockstep(lambda: SimulationContext.from_yaml(path), split, 20.5)
    job.run()
    for context in job.contexts:
        registry = context.env.registry
        assert registry.get("S.variables.status").value == {
            "ann": "open",
            "bob": "open",
        }
        assert registry.get("S.variables.sold").value == {"ann": 1, "bob": 0}
    job.close()


STEPPED = """
simulation: {{sim_id: S, factor: 0, random_seed: 3}}
variables:
  status: {{ann: open, bob: open, cat: open}}
  sold: {{ann: 0, bob: 0}}
  rates: {{ann: 0, bob: 0}}
  stock: 100
  full: 90
  x: 0
  y: 0
arrivals: {{orders: {{dist: constant, value: 1, max_events: 29, spawn: order}}}}
scenario:
{steps}
tasks:
  order:
    payload: {{a: 1}}
    on:
      - {{path: S.variables.status, key: ann, value: closed, when: "t == 3"}}
      - {{path: S.variables.status, key: bob, value: closed, when: "t == 4"}}
      - {{path: S.variables.sold, key: ann, value: 3, when: "t == 3"}}
      - {{path: S.variables.sold, key: bob, value: 4, when: "t == 4"}}
      - {{path: S.variables.x, value: 5, when: "t == 3"}}
      - {{path: S.variables.y, value: 7, when: "t == 4"}}
      - {{path: S.variables.stock, value: {{gen: expr, expr: "registry['S.variables.stock'] - 1"}}}}
"""
OPEN = "{gen: expr, expr: \"'op' + 'en'\"}"
MORE = "{gen: expr, expr: \"registry['S.variables.stock'] + 10\"}"
X, Y = (f"{{gen: expr, expr: \"registry['S.variables.{v}']\"}}" for v in "xy")

# The steps, and what then holds. 29 orders are sold, one each second
STEPS = {
    "a mapping with one computed key": (
        [(4.5, "status", f"{{ann: open, bob: open, cat: {OPEN}}}")],
        {"status": {"ann": "open", "bob": "open", "cat": "open"}},
    ),
    "a mapping from one generator": (
        [(4.5, "status", "{gen: object, fields: {ann: open, bob: open}}")],
        {"status": {"ann": "open", "bob": "open"}},
    ),
    "sums with one computed key": (
        [(4.5, "sold", "{ann: 0, bob: {gen: expr, expr: 0 * 1}}")],
        {"sold": {"ann": 0, "bob": 0}},
    ),
    "a number that is drawn": (
        [(4.5, "stock", "{gen: integer, bounds: [55, 55]}")],
        {"stock": 30},
    ),
    "a number from another variable": (
        [(4.5, "stock", "{gen: param, path: S.variables.full}")],
        {"stock": 65},
    ),
    "one step that adds and one that sets, in one window": (
        [(4.5, "stock", MORE), (5.5, "stock", 50)],
        {"stock": 26},
    ),
    "one step that adds and one that sets, in two windows": (
        [(14.5, "stock", MORE), (24.5, "stock", 50)],
        {"stock": 45},
    ),
}
STEPPED_SPLIT = dict(
    share=["variables.status", "variables.x", "variables.y"],
    add=["variables.sold", "variables.stock"],
)


def held_after(tmp_path, steps, split):
    """All variables of each run at the end of the model with these steps."""
    path = tmp_path / "shop.yaml"
    lines = (
        f"  - {{at: {at}, path: S.variables.{name}, value: {value}}}"
        for at, name, value in steps
    )
    path.write_text(STEPPED.format(steps="\n".join(lines)))
    job = Lockstep(lambda: SimulationContext.from_yaml(path), split, 40.5)
    job.run()
    names = ("status", "sold", "rates", "stock", "x", "y")
    held = [
        {name: c.env.registry.get(f"S.variables.{name}").value for name in names}
        for c in job.contexts
    ]
    job.close()
    return held


@pytest.mark.parametrize("runs", [2, 3])
@pytest.mark.parametrize("steps, expected", STEPS.values(), ids=STEPS)
def test_a_step_that_computes_its_value_gives_that_of_one_run(
    tmp_path, steps, expected, runs
):
    one = held_after(tmp_path, steps, Split(1, 10, **STEPPED_SPLIT))[0]
    assert expected.items() <= one.items()
    assert held_after(tmp_path, steps, Split(runs, 10, **STEPPED_SPLIT)) == [one] * runs


@pytest.mark.parametrize("shared", [[], ["variables.rates"]], ids=["alone", "shared"])
def test_a_step_that_reads_what_the_runs_share_gives_all_runs_the_same(
    tmp_path, shared
):
    lists = {**STEPPED_SPLIT, "share": [*STEPPED_SPLIT["share"], *shared]}
    steps = [(4.5, "rates", f"{{ann: {X}, bob: {Y}}}")]
    first, second = held_after(tmp_path, steps, Split(2, 10, **lists))
    assert first == second
    # What the first run knew at the step: the order of 3 is its own, that of 4 is not
    assert first["rates"] == {"ann": 5, "bob": 0}


def test_a_drained_run_with_a_step_of_many_keys_does_not_hide_a_later_step(tmp_path):
    path = tmp_path / "shop.yaml"
    path.write_text(
        """
simulation: {sim_id: S, factor: 0, random_seed: 3, logical_start_time: "2026-01-01T00:00:00+00:00"}
variables: {rates: {ann: 0, bob: 0, cat: 0}, x: 0, stock: 0}
arrivals: {orders: {gap: 1 h, max_events: 2, spawn: order}}
scenario:
  - daily: "04:00"
    path: S.variables.rates
    value:
      ann: {gen: expr, expr: "registry['S.variables.rates']['ann'] + registry['S.variables.x']"}
      bob: {gen: expr, expr: "registry['S.variables.rates']['bob'] + registry['S.variables.x']"}
      cat: {gen: expr, expr: "registry['S.variables.rates']['cat'] + registry['S.variables.x']"}
  - {daily: "06:00", path: S.variables.stock, value: 100}
tasks:
  order:
    payload: {a: 1}
    on:
      - {path: S.variables.x, value: 5, when: "t < 4000"}
      - {path: S.variables.stock, value: {gen: expr, expr: "registry['S.variables.stock'] + 1"}}
    next: pack
  pack:
    payload: {a: 1}
    service_time: {gen: expr, expr: "14400 if t < 4000 else 25000"}
"""
    )
    split = Split(
        2, 36000, share=["variables.x"], add=["variables.rates", "variables.stock"]
    )
    make = lambda: SimulationContext.from_yaml(path)  # noqa: E731
    job = Lockstep(make, split, 10800, drain=True)
    job.run()
    # The first run has drained before the step of 06:00, with a note for each rate. The
    # second knows no `x` yet, so its first step changes nothing
    assert job.contexts[1].env.registry.get("S.variables.stock").value == 100
    job.close()


def test_a_change_without_a_rule_while_the_model_is_built_ends_the_run_at_its_start(
    tmp_path,
):
    (tmp_path / "shop.py").write_text(
        """
from desflow import LowLevelModel, SimParameter


def shop(env, sampler):
    registry = env.registry
    registry.register_sim_parameter(SimParameter(sim_id="S", variables={"stock": 1}))
    registry.change("S.variables.stock", 2)
    return []


model = LowLevelModel(shop, "S", factor=0)
"""
    )
    runs = Lockstep(lambda: load_context(tmp_path, "shop.py"), Split(2, 10), 20.5)
    message = (
        r"variables\.stock was changed at 0 s and is in none of share, add and own"
    )
    with pytest.raises(RuleMissing, match=message):
        runs.run()
    assert runs.contexts[0].env.now == 0
    runs.close()


def test_what_a_low_level_function_changes_while_it_builds_the_model_is_shared(
    tmp_path,
):
    (tmp_path / "shop.py").write_text(
        """
from desflow import LowLevelModel, SimParameter, part


def shop(env, sampler):
    registry = env.registry
    registry.register_sim_parameter(
        SimParameter(sim_id="S", variables={"status": {}, "stock": 100})
    )
    index, runs = part()
    for number in range(index, 4, runs):
        registry.change("S.variables.status", "open", key=f"c{number}")
        registry.change(
            "S.variables.stock", registry.get("S.variables.stock").value - 1
        )
    return []


model = LowLevelModel(shop, "S", factor=0)
"""
    )
    split = Split(2, 10, share=["variables.status"], add=["variables.stock"])
    made = iter(range(2))

    def make():
        set_part(next(made), 2)
        return load_context(tmp_path, "shop.py")

    try:
        runs = Lockstep(make, split, 20.5)
    finally:
        set_part(0, 1)
    runs.run()
    for context in runs.contexts:
        registry = context.env.registry
        assert set(registry.get("S.variables.status").value) == {"c0", "c1", "c2", "c3"}
        assert registry.get("S.variables.stock").value == 96
    runs.close()


@pytest.mark.parametrize(
    "value, message",
    [
        ("x", r"variables\.sums was set to 'x' at 10 s, and add takes numbers only"),
        (None, r"the key 'a' of variables\.sums was removed at 10 s, and add takes"),
    ],
)
def test_a_key_in_add_takes_numbers_only(value, message):
    def make():
        app = SimulationContext(sim_id="S", factor=0, random_seed=1)
        app.add_variable("sums", {"a": 1, "b": 2})
        app.add_arrival("orders", "constant", value=5, spawn="sell")

        @app.task(name="sell")
        def sell(task_id):
            if app.env.now == 10:
                app.env.registry.change("S.variables.sums", value, key="a")
            return {}

        return app

    runs = Lockstep(make, Split(2, 15, add=["variables.sums"]), 40)
    with pytest.raises(RuleMissing, match=message):
        runs.run()
    runs.close()


def test_a_signal_of_any_priority_comes_after_the_changes_of_the_others():
    """The end of a window goes before every event of its time."""

    def make():
        app = SimulationContext(sim_id="S", factor=0, random_seed=1)
        app.add_variable("level", "old")
        app.add_arrival("orders", "constant", value=5, spawn="order")

        @app.task(name="order")
        def order(task_id):
            if app.env.now == 10:
                app.env.registry.change("S.variables.level", "new")
            return {}

        return app

    runs = Lockstep(make, Split(2, 15, share=["variables.level"]), 40)
    seen = []
    for context in runs.contexts:
        env = context.env
        event = env.event()
        event._ok, event._value = True, None
        event.callbacks.append(
            lambda _, env=env: seen.append(env.registry.get("S.variables.level").value)
        )
        env.schedule(event, priority=-5, delay=15)
    runs.run()
    assert seen == ["new", "new"]
    runs.close()


def test_a_daily_step_after_the_first_run_has_drained_reaches_the_others(tmp_path):
    path = tmp_path / "shop.yaml"
    path.write_text(
        """
simulation: {sim_id: S, factor: 0, random_seed: 3, logical_start_time: "2026-01-01T00:00:00+00:00"}
variables: {stock: 0}
arrivals: {orders: {gap: 1 h, max_events: 2, spawn: order}}
scenario: [{daily: "06:00", path: S.variables.stock, value: 100}]
tasks:
  order:
    payload: {a: 1}
    service_time: {gen: expr, expr: "3600 if t < 4000 else 60000"}
    on: [{path: S.variables.stock, value: {gen: expr, expr: "registry['S.variables.stock'] + 1"}}]
"""
    )
    split = Split(2, 36000, add=["variables.stock"])
    make = lambda: SimulationContext.from_yaml(path)  # noqa: E731
    runs = Lockstep(make, split, 10800, drain=True)
    runs.run()
    held = [c.env.registry.get("S.variables.stock").value for c in runs.contexts]
    runs.close()
    whole = Lockstep(make, Split(1, 36000, add=["variables.stock"]), 10800, drain=True)
    whole.run()
    assert held[1] == whole.contexts[0].env.registry.get("S.variables.stock").value
    whole.close()


def test_a_drain_ends_each_run_when_its_own_entities_have_left():
    def make():
        app = SimulationContext(sim_id="S", factor=0, random_seed=1)
        app.add_variable("level", 0)
        app.add_arrival("orders", "constant", value=5, spawn="order")

        # The order of 35, which the first run starts, takes longer than the others
        long = Expr(gen="expr", expr="55 if t == 35 else 20")

        @app.task(name="order", service_time=long)
        def order(task_id):
            level = app.env.registry.get("S.variables.level").value
            app.env.registry.change("S.variables.level", level + 1)
            return {"level": level}

        return app

    runs = Lockstep(make, Split(2, 10, add=["variables.level"]), 42, drain=True)
    found = runs.finish()
    ends = [max(start.at for start in run) for run in found]
    assert ends == [90, 60]
    assert sum(map(len, found)) == 16  # each order starts and ends
    # The run that goes on alone has the changes of the one that left
    assert runs.contexts[0].env.registry.get("S.variables.level").value == 8


def test_rows_of_other_runs_are_found_by_a_lookup(tmp_path):
    path = tmp_path / "shop.yaml"
    path.write_text(
        """
simulation: {sim_id: S, factor: 0, random_seed: 3}
arrivals:
  reviews: {dist: constant, value: 1, spawn: review}
  orders: {dist: constant, value: 1.5, spawn: order}
tasks:
  review: {payload: {customer: {gen: integer, bounds: [1, 3]}, number: {gen: sequence}}}
  order:
    vars: {found: {gen: lookup, task: review, latest_by: customer}}
    payload: {number: {gen: expr, expr: "found['number']"}}
"""
    )
    found = Lockstep(
        lambda: SimulationContext.from_yaml(path),
        Split(2, 10, share=["tasks.review"]),
        100,
    ).finish()
    for run in found:
        orders = [each for each in run if each.task == "order" and each.at > 12]
        # The first run makes the even numbers of the sequence, the second the odd ones
        assert {each.payload["number"] % 2 for each in orders} == {0, 1}


VALUES = [
    None,
    [1, 2.5, "text", b"bytes", True],
    {"a": {"b": (1, {2, 3}, frozenset([4]))}},
    datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone.utc),
    datetime.datetime(2026, 1, 1, tzinfo=zoneinfo.ZoneInfo("Australia/Sydney")),
    [datetime.date(2026, 1, 1), datetime.time(3), datetime.timedelta(seconds=5)],
    decimal.Decimal("1.10"),
    uuid.UUID(int=7),
]


@pytest.mark.parametrize("value", VALUES, ids=repr)
def test_plain_data_comes_back_as_it_was(value):
    assert unpack(pack(value)) == value


def test_numbers_of_numpy_come_back_as_plain_ones():
    back = unpack(pack({"a": np.float64(1.5), "b": [np.int64(2), np.bool_(True)]}))
    assert back == {"a": 1.5, "b": [2, True]}
    assert [type(back["a"]), *map(type, back["b"])] == [float, int, bool]


class Status(str, enum.Enum):
    PAID = "paid"


def test_a_member_of_an_enum_of_texts_comes_back_as_its_text():
    back = unpack(pack({Status.PAID: [Status.PAID]}))
    assert back == {"paid": ["paid"]}
    assert type(back["paid"][0]) is type(next(iter(back))) is str


@pytest.mark.parametrize(
    "value",
    [print, object(), Template({"a": 1}), datetime],
    ids=["function", "object", "template", "module"],
)
def test_what_is_not_data_is_not_sent(value):
    with pytest.raises(NotData):
        pack({"a": [value]})


def test_bytes_that_name_a_function_are_not_read():
    with pytest.raises(NotData, match="print is not data"):
        unpack(pickle.dumps(print))
    with pytest.raises(NotData, match="cannot be read"):
        unpack(pack([1, 2, 3])[:-4])
