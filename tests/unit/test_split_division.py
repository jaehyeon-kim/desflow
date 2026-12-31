"""How the runs of a split divide the work: every run takes its share of the arrivals, and
the runs together make the entities of one run."""

import pytest

from desflow import SimulationContext, Split
from split_models import Lockstep, runs_of

YAML = """
simulation: {{sim_id: Shop, factor: 0, random_seed: 7, logical_start_time: "2026-01-01T00:00:00+00:00"}}
run: {{until: 2000}}
arrivals:
  first: {{dist: exponential, rate: 0.01, spawn: note}}
  orders: {arrival}
tasks:
  note: {{payload: {{number: {{gen: sequence, start: 1}}}}}}
{more}
"""


def yaml_model(tmp_path, arrival, more=""):
    """A function that loads a model with this arrival `orders`."""
    path = tmp_path / "shop.yaml"
    path.write_text(YAML.format(arrival=arrival, more=more))
    return lambda: SimulationContext.from_yaml(path)


def orders(runs):
    """The time and the key of each order of all runs, in time order."""
    return sorted(
        (at, key) for run in runs for at, key, *_ in run if key.startswith("orders")
    )


ONE_BY_ONE = {
    "a distribution": "{dist: exponential, rate: 0.05, spawn: note}",
    "another distribution": "{dist: normal, mean: 20, std: 5, spawn: note}",
    "a fixed gap": "{gap: 13, spawn: note}",
    "a gap that is computed": "{gap: {gen: expr, expr: 5 + t % 7}, spawn: note}",
    "a gap that is drawn": "{gap: {gen: uniform, low: 5, high: 20}, spawn: note}",
    "a first arrival": "{dist: exponential, rate: 0.05, first_at: 100, spawn: note}",
    "a limit": "{dist: exponential, rate: 0.05, max_events: 11, spawn: note}",
    "an initial number": "{dist: exponential, rate: 0.05, initial: 5, spawn: note}",
    "attributes": "{dist: exponential, rate: 0.05, spawn: note, attributes: "
    "{size: {gen: integer, bounds: [1, 9]}}}",
}


@pytest.mark.parametrize("runs", [2, 3, 7])
@pytest.mark.parametrize("arrival", ONE_BY_ONE.values(), ids=ONE_BY_ONE)
def test_the_runs_together_make_the_arrivals_of_one_run(tmp_path, arrival, runs):
    make = yaml_model(tmp_path, arrival)
    whole = orders(runs_of(make, Split(1)))
    parts = runs_of(make, Split(runs, 100))
    assert len(whole) > 10
    assert [key for _, key in orders(parts)] == [key for _, key in whole]
    assert [at for at, _ in orders(parts)] == pytest.approx([at for at, _ in whole])
    # Each run has a share, and not one of them all the work
    assert max(map(len, parts)) - min(map(len, parts)) <= 3
    # An instance and a number of a sequence belong to one run
    for place in (3, 4):
        values = [str(start[place]) for run in parts for start in run]
        assert len(set(values)) == len(values)


CHANGING = {
    "a scenario changes the rate": (
        "{dist: exponential, rate: 0.05, spawn: note}",
        "scenario: [{at: 700, path: Shop.arrival.orders.rate, value: 0.2}]",
    ),
    "a scenario draws the rate": (
        "{dist: exponential, rate: 0.05, spawn: note}",
        "scenario: [{at: 700, path: Shop.arrival.orders.rate, "
        "value: {gen: uniform, low: 0.1, high: 0.3}}]",
    ),
    "a scenario switches the source": (
        "{dist: exponential, rate: 0.05, spawn: note}",
        "scenario: [{at: 500, deactivate: orders}, {at: 900, activate: orders}]",
    ),
    "a switched source that starts again": (
        "{dist: exponential, rate: 0.05, spawn: note, off_mode: restart, active: false}",
        "scenario: [{at: 500, activate: orders}, {at: 900, deactivate: orders}, "
        "{at: 1000, activate: orders}]",
    ),
    "a switched source with a limit and a first arrival": (
        "{dist: exponential, rate: 0.05, spawn: note, first_at: 5, max_events: 23}",
        "scenario: [{at: 200, deactivate: orders}, {at: 400, activate: orders}]",
    ),
    "an incident slows the arrivals": (
        "{dist: exponential, rate: 0.05, spawn: note}",
        "incidents: {slow: {targets: [Shop.arrival.orders], factor: 4, "
        "every: {dist: exponential, mean: 200}, lasts: {dist: exponential, mean: 200}}}",
    ),
}


@pytest.mark.parametrize("runs", [2, 3])
@pytest.mark.parametrize("arrival, more", CHANGING.values(), ids=CHANGING)
def test_a_change_of_the_pace_reaches_all_runs_at_the_same_arrival(
    tmp_path, arrival, more, runs
):
    make = yaml_model(tmp_path, arrival, more)
    whole = orders(runs_of(make, Split(1)))
    parts = orders(runs_of(make, Split(runs, 100)))
    assert len(whole) > 10
    assert [key for _, key in parts] == [key for _, key in whole]
    assert [at for at, _ in parts] == pytest.approx([at for at, _ in whole])


ENTITIES = {
    "count": "{count: 7, stagger: 10, gap: 100, spawn: note}",
    "a drawn stagger": "{count: 7, stagger: {gen: uniform, low: 1, high: 50}, gap: 100, "
    "spawn: note}",
    "keys and a limit": "{keys: [orders-a, orders-b, orders-c, orders-d, orders-e], "
    "gap: 100, max_events: 3, spawn: note}",
}


@pytest.mark.parametrize("arrival", ENTITIES.values(), ids=ENTITIES)
def test_an_entity_with_a_loop_of_its_own_lives_in_one_run(tmp_path, arrival):
    make = yaml_model(tmp_path, arrival)
    whole = orders(runs_of(make, Split(1)))
    parts = runs_of(make, Split(3, 100))
    assert len(whole) > 10
    assert orders(parts) == whole
    keys = [{key for _, key in orders([run])} for run in parts]
    assert not (keys[0] & keys[1] or keys[0] & keys[2] or keys[1] & keys[2])


@pytest.mark.parametrize("ends", ["stop", "loop", "switch"])
@pytest.mark.parametrize("scenario", [[], [(700, 0.2)]], ids=["steady", "changed"])
def test_the_rows_of_a_replay_are_divided(ends, scenario):
    def make():
        context = SimulationContext(sim_id="Shop", factor=0, random_seed=7)
        rows = [{"time": 10.0 * i, "row": i} for i in range(1, 40)]
        dist = {"dist": "exponential", "rate": 0.1} if ends == "switch" else None
        context.add_arrival_replay(
            "orders", rows, spawn="note", fraction=0.8, on_end=ends, dist=dist
        )
        if dist is not None:
            for at, rate in scenario:
                context.add_step(at, "Shop.arrival.orders.rate", rate)
        context.task(name="note")(lambda task_id, entity: {"row": entity.attributes})
        return context

    whole = orders(runs_of(make, Split(1), until=1500))
    parts = runs_of(make, Split(3, 100), until=1500)
    assert len(whole) > 25
    assert [key for _, key in orders(parts)] == [key for _, key in whole]
    assert [at for at, _ in orders(parts)] == pytest.approx([at for at, _ in whole])
    rows = sorted(str(v["row"]) for run in parts for *_, v in run if v.get("row"))
    assert rows == sorted(
        str(v["row"])
        for *_, v in runs_of(make, Split(1), until=1500)[0]
        if v.get("row")
    )


@pytest.mark.parametrize("off_mode", ["drop", "restart"])
@pytest.mark.parametrize("limit", [None, 9, 25])
def test_the_rows_of_a_replay_that_is_switched_are_divided(tmp_path, off_mode, limit):
    rows = "".join(f"{10 * i},{i}\n" for i in range(1, 21))
    (tmp_path / "rows.csv").write_text("time,row\n" + rows)
    path = tmp_path / "shop.yaml"
    path.write_text(
        f"""
simulation: {{sim_id: Shop, factor: 0, random_seed: 7}}
arrivals:
  orders:
    replay: {{path: rows.csv, on_end: switch}}
    dist: exponential
    rate: 0.1
    spawn: note
    off_mode: {off_mode}
    max_events: {limit or "null"}
scenario: [{{at: 45, deactivate: orders}}, {{at: 95, activate: orders}}]
tasks: {{note: {{payload: {{at: {{gen: expr, expr: t}}}}}}}}
"""
    )

    def make():
        return SimulationContext.from_yaml(path)

    def look(runs):
        return sorted((s.at, s.key) for run in runs for s in run)

    whole = look(runs_of(make, Split(1), until=500))
    parts = look(runs_of(make, Split(3, 100), until=500))
    assert len(whole) == (limit or len(whole)) >= 9
    assert [key for _, key in parts] == [key for _, key in whole]
    assert [each[0] for each in parts] == pytest.approx([each[0] for each in whole])


def test_a_loop_waits_for_its_own_rows_of_a_replay():
    def make():
        context = SimulationContext(sim_id="Shop", factor=0, random_seed=7)
        rows = [{"time": 10.0 * i} for i in range(1, 21)]
        context.add_arrival_replay("orders", rows)

        @context.arrival_loop("orders")
        def loop(context):
            while True:
                entity = yield context.wait_for_arrival("orders")
                context.env.publish_event(entity.key, {}, "note")

        return context

    parts = orders(runs_of(make, Split(3, 100), until=500))
    assert [at for at, _ in parts] == [10.0 * i for i in range(1, 21)]
    assert len({key for _, key in parts}) == 20


@pytest.mark.parametrize("scenario", [False, True])
def test_a_loop_of_the_model_waits_for_its_own_arrivals(scenario):
    def make():
        context = SimulationContext(sim_id="Shop", factor=0, random_seed=7)
        context.add_arrival("orders", "exponential", rate=0.05)
        if scenario:
            context.add_step(700, "Shop.arrival.orders.rate", 0.2)

        @context.arrival_loop("orders")
        def loop(context):
            while True:
                entity = yield context.wait_for_arrival("orders")
                context.env.publish_event(entity.key, {}, "note")

        return context

    whole = orders(runs_of(make, Split(1), until=2000))
    parts = orders(runs_of(make, Split(3, 100), until=2000))
    assert len(whole) > 50
    assert [key for _, key in parts] == [key for _, key in whole]
    assert [at for at, _ in parts] == pytest.approx([at for at, _ in whole])


@pytest.mark.parametrize("order", ["sequential", "shuffle", "circular"])
def test_the_rows_of_a_generator_are_divided(tmp_path, order):
    (tmp_path / "names.csv").write_text("name\n" + "\n".join("abcdefg") + "\n")
    path = tmp_path / "shop.yaml"
    path.write_text(
        f"""
simulation: {{sim_id: Shop, factor: 0, random_seed: 7}}
arrivals: {{orders: {{gap: 1, spawn: order}}}}
tasks:
  order:
    payload:
      row: {{gen: row, file: names.csv, order: {order}, on_end: loop}}
"""
    )
    runs = runs_of(lambda: SimulationContext.from_yaml(path), Split(2, 10), until=29)
    got = [[start.payload["row"]["name"] for start in run] for run in runs]
    # Order n of the job takes row n, so each pass over the file uses every row once
    whole = [name for pair in zip(*got) for name in pair]
    passes = ["".join(whole[at : at + 7]) for at in range(0, 28, 7)]
    assert [sorted(each) for each in passes] == [list("abcdefg")] * 4
    if order == "shuffle":
        assert len(set(passes)) == 4
    else:
        assert set(passes) == {"abcdefg"}


def test_an_arrival_in_own_starts_whole_in_every_run(tmp_path):
    make = yaml_model(tmp_path, "{gap: 100, max_events: 5, spawn: note}")
    parts = runs_of(make, Split(3, 100, own=["arrivals.orders"]))
    assert [len(orders([run])) for run in parts] == [5, 5, 5]
    keys = [key for _, key in orders(parts)]
    assert len(set(keys)) == len(keys) == 15


def test_a_group_starts_in_the_run_of_its_arrival(tmp_path):
    make = yaml_model(tmp_path, "{gap: 100, group: 4, spawn: note}")
    whole = orders(runs_of(make, Split(1)))
    parts = orders(runs_of(make, Split(3, 100)))
    assert [at for at, _ in parts] == [at for at, _ in whole]
    assert len({key for _, key in parts}) == len(parts)


@pytest.mark.parametrize("fraction", [1.0, 0.6])
@pytest.mark.parametrize("steps", [[(130, 0.5)], [(35, 0.5), (150, 0.05)]])
def test_a_loop_over_a_replay_whose_rate_a_step_changes(steps, fraction):
    """The rows are divided once, although a step makes the runs follow each other."""

    def make():
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=7)
        app.add_arrival_replay(
            "orders",
            [{"time": 10.0 * row} for row in range(1, 11)],
            on_end="switch",
            fraction=fraction,
            dist={"dist": "exponential", "rate": 0.1},
        )
        for at, rate in steps:
            app.add_step(at, "Shop.arrival.orders.rate", rate)

        @app.arrival_loop("orders")
        def loop(context):
            while True:
                entity = yield context.wait_for_arrival("orders")
                context.env.publish_event(entity.key, {}, "note")

        return app

    def found(runs):
        records = Lockstep(make, Split(runs, 50), 300).finish()
        return sorted((round(r.at, 6), r.key) for run in records for r in run)

    one = found(1)
    assert len(one) > 10
    assert found(3) == one
