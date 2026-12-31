"""The runs of a split end each window with the same value, of the same type, that one run
of the whole model has."""

import pytest

from desflow import SimulationContext, Split
from desflow.loading import load_context
from desflow.models.split import set_part
from split_models import Lockstep, starts

HEAD = "simulation: {sim_id: S, factor: 0, random_seed: 3}\n"
ORDERS = "{orders: {dist: constant, value: 1, spawn: order}}"


def expr(text):
    return '{gen: expr, expr: "%s"}' % text


def var(name):
    return f"registry['S.variables.{name}']"


def model(tmp_path, variables, changes, scenario="[]", arrivals=ORDERS):
    path = tmp_path / "shop.yaml"
    path.write_text(
        f"{HEAD}variables: {variables}\narrivals: {arrivals}\nscenario: {scenario}\n"
        f"tasks: {{order: {{payload: {{a: 1}}, on: [{', '.join(changes)}]}}}}\n"
    )
    return lambda: SimulationContext.from_yaml(path)


def change(name, value, at, key=None):
    keyed = f", key: {key}" if key else ""
    return f'{{path: S.variables.{name}{keyed}, value: {value}, when: "t == {at}"}}'


def held(make, split, name):
    """The variable at the end of each run, as text, which shows types and the order."""
    job = Lockstep(make, split, 20.5)
    job.run()
    found = [
        repr(c.env.registry.get(f"S.variables.{name}").value) for c in job.contexts
    ]
    job.close()
    return found


FOLLOWS = {
    "a number that becomes a float": ("{x: 0}", ["5", "5.0"], "5.0"),
    "a value that was None": ("{x: null}", ["5", "vip"], "'vip'"),
    "a value in a mapping": ("{x: {a: 0}}", ["{a: 1}", "{a: true}"], "{'a': True}"),
}


@pytest.mark.parametrize("variables, values, expected", FOLLOWS.values(), ids=FOLLOWS)
def test_the_last_value_keeps_its_type_in_every_run(
    tmp_path, variables, values, expected
):
    changes = [change("x", value, at) for value, at in zip(values, (3, 4))]
    make = model(tmp_path, variables, changes)
    assert held(make, Split(2, 10, share=["variables.x"]), "x") == [expected] * 2


def test_a_sum_that_comes_back_to_its_start_is_a_float_in_every_run(tmp_path):
    changes = [
        change("x", expr(var("x") + " + 0.5"), 3),
        change("x", expr(var("x") + " - 0.5"), 5),
    ]
    make = model(tmp_path, "{x: 100}", changes)
    assert held(make, Split(2, 10, add=["variables.x"]), "x") == ["100.0"] * 2


def test_new_keys_stand_in_the_order_of_time_in_every_run(tmp_path):
    changes = [change("x", 2, 3, key="bob"), change("x", 3, 4, key="cat")]
    make = model(tmp_path, "{x: {ann: 1}}", changes)
    found = held(make, Split(2, 10, share=["variables.x"]), "x")
    assert found == ["{'ann': 1, 'bob': 2, 'cat': 3}"] * 2


ANN, BOB = (f"{var('x')}['{name}']" for name in ("ann", "bob"))
STEPS = {
    "a constant beside a key that it reads, in share": (
        "{x: {ann: open, bob: open}}",
        change("x", "closed", 4, key="bob"),
        f"value: {{ann: {expr(ANN)}, bob: open}}",
        "share",
        "{'ann': 'open', 'bob': 'open'}",
    ),
    "a constant beside a key that it adds to": (
        "{x: {ann: 0, bob: 0}}",
        change("x", 4, 4, key="bob"),
        f"value: {{ann: {expr(ANN + ' + 1')}, bob: 0}}",
        "add",
        "{'ann': 1, 'bob': 0}",
    ),
    "a key from another key": (
        "{x: {ann: 0, bob: 7}}",
        change("x", 4, 4, key="ann"),
        f"key: ann, value: {expr(BOB)}",
        "add",
        "{'ann': 7, 'bob': 7}",
    ),
}


@pytest.mark.parametrize(
    "variables, by_run, step, rule, expected", STEPS.values(), ids=STEPS
)
def test_a_step_sets_what_it_does_not_compute_from_itself(
    tmp_path, variables, by_run, step, rule, expected
):
    scenario = f"[{{at: 4.5, path: S.variables.x, {step}}}]"
    make = model(tmp_path, variables, [by_run], scenario)
    assert held(make, Split(2, 10, **{rule: ["variables.x"]}), "x") == [expected] * 2


def test_a_step_at_the_start_comes_after_what_one_run_changed_while_it_was_built(
    tmp_path,
):
    (tmp_path / "shop.py").write_text(
        """
from desflow import LowLevelModel, SimParameter, part, run_scenario


def shop(env, sampler):
    registry = env.registry
    registry.register_sim_parameter(
        SimParameter(sim_id="S", variables={"x": "new", "stock": 5})
    )
    if part()[0] == 0:
        registry.change("S.variables.x", "built")
        registry.change("S.variables.stock", 7)
        registry.update("S.variables.stock", 9)
    steps = [
        {"at": 0, "path": "S.variables.x", "value": "step"},
        {"at": 0, "path": "S.variables.stock", "value": 100},
    ]
    return [env.process(run_scenario(env, steps))]


model = LowLevelModel(shop, "S", factor=0)
"""
    )
    made = iter(range(2))

    def make():
        set_part(next(made), 2)
        return load_context(tmp_path, "shop.py")

    split = Split(2, 10, share=["variables.x"], add=["variables.stock"])
    try:
        job = Lockstep(make, split, 20.5)
    finally:
        set_part(0, 1)
    job.run()
    for context in job.contexts:
        registry = context.env.registry
        found = [registry.get(f"S.variables.{name}").value for name in ("x", "stock")]
        assert found == ["step", 100]
    job.close()


def test_an_incident_puts_its_value_back_in_every_run(tmp_path):
    path = tmp_path / "shop.yaml"
    path.write_text(
        HEAD
        + f"""variables: {{x: 0, limit: 100}}
arrivals: {{orders: {{dist: constant, value: 1, max_events: 34, spawn: order}}}}
incidents:
  rush:
    every: {{dist: constant, value: 4.5}}
    lasts: {{dist: constant, value: 20}}
    targets: [S.variables.limit]
    value: {expr(var("x") + " + 1")}
tasks:
  order:
    payload: {{limit: {expr(var("limit"))}}}
    on: [{change("x", 5, 3)}]
"""
    )
    limits = []
    for runs in (1, 2):
        split = Split(runs, 10, share=["variables.x"])
        job = Lockstep(lambda: SimulationContext.from_yaml(path), split, 35.5)
        job.run()
        for context in job.contexts:
            context.finish()
        rows = [each for sink in job.sinks for each in starts(sink.records)]
        # From the second window on, each run knows the change of the first one
        seen = {
            r.at: r.payload["limit"] for r in rows if r.task == "order" and r.at > 20
        }
        limits.append(seen)
    assert limits[0] == limits[1]
    assert limits[0][26] == 100
