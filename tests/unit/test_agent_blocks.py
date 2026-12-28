"""The `pattern` and `evaluation` blocks of a blueprint."""

import pytest

from desflow import SimulationContext
from desflow.analysis.runner import run_once
from desflow.blueprint.loader import BlueprintError
from desflow.builder.context import parts_of

MODEL = """
simulation: {sim_id: Shop, factor: 0, random_seed: 1}
resources: {packers: {current_cap: 2, max_cap: 5}}
stores: {shelf: {current_cap: 5}}
services: {packing: {dist: lognormal, mean: 3, std: 2}}
variables: {mode: fast, prices: {tea: 3}}
egress:
  - {type: Console, name: out, faults: {delay: {rate: 0.1, seconds: 5}}}
arrivals: {orders: {dist: exponential, rate: 0.5, spawn: pack}}
tasks: {pack: {service: packing, resource: packers, payload: {}}}
run: {until: 1 h}
"""
PATTERN = """
pattern:
  description: Orders wait for packers.
  tags: [shop]
  adjustable:
    Shop.arrival.orders.rate: {min: 0.1, max: 2, max_step: 0.5, unit: orders per second}
    Shop.resources.packers.current_cap: {min: 1, max: 5, pace: 1 min}
    Shop.variables.mode: {}
"""
EVALUATION = """
evaluation:
  task: Orders are slow. Say why.
  faults:
    slow:
      steps: [{path: Shop.service.packing.mean, value: 6}]
      at: {gen: uniform, low: 5 min, high: 40 min}
    fewer:
      steps: [{path: Shop.resources.packers.current_cap, value: 1}]
      at: 600
  goal: {measure: tasks.pack.wait_mean, max: 60}
"""


def load(tmp_path, *blocks):
    path = tmp_path / "model.yaml"
    path.write_text(MODEL + "".join(blocks))
    return parts_of(SimulationContext.from_yaml(path)).defaults


def test_the_context_carries_both_blocks_as_plain_values(tmp_path):
    found = load(tmp_path, PATTERN, EVALUATION)
    assert found.pattern["tags"] == ["shop"]
    limits = found.pattern["adjustable"]
    assert limits["Shop.resources.packers.current_cap"] == {
        "min": 1,
        "max": 5,
        "max_step": None,
        "pace": 60,
        "unit": None,
    }
    assert limits["Shop.variables.mode"]["pace"] == 1
    evaluation = found.evaluation
    assert (evaluation["until"], evaluation["max_calls"]) == (3600, 200)
    assert (evaluation["idle"], evaluation["no_fault"]) == (3600, 0)
    at = [one["at"] for one in evaluation["faults"].values()]
    assert at == [{"gen": "uniform", "low": 300, "high": 2400}, 600]
    assert evaluation["goal"] == {
        "measure": "tasks.pack.wait_mean",
        "min": None,
        "max": 60,
    }


def test_a_file_without_them_has_neither(tmp_path):
    found = load(tmp_path)
    assert (found.pattern, found.evaluation) == (None, None)


@pytest.mark.parametrize(
    ("old", "new", "message"),
    [
        ("orders.rate", "order.rate", "did you mean 'Shop.arrival.orders.rate'"),
        ("max: 2,", "max: 0.2,", "starts at 0.5, outside its limits of 0.1 to 0.2"),
        ("min: 0.1", "min: 0", "rate must be greater than 0, got 0"),
        ("min: 0.1", "min: 3", "min 3 is above max 2"),
        ("mode: {}", "mode: {max: 3}", "no number, so it takes no max"),
        ("max_step: 0.5", "max_step: 0", "greater than 0"),
        ("max_step", "maxstep", "did you mean 'max_step'"),
        ("max: 2,", "max: .inf,", "leave it out for no limit"),
        ("description: Orders wait for packers.", "description: ''", "at least 1"),
    ],
)
def test_a_wrong_pattern_is_refused(tmp_path, old, new, message):
    assert PATTERN.count(old) == 1
    with pytest.raises(BlueprintError, match=message) as error:
        load(tmp_path, PATTERN.replace(old, new))
    assert "model.yaml:" in str(error.value)


@pytest.mark.parametrize(
    ("old", "new", "message"),
    [
        ("    slow:", "    none:", "cannot be named 'none'"),
        ("40 min", "1 h", "not before the end of the evaluation at 3600 s"),
        ("low: 5 min", "low: 50 min", "low 3000 is above high 2400"),
        ("service.packing.mean", "service.pack.mean", "did you mean"),
        ("service.packing.mean", "faults.out.delay.rate", "could only guess"),
        ("value: 6", "value: -1", "mean must be greater than 0, got -1"),
        ("tasks.pack.wait_mean", "tasks.packs.wait_mean", "did you mean 'pack'"),
        ("tasks.pack.wait_mean", "tasks.pack.wait_p95", "does not collect wait_p95"),
        ("tasks.pack.wait_mean", "tasks.pack.waits", "tasks have no 'waits'"),
        ("tasks.pack.wait_mean", "wait_mean", "is no measure"),
        ("tasks.pack.wait_mean", "'tasks.pack[7].wait_mean'", "no 'pack\\[7\\]'"),
        (
            "tasks.pack.wait_mean",
            "'resources.packers[1].utilization_avg'",
            "no 'packers\\[1\\]'",
        ),
        (", max: 60", "", "needs max, min or both"),
        ("  faults:", "  max_calls: 1\n  faults:", "greater than or equal to 2"),
        ("  faults:", "  no_fault: 1\n  faults:", "less than 1"),
    ],
)
def test_a_wrong_evaluation_is_refused(tmp_path, old, new, message):
    assert EVALUATION.count(old) == 1
    with pytest.raises(BlueprintError, match=message) as error:
        load(tmp_path, PATTERN, EVALUATION.replace(old, new))
    assert "model.yaml:" in str(error.value)


def test_an_evaluation_needs_an_end_and_a_goal_something_to_change(tmp_path):
    with pytest.raises(BlueprintError, match="a goal needs pattern.adjustable"):
        load(tmp_path, EVALUATION)
    path = tmp_path / "endless.yaml"
    text = MODEL.replace("run: {until: 1 h}\n", "") + PATTERN + EVALUATION
    path.write_text(text)
    with pytest.raises(BlueprintError, match="evaluation needs until"):
        SimulationContext.from_yaml(path)
    path.write_text(text.replace("  faults:", "  until: 2 h\n  faults:"))
    defaults = parts_of(SimulationContext.from_yaml(path)).defaults
    assert defaults.evaluation["until"] == 7200


def test_a_run_ignores_both_blocks(tmp_path):
    def measured(*blocks):
        path = tmp_path / "model.yaml"
        path.write_text(MODEL + "".join(blocks))
        return run_once(path, seed=1, until=600).readings

    without = measured()
    assert without["Shop.stats.tasks.pack.finished"] > 0
    assert measured(PATTERN, EVALUATION) == without


def test_an_evaluation_of_a_run_that_never_ends_needs_its_own_until(tmp_path):
    path = tmp_path / "model.yaml"
    endless = MODEL.replace("run: {until: 1 h}", "run: {until: inf}")
    path.write_text(endless + PATTERN + EVALUATION)
    with pytest.raises(BlueprintError, match="never ends"):
        SimulationContext.from_yaml(path)
    path.write_text(endless + PATTERN + EVALUATION + "  until: 1 h\n")
    assert SimulationContext.from_yaml(path)


def test_a_goal_can_measure_a_member_of_a_family(tmp_path):
    path = tmp_path / "family.yaml"
    model = MODEL.replace(
        "resources: {",
        "resources: {desks: {family: true, members: 3, current_cap: 1}, ",
    )
    goal = EVALUATION.replace(
        "tasks.pack.wait_mean", "'resources.desks[1].utilization_avg'"
    )
    path.write_text(model + PATTERN + goal)
    defaults = parts_of(SimulationContext.from_yaml(path)).defaults
    assert defaults.evaluation["goal"]["measure"].startswith("resources.desks[1]")
