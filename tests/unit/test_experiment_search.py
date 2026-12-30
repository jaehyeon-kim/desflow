"""Search, calibration, uncertain inputs and the effects of a sweep."""

import csv
import json
import math

import numpy as np
import pytest
import yaml
from typer.testing import CliRunner

from desflow import CheckFailed, run_experiment
from desflow.analysis.ranks import rank_correlation
from desflow.analysis.report import build_report
from desflow.analysis.search import (
    Axis,
    Goal,
    Trial,
    _ranges,
    explore,
    latin_hypercube,
)
from desflow.analysis.spec import Control, ExperimentSpec
from desflow.blueprint.loader import BlueprintError
from desflow.cli import app as cli

SHOP = """\
simulation: {sim_id: Shop, factor: 0}
variables: {crew: 2}
resources: {packers: {current_cap: 1, max_cap: 6}}
arrivals: {orders: {dist: exponential, rate: 0.4, spawn: pack}}
services: {packing: {dist: gamma, shape: 4, scale: 1}}
tasks: {pack: {service: packing, resource: packers, payload: {event_type: packed}}}
"""
WAIT = "tasks.pack.wait_mean"
CAP = "Shop.resources.packers.current_cap"


def write(tmp_path, shop=SHOP, observed=None, **keys):
    """An experiment file of the shop, with these keys changed."""
    (tmp_path / "shop.yaml").write_text(shop)
    if observed is not None:
        rows = "".join(f"{m},{v},{u},{p},1800\n" for m, v, u, p in observed)
        (tmp_path / "seen.csv").write_text(
            "measure,value,unit,population,horizon\n" + rows
        )
        keys["observed"] = {"file": "seen.csv"}
    spec = {
        "experiment": "staff",
        "model": "shop.yaml",
        "until": 1800,
        "replications": 4,
        "seed": 3,
        "measures": [WAIT, "tasks.pack.finished"],
        **keys,
    }
    path = tmp_path / "study.yaml"
    path.write_text(yaml.safe_dump(spec, sort_keys=False))
    return path


def staff(**keys):
    return {
        "minimize": {CAP: 40},
        "keep": [{"measure": WAIT, "max": 2}],
        "controls": {CAP: {"low": 1, "high": 6, "step": 1}},
        **keys,
    }


def rows_of(path):
    with path.open(newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def test_a_small_space_is_run_in_full(tmp_path):
    """The cheapest crew that keeps the wait is the one a sweep by hand gives."""
    result = run_experiment(write(tmp_path, search=staff()))
    by_hand = run_experiment(
        write(tmp_path, sweep={CAP: [1, 2, 3, 4, 5, 6]}, replications=12)
    )
    least = min(
        row[CAP]
        for row in by_hand.summary
        if row["statistic"] == WAIT and row["high"] <= 2
    )
    assert result.search.best == {CAP: least}
    assert result.search.summary["complete"] is True
    assert [row["stage"] for row in result.search.trials] == ["all"] * 6
    assert result.checks and not result.failed
    # The answer is run again with seeds that no trial used
    assert len(result.designs[0].seeds) == 12
    # A narrower crew costs less and breaks the limit
    assert result.search.summary["held_by"][0]["measure"] == WAIT


def test_the_files_of_a_search(tmp_path):
    result = run_experiment(write(tmp_path, search=staff()))
    folder = result.output
    assert yaml.safe_load((folder / "best.yaml").read_text()) == result.search.best
    trials = rows_of(folder / "trials.csv")
    assert len(trials) == 6 and float(trials[0][CAP]) == 1
    assert [row["answer"] for row in trials].count("True") == 1
    assert build_report(folder) == result.report
    assert "## Search" in result.report and "which are all there are" in result.report
    # The best setting is a variant of the next experiment as it is
    again = run_experiment(write(tmp_path, variants={"best": result.search.best}))
    assert again.designs[0].overrides == result.search.best
    # And a later experiment without a search leaves no file of the earlier one
    assert not (folder / "best.yaml").exists() and "## Search" not in again.report


def test_no_setting_keeps_the_limits(tmp_path):
    file = write(
        tmp_path, search=staff(controls={CAP: {"low": 1, "high": 2, "step": 1}})
    )
    with pytest.raises(CheckFailed) as failed:
        run_experiment(file)
    result = failed.value.result
    assert result.search.best is None and not (result.output / "best.yaml").exists()
    assert "No setting kept the limits" in result.report
    shown = CliRunner().invoke(cli, ["experiment", str(file)])
    assert shown.exit_code == 1 and "None of them kept the limits" in shown.output


def test_the_same_search_gives_the_same_trials_with_two_workers(tmp_path):
    search = staff(
        controls={
            CAP: {"low": 1, "high": 6, "step": 1},
            "Shop.arrival.orders.rate": {"low": 0.2, "high": 0.6},
        },
        trials=9,
    )
    one = run_experiment(write(tmp_path, search=search))
    two = run_experiment(write(tmp_path, search=search, workers=2))
    assert one.search == two.search
    assert len(one.search.trials) == 9
    assert {row["stage"] for row in one.search.trials} == {"spread", "move"}


def test_a_calibration_finds_the_rate_the_values_came_from(tmp_path):
    """The observed values are those of the model with a crew of 3 and its own rate."""
    truth = run_experiment(
        write(tmp_path, variants={"three": {CAP: 3}}, replications=30, seed=99)
    )
    seen = [
        (row["statistic"], row["mean"], row["unit"], row["population"])
        for row in truth.summary
        if row["statistic"] in (WAIT, "tasks.pack.finished")
    ]
    result = run_experiment(
        write(
            tmp_path,
            observed=seen,
            replications=8,
            search={
                "match": {WAIT: 1, "tasks.pack.finished": 2},
                "controls": {
                    CAP: {"low": 1, "high": 6, "step": 1},
                    "Shop.arrival.orders.rate": {"low": 0.1, "high": 0.7},
                },
                "trials": 60,
            },
        )
    )
    assert result.search.best[CAP] == 3
    rate = "Shop.arrival.orders.rate"
    assert result.search.best[rate] == pytest.approx(0.4, rel=0.08)
    ranges = result.search.summary["ranges"][rate]
    assert ranges["low"] <= result.search.best[rate] <= ranges["high"]
    assert ranges["low"] < 0.4 < ranges["high"] and ranges["high"] - ranges["low"] < 0.2
    assert all(abs(m["difference"]) < 0.4 for m in result.search.summary["matched"])
    assert "As close as the best" in result.report


@pytest.mark.parametrize(
    ("step", "tried", "low", "high"),
    [
        # Between two trials that fit worse, and without one up to the end of the control
        (None, {0.2: 9, 0.3: 1, 0.4: 1, 0.6: 9}, 0.2, 0.6),
        (None, {0.3: 1, 0.6: 9}, 0, 0.6),
        (None, {0.3: 1}, 0, 1),
        # With a step, a value that fits worse is ruled out and the one next to it is not
        (0.1, {0.2: 9, 0.3: 1, 0.6: 9}, 0.3, 0.5),
    ],
)
def test_the_range_of_a_calibration(step, tried, low, high):
    spec = ExperimentSpec(
        experiment="a",
        model="a.yaml",
        measures=["m"],
        until=10,
        replications=2,
        seed=1,
        observed={"file": "a.csv"},
        search={
            "match": {"m": 1},
            "controls": {"x": {"low": 0, "high": 1, "step": step}},
        },
    )
    goal, axis = Goal(spec, {"m": 1.0}), Axis("x", spec.search.controls["x"])
    trials = [
        Trial(
            *(number, "move", (round(x * (axis.count - 1)),), {"x": x}),
            values={"m": [value * 0.9, value * 1.1]},
        )
        for number, (x, value) in enumerate(tried.items())
    ]
    best = next(trial for trial in trials if trial.values["m"][0] < 1)
    found = _ranges(goal, [axis], trials, best)["x"]
    assert (found["low"], found["high"]) == (low, high)


def bowl(axes, top):
    """A score with one lowest point, at the indexes `top`."""
    return lambda cell, stage: (0, sum((a - b) ** 2 for a, b in zip(cell, top)))


@pytest.mark.parametrize("seed", range(5))
def test_the_moves_reach_the_lowest_point(seed):
    axes = [Axis(name, Control(low=0, high=40, step=1)) for name in "ab"]
    seen = explore(axes, bowl(axes, (31, 7)), 100, seed)
    assert min(seen, key=seen.get) == (31, 7)
    assert len(seen) <= 100


def test_a_trade_between_two_controls_is_found():
    """One control down needs the other up at once, which no move of one alone finds."""
    axes = [Axis(name, Control(low=1, high=12, step=1)) for name in "ab"]

    def score(cell, stage):
        a, b = (index + 1 for index in cell)
        return (0, 40 * a + 30 * b) if a * b >= 24 else (1, 24 - a * b)

    truth = min(
        40 * a + 30 * b for a in range(1, 13) for b in range(1, 13) if a * b >= 24
    )
    found = [min(explore(axes, score, 60, seed).values()) for seed in range(20)]
    assert [each == (0, truth) for each in found].count(True) >= 19


def test_the_spread_covers_each_control_evenly():
    points = latin_hypercube(10, 3, np.random.default_rng(0))
    for column in points.T:
        assert sorted(int(value * 10) for value in column) == list(range(10))


def test_the_values_of_a_control():
    axis = Axis("a", Control(low=0.1, high=0.5, step=0.1))
    assert [axis.value(i) for i in range(axis.count)] == [0.1, 0.2, 0.3, 0.4, 0.5]
    assert Axis("a", Control(low=1, high=3, step=1)).value(1) == 2
    assert Axis("a", Control(low=0, high=2)).value(1000) == 2


def judged(goal, wait, crew=2, spread=0.1):
    trial = Trial(1, "all", (0,), {CAP: crew})
    trial.values = {
        WAIT: [wait - spread, wait, wait + spread],
        "tasks.pack.finished": [9.0] * 3,
    }
    goal.judge(trial)
    return trial


def spec_of(**keys):
    return ExperimentSpec.model_validate(
        {
            "experiment": "s",
            "model": "shop.yaml",
            "until": 10,
            "replications": 3,
            "seed": 1,
            "measures": [WAIT, "tasks.pack.finished"],
            **keys,
        }
    )


def test_the_order_of_trials():
    """What keeps the limits comes first, by the goal; then the smallest excess; last,
    what has no result."""
    goal = Goal(spec_of(search=staff()), {})
    cheap, dear = judged(goal, 1.0, crew=2), judged(goal, 0.5, crew=3)
    near, far = judged(goal, 2.0, crew=1), judged(goal, 5.0, crew=1)
    none = Trial(9, "all", (0,), {CAP: 1})
    order = sorted([none, far, dear, near, cheap], key=goal.rank)
    assert order == [cheap, dear, near, far, none]
    # The mean of `near` keeps the limit, and only its interval does not
    assert near.mean_excess <= 0 < near.excess
    assert far.excess == pytest.approx((far.values and 5.0 + 0.2484 - 2) / 2, abs=0.01)


def test_a_limit_of_0_uses_the_excess_itself():
    search = staff(keep=[{"measure": WAIT, "max": 0, "on": "mean"}])
    goal = Goal(spec_of(search=search), {})
    assert judged(goal, 3.0).excess == pytest.approx(3.0)


def test_maximize_prefers_the_larger_value():
    goal = Goal(spec_of(search=staff(minimize=None, maximize=WAIT, keep=[])), {})
    assert goal.rank(judged(goal, 3.0)) < goal.rank(judged(goal, 2.0))


def test_the_distance_is_the_weighted_relative_difference(tmp_path):
    spec = spec_of(
        observed={"file": "x.csv"},
        search={
            "match": {WAIT: 3, "tasks.pack.finished": 1},
            "controls": {CAP: {"low": 1, "high": 2, "step": 1}},
        },
    )
    goal = Goal(spec, {WAIT: 2.0, "tasks.pack.finished": 10.0})
    assert judged(goal, 3.0).goal == pytest.approx((3 * 0.5 + 0.1) / 4)


@pytest.mark.parametrize(
    "keys, message",
    [
        ({"search": staff(maximize=WAIT)}, "needs one of minimize, maximize and match"),
        ({"search": staff(minimize=None)}, "needs one of minimize, maximize and match"),
        ({"search": staff(minimize="tasks.x.failed")}, "add it to measures first"),
        ({"search": staff(minimize={WAIT: 0})}, "other than 0"),
        (
            {"search": staff(), "sweep": {CAP: [1, 2]}},
            "sweep cannot be used with search",
        ),
        ({"search": staff(), "variants": {"a": {}}}, "variants cannot be used"),
        ({"search": staff(), "pairing": "independent"}, "needs pairing: common"),
        (
            {"search": staff(), "checks": [{"measure": WAIT, "max": 1}]},
            "under search.keep",
        ),
        (
            {"search": staff(keep=[{"measure": "tasks.x.failed", "max": 1}])},
            "keep reads tasks.x.failed",
        ),
        (
            {"search": staff(keep=[{"measure": WAIT, "max": 1, "variant": "base"}])},
            "remove variant",
        ),
        (
            {"search": staff(minimize=None, match={WAIT: 1}, keep=[])},
            "name their file under observed",
        ),
        (
            {"search": staff(controls={CAP: {"low": 1, "high": 6, "step": 2}})},
            "the last one below it is 5",
        ),
        (
            {"search": staff(controls={CAP: {"low": 3, "high": 3}})},
            "must be below high",
        ),
        ({"search": staff(controls={CAP: {"low": 1, "high": 6}})}, "a step"),
        (
            {"search": staff(controls={CAP: {"low": 1, "high": 9, "step": 1}})},
            "max_cap",
        ),
        (
            {
                "search": staff(
                    minimize=WAIT,
                    controls={
                        "Shop.resources.packer.current_cap": {"low": 1, "high": 2}
                    },
                )
            },
            "not a registry path",
        ),
        (
            {"inputs_range": {"Shop.arrival.orders.rate": {"low": 0.3, "high": 0.5}}},
            "needs 10 replications",
        ),
        (
            {"inputs_range": {CAP: {"low": 1, "high": 4}}, "replications": 10},
            "sweep it instead",
        ),
        (
            {
                "inputs_range": {CAP: {"low": 1, "high": 4}},
                "variants": {"two": {CAP: 2}},
            },
            "also set by variant two",
        ),
    ],
)
def test_what_a_file_may_not_say(tmp_path, keys, message):
    with pytest.raises(BlueprintError, match="study.yaml:") as refused:
        run_experiment(write(tmp_path, **keys))
    assert message in str(refused.value)


@pytest.mark.parametrize(
    "extra, who",
    [
        (f"scenario: [{{at: 60, path: {CAP}, value: 2}}]\n", "a scenario step"),
        (
            "incidents: {away: {targets: [%s], every: {dist: exponential, mean: 600}, "
            "lasts: {dist: constant, value: 60}, value: 1}}\n" % CAP,
            "incident 'away'",
        ),
    ],
)
def test_a_control_that_the_model_writes_is_refused(tmp_path, extra, who):
    with pytest.raises(BlueprintError, match=f"also written by {who}"):
        run_experiment(write(tmp_path, shop=SHOP + extra, search=staff()))


def test_a_step_that_reads_a_variable_can_be_searched(tmp_path):
    """The way that the refusal names: the step writes the control's value."""
    step = f"scenario: [{{at: 60, path: {CAP}, value: {{gen: param, path: Shop.variables.crew}}}}]\n"
    crew = {"Shop.variables.crew": {"low": 1, "high": 6, "step": 1}}
    result = run_experiment(
        write(
            tmp_path,
            shop=SHOP + step,
            search=staff(minimize={"Shop.variables.crew": 1}, controls=crew),
        )
    )
    assert 2 <= result.search.best["Shop.variables.crew"] <= 4


def test_an_unknown_measure_is_refused_after_the_first_trial(tmp_path, monkeypatch):
    from desflow.analysis import runner

    runs = []
    real = runner.run_replications
    monkeypatch.setattr(
        runner, "run_replications", lambda *a, **k: runs.append(1) or real(*a, **k)
    )
    file = write(tmp_path, measures=[WAIT, "tasks.pack.finishd"], search=staff())
    with pytest.raises(ValueError, match="no statistic called tasks.pack.finishd"):
        run_experiment(file)
    assert len(runs) == 1


def test_a_first_trial_in_which_nothing_arrives_does_not_end_the_search(tmp_path):
    first = "Shop.arrival.orders.value"
    shop = SHOP.replace("dist: exponential, rate: 0.4", "dist: constant, value: 5")
    search = {
        "maximize": "tasks.pack.finished",
        "controls": {first: {"low": 100, "high": 4100, "step": 2000}},
    }
    # From the highest value to the lowest, so the first trial has no arrival
    file = write(tmp_path, shop=shop, measures=["tasks.pack.finished"], search=search)
    from desflow.analysis import search as module

    real = module.Axis.value
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(module.Axis, "value", lambda self, i: 4200 - real(self, i))
        result = run_experiment(file)
    assert result.search.trials[0][first] == 4100
    assert result.search.best == {first: 100}


def test_a_setting_with_which_a_run_fails_costs_only_its_trial(tmp_path):
    shop = SHOP.replace(
        "payload: {event_type: packed}",
        "payload: {event_type: packed}, fail: crew == 1, vars: {crew: {gen: param, path: Shop.variables.crew}}",
    )
    crew = {"Shop.variables.crew": {"low": 1, "high": 3, "step": 1}}
    result = run_experiment(
        write(
            tmp_path,
            shop=shop,
            search=staff(minimize="Shop.variables.crew", keep=[], controls=crew),
        )
    )
    notes = [row["note"] for row in result.search.trials]
    assert "TaskFailed" in notes[0] and not any(notes[1:])
    assert result.search.best == {"Shop.variables.crew": 2}


def test_draws_that_exclude_each_other_name_the_ranges(tmp_path):
    shop = SHOP.replace(
        "dist: gamma, shape: 4, scale: 1", "dist: uniform, low: 2, high: 4"
    )
    ranges = {
        "Shop.service.packing.low": {"low": 1, "high": 3.9},
        "Shop.service.packing.high": {"low": 2.1, "high": 6},
    }
    file = write(tmp_path, shop=shop, replications=20, inputs_range=ranges)
    with pytest.raises(ValueError, match="drawn from inputs_range together"):
        run_experiment(file)


def test_a_refused_combination_costs_only_its_trial(tmp_path):
    """Each control is right on its own; a low end above the high end is not."""
    shop = SHOP.replace(
        "dist: gamma, shape: 4, scale: 1", "dist: uniform, low: 2, high: 4"
    )
    controls = {
        "Shop.service.packing.low": {"low": 1, "high": 3, "step": 1},
        "Shop.service.packing.high": {"low": 3, "high": 6, "step": 1},
    }
    file = write(
        tmp_path, shop=shop, search=staff(minimize=WAIT, keep=[], controls=controls)
    )
    result = run_experiment(file)
    notes = [row["note"] for row in result.search.trials]
    assert any(notes) and not all(notes)
    assert "Shop.service.packing" in max(notes)


def test_the_effects_of_a_sweep_of_two_values(tmp_path):
    rate = "Shop.arrival.orders.rate"
    result = run_experiment(write(tmp_path, sweep={CAP: [2, 4], rate: [0.3, 0.45]}))
    mean = {
        (row[CAP], row[rate]): row["mean"]
        for row in result.summary
        if row["statistic"] == WAIT
    }
    found = {
        (row["path"], row["with"]): row
        for row in result.effects
        if row["measure"] == WAIT
    }
    crew = (mean[4, 0.3] + mean[4, 0.45] - mean[2, 0.3] - mean[2, 0.45]) / 2
    both = ((mean[4, 0.45] - mean[2, 0.45]) - (mean[4, 0.3] - mean[2, 0.3])) / 2
    assert found[CAP, ""]["effect"] == pytest.approx(crew)
    assert found[CAP, rate]["effect"] == pytest.approx(both)
    assert found[CAP, ""]["high"] < 0 < found[rate, ""]["low"]
    assert "## Effects" in result.report
    assert len(rows_of(result.output / "effects.csv")) == 6
    three = run_experiment(write(tmp_path, sweep={CAP: [2, 3, 4]}))
    assert three.effects == [] and "## Effects" not in three.report
    assert not (three.output / "effects.csv").exists()


def test_uncertain_inputs(tmp_path):
    """The arrivals drive the wait of a small crew; an input of nothing does not."""
    rate = "Shop.arrival.orders.rate"
    ranges = {
        rate: {"low": 0.2, "high": 0.48},
        "Shop.variables.crew": {"low": 0, "high": 1},
    }
    result = run_experiment(
        write(
            tmp_path,
            variants={"two": {CAP: 2}, "four": {CAP: 4}},
            compare=[{"baseline": "two", "variant": "four"}],
            replications=20,
            inputs_range=ranges,
        )
    )
    two, four = result.designs
    assert two.inputs == four.inputs and len(two.inputs) == 20
    assert all(0.2 <= each[rate] <= 0.48 for each in two.inputs)
    rows = [
        r for r in result.uncertainty if r["design"] == "two" and r["measure"] == WAIT
    ]
    assert [row["input"] for row in rows] == list(ranges)
    assert rows[0]["rank_correlation"] > 0.8 and rows[0]["beyond_chance"]
    mean = next(
        r for r in result.summary if r["design"] == "two" and r["statistic"] == WAIT
    )
    assert rows[0]["high"] - rows[0]["low"] > mean["high"] - mean["low"]
    saved = json.loads((result.output / "experiment.json").read_text())
    assert saved["designs"][0]["inputs"] == two.inputs
    assert "## Uncertain Inputs" in result.report
    assert build_report(result.output) == result.report


def test_the_rank_correlation():
    assert rank_correlation([1, 2, 3, 4], [1, 4, 9, 16]) == pytest.approx(1.0)
    assert rank_correlation([1, 2, 3], [5, 5, 5]) == 0.0
    # With ties: ranks 1, 2.5, 2.5, 4 against 1, 2, 3, 4
    assert rank_correlation([1, 2, 2, 3], [1, 2, 3, 4]) == pytest.approx(
        4.5 / math.sqrt(4.5 * 5)
    )


def test_a_step_far_longer_than_the_range_is_refused():
    with pytest.raises(ValueError, match="not a whole number of steps"):
        Control(low=1, high=2, step=2_000_000)


def test_a_search_of_two_settings_goes_on_after_one_where_nothing_arrives(tmp_path):
    file = write(
        tmp_path,
        shop=SHOP,
        search={
            "minimize": "tasks.pack.wait_mean",
            "controls": {
                "Shop.arrival.orders.rate": {
                    "low": 1e-9,
                    "high": 0.4,
                    "step": 0.399999999,
                }
            },
            "trials": 2,
        },
    )
    result = run_experiment(file)
    assert [bool(row["note"]) for row in result.search.trials].count(True) == 1
    assert result.search.best == {"Shop.arrival.orders.rate": 0.4}
