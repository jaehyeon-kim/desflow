"""Stopping at a precision, the warm-up, the order of measured data and several intervals."""

import math

import numpy as np
import pytest
from scipy import stats
from typer.testing import CliRunner

from desflow import replicate, run_experiment
from desflow.analysis.fit import fit_column
from desflow.analysis.intervals import interval, widened
from desflow.analysis.precision import relative_half_width, run_to_precision
from desflow.analysis.ranks import order_warnings
from desflow.analysis.warmup import _settled, find_warmup
from desflow.cli import app as cli

BLUEPRINT = """\
simulation: {sim_id: Shop, factor: 0, random_seed: 7}
resources: {packers: {current_cap: 1, max_cap: 1}}
arrivals: {orders: {dist: exponential, rate: RATE, spawn: pack}}
services: {packing: {dist: exponential, rate: 1.0}}
tasks: {pack: {service: packing, resource: packers, payload: {event_type: packed}}}
stats: typical
run: {until: 2000}
"""
UTILIZATION = "resources.packers.utilization_avg"
WAIT = "tasks.pack.wait_mean"


@pytest.fixture
def blueprint(tmp_path):
    path = tmp_path / "shop.yaml"
    path.write_text(BLUEPRINT.replace("RATE", "0.5"))
    return path


def study(values, batch=1, relative=0.05, n=10):
    """Runs the rule on known values, one per replication."""
    kept = []

    def add(first, last):
        kept.extend(values[first:last])

    return run_to_precision(
        add,
        lambda: {"m": kept},
        relative=relative,
        level=0.95,
        n=n,
        most=len(values),
        batch=batch,
    )


def test_the_rule_stops_where_a_direct_calculation_does():
    values = list(np.random.default_rng(3).normal(10, 2, 400))

    def precise(n):
        half = stats.t.ppf(0.975, n - 1) * np.std(values[:n], ddof=1) / math.sqrt(n)
        return half <= 0.05 * abs(np.mean(values[:n]))

    expected = next(
        n for n in range(15, 401) if all(precise(k) for k in range(n - 5, n + 1))
    )
    found = study(values)
    assert expected > 20
    assert found == {"replications": expected, "reached": True, "missed": {}}
    assert study(values, batch=7) == found


def test_values_that_are_precise_at_once_still_run_the_look_ahead():
    assert study([4.0] * 50)["replications"] == 15


def test_the_rule_says_what_it_missed_at_the_maximum():
    values = [1.0, 9.0] * 10
    found = study(values)
    assert found["replications"] == 20 and not found["reached"]
    assert found["missed"]["m"] == pytest.approx(interval(values, 0.95).half_width / 5)


def test_the_intervals_of_stopped_studies_still_hold_the_mean():
    rng = np.random.default_rng(5)
    held = 0
    for _ in range(400):
        values = list(rng.normal(10, 2, 300))
        found = interval(values[: study(values)["replications"]], 0.95)
        held += found.low <= 10 <= found.high
    assert held / 400 > 0.92


def test_a_mean_of_zero_has_no_share():
    assert relative_half_width([-1.0, 1.0], 0.95) == math.inf
    assert relative_half_width([0.0, 0.0], 0.95) == 0.0


def test_replicate_gives_the_same_study_for_any_number_of_workers(blueprint):
    options = dict(measures=[UTILIZATION], seed=1, precision=0.04, max_n=60)
    one = replicate(str(blueprint), 10, **options)
    three = replicate(str(blueprint), 10, workers=3, **options)
    assert one.precision["reached"]
    assert one.precision == three.precision
    assert one.values == three.values and one.seeds == three.seeds
    n = one.precision["replications"]
    assert len(one.seeds) == n and one.summary[0]["n"] == n
    # The first replications are those of a study without a precision
    plain = replicate(str(blueprint), n, measures=[UTILIZATION], seed=1)
    assert plain.values == one.values


@pytest.mark.parametrize(
    "options, told",
    [
        ({"n": 5}, "needs 10 replications"),
        ({"n": 10, "max_n": 9}, "must be 10 or more"),
        ({"n": 10, "precision": 1.5}, "above 0 and below 1"),
        ({"n": 10, "measures": None}, "precision needs measures"),
    ],
)
def test_replicate_refuses_a_precision_it_cannot_use(blueprint, options, told):
    settings = {"measures": [WAIT], "seed": 1, "precision": 0.05} | options
    with pytest.raises(ValueError, match=told):
        replicate(str(blueprint), settings.pop("n"), **settings)


EXPERIMENT = """\
experiment: speed
model: shop.yaml
seed: 4
replications: 10
until: 500
measures: [MEASURE]
variants:
  one: {}
  fast: {Shop.service.packing.rate: 1.5}
"""


def test_an_experiment_gives_each_design_the_same_replications(blueprint, tmp_path):
    path = tmp_path / "study.yaml"
    path.write_text(
        EXPERIMENT.replace("MEASURE", UTILIZATION)
        + "precision: {relative: 0.01, max_replications: 12}\n"
    )
    result = run_experiment(str(path), output=str(tmp_path / "out"))
    assert result.precision["replications"] == 12
    assert not result.precision["reached"]
    assert result.precision["missed"]
    assert {row["n"] for row in result.summary} == {12}
    report = (tmp_path / "out" / "report.md").read_text()
    assert "Stopped at the most replications, 12" in report


@pytest.mark.parametrize(
    "more, told",
    [
        ("precision: {relative: 0.1, max_replications: 5}", "must be 10 or more"),
        ("precision: {relative: 0.1, measures: [other]}", "add it to measures first"),
        (
            "precision: {relative: 0.1}\n"
            "inputs_range: {Shop.service.packing.rate: {low: 1, high: 2}}",
            "cannot be used with inputs_range",
        ),
    ],
)
def test_an_experiment_refuses_a_precision_it_cannot_use(
    blueprint, tmp_path, more, told
):
    path = tmp_path / "study.yaml"
    path.write_text(EXPERIMENT.replace("MEASURE", WAIT) + more + "\n")
    with pytest.raises(ValueError, match=told):
        run_experiment(str(path), output=str(tmp_path / "out"))


def test_the_run_command_takes_a_precision(blueprint):
    options = ["run", str(blueprint), "--replications", "10", "--measure", UTILIZATION]
    result = CliRunner().invoke(cli, options + ["--precision", "0.1"])
    assert result.exit_code == 0, result.output
    assert "each half-width asked for is within 10% of its mean" in result.output
    alone = CliRunner().invoke(cli, ["run", str(blueprint), "--precision", "0.1"])
    assert alone.exit_code == 2
    most = CliRunner().invoke(cli, options + ["--max-replications", "50"])
    assert most.exit_code == 2 and "--precision" in most.output


@pytest.mark.parametrize("seed", [2, 12])
def test_a_queue_that_starts_empty_settles_early_and_at_its_known_level(
    blueprint, seed
):
    found = find_warmup(str(blueprint), [WAIT], seed=seed, until=20000, workers=3)
    assert found.levels[WAIT] == pytest.approx(1.0, rel=0.15)
    assert found.warmup is not None and found.warmup <= 4000
    assert len(found.curves[WAIT]) == 100
    assert "Suggested warm-up" in found.text()


def test_a_queue_with_more_work_than_it_can_do_never_settles(blueprint):
    blueprint.write_text(BLUEPRINT.replace("RATE", "1.5"))
    found = find_warmup(str(blueprint), [WAIT], seed=2, until=5000)
    assert found.warmup is None and "Run longer" in found.text()


def test_a_model_that_starts_later_gets_the_same_warmup(blueprint):
    first = find_warmup(str(blueprint), [WAIT], seed=2, until=5000)
    text = blueprint.read_text()
    text = text.replace("until: 2000", "until: 41000")
    blueprint.write_text(text.replace("factor: 0,", "factor: 0, initial_time: 36000,"))
    later = find_warmup(str(blueprint), [WAIT], seed=2, until=41000)
    assert later.every == first.every == 50
    assert later.warmup == first.warmup
    assert later.curves[WAIT] == pytest.approx(first.curves[WAIT])
    assert "10 replications of 5000 s" in later.text()


def test_the_windows_of_a_run_add_up_to_the_whole_run(blueprint):
    found = find_warmup(str(blueprint), [UTILIZATION], seed=2, replications=5)
    whole = replicate(str(blueprint), 5, measures=[UTILIZATION], seed=2, warmup=0)
    assert np.mean(found.curves[UTILIZATION]) == pytest.approx(
        np.mean(whole.values[UTILIZATION])
    )


def test_a_curve_settles_where_it_first_reaches_its_level():
    assert _settled([5.0] * 40, 5.0) == 0
    curve = [0.0] * 10 + [5.0] * 90
    assert 8 <= _settled(curve, 5.0) <= 15
    assert _settled([10.0 - v for v in curve], 5.0) == _settled(curve, 5.0)
    assert _settled(list(range(100)), 74.5) is None


def test_the_warmup_command(blueprint, tmp_path):
    plot = tmp_path / "warmup.png"
    options = ["warmup", str(blueprint), "--measure", WAIT, "--until", "20000"]
    result = CliRunner().invoke(cli, options + ["--plot", str(plot)])
    assert result.exit_code == 0, result.output
    assert "Suggested warm-up" in result.output and "Seed 7" in result.output
    assert plot.read_bytes().startswith(b"\x89PNG")
    unknown = CliRunner().invoke(
        cli, ["warmup", str(blueprint), "--measure", "tasks.pakc.wait_mean"]
    )
    assert unknown.exit_code == 1


def test_independent_draws_seldom_warn():
    rng = np.random.default_rng(8)
    draws = [rng.exponential(5, 200) for _ in range(300)]
    draws += [rng.lognormal(0, 2, 200) for _ in range(300)]
    assert sum(bool(order_warnings(each)) for each in draws) / 600 < 0.04


def test_data_with_an_order_warns():
    rng = np.random.default_rng(9)
    noise = rng.normal(0, 1, 500)
    linked = [0.0]
    for each in noise:
        linked.append(0.6 * linked[-1] + each)
    assert "neighbouring values are alike" in " ".join(order_warnings(linked))
    rising = order_warnings(noise + np.arange(500) / 100)
    assert len(rising) == 1 and "rise along the file" in rising[0]
    assert "sorted" in order_warnings(sorted(noise))[0]
    assert order_warnings([1.0, 2.0, 3.0]) == [] and order_warnings([2.0] * 50) == []


def test_fit_reports_the_order_and_keeps_its_best_family():
    values = list(np.random.default_rng(10).exponential(5, 300))
    mixed, ordered = fit_column(values), fit_column(sorted(values))
    assert mixed.warnings == [] and "Warning" not in mixed.text()
    assert "Warning: the values are sorted" in ordered.text()
    assert ordered.best == mixed.best


def test_a_widened_interval_is_the_interval_at_the_corrected_level():
    values = list(np.random.default_rng(11).normal(3, 1, 12))
    alone, together = interval(values, 0.95), interval(values, 0.99)
    assert widened(alone.half_width, 12, 0.95, 5) == pytest.approx(together.half_width)
    assert widened(alone.half_width, 12, 0.95, 1) == pytest.approx(alone.half_width)


def test_a_measure_that_has_no_value_before_the_middle_gets_no_warmup(tmp_path):
    """Nothing is packed in the first 60% of the run, so the model settles late."""
    file = tmp_path / "late.yaml"
    file.write_text("""
simulation: {sim_id: Shop, factor: 0, random_seed: 1}
resources: {desk: {current_cap: 1}}
services: {packing: {dist: constant, value: 1.5}}
arrivals: {orders: {dist: constant, value: 1, first_at: 60, spawn: pack}}
tasks: {pack: {service: packing, resource: desk, payload: {}}}
""")
    found = find_warmup(str(file), ["tasks.pack.wait_mean"], seed=1, until=100)
    assert found.suggestions == {"tasks.pack.wait_mean": None}
