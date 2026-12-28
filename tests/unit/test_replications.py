"""Replications: seeds, intervals, the three model forms, workers and the CLI."""

import asyncio
import json
import queue
import shlex
import threading
import sys
import time
from concurrent.futures import Future
from dataclasses import dataclass
from pathlib import Path

import pytest
from typer.testing import CliRunner

from desflow import (
    CapacityConfig,
    DistributionConfig,
    DynamicResource,
    LowLevelModel,
    SimParameter,
    SimulationContext,
    replicate,
)
from desflow.cli import app as cli
from desflow.connectors.egress.base import BaseEgress
from desflow.connectors.ingress.base import BaseIngress
from desflow.analysis.intervals import interval, t_quantile
from desflow.analysis import runner
from desflow.analysis.models import spawn_seeds
from desflow.analysis.runner import level_for, run_replications

BLUEPRINT = """\
simulation: {sim_id: Shop, factor: 0}
resources: {packers: {current_cap: 1, max_cap: 1}}
arrivals: {orders: {dist: exponential, rate: 0.5, spawn: pack}}
services: {packing: {dist: exponential, rate: 1.0}}
tasks: {pack: {service: packing, resource: packers, payload: {event_type: packed}}}
stats: typical
run: {until: 2000}
"""
MEASURES = ["tasks.pack.wait_mean", "resources.packers.utilization_avg"]


def shop(patience=None) -> SimulationContext:
    """The blueprint's M/M/1 shop, written with the builder."""
    app = (
        SimulationContext(sim_id="Shop", factor=0)
        .add_resource("packers", current_cap=1, max_cap=1)
        .add_arrival("orders", dist="exponential", rate=0.5)
        .add_service("packing", dist="exponential", rate=1.0)
        .with_stats("typical")
    )

    @app.task(service_id="packing", resource_id="packers", patience=patience)
    def pack(task_id):
        return {"event_type": "packed"}

    @app.arrival_loop("orders")
    def orders(context):
        task_id = 0
        while True:
            entity = yield context.wait_for_arrival("orders")
            context.spawn(pack(task_id, entity=entity))
            task_id += 1

    return app


def _pack(env, sampler, packers, task_id):
    config = env.registry.get_config("Shop.service.packing")
    env.stats.task_queued("pack", task_id)
    with packers.request() as request:
        yield request
        env.stats.task_started("pack", task_id)
        yield env.timeout(sampler.sample(config))
    env.stats.task_finished("pack", task_id)
    env.stats.flow_finished("orders")


def _orders(env, sampler, packers):
    gap = env.registry.get_config("Shop.arrival.orders")
    task_id = 0
    while True:
        yield env.timeout(sampler.sample(gap))
        env.process(_pack(env, sampler, packers, task_id))
        task_id += 1


def low_level(env, sampler):
    """The same shop, written with the low-level API."""
    env.registry.register_sim_parameter(
        SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
            service={"packing": DistributionConfig(dist="exponential", rate=1.0)},
            resources={"packers": CapacityConfig(current_cap=1, max_cap=1)},
        )
    )
    env.process(_orders(env, sampler, DynamicResource(env, "Shop", "packers")))


@pytest.fixture
def blueprint(tmp_path) -> Path:
    path = tmp_path / "shop.yaml"
    path.write_text(BLUEPRINT)
    return path


# Two-sided 95% (p = 0.975), one-sided 95% and two-sided 99% values from a
# published table of the t distribution
T_TABLE = {
    (0.975, 1): 12.706,
    (0.975, 2): 4.303,
    (0.975, 4): 2.776,
    (0.975, 9): 2.262,
    (0.975, 19): 2.093,
    (0.975, 29): 2.045,
    (0.975, 120): 1.980,
    (0.95, 5): 2.015,
    (0.95, 30): 1.697,
    (0.995, 10): 3.169,
    (0.995, 60): 2.660,
}


@pytest.mark.parametrize("p,df", list(T_TABLE))
def test_t_quantile_matches_the_table(p, df):
    assert round(t_quantile(p, df), 3) == T_TABLE[(p, df)]
    assert t_quantile(1 - p, df) == -t_quantile(p, df)


def test_interval_matches_a_hand_calculation():
    """1 to 5: mean 3, s = sqrt(2.5), half-width 2.776 x s / sqrt(5) = 1.963."""
    result = interval([1, 2, 3, 4, 5], 0.95)
    assert (result.n, result.mean) == (5, 3.0)
    assert result.std == pytest.approx(2.5**0.5)
    assert result.half_width == pytest.approx(2.776445 * 2.5**0.5 / 5**0.5)
    assert result.low == pytest.approx(3 - result.half_width)


def test_interval_refuses_one_value_and_a_bad_level():
    with pytest.raises(ValueError, match="at least 2"):
        interval([1.0])
    with pytest.raises(ValueError, match="level"):
        interval([1.0, 2.0], 1.0)


def test_seeds_are_plain_integers_and_repeat():
    seeds = spawn_seeds(42, 5)
    assert seeds == spawn_seeds(42, 5) and len(set(seeds)) == 5
    assert all(type(s) is int for s in seeds)
    assert spawn_seeds(42, 6)[:5] == seeds


def test_level_follows_the_measures():
    assert level_for(["tasks.pack.finished"]) == "basic"
    assert level_for(["tasks.pack.wait_mean", "tasks.pack.finished"]) == "typical"
    assert level_for(["tasks.pack.service_p95"]) == "all"
    assert level_for(None) == "typical"


def test_three_forms_repeat_and_agree(blueprint):
    """Each form repeats exactly with one seed, and the three are the same model."""
    models = [blueprint, shop, LowLevelModel(low_level, "Shop")]
    results = []
    for model in models:
        first = replicate(model, 3, seed=11, until=2000, measures=MEASURES)
        again = replicate(model, 3, seed=11, until=2000, measures=MEASURES)
        assert first.values == again.values
        results.append(first.values)
    assert results[0] == results[1] == results[2]
    assert (
        replicate(shop, 3, seed=12, until=2000, measures=MEASURES).values
        != (results[1])
    )


def test_mm1_mean_wait_lies_in_its_interval():
    """30 replications of M/M/1 with rate 0.5 and service rate 1: Wq = 1 s."""
    result = replicate(
        shop,
        30,
        seed=7,
        until=5000,
        warmup=500,
        measures=["tasks.pack.wait_mean"],
    )
    [row] = result.summary
    assert row["n"] == 30
    assert abs(row["mean"] - 1.0) <= row["half_width"]


def test_a_warmup_at_or_after_until_is_refused(blueprint):
    """The warm-up would never end, so every value would cover the whole run."""
    for model in (blueprint, shop, LowLevelModel(low_level, "Shop")):
        with pytest.raises(ValueError, match="warm-up ends at 500 s"):
            replicate(model, 2, seed=1, until=100, warmup=500)


def test_a_blueprints_own_warmup_after_until_is_refused(tmp_path):
    path = tmp_path / "late.yaml"
    path.write_text(
        BLUEPRINT.replace("factor: 0}", "factor: 0, warmup: 500}"), encoding="utf-8"
    )
    with pytest.raises(ValueError, match="warm-up ends at 500 s"):
        replicate(path, 2, seed=1, until=100)


def test_a_replication_reruns_with_its_seed(blueprint):
    """The third replication's value is what a run with its seed measures."""
    result = replicate(blueprint, 3, seed=5, until=None, measures=MEASURES)
    context = SimulationContext.from_yaml(blueprint)
    context.random_seed = result.seeds[2]
    context.run()
    readings = context.env.stats.readings()
    for measure in MEASURES:
        assert readings[f"Shop.stats.{measure}"] == result.values[measure][2]
    rows = [r for r in result.table if r["replication"] == 3]
    assert {r["seed"] for r in rows} == {result.seeds[2]}


def test_workers_give_the_same_values(blueprint):
    serial = replicate(blueprint, 4, seed=3, until=1000, measures=MEASURES)
    parallel = replicate(blueprint, 4, seed=3, until=1000, measures=MEASURES, workers=2)
    assert parallel.values == serial.values


def test_workers_need_an_importable_model():
    with pytest.raises(ValueError, match="cannot be imported"):
        replicate(lambda: shop(), 2, seed=1, until=100, workers=2)


def test_an_empty_measures_list_is_refused_before_any_run():
    with pytest.raises(ValueError, match="measures is empty"):
        replicate(shop, 3, seed=1, until=60, measures=[])


def test_the_first_failed_replication_is_raised_at_once_and_the_rest_dropped(
    blueprint, monkeypatch
):
    """With workers, a failure in one replication ends the call without waiting for
    the runs before it, and runs not yet started are cancelled."""
    started = time.monotonic()
    pending: list = []

    class FakePool:
        def __init__(self, max_workers, **options):
            self.cancelled = False

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            self.shutdown()

        def submit(self, function, *args, **kwargs):
            future: Future = Future()
            if pending:
                future.set_exception(RuntimeError("replication 2 failed"))
            else:
                # The first replication is a long run that ends after ten seconds
                timer = threading.Timer(
                    10.0, lambda: future.cancelled() or future.set_result(None)
                )
                timer.daemon = True
                timer.start()
            pending.append(future)
            return future

        def shutdown(self, wait=True, cancel_futures=False):
            self.cancelled = cancel_futures
            for future in pending:
                if cancel_futures:
                    future.cancel()
            pools.append(self)

    pools: list = []
    monkeypatch.setattr(runner, "ProcessPoolExecutor", FakePool)
    with pytest.raises(RuntimeError, match="replication 2 failed"):
        run_replications(blueprint, [1, 2, 3], until=10, workers=2)
    assert time.monotonic() - started < 5
    assert pools and pools[0].cancelled
    assert pending[0].cancelled()


def test_an_unknown_measure_is_refused():
    with pytest.raises(ValueError, match="no statistic called tasks.packing"):
        replicate(shop, 2, seed=1, until=100, measures=["tasks.packing.wait_mean"])


def test_a_count_not_yet_published_is_zero_and_a_missing_mean_is_refused(tmp_path):
    def patient() -> SimulationContext:
        return shop(patience=0.5)

    # Over 5 seconds some runs renege and some do not
    result = replicate(patient, 6, seed=2, until=5, measures=["tasks.pack.reneged"])
    assert 0 in result.values["tasks.pack.reneged"]
    # Half the runs fail their one task; a run with no failure reads 0, not missing
    model = tmp_path / "model.yaml"
    model.write_text(
        "simulation: {sim_id: S, factor: 0}\n"
        "arrivals:\n"
        "  a: {initial: 1, spawn: t, attributes: {bad: {gen: boolean, p: 0.5}}}\n"
        "tasks:\n"
        "  t: {service_time: 1, fail: attr.bad, on_fail: handle, payload: {}}\n"
        "  handle: {payload: {}}\n"
    )
    result = replicate(str(model), 8, seed=3, until=5, measures=["tasks.t.failed"])
    assert sorted(set(result.values["tasks.t.failed"])) == [0, 1]
    # One arrival every 10 s on average over 5 s: a run in which no entity arrived
    # publishes no flow or task count at all, and each reads 0
    rare = tmp_path / "rare.yaml"
    rare.write_text(
        "simulation: {sim_id: S, factor: 0}\n"
        "arrivals: {a: {dist: exponential, rate: 0.1, spawn: t}}\n"
        "tasks: {t: {service_time: 1, payload: {}}}\n"
    )
    counts = ["flows.a.started", "flows.a.in_system", "tasks.t.in_progress"]
    result = replicate(str(rare), 10, seed=3, until=5, measures=counts)
    assert 0 in result.values["flows.a.started"]
    assert set(result.values["flows.a.started"]) != {0}
    with pytest.raises(ValueError, match="no value in run"):
        replicate(shop, 6, seed=2, until=2, measures=["tasks.pack.wait_mean"])


def test_overrides_apply_to_every_replication(blueprint):
    base = replicate(blueprint, 2, seed=4, until=1000, measures=MEASURES)
    two = replicate(
        blueprint,
        2,
        seed=4,
        until=1000,
        measures=MEASURES,
        overrides={
            "Shop.resources.packers.max_cap": 2,
            "Shop.resources.packers.current_cap": 2,
        },
    )
    assert max(two.values["tasks.pack.wait_mean"]) < min(
        base.values["tasks.pack.wait_mean"]
    )
    with pytest.raises(ValueError, match="not a registry path"):
        replicate(blueprint, 2, seed=4, until=100, overrides={"Shop.nope": 1})
    with pytest.raises(ValueError, match="cannot be set"):
        replicate(
            blueprint,
            2,
            seed=4,
            until=100,
            overrides={"Shop.resources.packers.current_cap": 5},
        )


class _Capture(BaseEgress):
    def __init__(self):
        self.records = []

    async def run(self, egress_queue):
        while True:
            try:
                self.records.extend(egress_queue.get_nowait())
            except queue.Empty:
                await asyncio.sleep(0.01)


def test_the_sinks_receive_the_summary_once():
    capture = _Capture()

    def with_sink() -> SimulationContext:
        return shop().add_egress(capture)

    result = replicate(
        with_sink, 2, seed=6, until=500, measures=["tasks.pack.wait_mean"]
    )
    published = {r["path_id"]: r["value"] for r in capture.records}
    assert [r["stream_type"] for r in capture.records] == ["telemetry"] * 5
    assert {r["sim_ts"] for r in capture.records} == {500.0}
    [row] = result.summary
    assert published == {
        "Shop.stats.tasks.pack.wait_mean.replication.1": result.values[
            "tasks.pack.wait_mean"
        ][0],
        "Shop.stats.tasks.pack.wait_mean.replication.2": result.values[
            "tasks.pack.wait_mean"
        ][1],
        "Shop.stats.tasks.pack.wait_mean.mean": row["mean"],
        "Shop.stats.tasks.pack.wait_mean.half_width": row["half_width"],
        "Shop.stats.tasks.pack.wait_mean.n": 2,
    }


def test_replicate_refuses_bad_arguments():
    with pytest.raises(ValueError, match="2 or more"):
        replicate(shop, 1, seed=1, until=10)
    with pytest.raises(ValueError, match="end time"):
        replicate(shop, 2, seed=1, until=None)


def test_cli_prints_the_summary(blueprint):
    result = CliRunner().invoke(
        cli,
        [
            "run",
            str(blueprint),
            "--replications",
            "3",
            "--seed",
            "5",
            "--measure",
            "tasks.pack.wait_mean",
        ],
    )
    assert result.exit_code == 0, result.output
    expected = replicate(
        blueprint, 3, seed=5, until=None, measures=["tasks.pack.wait_mean"]
    )
    [row] = expected.summary
    assert f"{row['mean']:.4g}" in result.output
    assert str(expected.seeds[0]) in result.output
    bad = CliRunner().invoke(
        cli, ["run", str(blueprint), "--replications", "2", "--measure", "nope"]
    )
    assert bad.exit_code == 1 and "no statistic called nope" in bad.output


def test_cli_summary_holds_the_replications(blueprint):
    """`--summary` writes the seeds, the summary row with its bounds, and each
    replication's value, with the unit and population of the result files."""
    path = blueprint.parent / "out" / "summary.json"
    result = CliRunner().invoke(
        cli,
        [
            *("run", str(blueprint), "--replications", "3", "--seed", "5"),
            *("--measure", "tasks.pack.wait_mean", "--summary", str(path)),
        ],
    )
    assert result.exit_code == 0, result.output
    document = json.loads(path.read_text(encoding="utf-8"))
    assert list(document) == [
        *("command", "model", "versions", "settings", "seeds", "summary", "results")
    ]
    expected = replicate(
        blueprint, 3, seed=5, until=None, measures=["tasks.pack.wait_mean"]
    )
    assert document["seeds"] == expected.seeds
    assert document["settings"] == {
        "until": 2000,
        "drain": False,
        "seed": 5,
        "replications": 3,
        "level": 0.95,
        "measures": ["tasks.pack.wait_mean"],
        "workers": 1,
        "variables": {},
    }
    labels = {"statistic": "tasks.pack.wait_mean", "unit": "s"}
    labels["population"] = "started instances"
    bounds = interval(expected.values["tasks.pack.wait_mean"], 0.95)
    [row] = expected.summary
    assert document["summary"] == [
        labels
        | {key: row[key] for key in ("n", "mean", "half_width", "level")}
        | {"low": bounds.low, "high": bounds.high}
    ]
    assert document["results"] == [
        {"replication": i, "seed": seed, **labels, "value": value}
        for i, (seed, value) in enumerate(
            zip(expected.seeds, expected.values["tasks.pack.wait_mean"]), start=1
        )
    ]


class _NeverRun(BaseIngress):
    """An ingress whose connection must never be opened."""

    def __init__(self):
        self.ran = False

    async def run(self, ingress_queue):
        self.ran = True


def test_replications_never_start_the_ingress():
    """Neither the replications nor the build that sends the result to the sinks
    connect the model's ingress."""
    for with_sink in (False, True):
        ingress = _NeverRun()

        def model() -> SimulationContext:
            app = shop().add_ingress(ingress)
            return app.add_egress(_Capture()) if with_sink else app

        replicate(model, 2, seed=1, until=100, measures=["tasks.pack.finished"])
        assert not ingress.ran


def test_run_before_runs_once_more_only_with_sinks():
    calls = []

    def model(sinks) -> SimulationContext:
        app = shop()
        app._defaults.before_run = [lambda: calls.append(1)]
        return app.add_egress(_Capture()) if sinks else app

    replicate(
        lambda: model(False), 3, seed=1, until=50, measures=["tasks.pack.finished"]
    )
    assert len(calls) == 3
    calls.clear()
    replicate(
        lambda: model(True), 3, seed=1, until=50, measures=["tasks.pack.finished"]
    )
    assert len(calls) == 4


def test_workers_refuse_a_function_from_an_interactive_session(monkeypatch):
    """A function defined in python -c or a notebook cannot reach a worker."""
    import sys
    import types

    session = types.ModuleType("__main__")  # no __file__, as in python -c
    monkeypatch.setitem(sys.modules, "__main__", session)

    def typed_in():
        return shop()

    # A top-level function of the session: it pickles by name, so only the
    # check for a session without a file refuses it
    typed_in.__module__ = "__main__"
    typed_in.__qualname__ = "typed_in"
    session.typed_in = typed_in
    with pytest.raises(ValueError, match="Put the function in a file"):
        replicate(typed_in, 2, seed=1, until=100, workers=2)
    with pytest.raises(ValueError, match="Put the function in a file"):
        replicate(LowLevelModel(typed_in, "Shop"), 2, seed=1, until=100, workers=2)


@dataclass
class _FailsOnceThenSleeps:
    """The first run that reaches it waits until another run is sleeping, then
    fails; every other run marks that it sleeps and takes 20 s of wall time.

    The marks' folder travels with the model, because a worker started by
    forkserver (the default from Python 3.14 on Linux) does not see an environment
    variable the test sets after the server started."""

    marks: str

    def __call__(self, env, sampler):
        import os

        first = os.path.join(self.marks, "first")
        sleeping = os.path.join(self.marks, "sleeping")
        try:
            os.close(os.open(first, os.O_CREAT | os.O_EXCL))
        except FileExistsError:
            open(sleeping, "w").close()
            time.sleep(20)
            return None
        waited = time.monotonic() + 10
        while not os.path.exists(sleeping) and time.monotonic() < waited:
            time.sleep(0.01)
        raise RuntimeError("first run fails")


def test_a_failed_replication_ends_the_workers_that_are_running(tmp_path):
    """A worker is in a 20 s run when another run fails. `replicate` raises at once
    instead of waiting for that run, and no worker process is left."""
    import multiprocessing

    started = time.monotonic()
    with pytest.raises(RuntimeError, match="first run fails"):
        replicate(
            LowLevelModel(_FailsOnceThenSleeps(str(tmp_path)), "P"),
            12,
            seed=1,
            until=10,
            workers=2,
        )
    # Waiting for the sleeping run would take at least 20 s
    assert time.monotonic() - started < 15.0
    assert (tmp_path / "sleeping").exists()

    deadline = time.monotonic() + 2.0
    while multiprocessing.active_children() and time.monotonic() < deadline:
        time.sleep(0.05)
    assert multiprocessing.active_children() == []


@pytest.mark.skipif(sys.platform == "win32", reason="Windows has no fork")
def test_a_failed_replication_ends_forked_workers_while_sigterm_is_handled(
    tmp_path, monkeypatch
):
    """`desflow run` handles SIGTERM as Ctrl+C while it runs, and a worker forked then
    inherits that handler, so terminating it would only stop its current run."""
    import functools
    import multiprocessing
    from concurrent.futures import ProcessPoolExecutor

    from desflow.cli.run import _sigterm_as_interrupt

    monkeypatch.setattr(
        runner,
        "ProcessPoolExecutor",
        functools.partial(
            ProcessPoolExecutor, mp_context=multiprocessing.get_context("fork")
        ),
    )
    started = time.monotonic()
    with _sigterm_as_interrupt(), pytest.raises(RuntimeError, match="first run fails"):
        replicate(
            LowLevelModel(_FailsOnceThenSleeps(str(tmp_path)), "P"),
            12,
            seed=1,
            until=10,
            workers=2,
        )
    assert time.monotonic() - started < 15.0
    deadline = time.monotonic() + 2.0
    while multiprocessing.active_children() and time.monotonic() < deadline:
        time.sleep(0.05)
    assert multiprocessing.active_children() == []


def test_a_lower_max_cap_that_would_clamp_current_cap_is_refused(blueprint):
    with pytest.raises(ValueError, match="current_cap' is 1; set current_cap first"):
        replicate(
            blueprint,
            2,
            seed=4,
            until=100,
            overrides={"Shop.resources.packers.max_cap": 0},
        )


def test_the_summary_heading_keeps_the_level():
    result = replicate(shop, 2, seed=1, until=200, measures=["tasks.pack.finished"])
    result.level = 0.975
    assert "half-width (97.5%)" in result.summary_text()


def _closing_shop(signal: bool = False) -> SimulationContext:
    """The shop, reporting its orders as a flow; with `signal`, a `closing` signal
    fires at 50."""
    app = shop().with_stats("typical")
    if signal:
        app.add_signal("closing")

        def close_at_50(context):
            yield context.env.timeout(50)
            context.signal("closing").fire(None)

        app.add_process(close_at_50)
    return app


def _closing_low_level(env, sampler):
    """The low-level shop with its orders counted as a flow, returning its arrival
    process, so a drain can stop it."""
    env.registry.register_sim_parameter(
        SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
            service={"packing": DistributionConfig(dist="exponential", rate=1.0)},
            resources={"packers": CapacityConfig(current_cap=1, max_cap=1)},
        )
    )
    packers = DynamicResource(env, "Shop", "packers")

    def pack(task_id):
        env.stats.flow_started("orders")
        yield from _pack(env, sampler, packers, task_id)

    def orders():
        gap = env.registry.get_config("Shop.arrival.orders")
        task_id = 0
        while True:
            yield env.timeout(sampler.sample(gap))
            env.process(pack(task_id))
            task_id += 1

    return [env.process(orders())]


COUNTS = ["flows.orders.started", "flows.orders.finished", "flows.orders.in_system"]


def test_replications_drain_and_stop_in_every_api(blueprint):
    """With a drain, every replication ends with no order left, in the builder, the
    low-level API and YAML; a stop at 50 gives the replications of a run to 50."""
    builder = replicate(shop, 3, seed=8, until=100, measures=COUNTS, drain=True)
    low = replicate(
        LowLevelModel(_closing_low_level, "Shop"),
        3,
        seed=8,
        until=100,
        measures=COUNTS,
        drain={"limit": "1 h"},
    )
    drained_yaml = blueprint.parent / "drained.yaml"
    drained_yaml.write_text(
        BLUEPRINT.replace("run: {until: 2000}", "run: {until: 100, drain: true}")
    )
    from_file = replicate(drained_yaml, 3, seed=8, measures=COUNTS)
    for result in (builder, low, from_file):
        assert result.values["flows.orders.in_system"] == [0, 0, 0]
        assert (
            result.values["flows.orders.finished"]
            == result.values["flows.orders.started"]
        )
    # The call overrides the blueprint's own drain
    undrained = replicate(drained_yaml, 3, seed=8, measures=COUNTS, drain=False)
    assert sum(undrained.values["flows.orders.in_system"]) > 0

    measures = ["tasks.pack.finished"]
    to_50 = replicate(shop, 3, seed=9, until=50, measures=measures)
    stopped = replicate(
        lambda: _closing_shop(signal=True),
        3,
        seed=9,
        until=100,
        measures=measures,
        stop="closing",
    )
    low_stopped = replicate(
        LowLevelModel(low_level, "Shop"),
        3,
        seed=9,
        until=100,
        measures=measures,
        stop=lambda env: env.timeout(50),
    )
    low_to_50 = replicate(
        LowLevelModel(low_level, "Shop"), 3, seed=9, until=50, measures=measures
    )
    assert stopped.values == to_50.values
    assert low_stopped.values == low_to_50.values


def test_replications_of_a_blueprint_with_sinks_and_a_drain(tmp_path):
    """A blueprint with a sink and run.drain: every replication drains, and the
    sink receives the summary once, at the until."""
    import desflow.blueprint.loader  # noqa: F401  (the !python tag)

    module = tmp_path / "capture_sink.py"
    module.write_text(
        "import asyncio, queue\n"
        "RECORDS = []\n"
        "class Capture:\n"
        "    async def run(self, egress_queue):\n"
        "        while True:\n"
        "            try:\n"
        "                RECORDS.extend(egress_queue.get_nowait())\n"
        "            except queue.Empty:\n"
        "                await asyncio.sleep(0.01)\n"
    )
    import sys

    sys.path.insert(0, str(tmp_path))
    try:
        path = tmp_path / "shop.yaml"
        path.write_text(
            BLUEPRINT.replace("run: {until: 2000}", "run: {until: 100, drain: true}")
            + "egress:\n  - type: !python capture_sink.Capture\n"
        )
        import capture_sink

        result = replicate(path, 2, seed=3, measures=["flows.orders.in_system"])
        assert result.values["flows.orders.in_system"] == [0, 0]
        assert {r["sim_ts"] for r in capture_sink.RECORDS} == {100.0}
        assert len(capture_sink.RECORDS) == 5
    finally:
        sys.path.remove(str(tmp_path))


def test_cli_drains_every_replication(blueprint):
    """`--drain` with `--replications` drains each replication: no order is left."""
    result = CliRunner().invoke(
        cli,
        [
            "run",
            str(blueprint),
            "--replications",
            "2",
            "--until",
            "100",
            "--drain",
            "--measure",
            "flows.orders.in_system",
        ],
    )
    assert result.exit_code == 0, result.output
    row = next(line for line in result.output.splitlines() if "in_system" in line)
    # measure, n, mean, half-width
    assert row.split() == ["flows.orders.in_system", "2", "0", "0"]


def test_cli_repeat_command_keeps_until_and_drain(blueprint):
    """The command that repeats one replication names --until and --drain when
    they were given, since they change the run."""
    result = CliRunner().invoke(
        cli,
        ["run", str(blueprint), "--replications", "2", "--until", "100", "--drain"],
    )
    assert result.exit_code == 0, result.output
    assert (
        f"Repeat one replication with: desflow run {shlex.quote(str(blueprint))} "
        "--seed <its seed> "
        "--until 100 --drain"
    ) in result.output


def test_a_low_level_stop_that_is_not_a_function_is_refused():
    """A low-level model's stop is a function of the environment; a mapping or a
    name is refused with the form to use."""
    for stop in ({"signal": "closing"}, "closing"):
        with pytest.raises(ValueError, match="a function of the environment"):
            replicate(LowLevelModel(low_level, "Shop"), 2, seed=1, until=50, stop=stop)


def test_an_infinite_measure_has_an_infinite_mean_and_no_half_width():
    """The capacity of an unbounded store is infinite, so its replications have no
    spread; `statistics.stdev` raised an AttributeError on them."""
    import math

    result = interval([math.inf, math.inf, math.inf])
    assert result.n == 3 and math.isinf(result.mean)
    assert math.isnan(result.half_width) and math.isnan(result.std)
    assert math.isnan(interval([1.0, math.nan]).half_width)


def test_run_replications_summarises_an_unbounded_store(tmp_path):
    path = tmp_path / "unbounded.yaml"
    path.write_text(
        "simulation: {sim_id: U, factor: 0, random_seed: 1}\n"
        "stores: {shelf: {}}\n"
        "arrivals: {a: {dist: constant, value: 1, spawn: t}}\n"
        "tasks:\n  t: {payload: {e: 1}, put: {store: shelf}}\n"
        "run: {until: 5}\n"
    )
    result = CliRunner().invoke(cli, ["run", str(path), "--replications", "3"])
    assert result.exit_code == 0, result.output
    assert "stores.shelf.level_avg" in result.output


def test_run_replications_of_a_blueprint_with_no_statistics_rows(tmp_path):
    """Issue 106: a blueprint with no arrival has no measure, and the summary table
    raised a TypeError on its empty rows."""
    path = tmp_path / "bare.yaml"
    path.write_text(
        "simulation: {sim_id: N, factor: 0, random_seed: 1}\n"
        "tasks:\n  t: {payload: {e: 1}}\nrun: {until: 5}\n"
    )
    result = CliRunner().invoke(cli, ["run", str(path), "--replications", "2"])
    assert result.exit_code == 0, result.output
    assert "measure" in result.output and "Seed 1" in result.output


BATCH_6 = """\
simulation: {sim_id: R, factor: 0, random_seed: 3}
resources: {m: {current_cap: 1}}
arrivals:
  boot: {initial: 2, spawn: work}
  g: {dist: exponential, rate: 1, spawn: work, group: {gen: sample, dist: poisson, mean: 2}, active: false}
  src: {dist: constant, value: 1, spawn: work, off_mode: restart}
  ctl: {gap: 5, max_events: 1, spawn: turn}
tasks:
  work: {resource: m, service_time: 0.5, payload: {e: w}, spawn: {task: kid, count: 1, copy_attributes: true}}
  kid: {payload: {e: kid}}
  turn: {payload: {e: turn}, activate: g, deactivate: src}
run: {until: 20}
"""


def test_sources_that_turn_on_and_off_repeat_with_one_seed(tmp_path):
    """Initial entities, a group source, `activate`, `deactivate` and a spawn count
    draw from the replication's seed only: one seed gives the same values twice."""
    path = tmp_path / "batch6.yaml"
    path.write_text(BATCH_6, encoding="utf-8")
    measures = ["flows.g.started", "flows.kid.started", "flows.src.started"]
    first = replicate(path, 3, seed=5, until=20, measures=measures)
    again = replicate(path, 3, seed=5, until=20, measures=measures)
    assert first.values == again.values
    assert any(v for row in first.values.values() for v in row)


def test_a_sample_run_prints_the_events_of_the_new_sources(tmp_path):
    """`desflow run --sample` runs a model with initial entities and a spawn count,
    unpaced, and prints the first events."""
    path = tmp_path / "batch6.yaml"
    path.write_text(BATCH_6.replace("factor: 0", "factor: 1"), encoding="utf-8")
    result = CliRunner().invoke(cli, ["run", str(path), "--sample", "4"])
    assert result.exit_code == 0, result.output
    assert '"key":"boot-1"' in result.output and '"key":"boot-2"' in result.output


def _documented_counts(task="t", arrival="a"):
    """The task and flow names the Statistic Names page lists for `minimal` and
    `basic`, the counts, as `tasks.<task>.<count>` and `flows.<arrival>.<count>`."""
    import importlib.util

    script = Path(__file__).parents[2] / "scripts" / "gen_pages.py"
    spec = importlib.util.spec_from_file_location("gen_pages", script)
    assert spec is not None and spec.loader is not None
    gen_pages = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(gen_pages)
    names = gen_pages.statistic_names()
    found = []
    for name in [*names["minimal"], *names["basic"]]:
        # A named unit has two owners, its resource and itself
        _sim, _stats, kind, *_owner, stat = name.split(".")
        if kind in ("tasks", "flows"):
            found.append(f"{kind}.{task if kind == 'tasks' else arrival}.{stat}")
    return list(dict.fromkeys(found))


# Its one entity finishes before the warm-up, which starts every count again from 0,
# so at the end each count is 0: published as 0, or left out while it is 0
ALL_ZERO = """\
simulation: {sim_id: S, factor: 0, random_seed: 1, warmup: 10}
arrivals: {ARRIVAL: {initial: 1, spawn: TASK}}
tasks: {TASK: {service_time: 1, payload: {}}}
run: {until: 20}
tests:
  - name: every_count_is_0
    expect: {EXPECT}
"""


@pytest.mark.parametrize("task,arrival", [("t", "a"), ("t.u", "a.b")])
def test_every_documented_count_reads_0_in_every_reader(tmp_path, task, arrival):
    """Every reader of the published statistics reads each count the docs list as 0
    in a run where it is 0, also for a task and an arrival whose names hold a dot; a
    name published neither as a value nor in `LEFT_OUT_AT_ZERO` fails here."""
    from desflow.analysis.results import Design, count_names, result_rows
    from desflow.analysis.runner import run_replications

    counts = _documented_counts(task, arrival)
    assert f"flows.{arrival}.started" in counts and f"tasks.{task}.resumed" in counts
    model = tmp_path / "zero.yaml"
    expect = ", ".join(f"{name}: 0" for name in counts)
    model.write_text(
        ALL_ZERO.replace("{EXPECT}", "{" + expect + "}")
        .replace("ARRIVAL", arrival)
        .replace("TASK", task)
    )
    # replicate and experiments
    result = replicate(str(model), 2, seed=1, measures=counts)
    assert result.values == {name: [0, 0] for name in counts}
    runs = run_replications(str(model), [1], until=20, stats="basic")
    design = Design(name="d", variant="d", point={}, overrides={}, seeds=[1], runs=runs)
    rows = result_rows([design], [], counts)
    assert {row["statistic"]: row["value"] for row in rows} == dict.fromkeys(counts, 0)
    assert set(count_names(runs)) <= set(counts)
    # desflow test
    outcome = CliRunner().invoke(cli, ["test", str(model)])
    assert outcome.exit_code == 0, outcome.output
    assert "ok" in outcome.output
    # A name of a task or flow nothing published stays refused, also when a
    # published task's name starts with it and a dot
    if "." in task:
        bare = [f"tasks.{task.split('.')[0]}.failed"]
        with pytest.raises(ValueError, match=f"no statistic called {bare[0]};"):
            replicate(str(model), 2, seed=1, measures=bare)
