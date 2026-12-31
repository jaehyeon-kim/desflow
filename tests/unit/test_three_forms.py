"""Every command takes a simulation in all three forms: YAML, builder and low-level.

The three files hold the same shop, so each command must give the same figures for each.
"""

import json
import logging
import os
import sys
import textwrap
import threading
import time

import pytest
from typer.testing import CliRunner

from desflow import (
    DistributionConfig,
    DynamicRealtimeEnvironment,
    IncidentConfig,
    LowLevelModel,
    SimParameter,
    SimulationContext,
    replicate,
)
from desflow.analysis import find_warmup
from desflow.builder import low_level
from desflow.builder.low_level import declared_registry
from desflow.cli import app
from desflow.loading import NoContextError, load_context

_YAML = """\
simulation: {sim_id: Shop, factor: 0, random_seed: 7}
resources:
  packers: {current_cap: 2, max_cap: 4}
services:
  packing: {dist: gamma, shape: 4, scale: 1}
arrivals:
  orders: {dist: exponential, rate: 0.4, spawn: pack}
tasks:
  pack:
    service: packing
    resource: packers
    payload: {event_type: order_packed}
"""

_BUILDER = """\
from desflow import SimulationContext

app = (
    SimulationContext(sim_id="Shop", factor=0, random_seed=7)
    .add_resource("packers", current_cap=2, max_cap=4)
    .add_service("packing", dist="gamma", shape=4, scale=1)
    .add_arrival("orders", dist="exponential", rate=0.4, spawn="pack")
)


@app.task(service_id="packing", resource_id="packers")
def pack(task_id):
    return {"event_type": "order_packed"}


if __name__ == "__main__":
    raise SystemExit("the main guard ran")
"""

_LOW_LEVEL = """\
import itertools

from desflow import (
    CapacityConfig,
    DistributionConfig,
    DynamicResource,
    LowLevelModel,
    SimParameter,
    SimulationContext,
)

PARAMS = SimParameter(
    sim_id="Shop",
    arrival={"orders": DistributionConfig(dist="exponential", rate=0.4)},
    service={"packing": DistributionConfig(dist="gamma", shape=4, scale=1)},
    resources={"packers": CapacityConfig(current_cap=2, max_cap=4)},
)


def pack(env, sampler, packers, number):
    env.stats.flow_started("orders")
    env.stats.task_queued("pack", number)
    with packers.request() as request:
        yield request
        env.stats.task_started("pack", number)
        service = env.registry.get_config("Shop.service.packing")
        yield env.timeout(sampler.sample(service))
        env.publish_event(f"orders-{number}", {"event_type": "order_packed"})
        env.stats.task_finished("pack", number)
    env.stats.flow_finished("orders")


def orders(env, sampler, packers):
    gap = env.registry.get_config("Shop.arrival.orders")
    for number in itertools.count():
        yield env.timeout(sampler.sample(gap))
        env.process(pack(env, sampler, packers, number))


def model(env, sampler):
    env.registry.register_sim_parameter(PARAMS)
    packers = DynamicResource(env, "Shop", "packers")
    return [env.process(orders(env, sampler, packers))]


"""
_BARE = 'shop = LowLevelModel(model, sim_id="Shop")\n'
_IN_CONTEXT = (
    'app = SimulationContext(sim_id="Shop", factor=0, random_seed=7)'
    ".add_low_level(model)\n"
)
_FILES = {
    "shop.yaml": _YAML,
    "shop.py": _BUILDER,
    "bare.py": _LOW_LEVEL + _BARE,
    "in_context.py": _LOW_LEVEL + _IN_CONTEXT,
}
_WAIT = "tasks.pack.wait_mean"


@pytest.fixture
def folder(tmp_path):
    for name, text in _FILES.items():
        (tmp_path / name).write_text(text)
    return tmp_path


def _run(*arguments):
    # typer's runner keeps the level a command gave the loggers
    levels = {
        name: logging.getLogger(name).level
        for name in ("desflow", "desflow.builder", "desflow.core")
    }
    try:
        return CliRunner().invoke(app, [str(a) for a in arguments])
    finally:
        for name, level in levels.items():
            logging.getLogger(name).setLevel(level)


@pytest.mark.parametrize("name", _FILES)
def test_replications_of_a_file_give_the_same_figures(folder, name):
    options = ("--replications", 3, "--seed", 7, "--until", 600)
    summary = folder / f"{name}.json"
    result = _run("run", folder / name, *options, "--summary", summary)
    assert result.exit_code == 0, result.output
    values = json.loads(summary.read_text())
    assert values["model"]["form"] == {
        "shop.yaml": "yaml",
        "shop.py": "builder",
    }.get(name, "low-level")
    rows = {
        (row["replication"], row["statistic"]): row["value"]
        for row in values["results"]
        if row["statistic"].startswith(("tasks", "resources"))
    }
    expected = replicate(folder / "shop.yaml", 3, seed=7, until=600)
    assert [rows[n, _WAIT] for n in (1, 2, 3)] == expected.values[_WAIT]


@pytest.mark.parametrize("name", ["shop.py", "in_context.py"])
def test_one_run_of_a_python_file_writes_its_summary(folder, name):
    summary = folder / "result.json"
    result = _run("run", folder / name, "--until", 600, "--summary", summary)
    assert result.exit_code == 0, result.output
    found = json.loads(summary.read_text())
    assert found["settings"]["seed"] == 7
    assert found["end_time"] == 600


@pytest.mark.parametrize("name", ["shop.py", "in_context.py"])
def test_watch_runs_a_python_file_again(folder, name, monkeypatch):
    """With a fake `watchfiles.watch` that reports one change, the file runs twice, each
    time in a new process that reads it again."""
    watchfiles = pytest.importorskip("watchfiles")
    passes = folder / "passes.txt"
    file = folder / name
    line = f"with open({str(passes)!r}, 'a') as f:\n    f.write('pass\\n')\n"
    file.write_text(file.read_text() + "\n\n" + line)

    def wait_for(count):
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            if passes.exists() and len(passes.read_text().split()) >= count:
                return
            time.sleep(0.05)

    def fake_watch(*args, **kwargs):
        wait_for(1)
        yield {(watchfiles.Change.modified, str(file))}
        wait_for(2)

    monkeypatch.setattr(watchfiles, "watch", fake_watch)
    result = _run("run", file, "--watch", "--until", 5, "--sample", 1)
    assert result.exit_code == 0, result.output
    assert f"Changed: {name}. Running again." in result.stderr
    assert passes.read_text().split() == ["pass", "pass"]


@pytest.mark.parametrize("name", _FILES)
def test_stdout_and_sample_print_the_records_of_each_form(folder, name):
    for options in (["--sample", 2], ["--stdout"]):
        # A LowLevelModel alone has no pace of its own
        end = 0.01 if name == "bare.py" and options == ["--stdout"] else 60
        result = _run("run", folder / name, "--until", end, "--seed", 7, *options)
        assert result.exit_code == 0, result.output
        records = [
            json.loads(line)
            for line in result.stdout.splitlines()
            if line.startswith("{")
        ]
        if options == ["--sample", 2]:
            assert [record["stream_type"] for record in records] == ["event"] * 2
        elif end == 60:
            assert {"event_type": "order_packed"} in [r["value"] for r in records]


@pytest.mark.parametrize("name", _FILES)
def test_check_and_warmup_take_each_form(folder, name):
    checked = _run("check", folder / name)
    assert checked.exit_code == 0, checked.output
    assert "(sim_id Shop)" in checked.output
    options = ("--measure", _WAIT, "--seed", 7, "--until", 6000, "--replications", 5)
    found = _run("warmup", folder / name, *options)
    expected = find_warmup(
        folder / "shop.yaml", [_WAIT], seed=7, until=6000, replications=5
    )
    assert expected.text() in found.stdout


@pytest.mark.parametrize("name", _FILES)
def test_test_takes_each_form(folder, name):
    finished = replicate(folder / "shop.yaml", 2, seed=7, until=600)
    seed = finished.seeds[0]
    value = int(finished.values["tasks.pack.finished"][0])
    test = (
        f"tests:\n  - name: packs\n    seed: {seed}\n    until: 600\n"
        f"    expect: {{tasks.pack.finished: {value}}}\n"
    )
    (folder / "tests.yaml").write_text(test)
    (folder / "shop.yaml").write_text(_YAML + test)
    result = _run("test", folder / name)
    assert result.exit_code == 0, result.output
    assert ": packs" in result.stdout


@pytest.mark.parametrize("name", _FILES)
def test_an_experiment_takes_the_path_of_each_form(folder, name, monkeypatch):
    monkeypatch.chdir(folder)
    (folder / "study.yaml").write_text(
        textwrap.dedent(
            f"""\
            experiment: packers
            model: {name}
            until: 600
            replications: 3
            seed: 7
            measures: [{_WAIT}]
            variants:
              two: {{}}
              three: {{Shop.resources.packers.current_cap: 3}}
            compare:
              - {{baseline: two, variant: three}}
            """
        )
    )
    result = _run("experiment", "study.yaml")
    assert result.exit_code == 0, result.output
    results = (folder / "results/packers/results.csv").read_text()
    if name == "shop.yaml":
        assert "three" in results
        return
    (folder / "study.yaml").write_text(
        (folder / "study.yaml").read_text().replace(name, "shop.yaml")
    )
    assert _run("experiment", "study.yaml").exit_code == 0
    assert (folder / "results/packers/results.csv").read_text() == results


@pytest.mark.parametrize("name", ["bare.py", "in_context.py"])
def test_explain_says_why_it_cannot_read_a_low_level_model(folder, name):
    result = _run("explain", folder / name)
    assert result.exit_code == 1
    assert "A low-level model does not declare which task follows which" in (
        result.stderr
    )


def test_var_reaches_a_python_file_while_it_is_read(folder, monkeypatch):
    monkeypatch.delenv("PACKERS", raising=False)
    text = _BUILDER.replace("current_cap=2", 'current_cap=int(os.environ["PACKERS"])')
    (folder / "shop.py").write_text("import os\n\n" + text)
    assert _run("check", folder / "shop.py").exit_code == 1
    result = _run("check", folder / "shop.py", "--var", "PACKERS=3")
    assert result.exit_code == 0, result.output
    assert "PACKERS" not in os.environ
    context = load_context(folder, "shop.py", variables={"PACKERS": "3"})
    assert context.registry_paths()["Shop.resources.packers.current_cap"] == 3


def test_the_modules_kept_do_not_grow_with_the_runs(folder):
    def kept(runs):
        before = {name for name in sys.modules if name.startswith("desflow_entry_")}
        replicate(folder / "bare.py", runs, seed=7, until=60)
        after = {name for name in sys.modules if name.startswith("desflow_entry_")}
        return len(after - before)

    assert kept(20) == kept(2) <= 1


def test_a_file_with_two_low_level_models_names_one(folder):
    text = _LOW_LEVEL + _BARE + 'other = LowLevelModel(model, sim_id="Shop")\n'
    (folder / "two.py").write_text(text)
    with pytest.raises(ValueError, match=r"several LowLevelModel objects \(shop, oth"):
        load_context(folder, "two.py")
    (folder / "two.py").write_text(text + 'DESFLOW_APP = "other"\n')
    assert load_context(folder, "two.py").sim_id == "Shop"


def test_a_file_with_no_simulation_says_what_to_define(folder):
    (folder / "script.py").write_text(_LOW_LEVEL)
    with pytest.raises(NoContextError, match=r"shop = LowLevelModel\(model, sim_id="):
        load_context(folder, "script.py")


def _low_level_context(folder):
    return load_context(folder, "in_context.py")


def test_a_run_leaves_the_parameters_of_a_low_level_model(folder):
    """A live change of one run is not where the next run of the context starts."""
    context = _low_level_context(folder)
    path = "Shop.resources.packers.current_cap"
    for _ in range(2):
        env = context.start(until=60)
        assert env.registry.get(path).value == 2
        env.registry.update(path, 4)
        context.finish()
    assert context.registry_paths()[path] == 2


def test_a_drain_ends_when_a_low_level_model_is_empty(folder):
    drained = replicate(folder / "in_context.py", 2, seed=7, until=60, drain=True)
    expected = replicate(folder / "shop.yaml", 2, seed=7, until=60, drain=True)
    name = "tasks.pack.finished"
    assert drained.values[name] == expected.values[name]
    context = _low_level_context(folder)
    # With no statistics of its own, the run still knows when it is empty
    # At 61 seconds an order is still in the shop
    context.run(until=61, drain=True)
    assert context.env.stats.in_system() == 0
    assert context.env.now > 61


@pytest.mark.parametrize("level", ["none", "minimal", "basic"])
def test_a_drain_counts_the_entities_at_every_statistics_level(folder, level):
    """The statistics count entities from `basic`, so a drain needs that level."""
    context = load_context(folder, "in_context.py").with_stats(level)
    context.run(until=61, drain=True)
    assert context.env.now > 61
    assert context.env.stats.in_system() == 0


def test_a_failed_start_keeps_the_parameters_changed_since_the_last_run(monkeypatch):
    config = DistributionConfig(dist="constant", value=1)

    def model(env, sampler):
        parameters = SimParameter(sim_id="Shop", service={"packing": config})
        env.registry.register_sim_parameter(parameters)

    context = SimulationContext(sim_id="Shop", factor=0).add_low_level(model)
    context.run(until=1)
    config.value = 2

    def no_environment(**settings):
        raise RuntimeError("no environment")

    monkeypatch.setattr(context, "environment", no_environment)
    with pytest.raises(RuntimeError, match="no environment"):
        context.run(until=1)
    assert config.value == 2


def test_a_drain_needs_the_arrivals_of_a_low_level_model():
    context = SimulationContext(sim_id="Shop", factor=0).add_low_level(
        lambda env, sampler: None
    )
    with pytest.raises(ValueError, match="returns the processes that start its arr"):
        context.run(until=60, drain=True)
    with pytest.raises(ValueError, match="add_low_level was called twice"):
        context.add_low_level(lambda env, sampler: None)


def test_a_low_level_model_is_the_same_object_in_both_packages():
    from desflow.analysis import LowLevelModel as studied

    assert studied is LowLevelModel


def _slow_bench():
    """A model with one incident, whose two times are parameters of their own."""
    lasts = DistributionConfig(dist="constant", value=5)
    slow = IncidentConfig(
        targets=["Shop.service.packing"],
        every=DistributionConfig(dist="constant", value=60),
        lasts=lasts,
        factor=2,
    )

    def model(env, sampler):
        packing = DistributionConfig(dist="constant", value=1)
        parameters = SimParameter(
            sim_id="Shop", service={"packing": packing}, incidents={"slow": slow}
        )
        env.registry.register_sim_parameter(parameters)

    return model, slow, lasts


def test_the_copied_parameters_of_a_model_keep_one_object_for_each_part():
    model, slow, _lasts = _slow_bench()
    configs = declared_registry(model).configs()
    copied = configs["Shop.incidents.slow"]
    assert copied is not slow
    assert copied.lasts is configs["Shop.incidents.slow.lasts"]


def test_a_run_gives_a_model_back_its_own_objects():
    model, slow, lasts = _slow_bench()
    context = SimulationContext(sim_id="Shop", factor=0).add_low_level(model)
    context.start(until=1)
    context.env.registry.update("Shop.incidents.slow.lasts.value", 9)
    assert lasts.value == 9
    context.finish()
    assert slow.lasts is lasts
    assert lasts.value == 5


def test_two_open_runs_do_not_share_the_parameters_of_a_model(folder):
    first, second = _low_level_context(folder), _low_level_context(folder)
    second._low_level = first._low_level
    first.start(until=60)
    with pytest.raises(ValueError, match="another run of this low-level model"):
        second.start(until=60, overrides={"Shop.arrival.orders.rate": 1.2})
    assert first.env.registry.get("Shop.arrival.orders.rate").value == 0.4
    first.finish()
    second.start(until=60)
    second.finish()


def test_a_run_holds_the_parameters_until_they_are_as_the_model_gave_them(monkeypatch):
    """Another thread may start a run of the model as soon as this one lets go."""
    packing = DistributionConfig(dist="constant", value=1)
    shared = SimParameter(sim_id="Shop", service={"packing": packing})
    env = DynamicRealtimeEnvironment(factor=0)
    env.registry.register_sim_parameter(shared)
    restore = low_level.keep_configs(env.registry)
    env.registry.update("Shop.service.packing.value", 9)
    seen, real = [], low_level._release

    def release(*given):
        seen.append(shared.service["packing"].value)
        real(*given)

    monkeypatch.setattr(low_level, "_release", release)
    restore()
    assert seen == [1]


def test_two_open_runs_work_when_each_makes_its_parameters():
    def model(env, sampler):
        packing = DistributionConfig(dist="constant", value=1)
        parameters = SimParameter(sim_id="Shop", service={"packing": packing})
        env.registry.register_sim_parameter(parameters)

    path = "Shop.service.packing.value"
    runs = [
        SimulationContext(sim_id="Shop", factor=0).add_low_level(model)
        for _ in range(2)
    ]
    for value, run in enumerate(runs, start=2):
        run.start(until=1, overrides={path: value})
    assert [run.env.registry.get(path).value for run in runs] == [2, 3]
    for run in runs:
        run.finish()


def test_a_run_dropped_without_close_does_not_hold_the_parameters():
    model, _slow, _lasts = _slow_bench()
    for _ in range(2):
        # Nothing refers to the first context when the second one starts
        context = SimulationContext(sim_id="Shop", factor=0).add_low_level(model)
        context.start(until=1)
        del context


def test_a_low_level_model_may_return_one_process():
    def order(env):
        yield env.timeout(1)

    def one(env, sampler):
        return env.process(order(env))

    context = SimulationContext(sim_id="Shop", factor=0).add_low_level(one)
    context.run(until=5, drain=True)
    assert context.env.now == 5
    context = SimulationContext(sim_id="Shop", factor=0)
    context.add_low_level(lambda env, sampler: True)
    with pytest.raises(ValueError, match="returns the processes that start its arr"):
        context.run(until=5, drain=True)


@pytest.mark.parametrize("collect", [frozenset, iter, lambda all_: (p for p in all_)])
def test_a_low_level_model_returns_its_processes_in_any_collection(collect):
    def order(env):
        yield env.timeout(1)

    def model(env, sampler):
        return collect([env.process(order(env))])

    context = SimulationContext(sim_id="Shop", factor=0).add_low_level(model)
    context.run(until=5, drain=True)
    assert context.env.now == 5


def test_a_value_that_cannot_be_copied_does_not_hold_the_other_parameters():
    parameters = SimParameter(sim_id="Shop", variables={"guard": threading.Lock()})

    def model(env, sampler):
        env.registry.register_sim_parameter(parameters)

    failed = SimulationContext(sim_id="Shop", factor=0).add_low_level(model)
    with pytest.raises(TypeError):
        failed.start(until=1)
    parameters.variables["guard"] = "none"
    again = SimulationContext(sim_id="Shop", factor=0).add_low_level(model)
    again.run(until=1)


def test_a_model_function_with_a_yield_is_refused(tmp_path):
    (tmp_path / "waits.py").write_text(
        "from desflow import LowLevelModel\n\n\n"
        "def model(env, sampler):\n    yield env.timeout(1)\n\n\n"
        "shop = LowLevelModel(model, sim_id='Shop')\n"
    )
    for command in (["check"], ["run", "--until", 5]):
        result = _run(command[0], tmp_path / "waits.py", *command[1:])
        assert result.exit_code == 1
        assert "function contains yield" in result.stderr
    with pytest.raises(ValueError, match="function contains yield"):
        replicate(tmp_path / "waits.py", 2, seed=7, until=5)


def test_run_names_the_line_where_a_model_function_fails(tmp_path):
    (tmp_path / "fails.py").write_text(
        "from desflow import LowLevelModel\n\n\n"
        "def model(env, sampler):\n    return {}['orders']\n\n\n"
        "shop = LowLevelModel(model, sim_id='Shop')\n"
    )
    result = _run("run", tmp_path / "fails.py", "--until", 5)
    assert result.exit_code == 1
    assert "fails.py:5: KeyError" in result.stderr
    assert "Traceback" not in result.stderr


def test_a_step_on_the_mean_of_an_exponential_names_the_rate():
    context = SimulationContext(sim_id="Shop", factor=0).add_arrival(
        "orders", dist="exponential", rate=0.4
    )
    context.add_step(at=5, path="Shop.arrival.orders.mean", value=2)
    with pytest.raises(ValueError, match="which is 1 divided by the mean in seconds"):
        context.run(until=10)


@pytest.mark.parametrize("text", ["{0.__class__}", "{0:{0.__class__}}"])
def test_a_sequence_format_reads_no_hidden_name(text):
    from desflow.values import generator

    with pytest.raises(ValueError, match="format"):
        generator({"gen": "sequence", "format": text})
    generator({"gen": "sequence", "format": "a._b-{:04d}"})


_OWN_SINKS = """\
from desflow import (
    CapacityConfig, JsonlStorageEgress, LowLevelModel, SimParameter
)


from desflow.connectors.ingress.base import BaseIngress


class Never(BaseIngress):
    async def run(self, ingress_queue):
        raise SystemExit("the ingress has started")


def model(env, sampler):
    env.registry.register_sim_parameter(
        SimParameter(
            sim_id="Shop", resources={"packers": CapacityConfig(current_cap=1, max_cap=2)}
        )
    )
    env.setup_egress([JsonlStorageEgress(default_path="out/orders.jsonl")])
    if INGRESS:
        env.setup_ingress([Never()])

    def orders():
        number = 0
        while True:
            yield env.timeout(1)
            number += 1
            env.publish_event("orders", {"number": number})

    return [env.process(orders())]


shop = LowLevelModel(model, sim_id="Shop", factor=0)
"""


@pytest.fixture
def own_sinks(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    text = _OWN_SINKS.replace("if INGRESS:", "if True:")
    (tmp_path / "studied.py").write_text(text)
    (tmp_path / "own.py").write_text(_OWN_SINKS.replace("if INGRESS:", "if False:"))
    return tmp_path


def test_a_sample_leaves_out_the_sinks_a_low_level_model_sets_up(own_sinks):
    done = CliRunner().invoke(app, ["run", "studied.py", "--sample", "3"])
    assert done.exit_code == 0, done.output
    printed = [json.loads(x) for x in done.stdout.splitlines() if x.startswith("{")]
    assert [each["value"]["number"] for each in printed] == [1, 2, 3]
    assert not (own_sinks / "out").exists()


def test_stdout_leaves_out_the_sinks_a_low_level_model_sets_up(own_sinks):
    done = CliRunner().invoke(app, ["run", "own.py", "--stdout", "--until", "5"])
    assert done.exit_code == 0, done.output
    assert done.stdout.count('"number"') in (4, 5)
    assert not (own_sinks / "out").exists()


@pytest.mark.parametrize(
    "command",
    [
        ["check", "studied.py"],
        ["run", "studied.py", "--until", "5", "--replications", "2"],
    ],
)
def test_a_study_leaves_out_what_a_low_level_model_sets_up(own_sinks, command):
    done = CliRunner().invoke(app, command)
    assert done.exit_code == 0, done.output
    assert not (own_sinks / "out").exists()


def test_a_run_writes_to_the_sinks_a_low_level_model_sets_up(own_sinks):
    done = CliRunner().invoke(app, ["run", "own.py", "--until", "5"])
    assert done.exit_code == 0, done.output
    written = "".join(p.read_text() for p in (own_sinks / "out").glob("*.jsonl"))
    assert written.count('"number"') in (4, 5)
