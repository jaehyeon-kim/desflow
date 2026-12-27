"""Every command takes a simulation in all three forms: YAML, builder and low-level.

The three files hold the same shop, so each command must give the same figures for each.
"""

import json
import logging
import os
import sys
import textwrap
import time

import pytest
from typer.testing import CliRunner

from desflow import LowLevelModel, SimulationContext, replicate
from desflow.analysis import find_warmup
from desflow.cli import app
from desflow.loading import NoContextError, load_context

YAML = """\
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

BUILDER = """\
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

LOW_LEVEL = """\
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
BARE = 'shop = LowLevelModel(model, sim_id="Shop")\n'
IN_CONTEXT = (
    'app = SimulationContext(sim_id="Shop", factor=0, random_seed=7)'
    ".add_low_level(model)\n"
)
FILES = {
    "shop.yaml": YAML,
    "shop.py": BUILDER,
    "bare.py": LOW_LEVEL + BARE,
    "in_context.py": LOW_LEVEL + IN_CONTEXT,
}
WAIT = "tasks.pack.wait_mean"


@pytest.fixture
def folder(tmp_path):
    for name, text in FILES.items():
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


@pytest.mark.parametrize("name", FILES)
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
    assert [rows[n, WAIT] for n in (1, 2, 3)] == expected.values[WAIT]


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


@pytest.mark.parametrize("name", FILES)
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
        if end == 60:
            assert any(
                record["value"] == {"event_type": "order_packed"}
                or record["stream_type"] == "event"
                for record in records
            )


@pytest.mark.parametrize("name", FILES)
def test_check_and_warmup_take_each_form(folder, name):
    checked = _run("check", folder / name)
    assert checked.exit_code == 0, checked.output
    assert "(sim_id Shop)" in checked.output
    options = ("--measure", WAIT, "--seed", 7, "--until", 6000, "--replications", 5)
    found = _run("warmup", folder / name, *options)
    expected = find_warmup(
        folder / "shop.yaml", [WAIT], seed=7, until=6000, replications=5
    )
    assert expected.text() in found.stdout


@pytest.mark.parametrize("name", FILES)
def test_test_takes_each_form(folder, name):
    finished = replicate(folder / "shop.yaml", 2, seed=7, until=600)
    seed = finished.seeds[0]
    value = int(finished.values["tasks.pack.finished"][0])
    test = (
        f"tests:\n  - name: packs\n    seed: {seed}\n    until: 600\n"
        f"    expect: {{tasks.pack.finished: {value}}}\n"
    )
    (folder / "tests.yaml").write_text(test)
    (folder / "shop.yaml").write_text(YAML + test)
    result = _run("test", folder / name)
    assert result.exit_code == 0, result.output
    assert ": packs" in result.stdout


@pytest.mark.parametrize("name", FILES)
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
            measures: [{WAIT}]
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


def test_var_reaches_a_python_file_while_it_is_read(folder):
    text = BUILDER.replace("current_cap=2", 'current_cap=int(os.environ["PACKERS"])')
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
    text = LOW_LEVEL + BARE + 'other = LowLevelModel(model, sim_id="Shop")\n'
    (folder / "two.py").write_text(text)
    with pytest.raises(ValueError, match=r"several LowLevelModel objects \(shop, oth"):
        load_context(folder, "two.py")
    (folder / "two.py").write_text(text + 'DESFLOW_APP = "other"\n')
    assert load_context(folder, "two.py").sim_id == "Shop"


def test_a_file_with_no_simulation_says_what_to_define(folder):
    (folder / "script.py").write_text(LOW_LEVEL)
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
