"""What an analysis keeps when one run has no value for a statistic, one design fails or a
process is killed, and what a run shows of its `--var` values."""

import csv
import json
import logging
import textwrap
from concurrent.futures import ProcessPoolExecutor

import pytest
import yaml
from typer.testing import CliRunner

import desflow.analysis.runner as runner
from desflow import replicate, run_experiment
from desflow.analysis.results import Design, series_of, summary_rows
from desflow.builder.task import TaskFailed
from desflow.cli import app

# About one order in 60 goes to repair, so some runs of 60 seconds have no repair
RARE = """
simulation: {sim_id: Shop, factor: 0}
resources:
  packer: {current_cap: 2, max_cap: 5}
services:
  packing: {dist: exponential, rate: 1}
  repairing: {dist: constant, value: 1}
arrivals:
  orders: {dist: exponential, rate: 1, spawn: pack}
tasks:
  pack:
    service: packing
    resource: packer
    payload: {event_type: packed}
    next: {weights: {ship: 60, repair: 1}}
  repair:
    service: repairing
    payload: {event_type: repaired}
  ship:
    payload: {event_type: shipped}
"""

# Ends its own process, or raises, for the capacity that the test chooses
FAILING = """
import os

from desflow import SimulationContext

app = (
    SimulationContext(sim_id="Shop", factor=0)
    .add_resource("packer", current_cap=1, max_cap=9)
    .add_service("packing", dist="constant", value=0.1)
    .add_arrival("orders", "constant", value=1, spawn="pack")
)


@app.task(resource_id="packer", service_id="packing")
def pack(task_id):
    if app.env.registry.get("Shop.resources.packer.current_cap").value == 3:
        {what}
    return {{"event_type": "packed"}}
"""


@pytest.fixture
def rare(tmp_path):
    path = tmp_path / "shop.yaml"
    path.write_text(RARE)
    return path


def experiment(path, model, **settings):
    path.write_text(
        yaml.safe_dump(
            {
                "experiment": "packers",
                "model": model,
                "until": 60,
                "seed": 1,
                "replications": 4,
                **settings,
            }
        )
    )
    return path


def rows_in(path):
    with path.open() as file:
        return list(csv.DictReader(file))


def test_a_statistic_one_run_lacks_does_not_lose_the_others(rare, caplog):
    with caplog.at_level(logging.WARNING):
        result = replicate(rare, 6, seed=1, until=60)
    assert "tasks.pack.wait_mean" in result.measures
    assert "tasks.repair.service_mean" not in result.measures
    assert "tasks.repair.service_mean" in caplog.text
    assert all(len(values) == 6 for values in result.values.values())


def test_a_measure_asked_for_by_name_is_still_refused(rare):
    with pytest.raises(ValueError, match="repair.service_mean has no value in run"):
        replicate(rare, 6, seed=1, until=60, measures=["tasks.repair.service_mean"])


def test_an_experiment_keeps_the_values_it_has(rare, tmp_path):
    spec = experiment(
        tmp_path / "e.yaml",
        "shop.yaml",
        measures=["tasks.pack.wait_mean", "tasks.repair.service_mean"],
    )
    with pytest.raises(ValueError, match="The values of the runs are in"):
        run_experiment(spec)
    rows = rows_in(tmp_path / "results/packers/results.partial.csv")
    measured = [row for row in rows if row["statistic"] == "tasks.pack.wait_mean"]
    assert len(measured) == 4


def test_an_experiment_keeps_the_designs_that_ended(tmp_path):
    (tmp_path / "shop.py").write_text(FAILING.format(what='raise KeyError("three")'))
    spec = experiment(
        tmp_path / "e.yaml",
        "shop.py",
        measures=["tasks.pack.wait_mean"],
        sweep={"Shop.resources.packer.current_cap": [1, 2, 3]},
    )
    with pytest.raises(TaskFailed, match="three"):
        run_experiment(spec)
    rows = rows_in(tmp_path / "results/packers/results.partial.csv")
    assert {row["Shop.resources.packer.current_cap"] for row in rows} == {"1", "2"}


def test_an_experiment_with_a_precision_keeps_its_runs(tmp_path):
    (tmp_path / "shop.py").write_text(FAILING.format(what='raise KeyError("three")'))
    spec = experiment(
        tmp_path / "e.yaml",
        "shop.py",
        measures=["tasks.pack.wait_mean"],
        sweep={"Shop.resources.packer.current_cap": [1, 3]},
        precision={"relative": 0.1},
        replications=10,
    )
    with pytest.raises(TaskFailed, match="three"):
        run_experiment(spec)
    folder = tmp_path / "results/packers"
    rows = rows_in(folder / "results.partial.csv")
    assert {row["Shop.resources.packer.current_cap"] for row in rows} == {"1"}
    # The files of a complete experiment have other names
    assert not (folder / "results.csv").exists()


def test_a_stopped_search_keeps_its_trials(tmp_path, monkeypatch):
    path = "Shop.resources.packer.current_cap"
    (tmp_path / "shop.yaml").write_text(RARE)
    spec = experiment(
        tmp_path / "e.yaml",
        "shop.yaml",
        measures=["tasks.pack.wait_mean"],
        search={
            "controls": {path: {"low": 1, "high": 4, "step": 1}},
            "minimize": "tasks.pack.wait_mean",
        },
    )
    calls, run = [], runner.run_replications

    def stopped(*args, **kwargs):
        calls.append(1)
        if len(calls) == 3:
            raise KeyboardInterrupt
        return run(*args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(runner, "run_replications", stopped)
        with pytest.raises(KeyboardInterrupt):
            run_experiment(spec)
    folder = tmp_path / "results/packers"
    assert len(rows_in(folder / "trials.partial.csv")) == 2
    # A complete experiment leaves nothing of the stopped one
    run_experiment(spec)
    assert not list(folder.glob("*.partial.csv"))
    assert (folder / "trials.csv").is_file()


def test_an_experiment_starts_its_processes_once(rare, tmp_path, monkeypatch):
    started = []

    def pool(*args, **kwargs):
        started.append(1)
        return ProcessPoolExecutor(*args, **kwargs)

    spec = experiment(
        tmp_path / "e.yaml",
        "shop.yaml",
        measures=["tasks.pack.wait_mean"],
        sweep={"Shop.resources.packer.current_cap": [1, 2, 3]},
    )
    alone = run_experiment(spec).results
    monkeypatch.setattr(runner, "ProcessPoolExecutor", pool)
    spec.write_text(spec.read_text() + "workers: 2\n")
    assert run_experiment(spec).results == alone
    assert started == [1]


@pytest.mark.parametrize("search", [False, True])
def test_a_killed_process_is_named(tmp_path, search):
    (tmp_path / "shop.py").write_text(FAILING.format(what="os._exit(1)"))
    path = "Shop.resources.packer.current_cap"
    how = (
        {
            "search": {
                "controls": {path: {"low": 1, "high": 3, "step": 1}},
                "minimize": "tasks.pack.wait_mean",
            }
        }
        if search
        else {"sweep": {path: [1, 3]}}
    )
    spec = experiment(
        tmp_path / "e.yaml",
        "shop.py",
        measures=["tasks.pack.wait_mean"],
        workers=2,
        **how,
    )
    result = CliRunner().invoke(app, ["experiment", str(spec)])
    assert result.exit_code == 1, result.output
    assert "was ended from outside" in result.output


def test_the_summary_reads_the_rows_once():
    class Rows(list):
        read = 0

        def __iter__(self):
            Rows.read += 1
            return super().__iter__()

    designs = [Design(f"d{n}", f"d{n}", {}, {}, [1, 2], []) for n in range(5)]
    rows = Rows(
        {"design": each.name, "statistic": name, "value": n}
        for each in designs
        for name in ("a", "b")
        for n in (1, 3)
    )
    assert series_of(rows)["d0", "a"] == [1.0, 3.0]
    Rows.read = 0
    assert [row["mean"] for row in summary_rows(designs, rows, ["a", "b"], 0.95)] == [
        2.0
    ] * 10
    assert Rows.read == 1


@pytest.mark.parametrize("replications", [[], ["--replications", "2"]])
def test_a_password_given_with_var_is_not_shown(tmp_path, caplog, replications):
    path = tmp_path / "shop.yaml"
    path.write_text(
        textwrap.dedent(
            """
            simulation: {sim_id: "${NAME}", factor: 0}
            tasks: {pack: {payload: {login: "${DB_PASSWORD}", url: "${DB_URL}"}}}
            arrivals: {orders: {dist: constant, value: 1, spawn: pack}}
            """
        )
    )
    summary = tmp_path / "out.json"
    with caplog.at_level(logging.INFO):
        result = CliRunner().invoke(
            app,
            [
                *("run", str(path), "--until", "10", "--summary", str(summary)),
                *("--var", "NAME=Shop", "--var", "DB_PASSWORD=abc-1"),
                *("--var", "DB_URL=postgresql://me:abc-2@host/db", *replications),
            ],
        )
    assert result.exit_code == 0, result.output
    shown = result.output + caplog.text + summary.read_text()
    assert "abc-1" not in shown
    assert "abc-2" not in shown
    assert "NAME=Shop" in result.output + caplog.text
    given = json.loads(summary.read_text())["settings"]["variables"]
    assert given == {
        "NAME": "Shop",
        "DB_PASSWORD": "***",
        "DB_URL": "postgresql://me:***@host/db",
    }
