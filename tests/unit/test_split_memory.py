"""The runs of a split look for unused reference cycles together, and only when it pays."""

import gc
import json
import os
import subprocess
import sys

import pytest

from desflow.split import memory
from desflow.split.memory import Collector


@pytest.fixture(autouse=True)
def the_collector_as_before():
    before = gc.get_threshold()
    gc.collect()
    # What other tests left does not count, as in the new process of a run
    gc.freeze()
    yield
    gc.unfreeze()
    gc.set_threshold(*before)


def make_cycles(number):
    """Lists that refer to themselves, held long enough that a collection of the young
    objects does not free them."""
    held = []
    for _ in range(number):
        cycle = []
        cycle.append(cycle)
        held.append(cycle)


def test_the_memory_of_a_model_that_makes_cycles_stays_bounded(monkeypatch):
    monkeypatch.setattr(memory, "_SMALLEST_GROWTH", 50_000)
    collector = Collector()
    start = len(gc.get_objects())
    most = collections = 0
    for _ in range(100):
        make_cycles(20_000)
        most = max(most, len(gc.get_objects()) - start)
        if collector.is_due():
            collector.collect()
            collections += 1
    # 2,000,000 cycles were made. Without a collection all of them would be there
    assert most < 1_000_000
    assert 1 <= collections < 60


def test_a_window_that_makes_many_cycles_does_not_wait_for_its_end(monkeypatch):
    monkeypatch.setattr(memory, "_SMALLEST_GROWTH", 50_000)
    Collector()
    start = len(gc.get_objects())
    for _ in range(100):
        make_cycles(20_000)
    assert len(gc.get_objects()) - start < 1_500_000


def test_a_model_that_only_grows_collects_less_and_less_often():
    collector = Collector()
    kept, collections = [], 0
    for _ in range(40):
        kept += [[each] for each in range(50_000)]
        if collector.is_due():
            collector.collect()
            collections += 1
    # Python alone goes through all of them each time they have grown by a quarter
    assert 1 <= collections <= 5


@pytest.mark.parametrize("change", ["threshold", "off"])
def test_a_model_that_sets_the_collector_itself_keeps_its_setting(change):
    collector = Collector()
    if change == "threshold":
        gc.set_threshold(500, 5, 5)
    else:
        gc.disable()
    try:
        kept = [[each] for each in range(1_000_000)]
        assert not collector.is_due()
        collector.collect()
        if change == "threshold":
            assert gc.get_threshold() == (500, 5, 5)
        del kept
    finally:
        gc.enable()


MODEL = """
import atexit
import gc
import json

from desflow import SimulationContext, part

app = SimulationContext(sim_id="Shop", factor=0, random_seed=3)
app.add_arrival("orders", "constant", value=1, spawn="order")
app.split(runs=2, window=10)
at, held = [], []


def seen(phase, info):
    if phase == "stop" and info["generation"] == 2 and app._env is not None:
        at.append(app.env.now)


@app.task(name="order")
def order(task_id):
    # One run makes more cycles than the other
    held.clear()
    for _ in range(9000 if part()[0] else 3000):
        cycle = []
        cycle.append(cycle)
        held.append(cycle)


gc.callbacks.append(seen)


@atexit.register
def report():
    with open(f"run-{part()[0]}-{part()[1]}.json", "w") as file:
        json.dump({"at": at, "threshold": gc.get_threshold()}, file)
"""


def run_model(folder, *args):
    (folder / "model.py").write_text(MODEL)
    done = subprocess.run(
        [sys.executable, "-c", "from desflow.cli import app; app()", "run", "model.py"]
        + ["--until", "600", *args],
        cwd=folder,
        env={**os.environ, "PYTHONIOENCODING": "utf-8"},
        capture_output=True,
        encoding="utf-8",
        errors="replace",
        timeout=90,
    )
    assert done.returncode == 0, done.stderr
    return {path.stem: json.loads(path.read_text()) for path in folder.glob("run-*")}


def test_all_runs_collect_at_the_end_of_the_same_window(tmp_path):
    found = run_model(tmp_path)
    first, second = found["run-0-2"], found["run-1-2"]
    assert first["at"] == second["at"]
    assert len(first["at"]) >= 2
    assert all(at % 10 == 0 for at in first["at"])
    default = gc.get_threshold()
    assert first["threshold"][:2] == list(default[:2])
    assert first["threshold"][2] > default[2]


def test_an_ordinary_run_keeps_the_collector_of_python(tmp_path):
    found = run_model(tmp_path, "--split", "1")
    assert found["run-0-1"]["threshold"] == list(gc.get_threshold())
