"""Replications whose results are kept when a sink fails, and how their processes start."""

import sys
from pathlib import Path

import pytest

from desflow import SimulationContext
from desflow.analysis import runner

GALLERY = Path(__file__).resolve().parents[2] / "examples" / "gallery"


def model():
    app = SimulationContext("S", factor=0, random_seed=1)
    app.add_resource("desk", current_cap=1)
    app.add_service("serve", "exponential", rate=1)
    app.add_arrival("jobs", "exponential", rate=0.5, spawn="work")

    @app.task(service_id="serve", resource_id="desk")
    def work(task_id):
        return {"n": task_id}

    return app


def test_a_summary_that_no_sink_takes_leaves_the_results(monkeypatch, caplog):
    def fail(*args):
        raise ConnectionError("no route to the broker")

    expected = runner.replicate(model, n=3, seed=1, until=50)
    monkeypatch.setattr(runner, "_publish", fail)
    found = runner.replicate(model, n=3, seed=1, until=50)
    assert found == expected and len(found.values) > 3
    assert (
        "The summary could not be sent to the model's sinks: ConnectionError: "
        "no route to the broker" in caplog.text
    )


@pytest.mark.parametrize(
    "threads, file, method",
    [(1, __file__, None), (2, __file__, "spawn"), (2, "<stdin>", None)],
)
def test_processes_are_not_forked_while_other_threads_run(
    threads, file, method, monkeypatch
):
    """A program read from the standard input cannot be read again by `spawn`."""
    monkeypatch.setattr(sys.modules["__main__"], "__file__", file, raising=False)
    made = []

    class Pool:
        def __init__(self, **settings):
            made.append(settings)

        def shutdown(self, **_):
            pass

    monkeypatch.setattr(runner, "ProcessPoolExecutor", Pool)
    monkeypatch.setattr(runner.threading, "active_count", lambda: threads)
    file = GALLERY / "orders_wait_for_busy_packers.yaml"
    with runner._worker_pool(str(file), 2):
        pass
    (settings,) = made
    context = settings.get("mp_context")
    assert (context and context.get_start_method()) == method
