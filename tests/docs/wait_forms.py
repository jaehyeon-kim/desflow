"""The blueprints of the Wait for One or All and Advanced Waiting pages, run as the
functions of docs/snippets/guides/wait_for_one_or_all.py run the Builder forms."""

import importlib.util
from pathlib import Path

from desflow import SimulationContext

_SCRIPT = Path(__file__).parents[2] / "docs/snippets/guides/wait_for_one_or_all.py"
_spec = importlib.util.spec_from_file_location("wait_for_one_or_all", _SCRIPT)
assert _spec is not None and _spec.loader is not None
_builder = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_builder)
Capture, _events, _pool_result = (
    _builder.Capture,
    _builder._events,
    _builder._pool_result,
)


def run_blueprint(blueprint, variables=None):
    """The events of a blueprint, run to its run.until."""
    app = SimulationContext.from_yaml(blueprint, variables=variables)
    capture = Capture()
    app.add_egress(capture)
    app.run()
    return capture


def first_yaml(gap: float, blueprint="wait_first.yaml") -> dict:
    capture = run_blueprint(blueprint, {"RESTOCK_AT": str(gap)})
    return _events("order", capture)[-1]["value"]["done"]


def two_at_once_yaml(blueprint="wait_tie.yaml") -> dict:
    capture = run_blueprint(blueprint)
    return _events("order", capture)[-1]["value"]["done"]


def all_with_a_failure_yaml(blueprint="wait_all.yaml") -> list:
    capture = run_blueprint(blueprint)
    return [
        (e["sim_ts"], e["task"], e["value"].get("status", "finished"))
        for e in capture.events
        if e["task"] in ("order", "inspect") and e["value"].get("status") != "started"
    ]


def suspend_and_resume_yaml(blueprint="wait_suspend.yaml") -> list:
    capture = run_blueprint(blueprint)
    return [
        (e["sim_ts"], e["value"]["by"])
        for e in _events("hold", capture)
        if e["value"].get("event_type") == "released"
    ]


def each_of_three_yaml(blueprint="wait_each.yaml") -> tuple:
    packed = _events("order", run_blueprint(blueprint))[-1]
    return packed["sim_ts"], packed["value"]["flags"]


def pool_of_requests_yaml(blueprint="wait_pool.yaml") -> tuple:
    return _pool_result(run_blueprint(blueprint))


def example_yaml(path: str = "wait_for_one_or_all_example.yaml"):
    """The example blueprint: the orders packed and refunded, and the restock times."""
    app = SimulationContext.from_yaml(path)
    capture = Capture()
    app.add_egress(capture)
    app.run()  # 10 minutes, from the blueprint
    readings = app.env.stats.readings()
    counts = {
        task: readings[f"Shop.stats.tasks.{task}.finished"]
        for task in ("pack", "refund")
    }
    restocks = _events("restock", capture)
    return {
        **counts,
        "restocked_at": [
            e["sim_ts"] for e in restocks if e["value"].get("event_type") == "restocked"
        ],
    }
