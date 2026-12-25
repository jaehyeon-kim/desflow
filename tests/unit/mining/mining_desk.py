"""A desk with a rare step that a discovery misses with its default noise."""

from datetime import timezone
from typing import Any, Dict

from desflow.mining.blueprint import simulate, to_yaml

DESK: Dict[str, Any] = {
    "simulation": {
        "sim_id": "Desk",
        "factor": 0,
        "logical_start_time": "2026-03-02T00:00:00",
    },
    "resources": {"clerks": {"current_cap": 1}, "technicians": {"current_cap": 3}},
    "services": {
        "receive": {"dist": "exponential", "mean": 360},
        "inspect": {"dist": "gamma", "shape": 4, "scale": 240},
        "repair": {"dist": "lognormal", "mean": 2700, "std": 1500},
        "test": {"dist": "exponential", "mean": 600},
        "hand_back": {"dist": "exponential", "mean": 300},
    },
    "arrivals": {"devices": {"dist": "exponential", "mean": 1800, "spawn": "receive"}},
    "tasks": {
        "receive": {"next": "inspect"},
        "inspect": {"next": {"weights": {"repair": 7, "hand_back": 3}}},
        "repair": {"next": "test"},
        # One repair in eight fails its test, and is done again
        "test": {"next": {"weights": {"hand_back": 7, "repair": 1}}},
        "hand_back": {},
    },
}
for _name, _task in DESK["tasks"].items():
    _pool = "clerks" if _name in ("receive", "hand_back") else "technicians"
    _activity = _name.replace("_", " ").title()
    _task |= {
        "service": _name,
        "resource": _pool,
        "payload": {"activity": _activity, "resource": _pool},
    }


def desk_log(days, seed=42):
    """The activities of the cases that arrive in this many days, 48 on each."""
    run = {"until": f"{days} days", "drain": True}
    return simulate(to_yaml({**DESK, "run": run}), timezone.utc, seed)
