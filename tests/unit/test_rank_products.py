"""The ranking blueprint scores its products as NumPy does, also with a model that
changes while it runs."""

from pathlib import Path

import numpy as np
import yaml

from desflow import SimulationContext
from desflow.connectors.egress.memory import InMemoryEgress

FILE = Path(__file__).parents[2] / "docs/snippets/yaml/rank_products.yaml"
MODELS = "Shop.variables.models"


def scores(models, alpha, x):
    """The LinUCB score of each product."""
    x = np.array(x)
    return {
        name: x @ np.array(m["theta"])
        + alpha * np.sqrt(x @ np.array(m["a_inv"], dtype=float) @ x)
        for name, m in models.items()
    }


def test_the_scores_are_those_of_numpy(tmp_path):
    parts = yaml.safe_load(FILE.read_text())
    rng = np.random.default_rng(3)
    size, products = 6, 20
    models = {}
    for number in range(products + 1):
        seen = rng.random((8, size))
        models[f"p{number}"] = {
            "theta": rng.random(size).tolist(),
            "a_inv": np.linalg.inv(np.eye(size) + seen.T @ seen).tolist(),
        }
    late = models.pop(f"p{products}")
    parts["variables"]["models"] = models
    parts["tasks"]["recommend"]["vars"]["x"]["times"] = size
    parts["simulation"]["factor"] = 0
    # In place of the messages: one model replaced, one added and one removed
    changed = {**late, "theta": [2.0] * size}
    parts["scenario"] = [
        {"at": 5.1, "path": MODELS, "key": "p1", "value": changed},
        {"at": 5.1, "path": MODELS, "key": "p20", "value": late},
        {"at": 10.1, "path": MODELS, "key": "p1", "value": None},
    ]
    del parts["ingress"], parts["egress"]
    path = tmp_path / "rank.yaml"
    path.write_text(yaml.safe_dump(parts, sort_keys=False))
    context = SimulationContext.from_yaml(path)
    sink = InMemoryEgress()
    context.add_egress(sink)
    context.run()
    checked = 0
    for record in sink.table().to_pylist():
        now = {
            **models,
            **({"p1": changed, "p20": late} if record["sim_ts"] > 5.1 else {}),
        }
        if record["sim_ts"] > 10.1:
            del now["p1"]
        found = scores(now, 0.5, record["features"])
        best = sorted(found, key=found.get, reverse=True)[:3]
        assert record["shown"] == best
        assert abs(record["score"] - found[best[0]]) < 1e-4
        checked += 1
    assert checked > 50
