"""A low-level `main.py` on the server: its parameters, a changed run, and no graph."""

from pathlib import Path

import pytest


_ROOT = Path(__file__).resolve().parents[3]
_SHOP = _ROOT / "docs/snippets/server/shop-low-level/main.py"
_CAPACITY = "Shop.resources.packers.current_cap"


@pytest.fixture
def shop():
    return {"main.py": _SHOP.read_bytes()}


def test_a_low_level_model_has_its_parameters_and_no_graph(api, shop):
    uploaded = api.upload("shop", shop)
    paths = {one["path"]: one["value"] for one in uploaded["registry_paths"]}
    assert _CAPACITY in paths and "Shop.arrival.orders.rate" in paths

    run = api.start("shop", until=600, factor=0, seed=1, params={_CAPACITY: 1})
    api.until(run, "finished")
    answer = api("GET", f"/runs/{run}/graph", 404).json()
    assert "has no graph" in answer["detail"]
    assert api("GET", f"/runs/{run}/telemetry", 200).json()["series"]


def test_a_parameter_of_a_low_level_model_changes_its_run(api, shop):
    api.upload("shop", shop)
    ends = []
    for units in (1, 2):
        run = api.start("shop", until=6000, factor=0, seed=1, params={_CAPACITY: units})
        api.until(run, "finished")
        series = api("GET", f"/runs/{run}/telemetry", 200).json()["series"]
        (wait,) = [
            one["points"][-1][1]
            for path, one in series.items()
            if path.endswith(".wait_mean") and "tasks." in path
        ]
        ends.append(wait)
    assert ends[0] > ends[1]  # one packer keeps the orders waiting longer
