"""A low-level `main.py` on the server: its parameters, a changed run, and no graph."""

from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[3]
SHOP = ROOT / "docs/snippets/server/shop-low-level/main.py"
CAPACITY = "Shop.resources.packers.current_cap"


@pytest.fixture
def shop():
    return {"main.py": SHOP.read_bytes()}


def test_a_low_level_model_has_its_parameters_and_no_graph(api, shop):
    uploaded = api.upload("shop", shop)
    paths = {one["path"]: one["value"] for one in uploaded["registry_paths"]}
    assert CAPACITY in paths and "Shop.arrival.orders.rate" in paths

    run = api.start("shop", until=600, factor=0, seed=1, params={CAPACITY: 1})
    api.until(run, "finished")
    answer = api("GET", f"/runs/{run}/graph", 404).json()
    assert "has no graph" in answer["detail"]
    assert api("GET", f"/runs/{run}/telemetry", 200).json()["series"]


def test_a_parameter_of_a_low_level_model_changes_its_run(api, shop):
    api.upload("shop", shop)
    ends = []
    for units in (1, 2):
        run = api.start("shop", until=6000, factor=0, seed=1, params={CAPACITY: units})
        api.until(run, "finished")
        series = api("GET", f"/runs/{run}/telemetry", 200).json()["series"]
        ends.append(series)
    assert ends[0] != ends[1]
