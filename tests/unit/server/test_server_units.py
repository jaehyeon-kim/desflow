"""A resource with named units on the server: its parameters, its readings and its graph."""

import pytest

from desflow.server import views
from test_server_pages import box, pages, press, started, upload, wait

__all__ = ["pages"]

CLERKS = b"""\
simulation: {sim_id: Shop, factor: 0, random_seed: 1}
resources:
  clerks: {units: {ana: {speed: 1.5}, ben: {}}, choose: in_order}
services: {pack: {dist: exponential, mean: 2}}
arrivals: {orders: {dist: exponential, rate: 0.5, spawn: pack}}
tasks: {pack: {service: pack, resource: clerks, payload: {}}}
"""
UNITS = "Shop.resources.clerks.units"


@pytest.fixture
def clerks():
    return {"main.yaml": CLERKS}


def test_each_unit_has_its_parameters_and_the_capacity_is_none(api, clerks):
    paths = {one["path"]: one for one in api.upload("clerks", clerks)["registry_paths"]}
    of_clerks = {path for path in paths if ".resources." in path}
    assert of_clerks == {
        "Shop.resources.clerks.queue_limit",
        *(f"{UNITS}.{unit}.{one}" for unit in ("ana", "ben") for one in _BOTH),
    }
    speed, duty = (paths[f"{UNITS}.ana.{one}"] for one in _BOTH)
    assert (speed["label"], speed["type"], speed["value"]) == (
        "Speed of ana",
        "number",
        1.5,
    )
    assert (duty["label"], duty["type"], duty["value"]) == ("ana on duty", "bool", True)
    assert speed["nodes"] == duty["nodes"] == ["resource:clerks"]


_BOTH = ("speed", "on_duty")


@pytest.mark.parametrize(
    "path, value, message",
    [
        (f"{UNITS}.ana.on_duty", 1, "takes true or false, got 1"),
        (f"{UNITS}.ana.speed", None, "does not take null"),
        ("Shop.resources.clerks.current_cap", 1, "is not a parameter"),
    ],
)
def test_a_wrong_value_of_a_unit_is_refused(api, clerks, path, value, message):
    api.upload("clerks", clerks)
    body = {"simulation": "clerks", "params": {path: value}}
    assert message in api("POST", "/runs", 422, json=body).text


def test_the_graph_of_a_run_shows_the_resource_with_its_units(api, clerks):
    api.upload("clerks", clerks)
    run = api.start("clerks", until=2000, params={f"{UNITS}.ben.on_duty": False})
    api.until(run, "finished")
    graph = api("GET", f"/runs/{run}/graph", 200).json()
    (node,) = [one for one in graph["nodes"] if one["id"] == "resource:clerks"]
    # The units are not added to the resource, which counts them already
    assert {one["label"]: one["value"] for one in node["readings"]}["Units"] == 1
    units = {
        member["name"]: {one["label"]: one["value"] for one in member["readings"]}
        for member in node["members"]
    }
    assert set(units) == {"clerks.ana", "clerks.ben"}
    assert (units["clerks.ana"]["On duty"], units["clerks.ben"]["On duty"]) == (1, 0)
    assert units["clerks.ana"]["Finished"] > 500 > units["clerks.ben"]["Finished"] == 0
    series = api("GET", f"/runs/{run}/telemetry", 200).json()["series"]
    one = series["Shop.stats.units.clerks.ana.utilization_avg"]
    assert (one["label"], one["node"]) == ("Mean utilisation", "resource:clerks")


def test_a_unit_goes_off_duty_while_a_run_goes_on(api, clerks):
    api.upload("clerks", clerks)
    run = api.start("clerks", factor=1)
    api.until(run, "running")
    path = f"{UNITS}.ana.on_duty"
    body = {"params": {path: False}}
    changed = api("PATCH", f"/runs/{run}/params", 200, json=body).json()
    assert changed["pending"] == [] and changed["rejected"] == {}
    applied = changed["applied"][path]
    assert (applied["old"], applied["new"]) == (True, False)


@pytest.mark.asyncio
async def test_the_start_form_takes_the_values_of_a_unit(pages, clerks):
    async with pages() as (browser, server):
        await upload(server, "clerks", clerks)
        user = browser()
        await user.open("/sims/clerks")
        user.find("Start a run").click()
        await user.should_see("Speed of ana")
        box(user, f"{UNITS}.ben.on_duty").value = "no"
        press(user, "Start")
        await user.should_see("clerks, ben on duty: 'no' is not true or false")
        box(user, f"{UNITS}.ben.on_duty").value = "false"
        box(user, f"{UNITS}.ana.speed").value = "2"
        box(user, "Until, in simulation seconds").value = 100
        press(user, "Start")
        run_id = await started(user)
        run = await wait(
            lambda: views.get_run(server, run_id), lambda one: one.status == "finished"
        )
        assert run.params == {f"{UNITS}.ben.on_duty": False, f"{UNITS}.ana.speed": 2}
