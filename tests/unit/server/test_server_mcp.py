"""The tools of `/mcp`, called by a client of the MCP SDK over HTTP."""

import asyncio
import sys

import pytest

pytest.importorskip("nicegui")
pytest.importorskip("mcp.client", exc_type=ImportError)
httpx2 = pytest.importorskip("httpx2")

from desflow.server import schemas, services  # noqa: E402
from desflow.server.app import create_app  # noqa: E402
from desflow.server.config import read_settings  # noqa: E402
from desflow.server.turns import Turns  # noqa: E402

from server_agent import Agent  # noqa: E402
from server_caller import LOGIN, PACKERS, Caller, at_a_port  # noqa: E402

RATE = "Shop.arrival.orders.rate"
UNITS = "Shop.resources.packers.current_cap"
PATTERN = f"""
pattern:
  description: Orders wait for a packer.
  tags: [ecommerce, Queue]
  adjustable:
    {RATE}: {{min: 0.01, max: 5, max_step: 0.5, pace: 0, unit: orders per second}}
    {UNITS}: {{min: 1, max: 3, pace: 1 h}}
"""
TOOLS = {
    *("search_patterns", "describe_pattern", "run_pattern", "stop_run", "list_runs"),
    *("list_parameters", "get_parameter", "set_parameter", "get_state", "get_metrics"),
}


@pytest.fixture
def address(server_env):
    with at_a_port(create_app(read_settings(server_env))) as found:
        yield found


@pytest.fixture
def api(address):
    with httpx2.Client(base_url=address) as web:
        yield Caller(web)


@pytest.fixture
def agent(address):
    return Agent(f"{address}/mcp")


def with_pattern(factor=0):
    model = PACKERS.replace("  factor: 0\n", f"  factor: {factor}\n")
    return {"main.yaml": (model + PATTERN).encode()}


def test_an_agent_finds_reads_and_runs_a_simulation(api, agent):
    api.upload("shop", with_pattern())
    api.upload("plain", {"main.yaml": PACKERS.encode()})
    tools = {tool.name: tool for tool in agent.tools()}
    assert set(tools) == TOOLS
    assert all(tool.description for tool in tools.values())

    [found] = agent("search_patterns", query="queue PACKER")
    assert (found["name"], found["can_change"]) == ("shop", 2)
    assert [one["name"] for one in agent("search_patterns")] == ["plain", "shop"]
    assert agent("search_patterns", query="queue bakery") == []

    shop = agent("describe_pattern", name="shop")
    assert shop["description"] == "Orders wait for a packer."
    assert "packers" in shop["estimate"]
    by_path = {one["path"]: one for one in shop["adjustable"]}
    assert set(by_path) == {RATE, UNITS}
    assert by_path[RATE]["unit"] == "orders per second"
    assert by_path[UNITS]["limits"]["pace"] == 3600
    assert shop["other_parameters"] > 0

    run = agent("run_pattern", name="shop", overrides={UNITS: 3}, until="10 min")
    done = api.until(run["run_id"], "finished")
    assert (done["started_by"], done["actor"]) == ("mcp", "user (mcp)")
    assert (done["until"], done["params"]) == (600, {UNITS: 3})
    [line] = agent("list_runs", simulation="shop")
    assert (line["run_id"], line["status"]) == (run["run_id"], "finished")

    state = agent("get_state", run_id=run["run_id"], name="packers")
    assert state["resources"]["packers"]["capacity"] == 3
    assert state["tasks"] == {}
    every = agent("get_metrics", run_id=run["run_id"])
    assert every["metrics"] == {} and "tasks.order.finished" in every["names"]
    name = "tasks.order.finished"
    points = agent("get_metrics", run_id=run["run_id"], names=[name], window=300)
    points = points["metrics"][name]["points"]
    assert points[0][0] >= points[-1][0] - 300
    assert "did you mean" in agent.refused(
        "get_metrics", run_id=run["run_id"], names=["tasks.orders.finished"]
    )
    # Its version has no block, so it runs and nothing in it can be changed
    plain = agent("run_pattern", name="plain")
    api.until(plain["run_id"], "finished")
    assert agent("list_parameters", run_id=plain["run_id"]) == []
    assert agent("list_parameters", run_id=plain["run_id"], fixed=True)
    refusal = agent.refused("run_pattern", name="plain", overrides={UNITS: 2})
    assert "no pattern.adjustable" in refusal


def test_an_agent_changes_a_run_within_the_limits(api, agent):
    api.upload("shop", with_pattern(factor=1))
    run = agent("run_pattern", name="shop", until=100000)["run_id"]
    api.until(run, "running")
    [before] = [
        one for one in agent("list_parameters", run_id=run) if one["path"] == RATE
    ]
    held = before["value"]

    def refused(path, value, reason="A test."):
        return agent.refused(
            "set_parameter", run_id=run, path=path, value=value, reason=reason
        )

    def change(path, value):
        return agent(
            "set_parameter", run_id=run, path=path, value=value, reason="Busy."
        )

    assert "from 0.01 to 5, not 6" in refused(RATE, 6)
    assert "moves by at most 0.5 at a time" in refused(RATE, held + 0.6)
    assert "takes a number" in refused(RATE, "fast")
    assert "did you mean" in refused("Shop.arrival.order.rate", 1)
    assert "cannot be changed" in refused("Shop.service.packing.rate", 1)
    assert "whole number" in refused(UNITS, 1.5)
    assert "not no limit" in refused(UNITS, None)
    assert "a change needs a reason" in refused(RATE, held, reason=" ")
    assert api("GET", f"/runs/{run}/changes").json() == []

    changed = change(RATE, held + 0.5)
    assert (changed["status"], changed["old"]) == ("applied", held)
    assert agent("get_parameter", run_id=run, path=RATE)["value"] == held + 0.5
    # The step is counted from the present value, so it can go on
    change(RATE, held + 1)
    change(UNITS, 3)
    assert "can be changed again in" in refused(UNITS, 2)
    stored = api("GET", f"/runs/{run}/changes").json()
    assert [one["path"] for one in stored] == [RATE, RATE, UNITS]
    assert {one["actor"] for one in stored} == {"user (mcp)"}
    assert {one["reason"] for one in stored} == {"Busy."}
    # The limits bind the tools only
    for rate in (9, 4.8):
        api("PATCH", f"/runs/{run}/params", 200, json={"params": {RATE: rate}})

    assert agent("stop_run", run_id=run)["status"] == "stopping"
    api.until(run, "stopped")
    assert "is stopped, so it takes no changes" in refused(RATE, 4.7)


def test_a_step_counts_from_a_change_that_is_not_answered_yet(api, agent, monkeypatch):
    api.upload("shop", with_pattern(factor=1))
    run = agent("run_pattern", name="shop", until=100000)["run_id"]
    api.until(run, "running")
    held = agent("get_parameter", run_id=run, path=RATE)["value"]
    change = services.change_params

    async def unanswered(server, run_id, request):
        return schemas.ParamsResult(applied={}, rejected={}, pending=[RATE])

    monkeypatch.setattr(services, "change_params", unanswered)
    given = {"run_id": run, "path": RATE, "reason": "Busy."}
    assert agent("set_parameter", value=held + 0.5, **given)["status"] == "pending"
    monkeypatch.setattr(services, "change_params", change)
    assert "at most 0.5" in agent.refused("set_parameter", value=held + 0.9, **given)
    assert "at most 0.5" in agent.refused("set_parameter", value=held - 0.004, **given)
    assert agent("set_parameter", value=held + 0.1, **given)["status"] == "applied"
    # Now that the run has answered, only the value it has counts
    assert agent("set_parameter", value=held + 0.6, **given)["status"] == "applied"


def test_a_run_starts_within_the_limits(api, agent):
    api.upload("shop", with_pattern())

    def refused(**given):
        return agent.refused("run_pattern", name="shop", **given)

    assert "from 1 to 3, not 9" in refused(overrides={UNITS: 9})
    assert "did you mean" in refused(overrides={f"{UNITS}s": 2})
    assert "until" in refused(until="soon")
    assert "did you mean 'shop'" in agent.refused("run_pattern", name="shops")
    assert agent("list_runs") == []


def test_the_tools_need_the_login_and_refuse_other_web_sites(address):
    body = {"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}}
    headers = {"Accept": "application/json, text/event-stream"}

    def status(auth=LOGIN, **more):
        return httpx2.post(
            f"{address}/mcp", json=body, auth=auth, headers={**headers, **more}
        )

    assert status().status_code == 200
    refused = status(auth=None)
    assert refused.status_code == 401
    assert refused.headers["WWW-Authenticate"] == "Basic"
    assert status(auth=("user", "wrong")).status_code == 401
    assert status(**{"Sec-Fetch-Site": "cross-site"}).status_code == 403
    assert status(Origin="http://evil.example").status_code == 403


def test_a_server_without_the_extra_says_what_to_install(serving, monkeypatch):
    monkeypatch.setitem(sys.modules, "mcp.server.mcpserver", None)
    with serving() as client:
        assert client.post("/mcp").status_code == 401
        answer = client.post("/mcp", auth=LOGIN)
        assert answer.status_code == 404
        assert "desflow[server,mcp]" in answer.json()["detail"]
        assert client.get("/api/v1/sims", auth=LOGIN).status_code == 200


def test_two_changes_at_once_take_turns():
    turns, order = Turns(), []

    async def change(name):
        async with turns.turn("run"):
            order.append(name)
            await asyncio.sleep(0.01)
            order.append(name)

    async def main():
        await asyncio.gather(change("a"), change("b"))

    asyncio.run(main())
    assert order == ["a", "a", "b", "b"]
    assert not turns._turns


def test_a_change_that_the_run_made_late_no_longer_counts(api, agent, monkeypatch):
    api.upload("shop", with_pattern(factor=1))
    run = agent("run_pattern", name="shop", until=100000)["run_id"]
    api.until(run, "running")
    held = agent("get_parameter", run_id=run, path=RATE)["value"]
    change = services.change_params

    async def late(server, run_id, request):
        await change(server, run_id, request)
        return schemas.ParamsResult(applied={}, rejected={}, pending=[RATE])

    monkeypatch.setattr(services, "change_params", late)
    given = {"run_id": run, "path": RATE, "reason": "Busy."}
    assert agent("set_parameter", value=held + 0.5, **given)["status"] == "pending"
    monkeypatch.setattr(services, "change_params", change)
    # Somebody else moves it on, further than a step from what the agent asked for
    api("PATCH", f"/runs/{run}/params", 200, json={"params": {RATE: held + 2.0}})
    assert agent("set_parameter", value=held + 2.4, **given)["status"] == "applied"
