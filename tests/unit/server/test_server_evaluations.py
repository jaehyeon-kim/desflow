"""An AI agent that is evaluated: the tools at the address of the evaluation, what they
hide, and how an evaluation ends."""

import asyncio
import json
from datetime import timedelta

import pytest

pytest.importorskip("nicegui")
pytest.importorskip("mcp.client", exc_type=ImportError)
httpx2 = pytest.importorskip("httpx2")

from desflow.server import evaluation_tables, evaluations, repositories  # noqa: E402
from desflow.server.app import create_app  # noqa: E402
from desflow.server.config import read_settings  # noqa: E402
from desflow.server.db import open_database, utc_now  # noqa: E402
from desflow.server.scoring import planted  # noqa: E402

from server_agent import Agent, Token  # noqa: E402
from server_caller import LOGIN, ROOT, Caller, at_a_port  # noqa: E402

MODEL = (ROOT / "docs/snippets/yaml/slow_orders.yaml").read_text(encoding="utf-8")
CAP = "Shop.resources.packers.current_cap"
PACKING = "Shop.service.packing.mean"
WAIT = "tasks.pack_order.wait_mean"
TOOLS = {
    *("get_task", "advance", "list_parameters", "get_parameter", "set_parameter"),
    *("get_state", "get_metrics", "get_records", "submit_answer"),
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
def begin(api, address):
    """Starts an evaluation, and gives its id and an agent with its token."""

    def start(model=MODEL, **given):
        api.upload("shop", {"main.yaml": model.encode()})
        body = {"simulation": "shop", **given}
        made = api("POST", "/evaluations", 201, json=body).json()
        tested = Agent(address + made["path"], Token(made["token"]))
        return made["evaluation_id"], tested

    return start


def look(api, evaluation_id):
    return api("GET", f"/evaluations/{evaluation_id}", 200).json()


def ended(api, evaluation_id):
    return api.wait(
        lambda: look(api, evaluation_id), lambda found: found["score"] is not None
    )


def seed_of(fault):
    """The first seed that plants a fault in the model."""
    when = {"at": 1.0, "steps": []}
    block = {"no_fault": 0.2, "faults": {"slow_packing": when, "fewer_packers": when}}
    return next(seed for seed in range(200) if planted(block, seed).fault == fault)


def test_an_agent_finds_the_fault_and_mends_it(api, begin):
    evaluation_id, agent = begin(seed=seed_of("fewer_packers"))
    assert {tool.name for tool in agent.tools()} == TOOLS

    task = agent("get_task")
    assert task["task"].startswith("Orders have become slow.")
    assert task["possible_faults"] == ["fewer_packers", "slow_packing", "none"]
    assert (task["until"], task["calls_left"]) == (28800, 99)

    capacity, points, steps = "resources.packers.capacity", [(0, 3)], 0
    while points[-1][1] == 3:
        now = agent("advance", time="15 min")
        assert now["status"] == "waiting for you"
        points = agent("get_metrics", names=[capacity])["metrics"][capacity]
        steps += 1
    began = next(at for at, value in points if value == 1)
    assert now["sim_ts"] == steps * 900 and WAIT in now["readings"]

    # The fault has changed it, and the tools do not say so
    assert agent("get_parameter", path=CAP)["value"] == 3
    assert "moves by at most 2 at a time" in agent.refused(
        "set_parameter", path=CAP, value=8
    )
    changed = agent("set_parameter", path=CAP, value=5, reason="Too few.")
    assert changed == {"path": CAP, "value": 5, "sim_ts": now["sim_ts"]}
    assert agent("get_parameter", path=CAP)["value"] == 5
    agent("set_parameter", path=CAP, value=7)
    assert agent("get_state", name="packers")["resources"]["packers"]
    [record] = agent("get_records", limit=1)["records"]
    assert record["sim_ts"] <= now["sim_ts"] and "timestamp" in record

    assert "fault is one of" in agent.refused("submit_answer", fault="late")
    done = agent("submit_answer", fault="fewer_packers", began_at=began)
    assert done == {"status": "answered"}
    assert "has ended" in agent.refused("get_task")

    found = ended(api, evaluation_id)
    assert found["status"] == "answered" and found["fault"] == "fewer_packers"
    assert found["parts"] == {"fault": 1, "began_at": 1, "goal": 1}
    assert found["score"] == 1 and found["measured"] <= 60
    calls = [one["tool"] for one in found["history"]]
    assert calls[:2] == ["get_task", "advance"] and calls[-1] == "submit_answer"
    assert found["calls"] == len(calls) == 10 + 2 * steps
    assert [one["tool"] for one in found["history"] if one["refused"]] == [
        "set_parameter",
        "submit_answer",
    ]
    assert api.until(evaluation_id, "finished")["started_by"] == "evaluation"
    [line] = api("GET", "/evaluations?simulation=shop", 200).json()
    assert line["evaluation_id"] == evaluation_id


def test_the_same_seed_and_calls_give_the_same_answers(api, begin):
    histories = []
    for _ in range(2):
        evaluation_id, agent = begin(seed=4)
        agent("advance", time=5000)
        agent("set_parameter", path=CAP, value=4)
        agent("advance", time=5000)
        agent("get_metrics", names=[WAIT])
        agent("get_records", limit=50)
        agent("submit_answer", fault="slow_packing", began_at=9000)
        found = ended(api, evaluation_id)
        histories.append(
            (
                [(one["tool"], one["answer"]) for one in found["history"]],
                found["score"],
                found["measured"],
            )
        )
    assert histories[0] == histories[1]


def test_no_answer_names_what_is_hidden(api, begin):
    # In the order of the names it stands where `fewer_packers` stood, so the seed
    # plants it
    model = MODEL.replace("fewer_packers:", "aa_hidden:")
    evaluation_id, agent = begin(model, seed=seed_of("fewer_packers"))
    agent("advance", time="5 h")
    for tool, given in [
        ("list_parameters", {}),
        ("get_state", {}),
        ("get_metrics", {}),
        ("get_records", {"limit": 200}),
    ]:
        agent(tool, **given)
    answers = " ".join(one["answer"] for one in look(api, evaluation_id)["history"])
    assert "aa_hidden" not in answers
    assert evaluation_id not in answers and "seed" not in answers
    assert "scenario" not in answers
    agent("submit_answer", fault="aa_hidden", began_at=0)
    assert ended(api, evaluation_id)["parts"]["fault"] == 1  # it was there to hide


def test_nothing_wrong_is_an_answer_and_ends_the_run_at_once(api, begin):
    evaluation_id, agent = begin(seed=seed_of("none"))
    agent("advance", time="100 h")
    assert agent("advance", time=1)["status"] == "ended"
    agent("submit_answer", fault="none")
    found = ended(api, evaluation_id)
    assert (found["score"], found["parts"]) == (1, {"fault": 1})
    api.until(evaluation_id, "finished")


def test_the_last_call_ends_an_evaluation_without_an_answer(api, begin):
    model = MODEL.replace("max_calls: 100", "max_calls: 2")
    evaluation_id, agent = begin(model, seed=1)
    agent("advance", time=10)
    assert agent("get_state")["sim_ts"] == 10
    assert "has ended" in agent.refused("get_state")
    found = look(api, evaluation_id)
    assert (found["status"], found["score"], found["calls"]) == ("expired", 0, 2)
    api.until(evaluation_id, "stopped")


def test_a_silent_agent_and_a_run_that_is_stopped_end_it(api, begin, monkeypatch):
    evaluation_id, agent = begin(seed=1)
    agent("advance", time=10)
    api("POST", f"/runs/{evaluation_id}/stop")
    api.until(evaluation_id, "stopped")
    api.wait(lambda: look(api, evaluation_id), lambda found: found["status"] == "void")
    assert look(api, evaluation_id)["score"] is None

    evaluation_id, agent = begin(seed=1)
    agent("advance", time=10)
    later = utc_now() + timedelta(minutes=31)
    monkeypatch.setattr(evaluations, "utc_now", lambda: later)
    api.wait(
        lambda: look(api, evaluation_id), lambda found: found["status"] == "expired"
    )
    api.until(evaluation_id, "stopped")


def test_a_call_that_is_going_on_is_not_silence(api, begin, monkeypatch):
    evaluation_id, agent = begin(seed=1)
    agent("advance", time=10)
    settled, later = evaluations._settled, utc_now() + timedelta(minutes=31)

    async def slow(server, *given):
        monkeypatch.setattr(evaluations, "utc_now", lambda: later)
        await evaluations.settle(server)
        return await settled(server, *given)

    monkeypatch.setattr(evaluations, "_settled", slow)
    assert agent("get_state")["sim_ts"] == 10
    assert look(api, evaluation_id)["status"] == "open"


def test_a_call_that_takes_long_is_asked_for_again(api, begin, monkeypatch):
    evaluation_id, agent = begin(seed=1)
    agent("advance", time=10)
    monkeypatch.setattr(evaluations, "WAIT", 0.0)
    assert agent("advance", time="2 h")["status"].startswith("still advancing")
    monkeypatch.setattr(evaluations, "WAIT", 20.0)
    # It waits for the same step, also when that has ended by now
    assert agent("advance", time="2 h")["sim_ts"] == 7210
    assert agent("advance", time="2 h")["sim_ts"] == 14410
    assert look(api, evaluation_id)["calls"] == 3


def test_after_another_answer_an_advance_is_a_new_step(begin, monkeypatch):
    _, agent = begin(seed=1)
    agent("advance", time=10)
    monkeypatch.setattr(evaluations, "WAIT", 0.0)
    agent("advance", time="1 h")
    monkeypatch.setattr(evaluations, "WAIT", 20.0)
    assert agent("get_state")["sim_ts"] == 3610
    assert agent("advance", time=10)["sim_ts"] == 3620


def test_a_call_whose_client_gives_up_is_kept(api, begin, monkeypatch):
    evaluation_id, agent = begin(seed=1)
    agent("advance", time=10)
    settled = evaluations._settled

    async def slow(*given):
        await asyncio.sleep(0.5)
        return await settled(*given)

    monkeypatch.setattr(evaluations, "_settled", slow)
    call = evaluations.call

    async def cut(*given, **more):
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(call(*given, **more), 0.1)
        return {"status": "the client has gone"}

    monkeypatch.setattr(evaluations, "call", cut)
    agent("advance", time="2 h")
    found = api.wait(
        lambda: look(api, evaluation_id), lambda found: found["calls"] == 2
    )
    assert json.loads(found["history"][1]["answer"])["sim_ts"] == 7210


def test_a_time_too_small_to_count_and_a_strict_model_do_no_harm(begin):
    strict = MODEL.replace("  factor: 0\n", "  factor: 0.001\n  strict: true\n")
    _, agent = begin(strict, seed=1)
    assert agent("advance", time=10000)["sim_ts"] == 10000
    assert agent("advance", time=1e-13)["sim_ts"] == 10000


def test_an_evaluation_of_a_server_that_stops_is_void(server_env):
    """The run ends with the server, which the agent did not cause."""
    settings = read_settings(server_env)
    with at_a_port(create_app(settings)) as address:
        with httpx2.Client(base_url=address) as web:
            api = Caller(web)
            api.upload("shop", {"main.yaml": MODEL.encode()})
            body = {"simulation": "shop"}
            made = api("POST", "/evaluations", 201, json=body).json()
            Agent(address + made["path"], Token(made["token"]))("advance", time=10)
    with at_a_port(create_app(settings)) as address:
        with httpx2.Client(base_url=address) as web:
            api = Caller(web)
            found = api.wait(
                lambda: look(api, made["evaluation_id"]),
                lambda found: found["status"] == "void",
            )
            assert (found["score"], found["calls"]) == (None, 1)


def test_a_token_opens_only_its_own_evaluation(api, address, begin):
    first, tested = begin(seed=1)
    second = api("POST", "/evaluations", 201, json={"simulation": "shop"}).json()
    body = {"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}}
    accept = {"Accept": "application/json, text/event-stream"}

    def status(path, auth):
        return httpx2.post(
            f"{address}{path}", json=body, auth=auth, headers=accept
        ).status_code

    token = Token(second["token"])
    assert status(second["path"], token) == 200
    assert status(f"/evaluations/{first}/mcp", token) == 401
    assert status("/evaluations/nothing/mcp", token) == 401
    assert status(second["path"], LOGIN) == 401
    assert status("/mcp", token) == 401
    answer = httpx2.get(f"{address}/api/v1/evaluations/{first}", auth=token)
    assert answer.status_code == 401
    assert "default password" in second["warning"]


def test_only_the_agent_changes_its_run(api, begin):
    evaluation_id, agent = begin(seed=1)
    agent("advance", time=10)
    body = {"params": {CAP: 4}}
    refused = api("PATCH", f"/runs/{evaluation_id}/params", 409, json=body)
    assert "only the agent" in refused.text


def test_a_simulation_without_the_block_is_refused(api):
    api.upload("plain", {"main.yaml": MODEL.split("# --8<-- [start:pat")[0].encode()})
    refused = api("POST", "/evaluations", 422, json={"simulation": "plain"})
    assert "has no evaluation block" in refused.text


def test_a_deleted_run_takes_its_evaluation_along(api, begin, server_env):
    evaluation_id, agent = begin(seed=1)
    agent("submit_answer", fault="none")
    api.until(evaluation_id, "finished")

    async def main():
        database = open_database(read_settings(server_env).database_url)
        try:
            async with database.write() as work:
                await repositories.delete_run(work.connection, evaluation_id)
            async with database.read() as connection:
                return await evaluation_tables.calls_of(connection, evaluation_id)
        finally:
            await database.close()

    assert list(asyncio.run(main())) == []
    api("GET", f"/evaluations/{evaluation_id}", 404)


def test_answers_are_stored_as_json(api, begin):
    evaluation_id, agent = begin(seed=1)
    agent("advance", time=60)
    [call] = look(api, evaluation_id)["history"]
    assert json.loads(call["answer"])["sim_ts"] == 60
    assert call["arguments"] == {"time": 60}


def test_a_step_counts_from_a_change_that_was_not_answered(begin, monkeypatch):
    from desflow.server.executors.local import LocalExecutor

    _, agent = begin(MODEL, seed=1)
    agent("advance", time=10)
    limits = agent("get_parameter", path=CAP)
    change = LocalExecutor.change

    async def late(self, run_id, values, *given):
        await change(self, run_id, values, *given)
        paths = [path for path, _ in values]
        return {"applied": {}, "rejected": {}, "pending": paths, "ended": False}

    monkeypatch.setattr(LocalExecutor, "change", late)
    asked = limits["value"] + 1
    assert "did not answer" in agent.refused("set_parameter", path=CAP, value=asked)
    assert agent("get_parameter", path=CAP)["value"] == asked
