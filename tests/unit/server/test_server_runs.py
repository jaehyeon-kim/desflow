"""Runs through the API, each in its own process."""

import json
import re
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

from desflow.server.db import utc_now

from server_caller import CAPACITY, LOGIN, Caller

LOOPS = """
from desflow import SimulationContext

app = SimulationContext("Loop", factor=1.0, strict=False)

@app.add_process
def spin(context):
    yield context.env.timeout(0.1)
    while True:
        pass
"""
FAILS = """
from desflow import SimulationContext

app = SimulationContext("Fails", factor=0)

@app.add_process
def fail(context):
    yield context.env.timeout(1)
    print("about to fail")
    raise RuntimeError("no stock")
"""
KEYED = """
simulation: {sim_id: Shop, factor: 0}
variables:
  models: {p1: 1, p2: 2}
services:
  look: {dist: constant, value: 1}
tasks:
  look: {service: look, payload: {}}
arrivals:
  orders: {dist: constant, value: 10, spawn: look}
scenario:
  - {at: 1, path: Shop.variables.models, key: p1, value: 10}
  - {at: 2, path: Shop.variables.models, key: p2, value: null}
"""
FAULTY = """
simulation: {sim_id: Shop, factor: 0.01, strict: false}
tasks:
  pack: {payload: {done: true}}
arrivals:
  orders: {dist: constant, value: 1, spawn: pack}
egress:
  - {type: Console, name: pipeline, faults: {drop: {rate: 0}, report_interval: 5}}
"""
WRITES = """
import os
from pathlib import Path
from desflow import SimulationContext

app = SimulationContext("Writes", factor=0)

@app.add_process
def write(context):
    yield context.env.timeout(1)
    Path("out").mkdir()
    Path("out/result.txt").write_text(Path(__file__).with_name("data.txt").read_text())
    Path("env.txt").write_text(repr(sorted(k for k in os.environ if "DESFLOW" in k)))
"""


def events(text):
    """The server-sent events of a stream's text."""
    found = []
    for block in text.strip().split("\n\n"):
        fields = dict(line.split(": ", 1) for line in block.splitlines())
        if "event" in fields:
            data = json.loads(fields["data"])
            found.append((int(fields["id"]), fields["event"], data))
    return found


def test_a_paced_run_is_changed_followed_and_stopped(api, packers):
    api.upload("packers", packers)
    run_id = api.start("packers", factor=1, seed=7, reason="demo", actor="someone")
    run = api.until(run_id, "running")
    # The login is recorded, whoever the caller says it is
    assert (run["actor"], run["reason"], run["seed"]) == ("user", "demo", 7)
    assert run["live"]["values"][CAPACITY] == 3

    body = {"params": {CAPACITY: 2, "Shop.resources.packers.max_cap": 3}}
    changed = api("PATCH", f"/runs/{run_id}/params", 200, json=body).json()
    assert changed["pending"] == [] and changed["rejected"] == {}
    assert changed["applied"][CAPACITY]["old"] == 3
    assert changed["applied"][CAPACITY]["new"] == 2
    assert api.run(run_id)["live"]["values"][CAPACITY] == 2

    assert api("POST", f"/runs/{run_id}/stop", 202).json()["status"] == "stopping"
    run = api.until(run_id, "stopped")
    assert run["exit_code"] == 0 and run["live"] is None
    api("POST", f"/runs/{run_id}/stop", 409)
    api("PATCH", f"/runs/{run_id}/params", 409, json=body)

    changes = api("GET", f"/runs/{run_id}/changes", 200).json()
    mine = [c for c in changes if c["path"] == CAPACITY]
    assert [(c["new_value"], c["source"], c["actor"]) for c in mine] == [
        (2, "user", "user")
    ]
    stream = events(api("GET", f"/runs/{run_id}/stream", 200).text)
    statuses = [data["status"] for _, kind, data in stream if kind == "status"]
    assert statuses == ["starting", "running", "stopping", "stopped"]
    assert CAPACITY in [data["path"] for _, kind, data in stream if kind == "change"]
    # A reader that comes back gets only what it has not seen
    header = {"Last-Event-ID": str(stream[-2][0])}
    again = api("GET", f"/runs/{run_id}/stream", 200, headers=header)
    assert events(again.text) == stream[-1:]
    assert "The run was stopped." in api("GET", f"/runs/{run_id}/log", 200).text


def test_an_ended_run_keeps_its_telemetry_log_and_records(api, packers, work_dir):
    api.upload("packers", packers)
    run_id = api.start("packers", until=2000, seed=1, params={CAPACITY: 2})
    run = api.until(run_id, "finished", "failed")
    assert run["status"] == "finished", run["error"]
    assert run["sim_ts"] == 2000 and run["until"] == 2000

    name = "Shop.stats.resources.packers.utilization_avg"
    url = f"/runs/{run_id}/telemetry?path_id={name}"
    series = api("GET", url, 200).json()["series"]
    assert list(series) == [name]
    assert series[name]["points"][-1][0] == 2000
    rows = api("GET", f"{url}&format=csv", 200).text.splitlines()
    assert rows[0] == "path_id,sim_ts,value"
    assert len(rows) == len(series[name]["points"]) + 1

    records = api("GET", f"/runs/{run_id}/records?types=event&limit=5", 200).json()
    assert [record["type"] for record in records] == ["event"] * 5
    assert not (work_dir / "work" / run_id).exists()
    assert (work_dir / "storage" / "runs" / run_id / "run.log").is_file()
    first = api("GET", f"/runs/{run_id}/changes", 200).json()[0]
    assert (first["path"], first["new_value"]) == (CAPACITY, 2)


def test_an_ended_run_gives_the_way_of_every_entity(api, packers):
    api.upload("packers", packers)
    run_id = api.start("packers", until=500, seed=1)
    assert api.until(run_id, "finished", "failed")["status"] == "finished"

    found = api("GET", f"/runs/{run_id}/movements", 200).json()
    assert (found["start"], found["end"], found["complete"]) == (0, 500, True)
    records = api("GET", f"/runs/{run_id}/records?types=event", 200).json()
    seen = {one["data"]["key"] for one in records}
    assert {one["key"] for one in found["entities"]} == seen
    first = found["entities"][0]
    (step,) = first["steps"]
    # The times are those of the entity's records
    times = [r["data"]["sim_ts"] for r in records if r["data"]["key"] == first["key"]]
    assert (step["start"], step["end"]) == (min(times), max(times))
    assert first["status"] == step["status"] == "finished"
    assert step["phases"][-1][0] == "service"
    # What still waits at the end is there too
    assert found["entities"][-1]["status"] == "unfinished"
    # Units are busy when an entity is served, at every change
    for at, busy, units, waiting in found["resources"]["packers"]:
        phases = [
            (name, start <= at < end)
            for one in found["entities"]
            for each in one["steps"]
            for name, start, end in each["phases"]
        ]
        assert busy == phases.count(("service", True)) <= units
        assert waiting == phases.count(("wait", True))


def test_the_movements_of_a_run_stop_at_their_limit():
    from desflow.server.child import movements

    record = movements.Movements()
    visit = {"visit": 1, "key": "a", "arrival": "orders", "status": "finished"}
    visit |= {"phases": [], "start": 0.0}
    more = [
        record.on_visit({**visit, "task": "pack", "end": float(n)})
        for n in range(movements.MOST_STEPS)
    ]
    assert more == [True] * (movements.MOST_STEPS - 1) + [False]
    document = record.document(1e9)
    assert not document["complete"] and document["end"] == movements.MOST_STEPS - 1


def test_a_change_of_one_key_is_stored_small_and_shown_whole(api):
    api.upload("keyed", {"main.yaml": KEYED.encode()})
    run_id = api.start("keyed", until=50)
    run = api.until(run_id, "finished", "failed")
    assert run["status"] == "finished", run["error"]
    changes = api("GET", f"/runs/{run_id}/changes", 200).json()
    names = ("key", "old_value", "new_value", "removed")
    assert [tuple(c[name] for name in names) for c in changes] == [
        ("p1", 1, 10, False),
        ("p2", 2, None, True),
    ]
    graph = api("GET", f"/runs/{run_id}/graph", 200).json()
    parts = [
        *graph["parameters"],
        *(p for n in graph["nodes"] for p in n["parameters"]),
    ]
    values = {one["path"]: one["value"] for one in parts}
    assert values["Shop.variables.models"] == {"p1": 10}


def test_the_rate_of_a_delivery_fault_is_changed_while_the_run_goes_on(api):
    api.upload("faulty", {"main.yaml": FAULTY.encode()})
    run_id = api.start("faulty")
    api.until(run_id, "running")
    path = "Shop.faults.pipeline.drop.rate"
    url = f"/runs/{run_id}/params"
    changed = api("PATCH", url, 200, json={"params": {path: 1}}).json()
    assert changed["applied"][path]["old"] == 0
    assert "Shop" in api("PATCH", url, 422, json={"params": {path: 2}}).text

    def dropped():
        found = api("GET", f"/runs/{run_id}/telemetry", 200).json()["series"]
        points = found.get("system.faults.pipeline.dropped", {"points": []})["points"]
        return points[-1][1] if points else 0

    api.wait(dropped, lambda count: count > 0)
    api("POST", f"/runs/{run_id}/stop", 202)
    api.until(run_id, "stopped")


def test_the_server_runs_a_split_model_as_one(api):
    split = KEYED + "run: {split: {runs: 2, window: 10}}\n"
    api.upload("split", {"main.yaml": split.encode()})
    run_id = api.start("split", until=50)
    run = api.until(run_id, "finished", "failed")
    assert run["status"] == "finished", run["error"]
    log = api("GET", f"/runs/{run_id}/log", 200).text
    assert "The model is split (2 runs in step, window 10 s)" in log


def test_a_failed_run_says_why_and_sends_one_notice(serving):
    got = []

    class Notices(BaseHTTPRequestHandler):
        def do_POST(self):
            got.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
            # The first delivery is refused, so the notice is sent again
            self.send_response(500 if len(got) == 1 else 204)
            self.end_headers()

        def log_message(self, *args):
            pass

    receiver = HTTPServer(("127.0.0.1", 0), Notices)
    threading.Thread(target=receiver.serve_forever, daemon=True).start()
    url = f"http://127.0.0.1:{receiver.server_port}/hook?token=secret"
    with serving(DESFLOW_FAILURE_URL=url) as client:
        api = Caller(client)
        api.upload("fails", {"main.py": FAILS})
        run_id = api.start("fails")
        run = api.until(run_id, "failed")
        assert run["exit_code"] == 1
        assert "about to fail" in run["error"] and "no stock" in run["error"]
        api.wait(lambda: len(got), lambda count: count == 2)
    receiver.shutdown()
    assert got[0] == got[1]
    assert got[0]["run_id"] == run_id and got[0]["status"] == "failed"
    assert got[0]["text"] == (
        f"Run {run_id} of simulation fails failed with exit code 1."
    )
    assert "error" not in got[0]


def test_an_endless_loop_is_shown_as_not_responding(api, monkeypatch):
    from desflow.server import domain

    monkeypatch.setattr(domain, "STUCK_AFTER", 2.0)
    api.upload("loops", {"main.py": LOOPS})
    run_id = api.start("loops")
    run = api.wait(
        lambda: api.run(run_id), lambda run: run["not_responding_since"] is not None
    )
    assert run["status"] == "running"
    # One interrupt reaches the loop, so it needs no kill
    api("POST", f"/runs/{run_id}/stop", 202)
    api.until(run_id, "stopped")


def test_a_run_that_waits_for_real_time_is_responding(api, packers, monkeypatch):
    from desflow.server import domain

    # A run reports every 5 s, and a busy machine may need as long to read a report
    monkeypatch.setattr(domain, "STUCK_AFTER", 10.0)
    api.upload("packers", packers)
    run_id = api.start("packers", factor=60)
    api.until(run_id, "running")
    for _ in range(12):
        time.sleep(1)
        assert api.run(run_id)["not_responding_since"] is None


ODD = """
import os
import sys
import time
from desflow import SimulationContext

app = SimulationContext("Odd", factor=0)

@app.add_process
def odd(context):
    context.env.publish_event("big", {"n": 2**70, "text": "a\\ud800"})
    yield context.env.timeout(1)
    context.env.publish_event("after", {"n": 1})
    if sys.platform != "win32" and os.fork() == 0:
        time.sleep(30)
        os._exit(0)
"""


def test_odd_records_and_a_process_left_behind_do_not_hold_a_run(api):
    api.upload("odd", {"main.py": ODD})
    run_id = api.start("odd")
    run = api.until(run_id, "finished", "failed")
    assert run["status"] == "finished", run["error"]
    records = api("GET", f"/runs/{run_id}/records?types=event", 200).json()
    assert {record["data"]["key"] for record in records} == {"big", "after"}


def test_the_end_of_a_run_is_stored_once_the_database_takes_it(
    api, packers, monkeypatch
):
    from desflow.server.executors.local import LocalExecutor

    finish, tries = LocalExecutor._finish, []

    async def refused(self, child, error):
        tries.append(child)
        if len(tries) < 3:
            raise RuntimeError("disk full")
        await finish(self, child, error)

    store, stored = LocalExecutor._store_files, []

    async def counted(self, run_id, child):
        stored.append(run_id)
        return await store(self, run_id, child)

    monkeypatch.setattr(LocalExecutor, "_finish", refused)
    monkeypatch.setattr(LocalExecutor, "_store_files", counted)
    api.upload("packers", packers)
    api.until(api.start("packers", until=10), "finished")
    assert len(tries) == 3 and len(stored) == 1


@pytest.mark.parametrize("seed", [2**63, 2**100])
def test_a_seed_the_database_cannot_hold_does_not_hold_the_run(api, packers, seed):
    text = packers["main.yaml"].decode()
    text, found = re.subn(r"random_seed: \d+", f"random_seed: {seed}", text)
    assert found == 1
    api.upload("packers", {"main.yaml": text})
    run = api.until(api.start("packers", until=10), "finished", "failed")
    assert (run["status"], run["seed"]) == ("finished", None)


def test_the_sweep_leaves_what_is_not_a_run(serving, work_dir):
    unknown = "22222222-2222-4222-8222-222222222222"
    for name in ("thesis", unknown):
        (work_dir / "work" / name).mkdir(parents=True)
        (work_dir / "work" / name / "notes.txt").write_text("mine")
    with serving():
        time.sleep(1)
    for name in ("thesis", unknown):
        assert (work_dir / "work" / name / "notes.txt").read_text() == "mine"


def test_a_run_keeps_its_files_and_gets_no_setting_of_the_server(api, work_dir):
    files = {"main.py": WRITES, "data.txt": "forty two"}
    api.upload("writes", files)
    run_id = api.start("writes")
    run = api.until(run_id, "finished", "failed")
    assert run["status"] == "finished", run["error"]
    kept = work_dir / "storage" / "runs" / run_id / "files"
    assert (kept / "out" / "result.txt").read_text() == "forty two"
    assert (kept / "env.txt").read_text() == "['DESFLOW_RUN_ID']"


def test_a_full_server_queues_runs_and_cancels_one(serving, packers):
    with serving(DESFLOW_MAX_RUNS="1") as client:
        api = Caller(client)
        api.upload("packers", packers)
        first = api.start("packers", factor=1)
        second = api.start("packers", until=100)
        third = api.start("packers", until=100)
        api.until(first, "running")
        assert api.run(second)["status"] == "queued"
        assert api("POST", f"/runs/{third}/stop", 200).json()["status"] == "cancelled"
        shown = events(api("GET", f"/runs/{third}/stream", 200).text)
        assert [data["status"] for _, _, data in shown] == ["cancelled"]
        api("POST", f"/runs/{first}/stop", 202)
        api.until(second, "finished")
        assert api.run(third)["started_at"] is None


def test_a_stopped_server_stops_its_runs_and_the_next_one_goes_on(serving, packers):
    with serving(DESFLOW_MAX_RUNS="1") as client:
        api = Caller(client)
        api.upload("packers", packers)
        active = api.start("packers", factor=1)
        waiting = api.start("packers", until=100)
        api.until(active, "running")
    with serving() as client:
        api = Caller(client)
        run = api.run(active)
        assert (run["status"], run["error"]) == ("stopped", "the server was stopped")
        api.until(waiting, "finished")


def test_a_server_that_died_leaves_its_runs_as_lost(
    serving, packers, work_dir, database_url
):
    import asyncio

    from desflow.server import repositories
    from desflow.server.config import read_settings
    from desflow.server.db import open_database

    with serving() as client:
        api = Caller(client)
        api.upload("packers", packers)
        run_id = api.start("packers", until=100)
        api.until(run_id, "finished")

    async def as_if_active():
        settings = read_settings({"DESFLOW_DATABASE_URL": database_url})
        database = open_database(settings.database_url)
        async with database.read() as connection:
            row = await repositories.get_run(connection, run_id)
        lost = "11111111-1111-4111-8111-111111111111"
        new = {"run_id": lost, "status": "running", "ended_at": None}
        async with database.write() as work:
            row = {**row, **new, "started_at": utc_now()}
            del row["number"]
            await repositories.add_run(work.connection, row)
        await database.close()
        return lost

    lost = asyncio.run(as_if_active())
    left = work_dir / "work" / lost
    left.mkdir(parents=True)
    (left / "run.log").write_text("what it printed")
    with serving() as client:
        api = Caller(client)
        assert api.run(lost)["status"] == "lost"
        api.wait(left.exists, lambda there: not there)
        assert api("GET", f"/runs/{lost}/log", 200).text == "what it printed"


def test_a_request_key_starts_one_run(api, packers):
    api.upload("packers", packers)
    body = {"simulation": "packers", "until": 10, "request_key": "airflow-1"}
    first = api("POST", "/runs", 201, json=body).json()
    second = api("POST", "/runs", 200, json=body).json()
    assert first["run_id"] == second["run_id"]
    assert len(api("GET", "/runs", 200).json()) == 1


def test_runs_are_listed_in_pages(api, packers):
    api.upload("packers", packers)
    ids = [api.start("packers", until=10) for _ in range(3)]
    listed = api("GET", "/runs?limit=2", 200).json()
    assert [run["run_id"] for run in listed] == ids[:0:-1]
    rest = api("GET", f"/runs?limit=2&before={ids[1]}", 200).json()
    assert [run["run_id"] for run in rest] == ids[:1]
    assert api("GET", "/runs?simulation=other", 200).json() == []
    for run_id in ids:
        api.until(run_id, "finished")
    assert api("GET", "/runs?status=active", 200).json() == []


def test_the_login_is_needed(api, packers):
    for auth in (None, ("user", "wrong"), ("other", LOGIN[1])):
        assert api("GET", "/sims", auth=auth).status_code == 401
        assert api("GET", "/openapi.json", auth=auth).status_code == 401
    assert api("GET", "/health", 200, auth=None).json() == {"status": "ok"}
    for header in ("Basic !!", "Basic", "Bearer x", "Basic YQ=="):
        given = {"Authorization": header}
        shown = api("GET", "/health", 200, auth=None, headers=given).json()
        assert shown == {"status": "ok"}
    health = api("GET", "/health", 200).json()
    assert (health["db"], health["storage"]) == ("ok", "ok")
    assert health["active_runs"] == 0 and health["scheduler"]["status"] == "ok"
    for name, value, status in (
        ("Sec-Fetch-Site", "cross-site", 403),
        ("Sec-Fetch-Site", "same-site", 403),
        ("Sec-Fetch-Site", "same-origin", 404),
        ("Origin", "http://example.com", 403),
        ("Origin", "null", 403),
        ("Origin", "http://localhost", 404),
    ):
        api("POST", "/runs", status, headers={name: value}, json={"simulation": "x"})


def test_a_change_without_the_login_is_refused_before_its_body_is_read(api):
    """Else anyone could fill the memory of the server."""
    read = []

    async def ask(method, path):
        sent = []

        async def receive():
            read.append(path)
            return {"type": "http.request", "body": b"x" * 1000, "more_body": False}

        async def send(message):
            sent.append(message)

        scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": method,
            "scheme": "http",
            "path": f"/api/v1{path}",
            "raw_path": f"/api/v1{path}".encode(),
            "root_path": "",
            "query_string": b"",
            "headers": [
                (b"host", b"localhost"),
                (b"content-type", b"application/json"),
            ],
            "client": ("127.0.0.1", 1),
            "server": ("localhost", 80),
        }
        await api.client.app(scope, receive, send)
        return sent[0]["status"], dict(sent[0]["headers"])

    for method, path in (("POST", "/runs"), ("PUT", "/sims/x"), ("PATCH", "/runs/x")):
        status, headers = api.client.portal.call(ask, method, path)
        assert status == 401
        assert headers[b"www-authenticate"] == b"Basic"
    assert read == []


def test_only_a_named_web_site_can_use_the_rest_api(serving):
    site = "https://docs.example.com"
    asks = {
        "Access-Control-Request-Method": "POST",
        "Access-Control-Request-Headers": "authorization,content-type",
    }
    allow = "access-control-allow-origin"
    with serving(DESFLOW_ALLOWED_ORIGINS=f"{site}, http://127.0.0.1:8113") as client:
        api = Caller(client)
        for origin, status, change in (
            (site, 200, 404),
            ("http://127.0.0.1:8113", 200, 404),
            ("https://example.com", 400, 403),
            (f"{site}.evil.com", 400, 403),
            ("null", 400, 403),
        ):
            named = origin if status == 200 else None
            sent = {"Origin": origin, "Sec-Fetch-Site": "cross-site"}
            # The browser's question carries no login
            asked = client.options("/api/v1/runs", headers={**sent, **asks})
            assert (asked.status_code, asked.headers.get(allow)) == (status, named)
            body = {"simulation": "x"}
            made = api("POST", "/runs", change, headers=sent, json=body)
            assert made.headers.get(allow) == named
            # A page can read that the login is wrong
            refused = api("GET", "/sims", 401, auth=None, headers=sent)
            assert refused.headers.get(allow) == named
            # The MCP tools stay closed to every site
            tools = client.post("/mcp", headers=sent, auth=LOGIN, json={})
            assert tools.status_code == 403 and allow not in tools.headers
    with serving() as client:
        asked = client.options("/api/v1/runs", headers={"Origin": site, **asks})
        assert asked.status_code == 405 and allow not in asked.headers


def test_movements_that_cannot_be_written_are_kept_for_the_next_try(
    tmp_path, monkeypatch
):
    from types import SimpleNamespace

    from desflow.server import runner

    live = SimpleNamespace(history=lambda: {"series": {}}, movements={"entities": [1]})
    child = SimpleNamespace(run_id="r1", live=live)
    host = SimpleNamespace(work_dir=lambda run_id: tmp_path / run_id)
    encode = runner.protocol.encode

    def full(message):
        if "entities" in message:
            raise OSError("no space left")
        return encode(message)

    monkeypatch.setattr(runner.protocol, "encode", full)
    with pytest.raises(OSError):
        runner.Runner._keep_history(host, child)
    assert live.movements == {"entities": [1]}
    monkeypatch.setattr(runner.protocol, "encode", encode)
    runner.Runner._keep_history(host, child)
    assert live.movements is None
    assert (tmp_path / "r1" / runner.MOVEMENTS_FILE).is_file()
