"""What waits for a simulation or a server: an evaluated agent, a worker that reports,
and `desflow remote`."""

import asyncio
import contextlib
import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from types import SimpleNamespace

import pytest

pytest.importorskip("nicegui")

from typer.testing import CliRunner  # noqa: E402

from desflow.cli import _client, app, remote  # noqa: E402
from desflow.server import evaluation_tables, evaluations, readings  # noqa: E402
from desflow.server import worker as workers  # noqa: E402
from desflow.server.errors import ConfigError  # noqa: E402
from desflow.server.locks import RUNS_LOCK  # noqa: E402

# An evaluated agent


@contextlib.asynccontextmanager
async def _connection():
    yield SimpleNamespace(connection=None)


@pytest.mark.asyncio
async def test_a_waiting_call_reads_the_whole_row_once(monkeypatch):
    looks, whole = [], []

    async def standing(connection, run_id):
        looks.append(run_id)
        seen = 1 if len(looks) == 4 else 0
        return {"asked": 1, "seen": seen, "observation": "", "run_status": "running"}

    async def read(server, run_id):
        whole.append(run_id)
        return {"run_id": run_id}

    monkeypatch.setattr(evaluation_tables, "standing", standing)
    monkeypatch.setattr(evaluations, "_read", read)
    server = SimpleNamespace(database=SimpleNamespace(read=_connection))
    row = await evaluations._settled(server, "one", float("inf"))
    assert (row, len(looks), whole) == ({"run_id": "one"}, 4, ["one"])


def test_a_step_that_never_ends_is_noticed(monkeypatch):
    clock = [1000.0]
    monkeypatch.setattr(evaluations.time, "monotonic", lambda: clock[0])
    server = SimpleNamespace(evaluation_steps={})
    row = {"run_id": "one", "status": "open", "run_status": "running"}
    row |= {"asked": 1, "seen": 0, "observation": {}}

    assert not evaluations._is_stuck(server, row)
    clock[0] += evaluations._LONGEST_STEP
    assert not evaluations._is_stuck(server, row)
    # Another step has a time of its own
    row["asked"], row["seen"] = 2, 1
    clock[0] += 1
    assert not evaluations._is_stuck(server, row)
    clock[0] += evaluations._LONGEST_STEP + 1
    assert evaluations._is_stuck(server, row)
    # It stays so until the evaluation has ended
    assert evaluations._is_stuck(server, row)
    # A simulation that waits for the agent is not stuck, however long that is
    row["seen"] = 2
    assert not evaluations._is_stuck(server, row)
    clock[0] += 2 * evaluations._LONGEST_STEP
    assert not evaluations._is_stuck(server, row)


@pytest.mark.asyncio
async def test_a_stuck_evaluation_that_could_not_be_ended_is_ended_at_the_next_look(
    monkeypatch,
):
    clock, ended = [1000.0], []
    monkeypatch.setattr(evaluations.time, "monotonic", lambda: clock[0])
    row = {"run_id": "one", "status": "open", "run_status": "running"}
    row |= {"asked": 1, "seen": 0, "observation": {}}
    rows = [row]

    async def unfinished(connection):
        return list(rows)

    async def end(server, work, row, status):
        ended.append((row["run_id"], status))
        if len(ended) == 1:
            raise ConnectionError("the database is away")

    monkeypatch.setattr(evaluation_tables, "unfinished", unfinished)
    monkeypatch.setattr(evaluation_tables, "has_ended", lambda row: False)
    monkeypatch.setattr(evaluations, "_end", end)
    database = SimpleNamespace(read=_connection, write=_connection)
    turns = SimpleNamespace(is_taken=lambda run_id: True)
    server = SimpleNamespace(
        database=database, evaluation_turns=turns, evaluation_steps={}
    )
    await evaluations.settle(server)
    clock[0] += evaluations._LONGEST_STEP + 1
    with pytest.raises(ConnectionError):
        await evaluations.settle(server)
    await evaluations.settle(server)
    assert ended == [("one", "void")] * 2
    rows.clear()
    await evaluations.settle(server)
    assert server.evaluation_steps == {}


# A worker


@pytest.mark.asyncio
async def test_a_change_answered_during_a_report_is_not_made_again(monkeypatch):
    changes = []

    class Child:
        launched, ended, stopping, run_id = True, False, False, "run"

        async def change(self, values, actor, reason):
            changes.append(values)
            return {}

    async def nothing(*args):
        return None

    async def active(connection, worker_id):
        return {"run": "running"}

    async def requests(connection, mine):
        asked = {"values": [["a", 1]], "actor": "me", "reason": None}
        return [{"request_id": 7, "run_id": "run", "payload": asked}]

    tables = workers.worker_tables
    monkeypatch.setattr(tables, "report_worker", nothing)
    monkeypatch.setattr(tables, "answer_request", nothing)
    monkeypatch.setattr(tables, "runs_of_worker", active)
    monkeypatch.setattr(tables, "open_requests", requests)

    class Reporting(workers.Worker):
        _id = "me"

        def __init__(self):
            self._started_at, self._reports = None, []

    worker = Reporting()
    worker._settings = SimpleNamespace(max_runs=1)
    worker._children, worker._answering, worker._answered = {"run": Child()}, {}, set()
    answers_first = False

    @contextlib.asynccontextmanager
    async def write():
        yield SimpleNamespace(connection=None)
        if answers_first and 7 in worker._answering:
            # The commit of the report takes longer than the answer to the change
            await worker._answering[7][1]

    worker._database = SimpleNamespace(write=write)
    await worker._report()
    assert len(changes) == 1 and 7 in worker._answering
    answers_first = True
    await worker._report()
    assert len(changes) == 1 and worker._answering == {}


def test_each_worker_has_a_lock_of_its_own():
    keys = {workers._key_of(f"worker-{number}") for number in range(100)}
    assert len(keys) == 100 and RUNS_LOCK not in keys
    assert all(-(2**63) <= key < 2**63 for key in keys)


@pytest.mark.asyncio
async def test_a_worker_with_the_id_of_another_does_not_start(monkeypatch):
    monkeypatch.setattr(workers, "_SESSION_ENDS_WITHIN", 0.05)
    monkeypatch.setattr(workers, "_LOOK_EVERY", 0.02)
    tries = []

    async def is_ready():
        return True

    async def take():
        tries.append(1)
        return workers._key_of("same")

    with pytest.raises(ConfigError, match="Delete the file worker-id"):
        await asyncio.wait_for(
            workers._begin(
                SimpleNamespace(is_ready=is_ready),
                SimpleNamespace(take=take),
                asyncio.Event(),
            ),
            10,
        )
    # PostgreSQL can keep the last session of the same worker, so it tries for a while
    assert len(tries) > 1


# The graph of a run


def test_the_nodes_of_a_reading_are_the_same_with_the_ids_given():
    ids = ["resource:packers", "task:pack", "arrival:orders"]
    explained = {"graph": {"nodes": [{"id": one} for one in ids]}}
    for path in ("resources.packers.queue_length", "tasks.pack.wait_mean"):
        path = f"Shop.stats.{path}"
        alone = readings.reading(path, "Shop", explained)
        assert alone is not None and alone.nodes
        assert readings.reading(path, "Shop", explained, set(ids)) == alone


# `desflow remote`


@contextlib.contextmanager
def _server(*answers):
    """A web server that gives these answers in turn, and the last one again."""
    left, seen = list(answers), []

    class Answers(BaseHTTPRequestHandler):
        def do_GET(self):
            self.rfile.read(int(self.headers.get("Content-Length", 0)))
            seen.append(self.path)
            status, body = left.pop(0) if len(left) > 1 else left[0]
            self.send_response(status)
            self.end_headers()
            self.wfile.write(json.dumps(body).encode())

        do_POST = do_PUT = do_GET

        def log_message(self, *args):
            pass

    web = HTTPServer(("127.0.0.1", 0), Answers)
    thread = threading.Thread(target=web.serve_forever)
    thread.start()
    try:
        yield f"http://127.0.0.1:{web.server_port}", seen
    finally:
        web.shutdown()
        thread.join()
        web.server_close()


def _run(status):
    return {"run_id": "r1", "status": status, "sim_ts": 5.0, "error": None}


def test_a_wait_goes_on_while_the_server_is_away(monkeypatch):
    monkeypatch.setattr(remote, "_LOOK_EVERY", 0.01)
    answers = [(201, _run("queued")), (200, _run("running"))]
    answers += [(502, {}), (503, {}), (200, _run("running")), (200, _run("finished"))]
    with _server(*answers) as (url, seen):
        found = CliRunner().invoke(
            app, ["remote", "run", "start", "shop", "--wait", "--url", url]
        )
    assert found.exit_code == 0, found.output
    assert "finished" in found.stdout and len(seen) == len(answers)
    # It says so once, and not for each request
    assert found.stderr.count("asking again") == 1


def test_a_wait_ends_when_the_server_stays_away(monkeypatch):
    monkeypatch.setattr(remote, "_LOOK_EVERY", 0.01)
    monkeypatch.setattr(_client, "_PATIENCE", 0.05)
    with _server((201, _run("queued")), (502, {})) as (url, seen):
        found = CliRunner().invoke(
            app, ["remote", "run", "start", "shop", "--wait", "--url", url]
        )
    assert found.exit_code == 2 and "status 502" in found.stderr
    assert len(seen) > 2


def test_a_command_that_does_not_wait_asks_once(monkeypatch):
    with _server((503, {})) as (url, seen):
        found = CliRunner().invoke(app, ["remote", "sim", "list", "--url", url])
    assert found.exit_code != 0 and len(seen) == 1


def test_an_upload_is_not_waited_for_without_end(monkeypatch, tmp_path):
    monkeypatch.setattr(remote, "_LOOK_EVERY", 0.01)
    monkeypatch.setattr(remote, "_LONGEST_READ", 0.05)
    model = tmp_path / "shop.yaml"
    model.write_text("simulation: {sim_id: Shop}\n")
    made = {"version": "v1", "version_number": 1, "parse_status": "pending"}
    with _server((200, {**made, "parse_error": None})) as (url, seen):
        found = CliRunner().invoke(
            app, ["remote", "sim", "push", str(model), "--url", url]
        )
    assert found.exit_code == 1 and "in 10 minutes" in found.stderr
    assert len(seen) > 2


def test_a_wait_with_a_limit_gives_its_answer_while_the_server_is_away(monkeypatch):
    monkeypatch.setattr(remote, "_LOOK_EVERY", 0.01)
    monkeypatch.setattr(remote, "_LONGEST_READ", 0.05)
    made = {"version": "v1", "version_number": 1, "parse_status": "pending"}
    with _server((200, made), (503, {})) as (url, seen):
        client = _client.Client(url)
        found = client.wait("/simulations", lambda answer: False, 0.01, 0.05)
    assert found == made and len(seen) > 2
