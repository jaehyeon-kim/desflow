"""What a server keeps, reads and answers stays within a limit however long it runs."""

import os
import subprocess
import sys
import time
from datetime import timedelta
from types import SimpleNamespace

import pytest
import sqlalchemy as sa

from desflow.server import config, db, repositories, runner, storage, views, worker
from desflow.server.config import read_settings
from desflow.server.errors import ConfigError
from desflow.server.live import _KEPT_BYTES, KEPT_RECORDS, LiveRun
from desflow.server.storage import open_storage

from server_caller import CAPACITY, Caller
from test_server_db import AT, run_db

__all__ = ["run_db"]

PRINTS = """
from desflow import SimulationContext

app = SimulationContext("Prints", factor=1.0)

@app.add_process
def talk(context):
    number = 0
    while True:
        for _ in range(2000):
            print("line", number)
            number += 1
        yield context.env.timeout(0.1)
"""
WRITES = """
from pathlib import Path
from desflow import SimulationContext

app = SimulationContext("Writes", factor=1.0)

@app.add_process
def write(context):
    Path("large.bin").write_bytes(b"x" * 3 * 1024 * 1024)
    while True:
        yield context.env.timeout(1)
"""


def test_the_log_of_a_run_keeps_its_newest_lines(api, work_dir, monkeypatch):
    monkeypatch.setattr(runner, "_MOST_LOG", 100_000)
    monkeypatch.setattr(runner, "_KEPT_LOG", 50_000)
    api.upload("prints", {"main.py": PRINTS.encode()})
    run_id = api.start("prints")
    api.until(run_id, "running")
    log = work_dir / "work" / run_id / "run.log"
    api.wait(
        lambda: log.read_text()[:60] if log.is_file() else "",
        lambda text: text.startswith("Older lines are removed"),
    )
    time.sleep(0.5)
    api("POST", f"/runs/{run_id}/stop", 202)
    api.until(run_id, "stopped")
    lines = api("GET", f"/runs/{run_id}/log?tail=1000", 200).text.splitlines()
    assert lines[-1] == "The run was stopped."
    numbers = [int(line.split()[1]) for line in lines if line.startswith("line ")]
    assert numbers == list(range(numbers[0], numbers[0] + len(numbers)))


def test_a_shortened_log_goes_on_after_the_lines_that_stay(tmp_path, monkeypatch):
    monkeypatch.setattr(runner, "_KEPT_LOG", 40)
    path = tmp_path / "run.log"
    # Windows would write each \n as two bytes, so other lines would stay
    binary = getattr(os, "O_BINARY", 0)
    writer = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND | binary)
    try:
        os.write(writer, b"".join(b"line %03d\n" % i for i in range(100)))
        runner._shorten(path)
        os.write(writer, b"line 100\n")
    finally:
        os.close(writer)
    first, *rest = path.read_text().splitlines()
    assert first.startswith("Older lines are removed")
    assert rest == ["line 096", "line 097", "line 098", "line 099", "line 100"]


def test_a_log_that_is_written_while_it_is_shortened_stays_in_order(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(runner, "_KEPT_LOG", 200_000)
    path = tmp_path / "run.log"
    program = (
        "import os, sys, time\n"
        "file = os.open(sys.argv[1], os.O_WRONLY | os.O_CREAT | os.O_APPEND)\n"
        "for n in range(60_000):\n"
        "    os.write(file, b'line %07d\\n' % n)\n"
    )
    with subprocess.Popen([sys.executable, "-c", program, str(path)]) as writer:
        shortened = 0
        while writer.poll() is None:
            if path.is_file() and path.stat().st_size > 400_000:
                runner._shorten(path)
                shortened += 1
    first, *rest = path.read_text().splitlines()
    assert shortened and first.startswith("Older lines are removed")
    numbers = [int(line.split()[1]) for line in rest if line.startswith("line ")]
    assert numbers == sorted(numbers) and numbers[-1] == 59_999


def test_a_log_that_cannot_be_shortened_is_left_whole(tmp_path, monkeypatch, caplog):
    monkeypatch.setattr(runner, "_KEPT_LOG", 40)
    path = tmp_path / "run.log"
    path.write_bytes(b"line\n" * 100)

    def once(*given, seen=[], **more):  # noqa: B006
        seen.append(given)
        if len(seen) > 1:
            raise OSError("no more files can be opened")
        return open(*given, **more)

    monkeypatch.setattr(runner, "open", once, raising=False)
    runner._shorten(path)
    assert path.read_text().endswith("line\n" * 7)
    # A short one is not written over itself
    path.write_bytes(b"line\n" * 10)
    runner._shorten(path)
    assert path.read_text() == "line\n" * 10


def test_the_note_on_large_files_is_tried_again_when_it_was_not_written(tmp_path):
    folder = tmp_path / "r1" / runner.FILES_FOLDER
    folder.mkdir(parents=True)
    (folder / "large.bin").write_bytes(b"x" * 100)
    log = tmp_path / "r1" / runner.LOG_FILE
    log.mkdir()  # it cannot be written
    one = SimpleNamespace(
        work_dir=lambda run_id: tmp_path / run_id,
        _settings=SimpleNamespace(max_run_files=10),
    )
    child = SimpleNamespace(run_id="r1", files_too_large=False)
    with pytest.raises(OSError):
        runner.Runner._check_files(one, child)
    assert not child.files_too_large
    log.rmdir()
    runner.Runner._check_files(one, child)
    assert child.files_too_large and "larger than" in log.read_text()


def test_a_run_says_during_the_run_that_its_files_are_too_large(serving, monkeypatch):
    monkeypatch.setattr(runner, "HISTORY_EVERY", 0.2)
    with serving(DESFLOW_MAX_RUN_FILES_MB="1") as client:
        api = Caller(client)
        api.upload("writes", {"main.py": WRITES.encode()})
        run_id = api.start("writes")
        said = "The run's files are larger than 1 MB together"
        api.wait(lambda: api("GET", f"/runs/{run_id}/log").text, lambda t: said in t)
        time.sleep(1.0)
        assert api("GET", f"/runs/{run_id}/log").text.count(said) == 1
        api("POST", f"/runs/{run_id}/stop", 202)
        api.until(run_id, "stopped")
        assert "Not stored" in api("GET", f"/runs/{run_id}/log").text


def test_a_worker_stores_the_newest_part_of_a_log_that_has_changed(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(worker, "_LOG_PART", 40)
    settings = read_settings({"DESFLOW_WORK_DIR": str(tmp_path)})
    one = worker.Worker.__new__(worker.Worker)
    one._settings, one._storage, one._stored_logs = settings, open_storage(settings), {}
    child = SimpleNamespace(run_id="r1", live=LiveRun())
    log = one.work_dir("r1") / "run.log"
    log.parent.mkdir(parents=True)
    kept, written = one._storage.write, []

    def write(key, data):
        written.append(key)
        kept(key, data)

    monkeypatch.setattr(one._storage, "write", write)

    def stored():
        return one._storage.last_lines("runs/r1/run.log", 100)

    log.write_text("line 0\n")
    one._store_history(child)
    assert stored() == ["line 0"]
    one._store_history(child)
    assert written.count("runs/r1/run.log") == 1
    log.write_bytes(b"".join(b"line %03d\n" % i for i in range(100)))
    one._store_history(child)
    first, *rest = stored()
    assert first == "The older lines are stored when the run ends."
    assert rest == ["line 096", "line 097", "line 098", "line 099"]


def test_the_newest_runs_are_found_without_reading_the_others(run_db):
    async def look(database):
        async with database.write() as work:
            for name in ("few", "gaps", "many", "none"):
                simulation = dict(name=name, kind="yaml", created_at=AT, updated_at=AT)
                await work.connection.execute(
                    sa.insert(db.simulations).values(**simulation)
                )
                version = dict(
                    simulation=name,
                    version="v1",
                    files={},
                    entry_file="main.yaml",
                    parse_status="pending",
                    detected_at=AT,
                )
                await work.connection.execute(sa.insert(db.versions).values(**version))
            numbers = {
                "few": [1, 2],
                "gaps": [1, 2, 5, 9, 11],
                "many": range(1, 3001),
            }
            rows = [
                {
                    "run_id": f"{i:x}{number:031x}",
                    "simulation": name,
                    "version": "v1",
                    "status": "finished",
                    "params": {},
                    "started_by": "api",
                    "one_at_a_time": False,
                    "created_at": AT,
                    "ended_at": AT + timedelta(seconds=number),
                    "changes_not_stored": 0,
                    "number": number,
                }
                for i, (name, of_it) in enumerate(numbers.items())
                for number in of_it
            ]
            for start in range(0, len(rows), 500):
                await work.connection.execute(
                    sa.insert(db.runs), rows[start : start + 500]
                )
        async with database.read() as connection:
            names = ["many", "few", "gaps", "none", "missing"]
            found = await repositories.recent_runs(connection, names, 3)
            plan = ""
            if not database.is_postgres:
                kept = []

                async def execute(query):
                    kept.append(query)
                    return await connection.execute(query)

                asked = SimpleNamespace(execute=execute)
                await repositories.recent_runs(asked, names, 3)
                text = kept[0].compile(
                    dialect=connection.dialect,
                    compile_kwargs={"literal_binds": True},
                )
                rows = await connection.exec_driver_sql(f"EXPLAIN QUERY PLAN {text}")
                steps = [row[-1] for row in rows.all()]
                # No step reads every run
                assert not [s for s in steps if s.startswith("SCAN runs")], steps
                assert any("SEARCH runs" in step for step in steps), steps
                query = "EXPLAIN QUERY PLAN SELECT * FROM runs WHERE status IN (?, ?)"
                rows = await connection.exec_driver_sql(query, ("queued", "running"))
                plan = str(rows.all())
        return {k: [r["number"] for r in v] for k, v in found.items()}, plan

    found, plan = run_db(look)
    assert found == {"few": [2, 1], "gaps": [11, 9, 5], "many": [3000, 2999, 2998]}
    assert not plan or "runs_active" in plan


def test_the_changes_of_a_run_are_read_once(api, packers, monkeypatch):
    made = []
    kind = views.schemas.ParamChange

    def counted(**values):
        made.append(values["change_id"])
        return kind(**values)

    monkeypatch.setattr(views.schemas, "ParamChange", counted)
    api.upload("packers", packers)
    run_id = api.start("packers", factor=1)
    api.until(run_id, "running")

    def change(value):
        api("PATCH", f"/runs/{run_id}/params", 200, json={"params": {CAPACITY: value}})
        changes = api("GET", f"/runs/{run_id}/changes", 200).json()
        return [c["new_value"] for c in changes if c["path"] == CAPACITY]

    assert change(2) == [2]
    assert change(1) == [2, 1]
    graph = api("GET", f"/runs/{run_id}/graph", 200).json()
    values = {p["path"]: p["value"] for n in graph["nodes"] for p in n["parameters"]}
    assert values[CAPACITY] == 1
    api("POST", f"/runs/{run_id}/stop", 202)
    api.until(run_id, "stopped")
    assert change_values(api, run_id) == [2, 1]
    assert len(made) == len(set(made))


def change_values(api, run_id):
    changes = api("GET", f"/runs/{run_id}/changes", 200).json()
    return [c["new_value"] for c in changes if c["path"] == CAPACITY]


def test_a_version_that_cannot_be_inspected_has_an_error(api, packers, monkeypatch):
    def full(*args, **given):
        raise OSError("No space left on device")

    with monkeypatch.context() as patch:
        disk = SimpleNamespace(mkdtemp=full)
        patch.setattr("desflow.server.loops.file_sync.tempfile", disk)
        found = api.upload("packers", packers, parsed="error")
    assert "No space left on device" in found["parse_error"]
    # The next upload tries again
    api.upload("packers", packers)


def test_the_records_of_a_run_in_memory_have_a_limit_in_bytes():
    live = LiveRun()

    def add(count, size):
        record = {"stream_type": "event", "key": "k", "value": "x" * size}
        live.take({"type": "records", "records": [record] * count})

    add(KEPT_RECORDS + 10, 10)
    assert len(live.since(0)) == KEPT_RECORDS
    add(300, 100_000)
    held = live.since(0)
    assert len(held) < 110
    assert sum(len(item[2]["value"]) for item in held) <= _KEPT_BYTES
    # The numbers go on, so a reader that comes back gets what it has not seen
    last = live.last_number
    assert last == KEPT_RECORDS + 310
    assert [item[0] for item in live.since(last - 2)] == [last - 1, last]
    add(1, 2 * _KEPT_BYTES)
    assert [item[0] for item in live.since(0)] == [last + 1]


def test_a_wrong_login_waits_before_its_answer(serving, monkeypatch):
    monkeypatch.setattr(config, "WRONG_LOGIN_WAIT", 2.0)

    def time_of(status, **given):
        begin = time.perf_counter()
        assert client.request("GET", "/api/v1/runs", **given).status_code == status
        return time.perf_counter() - begin

    with serving(DESFLOW_AUTH="basic", DESFLOW_PASSWORD="right-one") as client:
        client.auth = None
        assert time_of(401, auth=("user", "wrong")) >= 2.0
        assert time_of(401) < 2.0
        assert time_of(200, auth=("user", "right-one")) < 2.0
        begin = time.perf_counter()
        assert client.post("/api/v1/runs", auth=("user", "no")).status_code == 401
        assert time.perf_counter() - begin >= 2.0


def test_the_end_of_a_large_log_is_read_up_to_a_limit(tmp_path, monkeypatch):
    monkeypatch.setattr(storage, "_MOST_TAIL", 100_000)
    path = tmp_path / "run.log"
    path.write_text("".join(f"{i:09d}\n" for i in range(50_000)))
    lines = runner.last_lines(path, 1_000_000)
    assert lines[-1] == "000049999" and len(lines) <= 10_001


def test_an_older_version_says_that_the_database_is_newer(run_db):
    async def newer(database):
        await database.migrate()
        async with database.write() as work:
            await work.connection.execute(
                sa.text("UPDATE alembic_version SET version_num = '9999'")
            )
        with pytest.raises(ConfigError, match="a newer version of desflow"):
            await database.migrate()
        return True

    assert run_db(newer)
