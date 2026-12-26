"""`desflow serve` and `desflow clean` as commands, with the server in a process of its
own that can be interrupted and killed."""

import contextlib
import json
import multiprocessing
import os
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import time
from datetime import timedelta
from pathlib import Path

import httpx
import pytest
import sqlalchemy as sa
from server_caller import PACKERS, Caller
from server_databases import POSTGRES, execute

from desflow.server.db import runs, utc_now

DESFLOW = shutil.which("desflow", path=str(Path(sys.executable).parent)) or "desflow"
posix = pytest.mark.skipif(
    sys.platform == "win32", reason="Windows has no signals to send to a process"
)
SLOW = """
import asyncio
import json
import queue
from desflow import SimulationContext
from desflow.connectors.egress.base import BaseEgress

app = SimulationContext("Slow", factor=1.0, strict=False)
WRITTEN = open("written.jsonl", "a")
PUBLISHED = open("published.txt", "a", buffering=1)

class SlowSink(BaseEgress):
    async def run(self, egress_queue):
        while True:
            try:
                batch = egress_queue.get_nowait()
            except queue.Empty:
                await asyncio.sleep(0.01)
                continue
            with self._writing():
                await asyncio.sleep(0.5)
                for record in (r for r in batch if r["stream_type"] == "event"):
                    WRITTEN.write(json.dumps(record["key"]) + "\\n")
                WRITTEN.flush()

app.add_egress(SlowSink())

@app.add_process
def publish(context):
    for number in range(100_000):
        context.env.publish_event(f"n{number}", {"n": number})
        PUBLISHED.write(f"{number}\\n")
        yield context.env.timeout(0.002)
"""


def command(*words, env, **given):
    return subprocess.run(
        [DESFLOW, *words],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
        **given,
    )


@pytest.fixture
def env(work_dir, database_url):
    kept = {k: v for k, v in os.environ.items() if not k.startswith("DESFLOW_")}
    given = {"DESFLOW_WORK_DIR": str(work_dir), "DESFLOW_DATABASE_URL": database_url}
    return {**kept, **given}


@pytest.fixture
def served(env, tmp_path):
    """Starts `desflow serve`, and gives its process and a caller."""
    started = []

    @contextlib.contextmanager
    def start():
        with socket.socket() as free:
            free.bind(("127.0.0.1", 0))
            port = free.getsockname()[1]
        log = open(tmp_path / f"serve-{len(started)}.log", "w")
        words = [DESFLOW, "serve", "--port", str(port)]
        process = subprocess.Popen(words, env=env, stdout=log, stderr=log)
        started.append(process)
        with httpx.Client(base_url=f"http://127.0.0.1:{port}", timeout=30) as client:

            def alive():
                assert process.poll() is None, (tmp_path / log.name).read_text()
                with contextlib.suppress(httpx.TransportError):
                    return client.get("/api/v1/health").status_code == 200

            Caller.wait(alive, bool)
            yield process, Caller(client)
        log.close()

    yield start
    for process in started:
        if process.poll() is None:
            process.kill()
            process.wait()


def test_a_run_writes_the_records_that_desflow_run_writes(api, tmp_path):
    text = PACKERS
    changes = {
        "stats: {level: minimal}": "",
        "{type: Console}": "{type: Jsonl, config: {default_path: records/all.jsonl}}",
    }
    for old, new in changes.items():
        assert old in text
        text = text.replace(old, new)
    folder = tmp_path / "alone"
    folder.mkdir()
    (folder / "main.yaml").write_text(text)
    words = ("run", str(folder / "main.yaml"), "--until", "2000", "--seed", "5")
    alone = command(*words, env=dict(os.environ), cwd=folder)
    assert alone.returncode == 0, alone.stderr

    api.upload("same", {"main.yaml": text})
    run_id = api.start("same", until=2000, seed=5)
    run = api.until(run_id, "finished", "failed")
    assert run["status"] == "finished", run["error"]
    kept = tmp_path / "desflow" / "storage" / "runs" / run_id / "files"
    assert records(folder) == records(kept)
    assert len(records(kept)) > 10


def records(folder):
    lines = []
    for path in sorted(folder.rglob("*.jsonl")):
        lines += path.read_text().splitlines()
    return sorted(lines)


@posix
@pytest.mark.skipif(POSTGRES is not None, reason="only SQLite locks a whole database")
def test_ctrl_c_stops_the_runs_also_when_the_database_is_locked(served, work_dir):
    with served() as (process, api):
        api.upload("slow", {"main.py": SLOW})
        run_id = api.start("slow")
        api.until(run_id, "running")
        with sqlite3.connect(work_dir / "desflow.db", isolation_level=None) as other:
            other.execute("BEGIN IMMEDIATE")
            process.send_signal(signal.SIGINT)
            published = work_dir / "work" / run_id / "files" / "published.txt"
            time.sleep(12)  # the server's write gives up after 5 s
            count = published.read_text()
            time.sleep(0.5)
            assert published.read_text() == count
            other.execute("ROLLBACK")
        assert process.wait(30) in (0, -signal.SIGINT, 130)
    with sqlite3.connect(work_dir / "desflow.db") as database:
        row = database.execute("SELECT status, error FROM runs").fetchone()
    assert row == ("stopped", "the server was stopped")


@posix
def test_a_run_that_has_just_started_does_not_see_ctrl_c():
    from desflow.server import child

    context = multiprocessing.get_context("spawn")
    process = context.Process(target=time.sleep, args=(1,))
    child.start(process)
    for _ in range(5):
        os.kill(process.pid, signal.SIGINT)
        time.sleep(0.05)
    process.join(30)
    assert process.exitcode == 0


@posix
def test_a_server_without_an_output_runs_simulations(env, work_dir):
    with socket.socket() as free:
        free.bind(("127.0.0.1", 0))
        port = free.getsockname()[1]
    line = f'exec "{DESFLOW}" serve --port {port} <&- >&- 2>&-'
    process = subprocess.Popen(["/bin/sh", "-c", line], env=env)
    try:
        with httpx.Client(base_url=f"http://127.0.0.1:{port}", timeout=30) as client:

            def alive():
                assert process.poll() is None
                with contextlib.suppress(httpx.TransportError):
                    return client.get("/api/v1/health").status_code == 200

            Caller.wait(alive, bool)
            api = Caller(client)
            text = "import sys\nprint('one')\nprint('two', file=sys.__stdout__)\n"
            api.upload("slow", {"main.py": text + SLOW})
            run_id = api.start("slow")
            api.until(run_id, "running")
            log = api("GET", f"/runs/{run_id}/log", 200).text
            assert log.index("one") < log.index("two")
    finally:
        process.send_signal(signal.SIGINT)
        process.wait(60)


@posix
def test_ctrl_c_stops_the_runs_with_every_record_written(
    served, work_dir, database_url
):
    with served() as (process, api):
        api.upload("slow", {"main.py": SLOW})
        run_id = api.start("slow")
        api.wait(
            lambda: api.run(run_id)["live"],
            lambda live: live and live["records"]["events"],
        )
        process.send_signal(signal.SIGINT)
        time.sleep(0.5)
        # A second one does not make it leave before the records are written
        process.send_signal(signal.SIGINT)
        assert process.wait(60) in (0, -signal.SIGINT, 130)
    [row] = execute(database_url, sa.select(runs.c.status, runs.c.error))
    assert row == ("stopped", "the server was stopped")
    folder = work_dir / "storage" / "runs" / run_id
    written = (folder / "files" / "written.jsonl").read_text().split()
    published = len((folder / "files" / "published.txt").read_text().split())
    # The stop can come between the last record and its count
    assert len(written) in (published, published + 1)
    assert [json.loads(key) for key in written] == [
        f"n{number}" for number in range(len(written))
    ]


@posix
def test_the_runs_of_a_killed_server_end_and_the_next_server_keeps_their_files(
    served, work_dir, database_url
):
    with served() as (process, api):
        api.upload("slow", {"main.py": SLOW})
        run_id = api.start("slow")
        api.until(run_id, "running")
        [(pid,)] = execute(database_url, sa.select(runs.c.pid))
        process.kill()
        process.wait()

    def gone():
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return True

    Caller.wait(gone, bool)
    left = work_dir / "work" / run_id
    assert left.is_dir()
    with served() as (_, api):
        assert api.run(run_id)["status"] == "lost"
        api.wait(left.exists, lambda there: not there)
    kept = work_dir / "storage" / "runs" / run_id / "files" / "written.jsonl"
    assert kept.read_text()


def test_a_second_server_says_that_the_database_is_in_use(served, env):
    with served():
        second = command("serve", "--port", "1", env=env)
    assert second.returncode == 1
    assert "another desflow server" in second.stderr


def test_a_server_other_machines_reach_needs_a_password(env):
    refused = command("serve", "--host", "0.0.0.0", env=env)
    assert refused.returncode == 1
    assert "DESFLOW_PASSWORD" in refused.stderr


def test_clean_deletes_old_runs_only(served, env, work_dir, database_url):
    with served() as (_, api):
        api.upload("packers", {"main.yaml": PACKERS.encode()})
        old = [api.start("packers", until=10) for _ in range(2)]
        new = api.start("packers", until=10)
        active = api.start("packers", factor=1)
        for run_id in (*old, new):
            api.until(run_id, "finished")
        api.until(active, "running")
        long_ago = utc_now() - timedelta(days=40)
        change = sa.update(runs).where(runs.c.run_id.in_(old)).values(ended_at=long_ago)
        execute(database_url, change)
        folders = work_dir / "storage" / "runs"
        shown = command("clean", "--before", "30d", "--dry-run", env=env)
        assert "packers: 2 runs" in shown.stdout, shown.stderr
        assert "Nothing was deleted." in shown.stdout
        no = command("clean", "--before", "30d", env=env, input="n\n")
        assert no.returncode == 1
        other = ("clean", "--before", "30d", "--simulation", "other", "--yes")
        assert "No run ended" in command(*other, env=env).stdout
        assert len(api("GET", "/runs", 200).json()) == 4

        done = command("clean", "--before", "30d", "--yes", env=env)
        assert "Deleted 2 runs." in done.stdout, done.stderr
        left = {run["run_id"] for run in api("GET", "/runs", 200).json()}
        assert left == {new, active}
        assert {path.name for path in folders.iterdir()} == {new, active}


def test_clean_says_that_the_storage_cannot_be_opened_without_its_keys(env):
    uri = "s3://KEYID:SECRETKEY@bucket/x?no_such_option=1"
    refused = command(
        "clean", "--before", "30d", env={**env, "DESFLOW_STORAGE_URI": uri}
    )
    assert refused.returncode == 1
    assert "cannot be opened" in refused.stderr
    assert "KEYID" not in refused.stderr and "SECRETKEY" not in refused.stderr


@pytest.mark.parametrize("before", ["soon", "-3d"])
def test_clean_refuses_a_time_it_cannot_use(before, env):
    refused = command("clean", f"--before={before}", env=env)
    assert refused.returncode == 2
    assert "--before" in refused.stderr
    assert not os.path.exists(env["DESFLOW_WORK_DIR"])
