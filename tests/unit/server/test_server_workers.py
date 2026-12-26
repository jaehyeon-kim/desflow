"""A server whose runs are taken by workers. Everything that needs PostgreSQL runs when
TEST_POSTGRES_URL is set."""

import asyncio
import contextlib
import json
import threading
import uuid
from datetime import timedelta

import pytest

pytest.importorskip("nicegui")

import sqlalchemy as sa  # noqa: E402
from server_caller import CAPACITY, ROOT, Caller  # noqa: E402
from server_databases import POSTGRES, execute, new_database  # noqa: E402

from desflow.server import db  # noqa: E402
from desflow.server import live as live_module  # noqa: E402
from desflow.server import repositories, worker_tables  # noqa: E402
from desflow.server.app import create_app  # noqa: E402
from desflow.server.config import read_settings  # noqa: E402
from desflow.server.db import open_database, run_messages, runs, utc_now  # noqa: E402
from desflow.server.errors import ConfigError  # noqa: E402
from desflow.server.executors import postgres  # noqa: E402
from desflow.server.kept_secrets import new_key  # noqa: E402
from desflow.server.live import KEPT_RECORDS, ROW_RECORDS, LiveRun, OutgoingRun  # noqa: E402
from desflow.server.worker import running_worker  # noqa: E402

needs_postgres = pytest.mark.skipif(POSTGRES is None, reason="needs TEST_POSTGRES_URL")


def record(number, kind="event"):
    return {
        "stream_type": kind,
        "path_id": f"Shop.stats.{number}",
        "value": number,
        "sim_ts": number,
    }


def rows_of(live):
    """The rows a worker would write now, as the server reads them."""
    rows = live.unsent()
    if rows:
        live.sent(rows[-1][0])
    return [json.loads(json.dumps(content)) for _, content in rows]


def test_the_server_sees_what_the_worker_has_of_a_run():
    mine, seen = OutgoingRun(), LiveRun()
    mine.add_status("starting")
    mine.take({"type": "records", "records": [record(n) for n in range(3)]})
    change = {"path": CAPACITY, "old": 3, "new": 2}
    mine.take({"type": "change", "change": change})
    mine.take({"type": "log", "lines": ["one", "two"]})
    for row in rows_of(mine):
        seen.take_row(row)
    assert seen.since(0) == mine.since(0)
    assert [kind for _, kind, _ in seen.since(0)] == [
        "status",
        *["event"] * 3,
        "change",
    ]
    assert (seen.values, seen.log) == ({CAPACITY: 2}, ["one", "two"])
    assert rows_of(mine) == []


def test_a_row_keeps_the_newest_records_and_the_last_value_of_each_name():
    mine, seen = OutgoingRun(), LiveRun()
    many = [record(n, "telemetry") for n in range(ROW_RECORDS + 200)]
    mine.take({"type": "records", "records": many[:400]})
    mine.take({"type": "records", "records": many[400:]})
    [row] = rows_of(mine)
    assert sum(len(m.get("records", ())) for m in row["messages"]) == ROW_RECORDS
    seen.take_row(row)
    assert seen.telemetry == mine.telemetry and len(seen.telemetry) == len(many)
    assert seen.since(0)[0][2]["value"] == 200
    # The ones left out are counted as records that did not arrive
    report = {"values": {}, "sim_ts": 1.0, "last_step_at": 0, "events": 0}
    mine.take({"type": "progress", **report, "telemetry": 700, "dropped": 1})
    assert mine.dropped == 201


def test_a_server_that_begins_late_has_the_state_and_the_same_numbers(monkeypatch):
    clock = [1000.0]
    monkeypatch.setattr(live_module.time, "monotonic", lambda: clock[0])
    mine, stored = OutgoingRun(), {}
    mine.take({"type": "status", "values": {CAPACITY: 3}})
    for second in range(400):
        clock[0] += 1
        if second < 100:
            mine.take({"type": "records", "records": [record(second)]})
        else:
            # A quiet run still reports
            mine.take({"type": "closing", "batches": 400 - second})
        for number, content in mine.unsent():
            stored[number] = content
            mine.sent(number)
        for number in mine.not_needed():
            del stored[number]
    # The rows with items stay, and of the others only those of the last minutes
    assert 280 <= len(stored) <= 283
    seen = LiveRun()
    for number in sorted(stored):
        seen.take_row(stored[number])
    assert seen.since(0) == mine.since(0)
    assert (seen.values, seen.batches_left) == ({CAPACITY: 3}, 1)


def test_rows_before_the_newest_records_are_deleted(monkeypatch):
    clock = [1000.0]
    monkeypatch.setattr(live_module.time, "monotonic", lambda: clock[0])
    mine = OutgoingRun()
    for start in range(0, 2 * KEPT_RECORDS, ROW_RECORDS):
        batch = [record(n) for n in range(start, start + ROW_RECORDS)]
        mine.take({"type": "records", "records": batch})
        rows_of(mine)
    assert mine.not_needed() == []  # none is old yet
    clock[0] += 200
    rows = KEPT_RECORDS // ROW_RECORDS
    assert mine.not_needed() == list(range(1, rows + 1))
    assert mine.not_needed() == []


@pytest.mark.parametrize(
    ("env", "problem"),
    [
        ({}, "workers need a PostgreSQL database"),
        ({"DESFLOW_DATABASE_URL": "postgresql://a:b@h/d"}, "Set DESFLOW_STORAGE_URI"),
    ],
)
def test_workers_need_a_database_and_a_storage_they_share(tmp_path, env, problem):
    env = {"DESFLOW_WORK_DIR": str(tmp_path), **env}
    with pytest.raises(ConfigError, match=problem):
        read_settings({**env, "DESFLOW_EXECUTOR": "postgres"})


@pytest.fixture
def shared_env(server_env, tmp_path):
    """The settings of a server that leaves its runs to workers."""
    storage = (tmp_path / "shared").as_uri()
    return {
        **server_env,
        "DESFLOW_EXECUTOR": "postgres",
        "DESFLOW_STORAGE_URI": storage,
    }


@pytest.fixture
def working(shared_env, tmp_path):
    """Starts a worker in a thread, with a work folder of its own; use it in a `with`."""

    @contextlib.contextmanager
    def start(name="one", wait=True, **env):
        settings = read_settings(
            {**shared_env, "DESFLOW_WORK_DIR": str(tmp_path / name), **env}
        )
        begun, ready, errors, held = threading.Event(), threading.Event(), [], {}

        async def run():
            held["loop"], held["stop"] = asyncio.get_running_loop(), asyncio.Event()
            begun.set()
            async with running_worker(settings, held["stop"]) as worker:
                held["worker"] = worker
                ready.set()
                await held["stop"].wait()

        def main():
            try:
                asyncio.run(run())
            except BaseException as exc:
                errors.append(exc)
            finally:
                ready.set()

        thread = threading.Thread(target=main)
        thread.start()
        try:
            assert not wait or ready.wait(20)
            if errors:
                raise errors[0]
            yield held.get("worker")
        finally:
            if begun.wait(20) and not errors:
                with contextlib.suppress(RuntimeError):
                    held["loop"].call_soon_threadsafe(held["stop"].set)
            thread.join(90)
            assert not thread.is_alive()
            if errors:
                raise errors[0]

    return start


@pytest.fixture
def shared(serving, shared_env):
    with serving(**shared_env) as client:
        yield Caller(client)


def health(api):
    return api("GET", "/health", 200).json()


@needs_postgres
def test_a_worker_runs_what_the_server_queues(shared, working, packers):
    shared.upload("packers", packers)
    run_id = shared.start("packers", until=300)
    assert shared.run(run_id)["status"] == "queued"
    told = health(shared)
    assert (told["workers"], told["max_runs"], told["queued_runs"]) == (0, 0, 1)
    with working() as worker:
        run = shared.until(run_id, "finished", "failed")
        assert run["status"] == "finished", run["error"]
        assert (run["seed"], run["sim_ts"]) == (42, 300)
        told = health(shared)
        assert (told["workers"], told["max_runs"]) == (1, 2)
        stream = shared("GET", f"/runs/{run_id}/stream", 200).text
        statuses = [
            json.loads(line[6:])["status"]
            for line in stream.splitlines()
            if line.startswith('data: {"status"')
        ]
        assert statuses == ["starting", "running", "finished"]
        numbers = [
            int(line[4:]) for line in stream.splitlines() if line.startswith("id: ")
        ]
        assert numbers == list(range(1, len(numbers) + 1)) and len(numbers) > 50
        history = shared("GET", f"/runs/{run_id}/telemetry", 200).json()
        assert history["series"]
        assert shared("GET", f"/runs/{run_id}/log", 200).text
        assert not worker.work_dir(run_id).exists()
    assert health(shared)["workers"] == 0
    for name in ("run.log", "telemetry.json", "params.json"):
        assert shared.client.app.state.server.storage.read(f"runs/{run_id}/{name}")


@needs_postgres
def test_a_worker_gives_a_run_its_secrets_and_hides_them(serving, shared_env, working):
    key = {"DESFLOW_SECRET_KEYS": new_key()}
    model = b"""
import os
from desflow import SimulationContext
app = SimulationContext("Shop", factor=0)
print("the token is", os.environ.get("TOKEN"))
"""
    with serving(**shared_env, **key) as client:
        api = Caller(client)
        body = {"value": "a-value-to-hide", "simulations": ["shop"]}
        api("PUT", "/secrets/TOKEN", 200, json=body)
        api.upload("shop", {"main.py": model})
        with working(**key):
            run_id = api.start("shop", until=5)
            api.until(run_id, "finished")
            text = api("GET", f"/runs/{run_id}/log", 200).text
            assert "the token is ***" in text
        # A worker without the key says what is missing, and not the value
        with working("two"):
            run_id = api.start("shop", until=5)
            run = api.until(run_id, "failed")
            assert "DESFLOW_SECRET_KEYS" in run["error"]


@needs_postgres
def test_a_run_of_a_worker_is_changed_and_stopped(shared, working, packers):
    shared.upload("packers", packers)
    with working():
        run_id = shared.start("packers", factor=1)
        shared.until(run_id, "running")
        given = {"params": {CAPACITY: 2}, "reason": "test"}
        answer = shared("PATCH", f"/runs/{run_id}/params", 200, json=given).json()
        assert answer["applied"][CAPACITY]["new"] == 2
        shared.wait(
            lambda: shared.run(run_id)["live"],
            lambda live: live and live["values"].get(CAPACITY) == 2,
        )
        [change] = shared("GET", f"/runs/{run_id}/changes", 200).json()
        assert (change["new_value"], change["actor"]) == (2, "user")
        given = {"params": {"Shop.resources.packers.max_cap": -1}}
        shared("PATCH", f"/runs/{run_id}/params", 422, json=given)
        assert (
            shared("POST", f"/runs/{run_id}/stop", 202).json()["status"] == "stopping"
        )
        run = shared.until(run_id, "stopped", "failed", "lost")
        assert (run["status"], run["error"]) == ("stopped", None)
        shared("PATCH", f"/runs/{run_id}/params", 409, json=given)


@needs_postgres
def test_a_server_that_starts_during_a_run_goes_on_with_it(
    serving, shared_env, working, packers
):
    # The worker starts first, and waits for the server to prepare the database
    with working(wait=False):
        with serving(**shared_env) as client:
            api = Caller(client)
            api.upload("packers", packers)
            run_id = api.start("packers", factor=0.1)
            found = api.wait(
                lambda: api("GET", f"/runs/{run_id}/records"),
                lambda answer: answer.status_code == 200 and len(answer.json()) > 5,
            ).json()
        with serving(**shared_env) as client:
            api = Caller(client)
            assert api.run(run_id)["status"] == "running"
            again = api("GET", f"/runs/{run_id}/records", 200).json()
            assert again[: len(found)] == found
            assert api.run(run_id)["live"]["values"][CAPACITY] == 3
            api("POST", f"/runs/{run_id}/stop", 202)
            api.until(run_id, "stopped")


@needs_postgres
def test_a_stopped_worker_stops_its_runs_and_the_next_one_takes_the_rest(
    shared, working, packers
):
    shared.upload("packers", packers)
    first = shared.start("packers", factor=1)
    second = shared.start("packers", until=100)
    with working(DESFLOW_MAX_RUNS="1"):
        shared.until(first, "running")
        assert shared.run(second)["status"] == "queued"
    run = shared.run(first)
    assert (run["status"], run["error"]) == ("stopped", "the worker was stopped")
    with working():
        shared.until(second, "finished")


@needs_postgres
def test_a_silent_worker_loses_its_runs_and_stops_them(
    serving, shared_env, working, packers, monkeypatch
):
    monkeypatch.setattr(worker_tables, "SILENT_AFTER", 2.0)
    monkeypatch.setattr(postgres, "CHECK_EVERY", 0.2)
    monkeypatch.setattr("desflow.server.worker.REPORT_EVERY", 0.2)
    with serving(**shared_env) as client:
        api = Caller(client)
        api.upload("packers", packers)
        with working() as worker:
            run_id = api.start("packers", factor=1)
            api.until(run_id, "running")
            child, report = worker._children[run_id], worker._report

            async def silent():
                raise OSError("no network")

            async def no_messages(messages, again=False):
                return None

            worker._report, store = silent, child._store
            child._store = no_messages
            run = api.until(run_id, "lost")
            assert "has not reported for 2 s" in run["error"]
            given = {"params": {CAPACITY: 2}}
            api("PATCH", f"/runs/{run_id}/params", 409, json=given)
            child._store, worker._report = store, report
            api.wait(lambda: child.ended, bool)
            api.wait(lambda: run_id in worker._children, lambda has: not has)
            assert child.disowned and api.run(run_id)["status"] == "lost"
            # The worker goes on with others
            api.until(api.start("packers", until=100), "finished")


@needs_postgres
def test_a_log_that_cannot_be_read_does_not_change_how_a_run_ended(
    shared, working, packers, monkeypatch
):
    def unreadable(path, count):
        raise OSError("the disk failed")

    monkeypatch.setattr("desflow.server.worker.last_lines", unreadable)
    shared.upload("packers", packers)
    with working():
        shared.until(shared.start("packers", until=100), "finished")


@needs_postgres
def test_a_worker_that_starts_again_ends_the_runs_it_had(
    shared, working, packers, database_url
):
    shared.upload("packers", packers)
    run_id = shared.start("packers")
    with working() as worker:
        shared.until(run_id, "finished")
        mine = worker.worker_id
    left = shared.start("packers")
    query = sa.update(runs).where(runs.c.run_id == left)
    execute(database_url, query.values(status="starting", worker_id=mine))
    with working() as worker:
        assert worker.worker_id == mine
        run = shared.run(left)
        why = "the worker stopped while the run was active"
        assert (run["status"], run["error"]) == ("lost", why)


@needs_postgres
def test_a_server_with_its_own_runs_and_a_worker_refuse_each_other(
    serving, shared_env, working
):
    with (
        serving(**{**shared_env, "DESFLOW_EXECUTOR": "local"}),
        pytest.raises(ConfigError, match="runs the simulations itself"),
        working(),
    ):
        pass
    with working():
        with (
            pytest.raises(ConfigError, match="a desflow worker uses this database"),
            serving(**{**shared_env, "DESFLOW_EXECUTOR": "local"}),
        ):
            pass
        with pytest.raises(ConfigError, match="another desflow worker"), working():
            pass


@needs_postgres
def test_a_run_that_is_stopped_before_its_process_starts_ends(shared, working, packers):
    shared.upload("packers", packers)
    with working() as worker:
        go_on, prepare = threading.Event(), worker._prepare

        async def slow(run):
            await asyncio.to_thread(go_on.wait, 20)
            return await prepare(run)

        worker._prepare = slow
        run_id = shared.start("packers", factor=1)
        shared.until(run_id, "starting")
        # Nothing answers this change, because there is no process yet
        given = {"params": {CAPACITY: 2}}
        waiting = threading.Thread(
            target=shared,
            args=("PATCH", f"/runs/{run_id}/params"),
            kwargs={"json": given},
        )
        waiting.start()
        shared.wait(lambda: len(worker._answering), bool)
        shared("POST", f"/runs/{run_id}/stop", 202)
        shared.wait(lambda: worker._children[run_id].stopping, bool)
        go_on.set()
        shared.until(run_id, "stopped", seconds=15)
        waiting.join()


@needs_postgres
def test_a_claim_that_fails_leaves_nothing_behind(
    shared, working, packers, monkeypatch
):
    shared.upload("packers", packers)
    update, failed = repositories.update_run, []

    async def fails_once(connection, run_id, values, status=None):
        if values.get("status") == "starting" and not failed:
            failed.append(run_id)
            raise OSError("the connection was lost")
        return await update(connection, run_id, values, status)

    monkeypatch.setattr(repositories, "update_run", fails_once)
    with working() as worker:
        forget, left = worker._forget, []

        def forgets(run_id):
            forget(run_id)
            left.append((dict(worker._children), dict(worker._outgoing)))

        worker._forget = forgets
        run_id = shared.start("packers", until=100)
        shared.until(run_id, "finished")
    assert failed == [run_id] and left == [({}, {})]


@needs_postgres
def test_a_worker_that_was_given_up_reports_before_it_takes_a_run(
    shared, working, packers, database_url
):
    shared.upload("packers", packers)
    with working() as worker:
        execute(database_url, sa.delete(db.workers))
        run_id = shared.start("packers", until=100)
        shared.until(run_id, "finished")
        held = execute(database_url, sa.select(db.workers.c.worker_id))
        assert held == [(worker.worker_id,)]


@needs_postgres
def test_a_server_that_runs_simulations_ends_the_runs_that_workers_left(
    serving, shared_env, packers, database_url
):
    with serving(**shared_env) as client:
        api = Caller(client)
        api.upload("packers", packers)
        left = api.start("packers")
    query = sa.update(runs).where(runs.c.run_id == left)
    execute(database_url, query.values(status="starting", worker_id="gone"))
    with serving(**{**shared_env, "DESFLOW_EXECUTOR": "local"}) as client:
        assert Caller(client).run(left)["status"] == "lost"


@needs_postgres
def test_connections_that_freeze_are_replaced(tmp_path, monkeypatch):
    """After a failover a connection can stay open while nothing answers on it."""
    monkeypatch.setattr(db, "STATEMENT_LIMIT", 1.0)
    monkeypatch.setattr("desflow.server.locks.CHECK_EVERY", 0.2)
    monkeypatch.setattr("desflow.server.worker.REPORT_EVERY", 0.2)

    async def check(given):
        host = sa.make_url(given)
        opened, frozen = set(), set()

        async def pass_on(reader, writer):
            me = object()
            opened.add(me)
            far = await asyncio.open_connection(host.host, host.port or 5432)

            async def pump(source, target):
                while data := await source.read(65536):
                    if me not in frozen:
                        target.write(data)
                target.close()

            pumps = pump(reader, far[1]), pump(far[0], writer)
            await asyncio.gather(*pumps, return_exceptions=True)

        proxy = await asyncio.start_server(pass_on, "127.0.0.1", 0)
        port = proxy.sockets[0].getsockname()[1]
        url = host.set(host="127.0.0.1", port=port)
        settings = read_settings(
            {
                "DESFLOW_DATABASE_URL": url.render_as_string(hide_password=False),
                "DESFLOW_EXECUTOR": "postgres",
                "DESFLOW_STORAGE_URI": (tmp_path / "shared").as_uri(),
                "DESFLOW_WORK_DIR": str(tmp_path / "work"),
            }
        )
        direct = read_settings({"DESFLOW_DATABASE_URL": given}).database_url
        database = open_database(direct)
        await database.migrate()
        beat = sa.select(db.workers.c.last_heartbeat)

        async def last():
            async with database.read() as connection:
                return (await connection.execute(beat)).scalar_one()

        async with running_worker(settings, asyncio.Event()):
            await asyncio.sleep(0.5)
            frozen |= opened
            await asyncio.sleep(0.1)
            before = await last()
            async with asyncio.timeout(20):
                while await last() <= before:
                    await asyncio.sleep(0.1)
        await database.close()
        proxy.close()

    with new_database(tmp_path / "unused.db") as given:
        asyncio.run(check(given))


@needs_postgres
def test_a_pause_of_the_checks_ends_no_run(tmp_path, monkeypatch):
    """The machine of the server slept, or somebody moved the clock."""
    clock, ended = [utc_now()], []

    async def now(connection):
        return clock[0]

    async def end(connection, moment):
        ended.append(clock[0])
        return 0

    monkeypatch.setattr(worker_tables, "database_time", now)
    monkeypatch.setattr(worker_tables, "end_silent_workers", end)

    async def check(url):
        database = open_database(url)
        executor = postgres.PostgresExecutor(database, None)

        async def after(seconds):
            clock[0] += timedelta(seconds=seconds)
            await executor._check_workers()
            return len(ended)

        assert [await after(5) for _ in range(12)] == [0] * 12
        assert await after(5) == 1
        assert await after(3600) == 1
        assert [await after(5) for _ in range(11)] == [1] * 11
        assert await after(5) == 2
        assert await after(-600) == 2
        await database.close()

    with new_database(tmp_path / "unused.db") as given:
        asyncio.run(check(read_settings({"DESFLOW_DATABASE_URL": given}).database_url))


@needs_postgres
def test_the_history_has_no_hole_when_rows_were_deleted(tmp_path, monkeypatch):
    clock = [1000.0]
    monkeypatch.setattr(live_module.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(postgres, "READ_EVERY", 0)
    stored = {}

    class Files:
        def read(self, key):
            return stored.get("history")

    async def check(url):
        database, mine = open_database(url), OutgoingRun()
        await database.migrate()
        now, run_id = utc_now(), str(uuid.uuid4())
        async with database.write() as work:
            connection = work.connection
            await repositories.save_simulation(connection, "sim", "yaml", "v1", now)
            await repositories.add_version(
                connection, "sim", "v1", {"main.yaml": "0"}, "main.yaml", now
            )
            run = {
                "run_id": run_id,
                "simulation": "sim",
                "version": "v1",
                "status": "running",
                "params": {},
                "started_by": "test",
                "one_at_a_time": False,
                "created_at": now,
                "changes_not_stored": 0,
                "worker_id": "one",
            }
            await repositories.add_run(connection, run)
        early = postgres.PostgresExecutor(database, Files())

        def points(live):
            return [at for at, _ in live.history()["series"]["q"]["points"]]

        for second in range(1, 401):
            clock[0] += 1
            # Rows with records stay, and those with only history are deleted
            if second % 7 == 0:
                mine.take({"type": "records", "records": [record(second)]})
            if second % 5 == 0:
                news = {"interval": 10.0, "points": [(float(second), 1.0)]}
                mine.take(
                    {"type": "history", "omitted_paths": 0, "series": {"q": news}}
                )
            async with database.write() as work:
                rows = [(run_id, *row) for row in mine.unsent()]
                await worker_tables.add_messages(work.connection, rows)
                if rows:
                    mine.sent(rows[-1][1])
                if old := mine.not_needed():
                    await worker_tables.delete_messages(work.connection, run_id, old)
            if second % 60 == 0:
                stored["history"] = json.dumps(mine.history()).encode()
            if second == 20:
                await early.live(run_id)
        late = postgres.PostgresExecutor(database, Files())
        assert points(await late.live(run_id)) == points(mine)
        assert points(await early.live(run_id)) == points(mine)
        await database.close()

    with new_database(tmp_path / "unused.db") as given:
        asyncio.run(check(read_settings({"DESFLOW_DATABASE_URL": given}).database_url))


@needs_postgres
def test_deleting_a_run_deletes_its_messages(shared, working, packers, database_url):
    shared.upload("packers", packers)
    with working():
        run_id = shared.start("packers", until=100)
        shared.until(run_id, "finished")
    count = sa.select(sa.func.count()).select_from(run_messages)
    assert execute(database_url, count)[0][0] > 0

    async def delete():
        url = read_settings({"DESFLOW_DATABASE_URL": database_url}).database_url
        database = open_database(url)
        async with database.write() as work:
            await worker_tables.delete_old_messages(work.connection, 1)
        async with database.read() as connection:
            assert await worker_tables.messages_after(connection, run_id, 0)
        async with database.write() as work:
            await repositories.delete_run(work.connection, run_id)
        await database.close()

    asyncio.run(delete())
    assert execute(database_url, count)[0][0] == 0


@needs_postgres
@pytest.mark.parametrize("schedules", [1, 20])
def test_two_workers_never_have_two_runs_of_one_schedule(tmp_path, schedules):
    with new_database(tmp_path / "unused.db") as given:
        url = read_settings({"DESFLOW_DATABASE_URL": given}).database_url
        most, taken = asyncio.run(_take_all(url, schedules))
    assert most == 1
    assert sum(taken.values()) == 20
    if schedules == 20:
        assert min(taken.values()) >= 5


async def _take_all(url, schedules):
    """Two loops that take 20 runs, and the most runs of one schedule at once."""

    databases = [open_database(url) for _ in range(3)]
    now = utc_now()
    await databases[0].migrate()
    async with databases[0].write() as work:
        connection = work.connection
        await repositories.save_simulation(connection, "sim", "yaml", "v1", now)
        await repositories.add_version(
            connection, "sim", "v1", {"main.yaml": "0"}, "main.yaml", now
        )
        keys = []
        for index in range(schedules):
            schedule = {
                "name": f"s{index}",
                "simulation": "sim",
                "cron": "* * * * *",
                "timezone": "UTC",
                "params": {},
                "enabled": False,
                "overlap": "skip",
                "catchup": "all",
                "max_catchup": 100,
                "created_at": now,
                "updated_at": now,
            }
            keys.append(await repositories.add_schedule(connection, schedule))
        for index in range(20):
            run = {
                "run_id": str(uuid.uuid4()),
                "simulation": "sim",
                "version": "v1",
                "status": "queued",
                "params": {},
                "started_by": "test",
                "schedule_id": keys[index % schedules],
                "scheduled_for": now + timedelta(minutes=index),
                "one_at_a_time": True,
                "created_at": now,
                "changes_not_stored": 0,
            }
            await repositories.add_run(connection, run)
    active, most = {key: 0 for key in keys}, 0
    taken = {"a": 0, "b": 0}

    async def work_as(name, database):
        nonlocal most
        while sum(taken.values()) < 20:
            if schedules == 20 and taken[name] == 15:
                return
            async with database.write() as work:
                run, _ = await worker_tables.take_queued(work.connection)
                if run is not None:
                    values = {"status": "starting", "worker_id": name}
                    await repositories.update_run(
                        work.connection, run["run_id"], values
                    )
            if run is None:
                await asyncio.sleep(0.01)
                continue
            key = run["schedule_id"]
            taken[name] += 1
            active[key] += 1
            most = max(most, active[key])
            await asyncio.sleep(0.01)
            active[key] -= 1
            async with database.write() as work:
                values = {"status": "failed", "ended_at": utc_now()}
                await repositories.update_held(
                    work.connection, run["run_id"], name, values
                )

    pairs = zip(taken, databases, strict=False)
    await asyncio.gather(*(work_as(name, database) for name, database in pairs))
    for database in databases:
        await database.close()
    return most, taken


def test_a_worker_says_why_it_does_not_start(tmp_path, monkeypatch):
    from typer.testing import CliRunner

    from desflow.cli import app

    monkeypatch.setenv("DESFLOW_WORK_DIR", str(tmp_path))
    monkeypatch.delenv("DESFLOW_DATABASE_URL", raising=False)
    result = CliRunner().invoke(app, ["worker"])
    assert result.exit_code == 1
    assert "workers need a PostgreSQL database" in result.output


@needs_postgres
def test_an_evaluation_gives_the_same_answers_on_a_worker(shared_env, working):
    httpx2 = pytest.importorskip("httpx2")
    pytest.importorskip("mcp.client", exc_type=ImportError)
    from server_agent import Agent, Token, at_a_port

    model = (ROOT / "docs/snippets/yaml/slow_orders.yaml").read_bytes()

    def evaluated(address):
        with httpx2.Client(base_url=address) as web:
            api = Caller(web)
            api.upload("shop", {"main.yaml": model})
            body = {"simulation": "shop", "seed": 4}
            made = api("POST", "/evaluations", 201, json=body).json()
            agent = Agent(address + made["path"], Token(made["token"]))
            agent("get_task")
            agent("list_parameters")
            agent("advance", time="3 h")
            agent("set_parameter", path=CAPACITY, value=5)
            agent("advance", time="1 h")
            agent("get_state")
            agent("get_records", limit=100)
            agent("submit_answer", fault="slow_packing", began_at=9000)
            found = api.wait(
                lambda: api("GET", f"/evaluations/{made['evaluation_id']}", 200).json(),
                lambda found: found["score"] is not None,
            )
            api.until(made["evaluation_id"], "finished")
        answers = [(one["tool"], one["answer"]) for one in found["history"]]
        return answers, found["score"], found["measured"]

    local = {**shared_env, "DESFLOW_EXECUTOR": "local"}
    with at_a_port(create_app(read_settings(local))) as address:
        expected = evaluated(address)
    with at_a_port(create_app(read_settings(shared_env))) as address, working():
        assert evaluated(address) == expected
