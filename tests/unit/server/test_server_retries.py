"""What a run stores again when the answer to a commit was lost."""

import asyncio
import contextlib
import json
import uuid

import pytest
import sqlalchemy as sa

pytest.importorskip("nicegui")

from server_caller import Caller  # noqa: E402

from desflow.server import repositories, runner, supervisor  # noqa: E402
from desflow.server.config import read_settings  # noqa: E402
from desflow.server.db import (  # noqa: E402
    connection_settings,
    open_database,
    param_changes,
    reason_of,
    utc_now,
)
from desflow.server.executors.postgres import PostgresExecutor  # noqa: E402
from desflow.server.live import LiveRun  # noqa: E402

CHANGE = {
    "applied_at": 1_700_000_000.0,
    "sim_ts": 5.0,
    "path": "Shop.resources.packers.current_cap",
    "old": 3,
    "new": 2,
    "source": "user",
    "actor": "user",
    "reason": None,
    "key": None,
    "removed": False,
}


def test_messages_whose_commit_was_not_confirmed_are_stored_once(
    database_url, monkeypatch
):
    async def no_wait(seconds):
        return None

    async def check():
        url = read_settings({"DESFLOW_DATABASE_URL": database_url}).database_url
        database = open_database(url)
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
                "status": "starting",
                "params": {},
                "started_by": "test",
                "one_at_a_time": False,
                "created_at": now,
                "changes_not_stored": 0,
            }
            await repositories.add_run(connection, run)
        write, lost = database.write, []

        @contextlib.asynccontextmanager
        async def loses_the_first_answer():
            first = not lost
            lost.append(1)
            async with write() as work:
                yield work
                if first:
                    # What follows the commit does not happen without its answer
                    work._after.clear()
            if first:
                raise OSError("the connection was lost")

        database.write = loses_the_first_answer
        live = LiveRun()
        child = supervisor.Child(run_id, database, live)
        messages = [
            {"type": "status", "seed": 7, "values": {}},
            {"type": "change", "change": CHANGE},
        ]
        monkeypatch.setattr(supervisor.asyncio, "sleep", no_wait)
        await child._store_soon(messages)
        async with database.read() as connection:
            stored = (await connection.execute(sa.select(param_changes))).all()
            run = await repositories.get_run(connection, run_id)
        await database.close()
        assert len(lost) == 2
        assert (len(stored), run["status"], run["seed"]) == (1, "running", 7)
        told = [data["status"] for _, kind, data in live.since(0) if kind == "status"]
        assert told == ["running"]

    asyncio.run(check())


def test_a_statement_on_postgresql_has_a_time_limit():
    postgres = "postgresql+asyncpg://a:b@h/d"
    assert connection_settings(postgres)["command_timeout"] < 60
    assert "command_timeout" not in connection_settings(postgres, statements=False)
    assert "command_timeout" not in connection_settings("sqlite+aiosqlite:///x.db")


def test_the_sslmode_of_other_programs_is_accepted():
    given = "postgresql://a:b@h/d?application_name=x&sslmode=require"
    url = read_settings({"DESFLOW_DATABASE_URL": given}).database_url
    assert url == "postgresql+asyncpg://a:b@h/d?application_name=x&ssl=require"


def test_a_claim_whose_answer_was_lost_is_still_run(serving, packers):
    with serving() as client:
        api = Caller(client)
        api.upload("packers", packers)
        executor = client.app.state.server.executor
        claim, write, claiming, lost = (
            executor._claim,
            executor._database.write,
            [],
            [],
        )

        async def claims():
            claiming.append(1)
            try:
                return await claim()
            finally:
                claiming.clear()

        @contextlib.asynccontextmanager
        async def loses_the_answer():
            mine = claiming and asyncio.current_task() is executor._loops[0]
            async with write() as work:
                yield work
                took = mine and list(executor._children)
            if took and not lost:
                lost.extend(took)
                raise TimeoutError

        executor._claim, executor._database.write = claims, loses_the_answer
        run_id = api.start("packers", until=100)
        api.until(run_id, "finished")
        assert lost == [run_id] and not executor._unconfirmed


def test_a_claim_that_was_not_stored_starts_one_process(serving, packers, monkeypatch):
    update, failed = repositories.update_run, []

    async def fails_once(connection, run_id, values, status=None):
        if values.get("status") == "starting" and not failed:
            failed.append(run_id)
            raise OSError("the connection was lost")
        return await update(connection, run_id, values, status)

    monkeypatch.setattr(repositories, "update_run", fails_once)
    with serving(DESFLOW_MAX_RUNS="2") as client:
        api = Caller(client)
        api.upload("packers", packers)
        executor = client.app.state.server.executor
        run, started = executor._run, []

        async def runs(taken):
            started.append(taken["run_id"])
            await run(taken)

        executor._run = runs
        first = api.start("packers", factor=1)
        api.until(first, "running")
        second = api.start("packers", until=100)
        api.until(second, "finished")
        assert failed == [first] and started == [first, second]
        api("POST", f"/runs/{first}/stop", 202)
        api.until(first, "stopped")


def test_a_read_that_fails_leaves_nothing_in_memory(tmp_path):
    async def check():
        database = open_database(f"sqlite+aiosqlite:///{tmp_path / 'x.db'}")
        executor = PostgresExecutor(database, None)

        async def fails(run_id, seen):
            raise TimeoutError

        executor._read = fails
        with pytest.raises(TimeoutError):
            await executor.live("a")
        assert not executor._seen
        await database.close()

    asyncio.run(check())


def test_an_error_without_a_text_is_named_by_its_type():
    assert (reason_of(TimeoutError()), reason_of(OSError("gone"))) == (
        "TimeoutError",
        "gone",
    )


def test_the_last_history_is_stored_once_the_storage_answers(
    serving, packers, work_dir, monkeypatch
):
    monkeypatch.setattr(runner, "SWEEP_EVERY", 0.2)
    with serving() as client:
        api = Caller(client)
        api.upload("packers", packers)
        storage = client.app.state.server.executor._storage
        write, failed = storage.write, []

        def fails_once(key, data):
            if key.endswith("telemetry.json") and not failed:
                failed.append(key)
                raise OSError("no storage")
            write(key, data)

        monkeypatch.setattr(storage, "write", fails_once)
        run_id = api.start("packers", until=100)
        api.until(run_id, "finished")
        stored = work_dir / "storage" / "runs" / run_id / "telemetry.json"
        api.wait(stored.is_file, bool)
        assert failed and json.loads(stored.read_bytes())["series"]
