"""The server's database: its migrations, its time type and its transactions."""

import asyncio
from datetime import datetime, timedelta, timezone

import pytest

sa = pytest.importorskip("sqlalchemy")
pytest.importorskip("alembic")
pytest.importorskip("aiosqlite")

from desflow.server import db, domain  # noqa: E402
from desflow.server.config import read_settings  # noqa: E402

from server_databases import POSTGRES, new_database  # noqa: E402

AT = datetime(2026, 1, 2, 3, 4, 5, 678901, tzinfo=timezone(timedelta(hours=10)))


@pytest.fixture
def run_db(tmp_path):
    """Runs a coroutine function with a migrated database."""

    with new_database(tmp_path / "a" / "d.db") as url:
        settings = read_settings({"DESFLOW_DATABASE_URL": url})

        def run(work, migrate=True):
            async def main():
                database = db.open_database(settings.database_url)
                try:
                    if migrate:
                        await database.migrate()
                    return await work(database)
                finally:
                    await database.close()

            return asyncio.run(main())

        yield run


async def add_run(work, run_id="0" * 32, **values):
    await work.connection.execute(
        sa.insert(db.simulations).values(
            name="shop", kind="yaml", created_at=AT, updated_at=AT
        )
    )
    await work.connection.execute(
        sa.insert(db.versions).values(
            simulation="shop",
            version="v1",
            files={},
            entry_file="main.yaml",
            parse_status="pending",
            detected_at=AT,
        )
    )
    row = {
        "run_id": run_id,
        "simulation": "shop",
        "version": "v1",
        "status": "queued",
        "params": {},
        "started_by": "api",
        "one_at_a_time": False,
        "created_at": AT,
        "changes_not_stored": 0,
        "number": 1,
    }
    await work.connection.execute(sa.insert(db.runs).values(**{**row, **values}))


def test_the_migrated_schema_is_the_one_the_tables_describe(run_db):
    async def columns(database):
        def read(connection, schema=None):
            found = sa.inspect(connection)
            return {
                name: {
                    "columns": {
                        c["name"]: (str(c["type"]), c["nullable"])
                        for c in found.get_columns(name, schema)
                    },
                    "indexes": {i["name"] for i in found.get_indexes(name, schema)},
                    "keys": {
                        (tuple(k["constrained_columns"]), k["referred_table"])
                        for k in found.get_foreign_keys(name, schema)
                    },
                }
                for name in found.get_table_names(schema)
                if name != "alembic_version"
            }

        async with database.read() as connection:
            migrated = await connection.run_sync(read)
        async with database.write() as work:
            if POSTGRES:
                for text in ("CREATE SCHEMA other", "SET search_path = other"):
                    await work.connection.execute(sa.text(text))
                await work.connection.run_sync(db.metadata.create_all)
                return migrated, await work.connection.run_sync(read, "other")
        other = sa.create_engine("sqlite://")
        # Made inline, as the migration makes it on SQLite
        db.metadata.create_all(other)
        with other.connect() as connection:
            return migrated, read(connection)

    migrated, described = run_db(columns)
    # SQLite cannot add the key later, so its migration makes it inline
    described["simulations"]["keys"].add(
        (("name", "current_version"), "simulation_versions")
    )
    assert migrated == described


def test_migrating_twice_changes_nothing(run_db):
    async def again(database):
        await database.migrate()
        async with database.read() as connection:
            return (
                await connection.execute(sa.text("SELECT * FROM alembic_version"))
            ).all()

    assert run_db(again) == [("0003",)]


def test_an_older_database_gets_a_number_for_each_run(run_db):
    from desflow.server.db import _upgrade

    names = ["a", "b"]
    old = {
        "version": "v1",
        "status": "finished",
        "params": {},
        "started_by": "api",
        "one_at_a_time": False,
        "ended_at": AT,
        "changes_not_stored": 0,
    }

    async def upgrade(database):
        async with database._writes.begin() as connection:
            await connection.run_sync(_upgrade, "0001")
        async with database.write() as work:
            run = work.connection
            held = {"kind": "yaml", "created_at": AT, "updated_at": AT}
            await run.execute(
                sa.insert(db.simulations).inline(),
                [{"name": name, **held} for name in names],
            )
            version = {"version": "v1", "files": {}, "entry_file": "main.yaml"}
            version |= {"parse_status": "pending", "detected_at": AT}
            await run.execute(
                sa.insert(db.versions), [{"simulation": n, **version} for n in names]
            )
            columns = [db.runs.c[name] for name in ("run_id", "simulation", *old)]
            for at, name in enumerate(["a", "b", "a", "a"]):
                row = {**old, "simulation": name, "run_id": str(9 - at) * 32}
                row["created_at"] = AT + timedelta(hours=at)
                assert len(columns) == len(row) - 1
                await run.execute(sa.insert(db.runs).values(**row))
        await database.migrate()
        async with database.read() as connection:
            runs = await connection.execute(
                sa.select(db.runs.c.simulation, db.runs.c.number).order_by(
                    db.runs.c.created_at
                )
            )
            counts = await connection.execute(
                sa.select(db.simulations.c.run_count).order_by(db.simulations.c.name)
            )
            return runs.all(), list(counts.scalars())

    runs, counts = run_db(upgrade, migrate=False)
    assert runs == [("a", 1), ("b", 1), ("a", 2), ("a", 3)] and counts == [3, 1]


def test_a_nul_in_a_text_of_a_model_is_replaced(run_db):
    async def read(database):
        async with database.write() as work:
            await add_run(work, error="a\0b", params={"a\0": ["\0", "\\u0000"]})
        async with database.read() as connection:
            return (await connection.execute(sa.select(db.runs))).one()

    row = run_db(read)
    assert row.error == "a\ufffdb"
    assert row.params == {"a\ufffd": ["\ufffd", "\\u0000"]}


def test_only_an_error_of_the_connection_is_an_outage(run_db, tmp_path):
    assert db.is_outage(ConnectionRefusedError()) and not db.is_outage(ValueError())

    async def refused(database):
        async with database.read() as connection:
            await connection.execute(sa.text("SELECT * FROM no_such_table"))

    with pytest.raises(sa.exc.DBAPIError) as raised:
        run_db(refused)
    # SQLite has one kind of error for both, so a mistake is tried again there
    assert db.is_outage(raised.value) == (POSTGRES is None)


def test_the_stored_transitions_are_those_of_the_rules(run_db):
    async def read(database):
        async with database.read() as connection:
            return (await connection.execute(sa.select(db.run_transitions))).all()

    expected = {(old, new) for old, all_ in domain.TRANSITIONS.items() for new in all_}
    assert {tuple(row) for row in run_db(read)} == expected


def test_the_database_refuses_a_status_change_the_rules_do_not_allow(run_db):
    async def change(database):
        async with database.write() as work:
            await add_run(work)
        async with database.write() as work:
            await work.connection.execute(sa.update(db.runs).values(status="running"))

    with pytest.raises(sa.exc.DBAPIError, match="is not allowed"):
        run_db(change)


def test_a_time_is_read_back_in_utc_and_one_without_a_zone_is_refused(run_db):
    async def read(database):
        async with database.write() as work:
            await add_run(work, params={"a": None, "b": float("inf")})
        async with database.read() as connection:
            return (await connection.execute(sa.select(db.runs))).one()

    row = run_db(read)
    assert row.created_at == AT and row.created_at.tzinfo == timezone.utc
    assert row.params == {"a": None, "b": None}
    assert row.run_id == "00000000-0000-0000-0000-000000000000"

    async def naive(database):
        async with database.write() as work:
            row = sa.update(db.runs).values(started_at=datetime(2026, 1, 1))
            await work.connection.execute(row)

    with pytest.raises(sa.exc.StatementError, match="no time zone"):
        run_db(naive)


def test_two_writers_take_turns_so_no_update_is_lost(run_db):
    async def count(database):
        async with database.write() as work:
            await add_run(work)

        async def add_one():
            async with database.write() as work:
                query = sa.select(db.runs.c.changes_not_stored)
                value = (await work.connection.execute(query)).scalar_one()
                await asyncio.sleep(0)
                await work.connection.execute(
                    sa.update(db.runs).values(changes_not_stored=value + 1)
                )

        await asyncio.gather(*(add_one() for _ in range(20)))
        async with database.read() as connection:
            return (
                await connection.execute(sa.select(db.runs.c.changes_not_stored))
            ).scalar_one()

    assert run_db(count) == 20


def test_what_waits_for_the_commit_is_dropped_with_a_rollback(run_db):
    called = []

    async def work_units(database):
        async with database.write() as work:
            await add_run(work)
            work.after_commit(lambda: called.append("kept"))
            with pytest.raises(ZeroDivisionError):
                async with work.savepoint():
                    await work.connection.execute(sa.update(db.runs).values(actor="x"))
                    work.after_commit(lambda: called.append("undone part"))
                    1 / 0
            assert not called
        with pytest.raises(ZeroDivisionError):
            async with database.write() as work:
                work.after_commit(lambda: called.append("undone"))
                1 / 0
        async with database.read() as connection:
            return (await connection.execute(sa.select(db.runs.c.actor))).scalar_one()

    assert run_db(work_units) is None
    assert called == ["kept"]
