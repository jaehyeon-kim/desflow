"""The server's database: its migrations, its time type and its transactions."""

import asyncio
from datetime import datetime, timedelta, timezone

import pytest

sa = pytest.importorskip("sqlalchemy")
pytest.importorskip("alembic")
pytest.importorskip("aiosqlite")

from desflow.server import db, domain  # noqa: E402

AT = datetime(2026, 1, 2, 3, 4, 5, 678901, tzinfo=timezone(timedelta(hours=10)))


@pytest.fixture
def run_db(tmp_path):
    """Runs a coroutine function with a migrated database."""

    def run(work):
        async def main():
            database = db.open_database(
                f"sqlite+aiosqlite:///{tmp_path / 'a' / 'd.db'}"
            )
            try:
                await database.migrate()
                return await work(database)
            finally:
                await database.close()

        return asyncio.run(main())

    return run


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
    }
    await work.connection.execute(sa.insert(db.runs).values(**{**row, **values}))


def test_the_migrated_schema_is_the_one_the_tables_describe(run_db):
    async def columns(database):
        def read(connection):
            found = sa.inspect(connection)
            return {
                name: {
                    "columns": {
                        c["name"]: (str(c["type"]), c["nullable"])
                        for c in found.get_columns(name)
                    },
                    "indexes": {i["name"] for i in found.get_indexes(name)},
                    "keys": {
                        (tuple(k["constrained_columns"]), k["referred_table"])
                        for k in found.get_foreign_keys(name)
                    },
                }
                for name in found.get_table_names()
                if name != "alembic_version"
            }

        async with database.read() as connection:
            migrated = await connection.run_sync(read)
        other = sa.create_engine("sqlite://")
        # Made inline, as the migration makes it on SQLite
        db.metadata.create_all(other)
        with other.connect() as connection:
            described = read(connection)
        return migrated, described

    migrated, described = run_db(columns)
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

    assert run_db(again) == [("0001",)]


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

    with pytest.raises(sa.exc.IntegrityError, match="status change is not allowed"):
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
