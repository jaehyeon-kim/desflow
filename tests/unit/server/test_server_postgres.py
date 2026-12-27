"""What only a server on PostgreSQL does. It runs when TEST_POSTGRES_URL is set."""

import asyncio
import contextlib

import pytest
import sqlalchemy as sa

pytest.importorskip("nicegui")

from server_databases import POSTGRES, new_database  # noqa: E402

from desflow.server import db, locks  # noqa: E402
from desflow.server.config import read_settings  # noqa: E402

pytestmark = pytest.mark.skipif(POSTGRES is None, reason="needs TEST_POSTGRES_URL")


@pytest.fixture
def url(tmp_path):
    with new_database(tmp_path / "unused.db") as given:
        yield read_settings({"DESFLOW_DATABASE_URL": given}).database_url


def test_workers_share_a_lock_that_a_server_with_its_own_runs_holds_alone(url):
    async def check():
        shared = [(locks.RUNS_LOCK, True)]
        one, two = (locks.DatabaseLocks(url, shared) for _ in range(2))
        alone = locks.DatabaseLocks(
            url, [(locks.SERVER_LOCK, False), (locks.RUNS_LOCK, False)]
        )
        assert (await one.take(), await two.take()) == (None, None)
        assert await alone.take() == locks.RUNS_LOCK
        await one.close()
        await two.close()
        assert await alone.take() is None
        assert await one.take() == locks.RUNS_LOCK
        await alone.close()

    asyncio.run(check())


def test_the_connection_of_the_locks_is_given_up_when_its_machine_is_gone(url):
    """PostgreSQL asks after 30 seconds, and three times. Its default is hours, in
    which no other server could start."""

    async def check():
        mine = locks.DatabaseLocks(url, [(locks.SERVER_LOCK, False)])
        assert await mine.take() is None
        asked = [
            await mine._connection.scalar(sa.text(f"SHOW tcp_keepalives_{name}"))
            for name in ("idle", "interval", "count")
        ]
        await mine.close()
        assert asked == ["30", "10", "3"]

    asyncio.run(check())


def test_a_lost_connection_takes_its_locks_again_or_gives_up(url, monkeypatch):
    monkeypatch.setattr(locks, "CHECK_EVERY", 0.05)

    async def check():
        import asyncpg

        keys = [(locks.SERVER_LOCK, False)]
        mine, other = (locks.DatabaseLocks(url, keys) for _ in range(2))
        assert await mine.take() is None
        lost = asyncio.Event()
        holding = asyncio.create_task(mine.hold(lost.set))
        admin = await asyncpg.connect(url.replace("+asyncpg", ""))
        # Only in this test's database, because others run at the same time
        end = (
            "SELECT pg_terminate_backend(l.pid) FROM pg_locks l "
            "JOIN pg_database d ON d.oid = l.database "
            "WHERE l.locktype = 'advisory' AND d.datname = current_database()"
        )
        await admin.execute(end)
        await asyncio.sleep(0.5)
        # It has them again, and nobody was told
        assert await other.take() == locks.SERVER_LOCK and not lost.is_set()

        taken = mine.take

        async def too_late():
            assert await other.take() is None
            return await taken()

        mine.take = too_late
        await admin.execute(end)
        await asyncio.wait_for(lost.wait(), 5)
        await asyncio.wait_for(holding, 5)
        for each in (mine, other, admin):
            await each.close()

    asyncio.run(check())


def test_the_server_creates_a_database_that_is_missing(url, tmp_path):
    from desflow.server.errors import ConfigError

    given = sa.make_url(url)
    name = f"{given.database}_new"
    missing = given.set(database=name).render_as_string(hide_password=False)

    async def check():
        database = db.open_database(missing)
        try:
            with pytest.raises(sa.exc.DBAPIError) as raised:
                await database.migrate()
            assert db.is_missing(raised.value) and not db.is_outage(raised.value)
            await database.create_missing()
            await database.create_missing()
            await database.migrate()
            assert await database.is_ready()
        finally:
            await database.close()
            await drop()
        closed = given.set(port=1).render_as_string(hide_password=False)
        nobody = db.open_database(closed)
        with pytest.raises(ConfigError, match="cannot be used"):
            await nobody.create_missing()
        await nobody.close()

    async def drop():
        admin = db.open_database(url)
        try:
            async with admin.engine.connect() as connection:
                await connection.execution_options(isolation_level="AUTOCOMMIT")
                statement = f"DROP DATABASE IF EXISTS {name} WITH (FORCE)"
                await connection.exec_driver_sql(statement)
        finally:
            await admin.close()

    asyncio.run(check())


def test_a_worker_refuses_a_database_of_a_newer_version(url):
    from desflow.server.errors import ConfigError

    async def check():
        database = db.open_database(url)
        try:
            assert not await database.is_ready()
            await database.migrate()
            async with database.write() as work:
                newer = "UPDATE alembic_version SET version_num = '9999'"
                await work.connection.exec_driver_sql(newer)
            with pytest.raises(ConfigError, match="a newer version of desflow"):
                await database.is_ready()
        finally:
            await database.close()

    asyncio.run(check())


def test_a_session_that_is_lost_while_it_takes_the_locks_is_ended(url):
    async def check():
        keys = [(locks.SERVER_LOCK, False), (locks.RUNS_LOCK, False)]
        mine = locks.DatabaseLocks(url, keys)
        close, kept = mine.close, []

        class Breaks:
            """The connection, which is lost after it has taken the first lock."""

            def __init__(self, connection):
                self._connection = connection

            def __getattr__(self, name):
                return getattr(self._connection, name)

            async def scalar(self, statement):
                await self._connection.scalar(statement)
                kept.append(self._connection)
                raise OSError("the connection was lost")

        engine = mine._engine

        class Engine:
            async def connect(self):
                return Breaks(await engine.connect())

        mine._engine = Engine()
        with pytest.raises(OSError):
            await mine.take()
        # PostgreSQL still has the session and its lock
        mine._engine, mine._connection = engine, None
        assert await mine.take() is None
        await close()
        with contextlib.suppress(Exception):
            await kept[0].close()

    asyncio.run(check())


def test_an_old_session_that_postgresql_still_has_does_not_keep_the_locks(
    url, monkeypatch
):
    """After a network failure the server gives its connection up long before
    PostgreSQL does."""
    monkeypatch.setattr(db, "STATEMENT_LIMIT", 0.5)
    monkeypatch.setattr(locks, "CHECK_EVERY", 0.1)

    async def check():
        host = sa.make_url(url)
        links, frozen = [], []

        async def pass_on(reader, writer):
            far = await asyncio.open_connection(host.host, host.port or 5432)
            links.append(far[1])
            number = len(links)

            async def pump(source, target):
                while data := await source.read(65536):
                    if number not in frozen:
                        target.write(data)
                if number not in frozen:
                    target.close()

            pumps = pump(reader, far[1]), pump(far[0], writer)
            await asyncio.gather(*pumps, return_exceptions=True)

        proxy = await asyncio.start_server(pass_on, "127.0.0.1", 0)
        port = proxy.sockets[0].getsockname()[1]
        through = host.set(host="127.0.0.1", port=port)
        keys = [(locks.SERVER_LOCK, False), (locks.RUNS_LOCK, False)]
        mine = locks.DatabaseLocks(through.render_as_string(hide_password=False), keys)
        other = locks.DatabaseLocks(url, keys)
        assert await mine.take() is None
        lost = asyncio.Event()
        holding = asyncio.create_task(mine.hold(lost.set))
        frozen.append(1)
        async with asyncio.timeout(10):
            while len(links) < 2:
                await asyncio.sleep(0.05)
        await asyncio.sleep(1)
        assert not lost.is_set() and not holding.done()
        assert await other.take() == locks.SERVER_LOCK
        holding.cancel()
        await asyncio.gather(holding, return_exceptions=True)
        await mine.close()
        await other.close()
        for link in links:
            link.close()
        proxy.close()

    asyncio.run(check())
