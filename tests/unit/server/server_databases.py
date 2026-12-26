"""The database of each server test: a new SQLite file, or a new PostgreSQL database when
TEST_POSTGRES_URL names a server, on which the same tests then run."""

import asyncio
import contextlib
import os
import uuid
from urllib.parse import urlsplit

POSTGRES = os.environ.get("TEST_POSTGRES_URL")


def _execute(statement):
    import asyncpg

    async def run():
        connection = await asyncpg.connect(POSTGRES)
        try:
            await connection.execute(statement)
        finally:
            await connection.close()

    asyncio.run(run())


@contextlib.contextmanager
def new_database(sqlite_file):
    """The URL of an empty database, which is dropped at the end."""
    if POSTGRES is None:
        yield f"sqlite:///{sqlite_file}"
        return
    name = f"desflow_{uuid.uuid4().hex}"
    _execute(f"CREATE DATABASE {name}")
    try:
        yield urlsplit(POSTGRES)._replace(path=f"/{name}").geturl()
    finally:
        _execute(f"DROP DATABASE {name} WITH (FORCE)")


def execute(url, statement):
    """Runs one statement on a database that a server uses, and gives its rows."""
    from desflow.server.config import read_settings
    from desflow.server.db import open_database

    async def run():
        settings = read_settings({"DESFLOW_DATABASE_URL": url})
        database = open_database(settings.database_url)
        try:
            async with database.write() as work:
                result = await work.connection.execute(statement)
                return result.all() if result.returns_rows else []
        finally:
            await database.close()

    return asyncio.run(run())
