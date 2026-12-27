"""Builds the server's web app and runs it."""

import asyncio
import contextlib
import logging
import signal
from typing import IO, Any, AsyncIterator, List, Optional

from fastapi import FastAPI
from starlette.middleware.trustedhost import TrustedHostMiddleware

from desflow import __version__
from desflow.server.api import AllowedSites, add_api
from desflow.server.config import DEFAULT_PASSWORD, LOCAL_HOST, Settings
from desflow.server.context import Server
from desflow.server.db import open_database
from desflow.server.errors import ConfigError
from desflow.server.evaluations import SETTLE_EVERY, settle
from desflow.server.executors.local import LocalExecutor
from desflow.server.executors.postgres import PostgresExecutor
from desflow.server.kept_secrets import Secrets
from desflow.server.locks import (
    RUNS_LOCK,
    SERVER_LOCK,
    DatabaseLocks,
    take_lock,
)
from desflow.server.loops import repeat
from desflow.server.loops.failures import NOTICE_EVERY, FailureNotices
from desflow.server.loops.file_sync import SYNC_EVERY, FileSync
from desflow.server.loops.scheduler import SCHEDULE_EVERY, start_due
from desflow.server.mcp import Endpoint, add_mcp, make_endpoints, running
from desflow.server.metrics import LOOK_EVERY, open_metrics, service_instance
from desflow.server.runner import open_standard_files
from desflow.server.storage import open_storage

logger = logging.getLogger(__name__)

# How long a stopping server waits for open requests, such as a stream, before it stops
# the runs
_REQUESTS_WAIT = 2


def create_app(settings: Settings) -> FastAPI:
    """The web app with the server behind it, which starts and stops with the app.

    Args:
        settings: The server's settings.

    Returns:
        FastAPI: The app, with the `Server` as its `state.server`.

    Raises:
        ConfigError: If another server uses the same SQLite file, or the storage folder
            cannot be opened, or the settings for the secrets are wrong.
    """
    # The logs, the uploaded code and the values of runs are for this user only
    settings.work_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    held = _take_file(settings)
    try:
        storage = open_storage(settings)
        database = open_database(settings.database_url)
        secrets = Secrets(settings, database)
    except ConfigError:
        if held is not None:
            held.close()
        raise
    server = Server(
        settings=settings,
        database=database,
        storage=storage,
        executor=(
            LocalExecutor(settings, database, storage, secrets)
            if settings.executor == "local"
            else PostgresExecutor(database, storage)
        ),
        files=FileSync(settings, database, storage, secrets),
        secrets=secrets,
    )
    endpoints = make_endpoints(server)
    app = FastAPI(
        title="desflow",
        version=__version__,
        lifespan=lambda _: _running(server, held, endpoints),
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
    )
    app.state.server = server
    public_login = settings.host == LOCAL_HOST and settings.password == DEFAULT_PASSWORD
    if settings.auth == "none" or public_login:
        # Without a login, or with the one everybody knows, a web page could otherwise
        # reach the server through a domain name that points at this machine
        app.add_middleware(
            TrustedHostMiddleware, allowed_hosts=["localhost", LOCAL_HOST]
        )
    add_api(app)
    add_mcp(app, endpoints)
    if settings.allowed_origins:
        app.add_middleware(AllowedSites, origins=settings.allowed_origins)
    return app


def _take_file(settings: Settings) -> Optional[IO[bytes]]:
    """The lock on the file beside a SQLite database, or None with PostgreSQL."""
    if settings.lock_file is None:
        return None
    held = take_lock(settings.lock_file)
    if held is None:
        raise ConfigError(
            f"another desflow server uses this database (it holds {settings.lock_file})"
        )
    return held


async def _take_locks(settings: Settings) -> Optional[DatabaseLocks]:
    """The locks of a server in PostgreSQL, or None with SQLite."""
    if settings.lock_file is not None:
        return None
    keys = [(SERVER_LOCK, False)]
    if settings.executor == "local":
        keys.append((RUNS_LOCK, False))
    locks = DatabaseLocks(settings.database_url, keys)
    taken = await locks.take()
    if taken == SERVER_LOCK:
        raise ConfigError("another desflow server uses this database")
    if taken is not None:
        raise ConfigError(
            "a desflow worker uses this database, so the server does not run the "
            "simulations itself. Set DESFLOW_EXECUTOR=postgres, or stop the workers"
        )
    return locks


def _stop() -> None:
    """Stops the server as Ctrl+C does."""
    logger.error(
        "Another desflow server, or a worker, has taken the database, so this server "
        "stops."
    )
    signal.raise_signal(signal.SIGINT)


@contextlib.asynccontextmanager
async def _running(
    server: Server, held: Optional[IO[bytes]], endpoints: List[Endpoint]
) -> AsyncIterator[None]:
    """Starts the parts, and stops every one of them, also when one fails to stop."""
    settings, database = server.settings, server.database
    loops: List["asyncio.Task[None]"] = []
    locks = metrics = None
    try:
        if database.is_postgres:
            await database.create_missing()
        locks = await _take_locks(settings)
        if locks is not None:
            loops.append(asyncio.create_task(locks.hold(_stop)))
        await database.migrate()
        await server.secrets.start()
        await server.files.start()
        await server.executor.start()
        loops.append(
            asyncio.create_task(
                repeat(server.files.sync, SYNC_EVERY, "Reading the simulations")
            )
        )
        loops.append(
            asyncio.create_task(
                repeat(
                    lambda: start_due(server), SCHEDULE_EVERY, "Starting due schedules"
                )
            )
        )
        loops.append(
            asyncio.create_task(
                repeat(
                    lambda: settle(server), SETTLE_EVERY, "Looking at the evaluations"
                )
            )
        )
        if settings.failure_url is not None:
            notices = FailureNotices(settings.failure_url, database)
            loops.append(
                asyncio.create_task(
                    repeat(notices.send_new, NOTICE_EVERY, "Sending failure notices")
                )
            )
        executor = server.executor
        metrics = open_metrics(
            settings,
            "desflow-server",
            service_instance(settings),
            executor if isinstance(executor, LocalExecutor) else None,
            server,
        )
        if metrics is not None:
            loops.append(
                asyncio.create_task(
                    repeat(metrics.look, LOOK_EVERY, "Reading the metrics")
                )
            )
        async with running(endpoints):
            yield
    finally:
        ending = [*loops, *server.evaluation_calls]
        for task in ending:
            task.cancel()
        await asyncio.gather(*ending, return_exceptions=True)
        try:
            await server.files.close()
        finally:
            try:
                await server.executor.close()
            finally:
                if metrics is not None:
                    await metrics.close()
                await database.close()
                if locks is not None:
                    await locks.close()
                if held is not None:
                    held.close()


def serve(settings: Settings) -> None:
    """Runs the server until it is stopped.

    Args:
        settings: The server's settings.

    Raises:
        ConfigError: If the server cannot start with these settings.
    """
    import uvicorn

    class Web(uvicorn.Server):
        """A server that goes on stopping its runs when Ctrl+C is pressed again.
        uvicorn's own would leave at once, and the runs would lose records."""

        def handle_exit(self, sig: int, frame: Any) -> None:
            if self.should_exit:
                logger.info("The server is stopping; it waits for its runs to end.")
            else:
                super().handle_exit(sig, frame)

    from desflow.server.ui import add_ui

    open_standard_files()
    app = create_app(settings)
    add_ui(app)
    logging.getLogger("alembic").setLevel(logging.WARNING)
    config = uvicorn.Config(
        app,
        host=settings.host,
        port=settings.port,
        # The command has set up the logs; a page asks for data every second, so each
        # request is not one
        log_config=None,
        access_log=False,
        timeout_graceful_shutdown=_REQUESTS_WAIT,
    )
    web = Web(config)
    try:
        web.run()
    except (KeyboardInterrupt, SystemExit) as exc:
        # uvicorn has logged why when it did not start
        logger.debug("uvicorn ended with %r", exc)
    if not web.started:
        raise ConfigError("the server did not start; the lines above say why")
