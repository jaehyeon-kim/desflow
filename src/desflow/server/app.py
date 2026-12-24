"""Builds the server's web app and runs it."""

import asyncio
import contextlib
import logging
import os
from typing import Any, AsyncIterator, List

from fastapi import FastAPI
from starlette.middleware.trustedhost import TrustedHostMiddleware

from desflow import __version__
from desflow.server.api import add_api
from desflow.server.config import DEFAULT_PASSWORD, LOCAL_HOST, Settings
from desflow.server.context import Server
from desflow.server.db import open_database
from desflow.server.errors import ConfigError
from desflow.server.executors.local import LocalExecutor
from desflow.server.locks import take_lock
from desflow.server.loops import repeat
from desflow.server.loops.failures import NOTICE_EVERY, FailureNotices
from desflow.server.loops.file_sync import SYNC_EVERY, FileSync
from desflow.server.loops.scheduler import SCHEDULE_EVERY, start_due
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
        ConfigError: If another server uses the same database, or the storage folder
            cannot be opened.
    """
    # The logs, the uploaded code and the values of runs are for this user only
    settings.work_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    held = take_lock(settings.lock_file)
    if held is None:
        raise ConfigError(
            f"another desflow server uses this database (it holds {settings.lock_file})"
        )
    try:
        storage = open_storage(settings)
    except ConfigError:
        held.close()
        raise
    database = open_database(settings.database_url)
    server = Server(
        settings=settings,
        database=database,
        storage=storage,
        executor=LocalExecutor(settings, database, storage),
        files=FileSync(settings, database, storage),
    )
    app = FastAPI(
        title="desflow",
        version=__version__,
        lifespan=lambda _: _running(server, held),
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
    return app


@contextlib.asynccontextmanager
async def _running(server: Server, held: Any) -> AsyncIterator[None]:
    """Starts the parts, and stops every one of them, also when one fails to stop."""
    settings, database = server.settings, server.database
    loops: List["asyncio.Task[None]"] = []
    try:
        await database.migrate()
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
        if settings.failure_url is not None:
            notices = FailureNotices(settings.failure_url, database)
            loops.append(
                asyncio.create_task(
                    repeat(notices.send_new, NOTICE_EVERY, "Sending failure notices")
                )
            )
        yield
    finally:
        for loop in loops:
            loop.cancel()
        await asyncio.gather(*loops, return_exceptions=True)
        try:
            await server.files.close()
        finally:
            try:
                await server.executor.close()
            finally:
                await database.close()
                held.close()


def _open_standard_files() -> None:
    """Opens the input and outputs that whoever started the server has closed. The
    next file opened would otherwise take the place of one, and a run writes its log
    there."""
    for descriptor in range(3):
        try:
            os.fstat(descriptor)
        except OSError:
            os.set_inheritable(os.open(os.devnull, os.O_RDWR), True)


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

    _open_standard_files()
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
    with contextlib.suppress(KeyboardInterrupt):
        web.run()
    if not web.started:
        raise ConfigError("the server did not start; the lines above say why")
