"""Locks that are released when their process ends: on a file by the operating system,
and in PostgreSQL by the end of a connection."""

import asyncio
import logging
import sys
import time
from pathlib import Path
from typing import IO, Any, Callable, Mapping, Optional, Sequence, Tuple

import sqlalchemy as sa
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from desflow.server.db import connection_settings, is_outage, reason_of

logger = logging.getLogger(__name__)

# The keys of the advisory locks. One server holds the first; each worker shares the
# second, which a server that runs simulations itself holds alone
SERVER_LOCK = 1_684_370_292
RUNS_LOCK = 1_684_370_293
CHECK_EVERY = 5.0
# How long PostgreSQL has to end the session of a connection that was lost
_END_WITHIN = 10.0
# PostgreSQL asks a silent connection after 30 seconds whether it is there, and gives
# it up after three questions without an answer. By default it can take 2 hours, and
# the server that replaces one on a lost machine could not start in that time
_KEEPALIVES = {
    "tcp_keepalives_idle": "30",
    "tcp_keepalives_interval": "10",
    "tcp_keepalives_count": "3",
}

_SESSION = sa.table("pg_stat_activity", sa.column("pid"), sa.column("backend_start"))
_SESSIONS = sa.select(_SESSION.c.pid, _SESSION.c.backend_start)


def take_lock(path: Path) -> Optional[IO[bytes]]:
    """Takes the lock on a file, which is made when it is missing.

    Args:
        path: The file.

    Returns:
        Optional[IO[bytes]]: The open file, which holds the lock until it is closed, or
            None when another process holds it.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    held = open(path, "a+b")  # noqa: SIM115
    try:
        if sys.platform == "win32":
            import msvcrt

            held.seek(0)
            msvcrt.locking(held.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        held.close()
        return None
    return held


class DatabaseLocks:
    """Advisory locks of PostgreSQL. They belong to one connection, which stays open.

    Args:
        url: The database's URL.
        keys: The key of each lock, and whether other processes may share it.
        listeners: What is called with the text of each notification on a channel. It
            is also called with an empty text once the connection is made again, because
            notifications can have been lost.
    """

    def __init__(
        self,
        url: str,
        keys: Sequence[Tuple[int, bool]],
        listeners: Optional[Mapping[str, Callable[[str], None]]] = None,
    ):
        # No pool: a connection that goes back to one would keep its locks
        self._engine = create_async_engine(
            url,
            poolclass=NullPool,
            isolation_level="AUTOCOMMIT",
            connect_args={**connection_settings(url), "server_settings": _KEEPALIVES},
        )
        self._keys = keys
        self._listeners = listeners or {}
        self._connection: Any = None
        # The process id and the start of the last session that asked for the locks
        self._session: Any = None

    async def take(self) -> Optional[int]:
        """Takes every lock, or none.

        Returns:
            Optional[int]: The key of a lock that another process holds, or None when
                all are taken.
        """
        await self.close()
        self._connection = await self._engine.connect()
        await self._end_last_session()
        # Known before the first lock, so the next try ends it whatever happens here
        mine = _SESSIONS.where(_SESSION.c.pid == sa.func.pg_backend_pid())
        self._session = (await self._connection.execute(mine)).one()
        for key, shared in self._keys:
            lock = (
                sa.func.pg_try_advisory_lock_shared
                if shared
                else sa.func.pg_try_advisory_lock
            )
            if not await self._connection.scalar(sa.select(lock(key))):
                await self.close()
                return key
        raw = await self._connection.get_raw_connection()
        for channel, heard in self._listeners.items():
            await raw.driver_connection.add_listener(
                channel, lambda _, __, ___, text, heard=heard: heard(text)
            )
            heard("")
        return None

    async def _end_last_session(self) -> None:
        """Ends the session that had the locks before. After a network failure
        PostgreSQL can keep it, and its locks, long after this process has given its
        connection up."""
        if self._session is None:
            return
        pid, started = self._session
        # Process ids are used again, so its start is compared too
        same = sa.and_(_SESSION.c.pid == pid, _SESSION.c.backend_start == started)
        end = sa.select(sa.func.pg_terminate_backend(_SESSION.c.pid)).where(same)
        await self._connection.execute(end)
        until = time.monotonic() + _END_WITHIN
        while time.monotonic() < until:
            if (await self._connection.execute(_SESSIONS.where(same))).first() is None:
                return
            await asyncio.sleep(0.05)

    async def hold(self, lost: Callable[[], None]) -> None:
        """Checks the locks again and again, and takes them again when the connection was
        lost. It ends when another process has taken one meanwhile.

        Args:
            lost: Called when another process has one.
        """
        while True:
            await asyncio.sleep(CHECK_EVERY)
            try:
                if self._connection is not None:
                    await self._connection.execute(sa.select(1))
                    continue
            except Exception as exc:
                logger.warning(
                    "The connection that holds the locks was lost: %s", reason_of(exc)
                )
                await self.close()
            try:
                if await self.take() is None:
                    continue
            except Exception as exc:
                if not is_outage(exc):
                    # Such as a refused password. Nothing else would report it
                    logger.error("The locks cannot be taken again: %s", reason_of(exc))
                await self.close()
                continue
            return lost()

    async def close(self) -> None:
        """Releases the locks."""
        connection, self._connection = self._connection, None
        if connection is not None:
            try:
                await connection.close()
            except Exception as exc:  # the connection is gone, and its locks with it
                logger.debug(
                    "The connection of the locks did not close: %s", reason_of(exc)
                )
