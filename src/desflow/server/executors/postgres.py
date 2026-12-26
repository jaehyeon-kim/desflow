"""The `postgres` executor: `desflow worker` processes run the simulations, and the server
reaches them through the tables of its PostgreSQL database."""

import asyncio
import logging
import time
from collections import OrderedDict
from datetime import datetime, timedelta
from typing import Any, Dict, List, Mapping, Optional, Tuple

import orjson
from sqlalchemy.ext.asyncio import AsyncConnection

from desflow.server import repositories, worker_tables
from desflow.server.db import Database, UnitOfWork, is_outage, reason_of, utc_now
from desflow.server.domain import ENDED
from desflow.server.live import LiveRun
from desflow.server.loops import repeat
from desflow.server.runner import KEPT_ENDED
from desflow.server.storage import RUNS, Storage

logger = logging.getLogger(__name__)

CHECK_EVERY = 5.0
CLEAN_EVERY = 60.0
# How often the messages of one run are read at most, and an answer is looked for
READ_EVERY = 0.5
_ANSWER_EVERY = 0.1
# How many runs the server holds in memory; one that is asked for again is read again
KEPT_RUNS = 50
# How long after its last read an active run counts as followed
_FOLLOWED = 60.0


def _gap(row: Mapping[str, Any], after: Mapping[str, Any]) -> bool:
    return bool(after["number"] > row["number"] + 1)


class _Seen:
    """What the server has read about one run."""

    def __init__(self) -> None:
        self.live: Optional[LiveRun] = None
        self.number = 0
        self.has_history = False
        self.read_at = 0.0
        self.lock = asyncio.Lock()


class PostgresExecutor:
    """Leaves the runs to workers.

    Args:
        database: The server's database, in PostgreSQL.
        storage: Its storage folder, which the workers share.
    """

    def __init__(self, database: Database, storage: Storage):
        self._database = database
        self._storage = storage
        self._seen: "OrderedDict[str, _Seen]" = OrderedDict()
        self._loops: List["asyncio.Task[None]"] = []
        # Since when every check has reached the database, and the last one, both by the
        # clock of the database
        self._reached_since: Optional[datetime] = None
        self._checked_at: Optional[datetime] = None

    async def start(self) -> None:
        """Ends the runs that a server without workers left as `lost`, then begins to
        look after the workers."""
        async with self._database.write() as work:
            error = "the server stopped while the run was active"
            await repositories.mark_lost(work.connection, utc_now(), error)
        self._loops = [
            asyncio.create_task(
                repeat(self._check_workers, CHECK_EVERY, "Looking after the workers")
            ),
            asyncio.create_task(
                repeat(self._clean, CLEAN_EVERY, "Deleting the messages of old runs")
            ),
        ]

    async def close(self) -> None:
        """Ends the loops. The workers and their runs go on."""
        for loop in self._loops:
            loop.cancel()
        await asyncio.gather(*self._loops, return_exceptions=True)

    async def _check_workers(self) -> None:
        """Ends the runs of workers that no longer report. While the database could not
        be reached no worker could report either, so the server waits until it has
        itself reached the database for as long as a worker may be silent. It waits again
        after its checks had a pause, as when the machine was asleep, or when the clock
        of the database was moved."""
        silent = timedelta(seconds=worker_tables.SILENT_AFTER)
        try:
            async with self._database.read() as connection:
                now = await worker_tables.database_time(connection)
            before, self._checked_at = self._checked_at, now
            if before is None or not timedelta(0) <= now - before < silent / 2:
                self._reached_since = None
            if self._reached_since is None:
                self._reached_since = now
            elif now - self._reached_since >= silent:
                async with self._database.write() as work:
                    lost = await worker_tables.end_silent_workers(
                        work.connection, utc_now()
                    )
                if lost:
                    logger.warning(
                        "%d runs of silent workers are marked as lost.", lost
                    )
        except Exception:
            self._reached_since = None
            raise

    async def _clean(self) -> None:
        async with self._database.write() as work:
            await worker_tables.delete_old_messages(work.connection, KEPT_ENDED)

    async def submit(self, work: UnitOfWork) -> None:
        """Has the workers look for queued runs once the unit of work is committed.

        Args:
            work: The unit of work that adds a run or ends one.
        """
        await worker_tables.notify(work.connection, worker_tables.RUNS_CHANNEL)

    async def stop(self, work: UnitOfWork, run_id: str) -> None:
        """Has the run's worker look at its status once the unit of work is committed.

        Args:
            work: The unit of work that set its status to `stopping`.
            run_id: The run.
        """
        channel = worker_tables.COMMANDS_CHANNEL
        await worker_tables.notify(work.connection, channel, run_id)

    async def change(
        self,
        run_id: str,
        values: List[Tuple[str, Any]],
        actor: Optional[str],
        reason: Optional[str],
        wait: float,
    ) -> Dict[str, Any]:
        """Changes parameters of a run; `Executor.change` says how it answers.

        Args:
            run_id: The run.
            values: The new value of each path, in their order.
            actor: Who asked for it.
            reason: Why.
            wait: How many seconds to wait for the run's answers.
        """
        async with self._database.write() as work:
            run = await repositories.get_run(work.connection, run_id, lock=True)
            if run is None or run["status"] not in ("starting", "running"):
                return {"applied": {}, "rejected": {}, "pending": [], "ended": True}
            request_id = await worker_tables.add_request(
                work.connection,
                run_id,
                {"values": values, "actor": actor, "reason": reason},
                utc_now(),
            )
            channel = worker_tables.COMMANDS_CHANNEL
            await worker_tables.notify(work.connection, channel, run_id)
        until = time.monotonic() + wait
        while time.monotonic() < until:
            await asyncio.sleep(_ANSWER_EVERY)
            async with self._database.read() as connection:
                result = await worker_tables.request_result(connection, request_id)
            if result is not None:
                return result
        pending = [path for path, _ in values]
        return {"applied": {}, "rejected": {}, "pending": pending, "ended": False}

    async def command(
        self, work: UnitOfWork, run_id: str, command: Dict[str, Any]
    ) -> None:
        """Has the run's worker send a command to the run of an evaluation once the unit
        of work is committed.

        Args:
            work: The unit of work that gave the command its number.
            run_id: The run.
            command: The command.
        """
        await worker_tables.add_request(
            work.connection, run_id, {"command": command}, utc_now()
        )
        channel = worker_tables.COMMANDS_CHANNEL
        await worker_tables.notify(work.connection, channel, run_id)

    async def live(self, run_id: str) -> Optional[LiveRun]:
        """What the run's worker has written about it, or None when that is deleted. The
        same object is brought up to date at the next call.

        Args:
            run_id: The run.
        """
        seen = self._seen.setdefault(run_id, _Seen())
        self._seen.move_to_end(run_id)
        async with seen.lock:
            fresh = time.monotonic() - seen.read_at < READ_EVERY
            if seen.live is None or not (seen.live.ended or fresh):
                try:
                    await self._read(run_id, seen)
                except Exception as exc:
                    if seen.live is None or not is_outage(exc):
                        raise
                finally:
                    # Also when the caller has given up
                    if seen.live is None:
                        self._seen.pop(run_id, None)
                seen.read_at = time.monotonic()
        self._drop_old()
        return seen.live

    def _drop_old(self) -> None:
        """Drops the runs that were asked for longest ago. An active run that somebody
        follows stays, because it would be read from its start each time."""
        now = time.monotonic()
        for run_id, one in list(self._seen.items()):
            if len(self._seen) <= KEPT_RUNS:
                return
            followed = now - one.read_at < _FOLLOWED
            if one.live is not None and (one.live.ended or not followed):
                del self._seen[run_id]

    async def _read(self, run_id: str, seen: _Seen) -> None:
        async with self._database.read() as connection:
            # The status first: the last rows are committed together with the end
            run = await repositories.get_run(connection, run_id)
            if run is None or run["status"] == "queued":
                return
            rows = await worker_tables.messages_after(connection, run_id, seen.number)
            missed = bool(rows) and rows[-1]["number"] > seen.number + len(rows)
            if seen.live is not None and (missed or not seen.has_history):
                # Rows were deleted before the server had read them, or the storage
                # could not be read
                seen.live, seen.number, seen.has_history = None, 0, False
                rows = await worker_tables.messages_after(connection, run_id, 0)
        if seen.live is None and not rows and run["status"] in ENDED:
            return
        live = seen.live or LiveRun()
        if not seen.has_history:
            seen.has_history = await self._read_history(run_id, live)
        # Rows are missing before the row that is as far from the last one in its number
        # as in its place, and the stored history covers what they held
        whole = next(
            (i for i in range(len(rows) - 1, 0, -1) if _gap(rows[i - 1], rows[i])), 0
        )
        for i, row in enumerate(rows):
            live.take_row(row["content"], history=i >= whole)
            seen.number = row["number"]
        if run["status"] in ENDED:
            live.end(run["status"], run["error"])
        seen.live = live

    async def _read_history(self, run_id: str, live: LiveRun) -> bool:
        """Reads the history that the worker stores each minute, which the rows go on
        from."""
        key = f"{RUNS}/{run_id}/telemetry.json"
        try:
            data = await asyncio.to_thread(self._storage.read, key)
        except Exception as exc:
            logger.warning(
                "Run %s: its history cannot be read: %s", run_id, reason_of(exc)
            )
            return False
        if data:
            live.take({"type": "history", **orjson.loads(data)})
        return True

    async def capacity(self, connection: AsyncConnection) -> Tuple[Optional[int], int]:
        """How many workers are alive, and how many runs they can have at once.

        Args:
            connection: A connection to the database.
        """
        return await worker_tables.worker_capacity(connection)
