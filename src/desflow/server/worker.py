"""`desflow worker`: takes queued runs from the PostgreSQL database of a server that runs
none itself, and runs them on this machine."""

import asyncio
import contextlib
import hashlib
import logging
import os
import signal
import socket
import time
import uuid
from pathlib import Path
from typing import Any, AsyncIterator, Dict, List, Optional, Set, Tuple

from desflow.server import repositories, worker_tables
from desflow.server.child import LOG_FILE
from desflow.server.config import Settings
from desflow.server.db import (
    Database,
    UnitOfWork,
    is_missing,
    is_outage,
    reason_of,
    open_database,
    patient,
    utc_now,
)
from desflow.server.errors import ConfigError
from desflow.server.kept_secrets import Secrets
from desflow.server.live import OutgoingRun
from desflow.server.locks import RUNS_LOCK, DatabaseLocks, take_lock
from desflow.server.loops import repeat
from desflow.server.metrics import LOOK_EVERY, Metrics, open_metrics
from desflow.server.runner import (
    LOG_LINES,
    Runner,
    last_lines,
    open_standard_files,
)
from desflow.server.storage import RUNS, Storage, open_storage
from desflow.server.supervisor import Child, answers_so_far

logger = logging.getLogger(__name__)

# The bytes of the newest part of a log that the server can read during the run
_LOG_PART = 1024 * 1024
# How often a worker reports, and looks for what a lost notification would have told it
REPORT_EVERY = 5.0
WRITE_EVERY = 1.0
LOG_EVERY = 5.0
# How long the last lines of a log may be together
_LOG_CHARACTERS = 100_000
# How soon a run whose schedule was in use is tried again
_AGAIN_AFTER = 0.2
_LOOK_EVERY = 2.0
# Longer than PostgreSQL needs to give up a silent connection (`locks.py`)
_SESSION_ENDS_WITHIN = 90.0


class Worker(Runner):
    """Runs simulations for a server that uses the same database and storage.

    Args:
        settings: The settings, read as the server reads them.
        database: The database.
        storage: The storage folder.
        secrets: The secrets of the simulations.
        worker_id: The worker's id, which stays the same when it is started again.
    """

    parent = "worker"

    def __init__(
        self,
        settings: Settings,
        database: Database,
        storage: Storage,
        secrets: Secrets,
        worker_id: str,
    ):
        super().__init__(settings, database, storage, secrets)
        self.worker_id = worker_id
        self._started_at = utc_now()
        self._look = asyncio.Event()
        self._outgoing: Dict[str, OutgoingRun] = {}
        # The run and the task of each change request that waits for its answer
        self._answering: Dict[int, Tuple[str, "asyncio.Task[None]"]] = {}
        # The requests answered since the open ones were last read
        self._answered: Set[int] = set()
        # The size of each run's log when its last lines were sent
        self._logs: Dict[str, int] = {}
        self._stored_logs: Dict[str, int] = {}
        self._reports: List["asyncio.Task[None]"] = []
        self._metrics: Optional[Metrics] = None

    async def start(self) -> None:
        """Ends the runs it had before it was started again as `lost`, then begins to
        report and to take runs."""
        await self._report()
        await super().start()
        self._reports = [
            asyncio.create_task(self._report_loop()),
            asyncio.create_task(
                repeat(self._write_messages, WRITE_EVERY, "Writing what the runs send")
            ),
            asyncio.create_task(
                repeat(self._send_logs, LOG_EVERY, "Reading the logs of the runs")
            ),
        ]
        self._metrics = open_metrics(self._settings, "desflow-worker", self._id, self)
        if self._metrics is not None:
            look = repeat(self._metrics.look, LOOK_EVERY, "Reading the metrics")
            self._reports.append(asyncio.create_task(look))

    async def close(self) -> None:
        """Stops every run and waits for it. The worker reports until they have ended,
        because the server would mark them as lost otherwise."""
        await super().close()
        for loop in self._reports:
            loop.cancel()
        await asyncio.gather(*self._reports, return_exceptions=True)
        if self._metrics is not None:
            await self._metrics.close()
        try:
            async with self._database.write() as work:
                connection = work.connection
                if not await worker_tables.runs_of_worker(connection, self._id):
                    await worker_tables.remove_worker(connection, self._id)
        except Exception as exc:
            logger.warning(
                "The worker is not removed from the database: %s", reason_of(exc)
            )

    @property
    def _id(self) -> str:
        assert self.worker_id is not None  # set when it is made
        return self.worker_id

    # What it is told

    def runs_queued(self, text: str = "") -> None:
        """Looks for queued runs, after a notification.

        Args:
            text: What the notification holds, which is nothing.
        """
        self._wake.set()

    def told(self, run_id: str = "") -> None:
        """Looks at the stops and changes of its runs, after a notification.

        Args:
            run_id: The run it is about, or an empty text for all.
        """
        if not run_id or run_id in self._children:
            self._look.set()

    async def _report_loop(self) -> None:
        failed = False
        while True:
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(
                    self._look.wait(), 1.0 if failed else REPORT_EVERY
                )
            self._look.clear()
            try:
                await self._report()
                failed = False
            except Exception as exc:
                if not failed:
                    logger.warning("The worker cannot report: %s", reason_of(exc))
                failed = True
            self._wake.set()

    async def _report(self) -> None:
        """Says that the worker is alive, and compares its runs with the database."""
        async with self._database.write() as work:
            connection = work.connection
            values = {
                "worker_id": self._id,
                "host": socket.gethostname(),
                "pid": os.getpid(),
                "max_runs": self._settings.max_runs,
                "started_at": self._started_at,
            }
            await worker_tables.report_worker(connection, values)
            active = await worker_tables.runs_of_worker(connection, self._id)
            await self._end_unknown(work, active)
            mine = [run_id for run_id in active if run_id in self._children]
            self._answered.clear()
            requests = await worker_tables.open_requests(connection, mine)
        for run_id, child in list(self._children.items()):
            if run_id not in active:
                if child.launched and not child.ended:
                    await child.disown()
            elif active[run_id] == "stopping" and not child.stopping:
                child.live.add_status("stopping")
                await child.stop()
        for request in requests:
            key, asked = request["request_id"], request["payload"]
            holder = self._children.get(request["run_id"])
            if holder is None or key in self._answering or key in self._answered:
                continue
            answers: Dict[str, Any] = {}
            if "command" in asked:
                # Its answer is the evaluation's observation
                holder.send(asked["command"])
            else:
                answers = await holder.change(
                    [(path, value) for path, value in asked["values"]],
                    asked["actor"],
                    asked["reason"],
                )
            task = asyncio.create_task(self._answer(key, answers))
            self._answering[key] = holder.run_id, task

    async def _end_unknown(self, work: UnitOfWork, active: Dict[str, str]) -> None:
        """Ends the active runs that the database says it has and that it does not
        know. A claim whose commit was never confirmed can leave one."""
        unknown = [run_id for run_id in active if run_id not in self._children]
        error = (
            "the worker lost the run while the database could not be used"
            if self._reports
            else "the worker stopped while the run was active"
        )
        values = {"status": "lost", "ended_at": utc_now(), "error": error}
        for run_id in unknown:
            await repositories.update_held(work.connection, run_id, self._id, values)
        if unknown:
            await worker_tables.end_requests(work.connection, unknown)
            await worker_tables.notify(work.connection, worker_tables.RUNS_CHANNEL)
            logger.warning("%d runs are marked as lost.", len(unknown))

    async def _answer(self, request_id: int, answers: Any) -> None:
        """Stores what a run answers to a change."""

        async def store() -> None:
            async with self._database.write() as work:
                await worker_tables.answer_request(work.connection, request_id, result)

        try:
            if answers:
                await asyncio.wait(answers.values())
            result = answers_so_far(answers)
            await patient(store, "The answer to a change")
        except Exception:
            logger.exception("The answer to a change could not be stored")
        finally:
            self._answered.add(request_id)
            del self._answering[request_id]

    # Its runs

    async def _claimed(self, connection: Any) -> Optional[Dict[str, Any]]:
        # Each report ends such a run, with the changes that wait for it
        self._unconfirmed.clear()
        return None

    async def _next(self, connection: Any) -> Optional[Dict[str, Any]]:
        if not await worker_tables.hold_worker(connection, self._id):
            # The server has ended the runs of this worker, which was silent. It would
            # not see a run taken now, so the worker reports first
            self._look.set()
            return None
        run, again = await worker_tables.take_queued(connection)
        if again:
            asyncio.get_running_loop().call_later(_AGAIN_AFTER, self._wake.set)
        return run

    def _new_child(self, run_id: str) -> Child:
        live = self._outgoing[run_id] = OutgoingRun()
        return Child(run_id, self._database, live, self._id)

    async def _store_end(self, child: Child, error: Optional[str]) -> None:
        # The process has ended, so each change that waited has its answer by now
        waiting = [
            task for run_id, task in self._answering.values() if run_id == child.run_id
        ]
        if waiting:
            await asyncio.wait(waiting)
        try:
            await self._send_log(child.run_id)
        except OSError as exc:  # its end matters more
            logger.warning("Run %s: its log could not be read: %s", child.run_id, exc)
        await super()._store_end(child, error)

    async def _with_end(self, work: UnitOfWork, run_id: str) -> None:
        """Stores the last messages with the end, so whoever sees the end has them, and
        has the workers look for a run that can start now."""
        rows = [(run_id, *row) for row in self._outgoing[run_id].unsent()]
        await worker_tables.add_messages(work.connection, rows)
        await worker_tables.end_requests(work.connection, [run_id])
        await worker_tables.notify(work.connection, worker_tables.RUNS_CHANNEL)

    def _forget(self, run_id: str) -> None:
        super()._forget(run_id)
        self._outgoing.pop(run_id, None)

    def _retire(self, run_id: str) -> None:
        super()._retire(run_id)
        self._outgoing.pop(run_id)
        self._logs.pop(run_id, None)
        self._stored_logs.pop(run_id, None)

    # What the server shows of them

    async def _write_messages(self) -> None:
        """Writes the messages of every run, and deletes the rows nobody needs."""
        sent = {
            run_id: rows
            for run_id, live in self._outgoing.items()
            if not self._children[run_id].disowned
            and not live.ended
            and (rows := live.unsent())
        }
        old = {
            run_id: numbers
            for run_id, live in self._outgoing.items()
            if (numbers := live.not_needed())
        }
        if not sent and not old:
            return
        async with self._database.write() as work:
            for run_id, rows in sent.items():
                await worker_tables.add_messages(
                    work.connection, [(run_id, *row) for row in rows]
                )
            for run_id, numbers in old.items():
                await worker_tables.delete_messages(work.connection, run_id, numbers)
        for run_id, rows in sent.items():
            if run_id in self._outgoing:
                self._outgoing[run_id].sent(rows[-1][0])

    async def _send_logs(self) -> None:
        for run_id in list(self._outgoing):
            await self._send_log(run_id)

    async def _send_log(self, run_id: str) -> None:
        """Sends the last lines of a run's log to the server when it has grown."""
        log = self.work_dir(run_id) / LOG_FILE
        size = log.stat().st_size if log.is_file() else 0
        live = self._outgoing.get(run_id)
        if live is None or size == self._logs.get(run_id, 0):
            return
        self._logs[run_id] = size
        lines = await asyncio.to_thread(last_lines, log, LOG_LINES)
        text = "\n".join(lines)[-_LOG_CHARACTERS:]
        live.take({"type": "log", "lines": text.split("\n")})

    def _store_history(self, child: Child) -> None:
        """Stores the history and the newest part of the log, which the server reads
        from there. The whole log is stored at the end of the run."""
        super()._store_history(child)
        log = self.work_dir(child.run_id) / LOG_FILE
        size = log.stat().st_size if log.is_file() else 0
        if size == self._stored_logs.get(child.run_id, 0):
            return
        with open(log, "rb") as text:
            text.seek(max(0, size - _LOG_PART))
            part = text.read(_LOG_PART)
        if size > _LOG_PART:
            note = b"The older lines are stored when the run ends.\n"
            part = note + part[part.find(b"\n") + 1 :]
        self._storage.write(f"{RUNS}/{child.run_id}/{LOG_FILE}", part)
        self._stored_logs[child.run_id] = size


def _worker_id(work_dir: Path) -> str:
    """The id kept in the work folder, so a worker that is started again knows which
    runs were its own."""
    path = work_dir / "worker-id"
    if path.is_file() and (kept := path.read_text(encoding="utf-8").strip()):
        return kept
    made = f"{socket.gethostname()}-{uuid.uuid4().hex[:8]}"
    path.write_text(made, encoding="utf-8")
    return made


def _key_of(worker_id: str) -> int:
    """The key of the lock that the worker with this id holds."""
    digest = hashlib.sha256(f"desflow worker {worker_id}".encode()).digest()
    return int.from_bytes(digest[:8], "big", signed=True)


@contextlib.asynccontextmanager
async def running_worker(
    settings: Settings, stop: asyncio.Event
) -> AsyncIterator[Optional[Worker]]:
    """A worker that takes runs until the block ends, which then stops its runs.

    Args:
        settings: The settings, with the `postgres` executor.
        stop: Set by the caller to end the wait for the server's database, after which
            the block gets None, and by the worker when it cannot go on.

    Raises:
        ConfigError: If another worker uses the same work folder, the server runs the
            simulations itself, or it has another version.
    """
    settings.work_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    held = take_lock(settings.work_dir / "worker.lock")
    if held is None:
        raise ConfigError(
            f"another desflow worker uses {settings.work_dir}. Give each worker on a "
            f"machine its own DESFLOW_WORK_DIR"
        )
    with held:
        storage = await asyncio.to_thread(open_storage, settings)
        database = open_database(settings.database_url)
        secrets = Secrets(settings, database)
        worker_id = _worker_id(settings.work_dir)
        worker = Worker(settings, database, storage, secrets, worker_id)
        locks = DatabaseLocks(
            settings.database_url,
            [(RUNS_LOCK, True), (_key_of(worker_id), False)],
            {
                worker_tables.RUNS_CHANNEL: worker.runs_queued,
                worker_tables.COMMANDS_CHANNEL: worker.told,
            },
        )
        holding: Optional["asyncio.Task[None]"] = None
        try:
            if not await _begin(database, locks, stop):
                yield None
                return

            def lost() -> None:
                logger.error(
                    "A desflow server now runs the simulations itself, or another worker "
                    "has the id %s.",
                    worker_id,
                )
                stop.set()

            holding = asyncio.create_task(locks.hold(lost))
            await worker.start()
            try:
                yield worker
            finally:
                await worker.close()
        finally:
            if holding is not None:
                holding.cancel()
                await asyncio.gather(holding, return_exceptions=True)
            await locks.close()
            await database.close()


async def _begin(database: Database, locks: DatabaseLocks, stop: asyncio.Event) -> bool:
    """Waits until the server has prepared the database, and takes the lock that the
    workers share. It gives False when the worker is stopped meanwhile."""
    told = False
    # PostgreSQL can keep the session of this worker's last process for a while after
    # its machine was lost
    refused_from = time.monotonic() + _SESSION_ENDS_WITHIN
    while not stop.is_set():
        try:
            if await database.is_ready():
                held = await locks.take()
                if held is None:
                    return True
                if held == RUNS_LOCK:
                    raise ConfigError(
                        "the desflow server of this database runs the simulations "
                        "itself. Start it with DESFLOW_EXECUTOR=postgres"
                    )
                if time.monotonic() > refused_from:
                    raise ConfigError(
                        "another desflow worker has the same id, because its work folder "
                        "is a copy of this one. Delete the file worker-id in one of them"
                    )
                why = "another worker has the same id"
            else:
                why = "the server has not prepared it yet"
        except Exception as exc:
            if not (is_outage(exc) or is_missing(exc)):
                raise
            why = reason_of(exc)
        if not told:
            logger.info("Waiting for the database: %s", why)
        told = True
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(stop.wait(), _LOOK_EVERY)
    return False


def work(settings: Settings) -> None:
    """Runs a worker until it is stopped, with Ctrl+C or the signal TERM.

    Args:
        settings: The settings, with the `postgres` executor.

    Raises:
        ConfigError: If the worker cannot start with these settings.
    """

    async def run() -> None:
        stop, loop = asyncio.Event(), asyncio.get_running_loop()

        def asked(*_: Any) -> None:
            loop.call_soon_threadsafe(stop.set)

        for name in (signal.SIGINT, signal.SIGTERM):
            signal.signal(name, asked)
        async with running_worker(settings, stop) as worker:
            if worker is not None:
                logger.info("Worker %s takes runs.", worker.worker_id)
            await stop.wait()
            logger.info("The worker is stopping; it waits for its runs to end.")

    open_standard_files()
    logging.getLogger("alembic").setLevel(logging.WARNING)
    asyncio.run(run())
