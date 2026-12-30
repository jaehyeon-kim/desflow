"""Starts queued runs as child processes of this process, follows them and stores
their end. The server does it itself with the `local` executor, and `desflow worker`
with the `postgres` executor."""

import asyncio
import logging
import os
import shutil
import stat
import uuid
from collections import deque
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Deque, Dict, List, Mapping, Optional, Set, Tuple

from desflow.server import domain, evaluation_tables, repositories, scoring
from desflow.server.child import FILES_FOLDER, LOCK_FILE, LOG_FILE, protocol
from desflow.server.config import Settings, child_environment
from desflow.server.db import (
    Database,
    UnitOfWork,
    is_outage,
    patient,
    reason_of,
    utc_now,
)
from desflow.server.kept_secrets import Secrets
from desflow.server.live import LiveRun
from desflow.server.locks import take_lock
from desflow.server.storage import RUNS, Storage, read_tail
from desflow.server.supervisor import Child

logger = logging.getLogger(__name__)

# The time that an evaluation takes as now, so that it is the same each time
START = datetime(2026, 1, 1, tzinfo=timezone.utc)
# How many runs keep their live state after they have ended
KEPT_ENDED = 20
HISTORY_EVERY = 60.0
# How many of the last lines of a log the server holds while a worker has the run
LOG_LINES = 200
SWEEP_EVERY = 60.0
_HISTORY_FILE = "telemetry.json"
MOVEMENTS_FILE = "movements.json"
# How long a stopping server waits for its runs, and for the ones it then kills
SHUTDOWN_WAIT = 60.0
_KILL_WAIT = 10.0
_ERROR_LINES = 50
_ERROR_CHARACTERS = 20_000
# The bytes a run's log may have, and how many of the newest stay when it has more
_MOST_LOG = 100 * 1024 * 1024
_KEPT_LOG = _MOST_LOG // 2


class Runner:
    """Runs simulations in child processes of this process.

    Args:
        settings: The settings.
        database: The database.
        storage: The storage folder.
        secrets: The secrets of the simulations.
    """

    # What the texts call this process, and the id it writes into the rows of its runs
    parent = "server"
    worker_id: Optional[str] = None

    def __init__(
        self,
        settings: Settings,
        database: Database,
        storage: Storage,
        secrets: Secrets,
    ):
        self._settings = settings
        self._database = database
        self._storage = storage
        self._secrets = secrets
        self._children: Dict[str, Child] = {}
        self._ended: Dict[str, LiveRun] = {}
        self._ended_order: Deque[str] = deque()
        # The records published and dropped by the runs that have ended
        self._ended_records = (0, 0)
        # The runs whose claim failed, which the database can have stored all the same
        self._unconfirmed: Set[str] = set()
        self._wake = asyncio.Event()
        self._closing = False
        self._loops: List["asyncio.Task[None]"] = []
        self._tasks: Set["asyncio.Task[None]"] = set()

    async def start(self) -> None:
        """Ends the runs that this process had before it was started again as `lost`,
        then begins to start queued runs. The caller holds the lock that lets only one
        process have them. A server that runs them itself has no workers, so it also ends
        the runs that a worker has left."""
        error = f"the {self.parent} stopped while the run was active"
        async with self._database.write() as work:
            connection, now = work.connection, utc_now()
            lost = await repositories.mark_lost(connection, now, error, self.worker_id)
            if self.worker_id is None:
                error = "its worker was gone when the server began to run simulations"
                lost += await repositories.mark_lost(
                    connection, now, error, everyone=True
                )
        if lost:
            logger.warning(
                "%d runs of an earlier %s are marked as lost.", lost, self.parent
            )
        self._loops = [
            asyncio.create_task(self._launch_loop()),
            asyncio.create_task(self._sweep_loop()),
        ]
        self._wake.set()

    async def close(self) -> None:
        """Stops every run and waits for it, and kills what has not ended in time."""
        self._closing = True
        # The launch loop ends by itself, so it never leaves a run half taken
        self._wake.set()
        for loop in self._loops[1:]:
            loop.cancel()
        await asyncio.gather(*self._loops, return_exceptions=True)
        # All are asked before a write, which a locked database can refuse
        for child in self._children.values():
            await child.stop()
        try:
            async with self._database.write() as work:
                for run_id in list(self._children):
                    await self._mark_stopping(work, run_id)
        except Exception as exc:
            logger.warning("The runs are not marked as stopping: %s", reason_of(exc))
        if self._tasks:
            await asyncio.wait(self._tasks, timeout=SHUTDOWN_WAIT)
        for child in self._children.values():
            child.kill()
        if self._tasks:
            await asyncio.wait(self._tasks, timeout=_KILL_WAIT)
        for task in self._tasks:
            task.cancel()

    async def _mark_stopping(self, work: UnitOfWork, run_id: str) -> None:
        run = await repositories.get_run(work.connection, run_id, lock=True)
        if run and domain.can_change(run["status"], "stopping"):
            values = {"status": "stopping", "stop_requested_at": utc_now()}
            await repositories.update_held(
                work.connection, run_id, self.worker_id, values
            )

    def work_dir(self, run_id: str) -> Path:
        """The run's working folder, which is there until its files are stored.

        Args:
            run_id: The run.
        """
        return self._settings.runs_dir / run_id

    def active(self) -> List[Tuple[str, LiveRun]]:
        """The runs of this process that have not ended. Any thread may ask."""
        children = list(self._children.items())
        return [(key, one.live) for key, one in children if not one.live.ended]

    def record_counts(self) -> Tuple[int, int]:
        """How many records the runs of this process have published since it started,
        and how many of them were dropped before they reached it."""
        published, dropped = self._ended_records
        for child in self._children.values():
            published += sum(child.live.records.values())
            dropped += child.live.dropped
        return published, dropped

    # Starting runs

    def _keep(self, task: "asyncio.Task[None]") -> None:
        # The loop holds a task only weakly
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _launch_loop(self) -> None:
        while True:
            await self._wake.wait()
            self._wake.clear()
            if self._closing:
                return
            try:
                while (
                    not self._closing and len(self._children) < self._settings.max_runs
                ):
                    run = await self._claim()
                    if run is None:
                        break
                    self._keep(asyncio.create_task(self._run(run)))
            except Exception as exc:
                known = is_outage(exc)
                text = "The queued runs could not be read%s"
                logger.error(
                    text, f": {reason_of(exc)}" if known else "", exc_info=not known
                )
                await asyncio.sleep(1.0)
                self._wake.set()

    async def _claim(self) -> Optional[Dict[str, Any]]:
        """Takes the next queued run: from here on it is `starting`."""
        run_id = None
        try:
            async with self._database.write() as work:
                run = await self._claimed(work.connection)
                if run is not None:
                    run_id = run["run_id"]
                    self._unconfirmed.discard(run_id)
                    self._children[run_id] = self._new_child(run_id)
                    return run
                run = await self._next(work.connection)
                if run is None:
                    return None
                run_id = run["run_id"]
                # An earlier claim of it that was not stored counts no more
                self._unconfirmed.discard(run_id)
                # Known before the commit, so a stop that follows finds it
                self._children[run_id] = self._new_child(run_id)
                values = {
                    "status": "starting",
                    "started_at": utc_now(),
                    "worker_id": self.worker_id,
                }
                await repositories.update_run(work.connection, run_id, values)
                return {**run, **values}
        except Exception:
            if run_id is not None:
                self._forget(run_id)
                self._unconfirmed.add(run_id)
            raise

    async def _claimed(self, connection: Any) -> Optional[Dict[str, Any]]:
        """A run that this process has claimed without an answer, and that the database
        shows as claimed. It has no process yet, so it can still start."""
        for run_id in list(self._unconfirmed):
            run = await repositories.get_run(connection, run_id)
            if run is not None and run["status"] == "queued":
                continue
            if run is not None and await repositories.hold_run(
                connection, run_id, self.worker_id
            ):
                return run
            self._unconfirmed.discard(run_id)
        return None

    async def _next(self, connection: Any) -> Optional[Dict[str, Any]]:
        """The queued run to take, whose row nobody else can take meanwhile."""
        return await repositories.next_queued(connection)

    def _new_child(self, run_id: str) -> Child:
        return Child(run_id, self._database, LiveRun())

    def _forget(self, run_id: str) -> None:
        """Drops what is held about a run that could not be taken."""
        self._children.pop(run_id, None)

    async def _run(self, run: Dict[str, Any]) -> None:
        """Runs one run from its start to its end."""
        run_id = run["run_id"]
        child = self._children[run_id]
        child.live.simulation = run["simulation"]
        child.live.add_status("starting")
        error = None
        try:
            spec = await self._prepare(run)

            async def held() -> bool:
                async with self._database.read() as connection:
                    now = await repositories.get_run(connection, run_id)
                return now is not None and (now["status"], now["worker_id"]) == (
                    "starting",
                    self.worker_id,
                )

            # A stop can come while the run is prepared, when there is no process
            if await patient(held, f"Run {run_id}"):
                pid = await child.launch(spec)
                self._keep(asyncio.create_task(self._store_pid(run_id, pid)))
                await self._follow(child)
            else:
                child.exit_code = 0
        except Exception as exc:
            logger.exception("Run %s could not be started", run_id)
            error = f"{type(exc).__name__}: {exc}"
            if child.launched:
                child.kill()
                await child.wait(_KILL_WAIT)
        # Without a process nothing else answers the changes that wait for one
        child.close()
        try:
            await self._store_end(child, error)
        finally:
            self._retire(run_id)
            self._wake.set()

    async def _store_pid(self, run_id: str, pid: int) -> None:
        """Stores the process's id, which is only shown, so the run does not wait."""

        async def store() -> None:
            async with self._database.write() as work:
                await repositories.update_held(
                    work.connection, run_id, self.worker_id, {"pid": pid}
                )

        try:
            await patient(store, f"The process of run {run_id}")
        except Exception:
            logger.exception("Run %s: the id of its process is not stored", run_id)

    async def _prepare(self, run: Dict[str, Any]) -> Dict[str, Any]:
        """Makes the run's folders and says what its process does."""
        run_id, name, version = run["run_id"], run["simulation"], run["version"]

        async def read() -> Any:
            async with self._database.read() as connection:
                return (
                    await repositories.get_version(connection, name, version),
                    await evaluation_tables.get(connection, run_id),
                )

        row, evaluation = await patient(read, f"Run {run_id}")
        assert row is not None  # a key of the run's row
        folder = self._settings.cache_dir / name / version
        await asyncio.to_thread(
            self._storage.fill_cache, name, version, row["files"], folder
        )
        given = {
            key: run[key]
            for key in (
                "simulation",
                "version",
                "params",
                "until_seconds",
                "factor",
                "seed",
                "logical_start_time",
                "go_live_at",
                "started_by",
                "actor",
                "reason",
            )
        }
        await asyncio.to_thread(
            self._storage.write, f"{RUNS}/{run_id}/params.json", protocol.encode(given)
        )
        work_dir = self.work_dir(run_id)
        work_dir.mkdir(parents=True, exist_ok=True)
        order = domain.start_order(row["registry_paths"], run["params"])
        due = run["scheduled_for"]
        # Last, so a run starts with what the store holds now
        secrets = await patient(lambda: self._secrets.of(name), f"Run {run_id}")
        return {
            "folder": str(folder),
            "entry": row["entry_file"],
            "params": [(path, run["params"][path]) for path in order],
            "until": run["until_seconds"],
            "factor": run["factor"],
            "seed": run["seed"],
            "logical_start_time": run["logical_start_time"],
            "go_live_at": run["go_live_at"],
            # What relative times count from, and where a scheduled run starts when
            # nothing else says so
            "now": (due or utc_now() if evaluation is None else START).isoformat(),
            "scheduled_for": due and due.isoformat(),
            "source": "schedule" if run["schedule_id"] is not None else "user",
            "actor": run["actor"],
            "reason": run["reason"],
            "work_dir": str(work_dir),
            "env": child_environment(os.environ, run_id, secrets),
            "hide": list(secrets.values()),
            "evaluation": evaluation and _planting(evaluation),
        }

    async def _follow(self, child: Child) -> None:
        """Waits for a run to end, and stores its telemetry history as it goes."""
        loop = asyncio.get_running_loop()
        next_history = loop.time() + HISTORY_EVERY
        log = self.work_dir(child.run_id) / LOG_FILE
        while not await child.wait(0.5):
            if _size(log) > _MOST_LOG:
                await asyncio.to_thread(_shorten, log)
            if loop.time() >= next_history:
                next_history = loop.time() + HISTORY_EVERY
                try:
                    await asyncio.to_thread(self._store_history, child)
                    if not child.files_too_large:
                        await asyncio.to_thread(self._check_files, child)
                except OSError as exc:
                    logger.warning("Run %s: no history stored: %s", child.run_id, exc)

    def _check_files(self, child: Child) -> None:
        """Says in the log of a run, once, that its files are larger than what is
        kept."""
        work_dir = self.work_dir(child.run_id)
        files = (work_dir / FILES_FOLDER).rglob("*")
        most = self._settings.max_run_files
        if sum(map(_size, files)) > most:
            with open(work_dir / LOG_FILE, "a", encoding="utf-8") as text:
                text.write(
                    f"The run's files are larger than {most // (1024 * 1024)} MB "
                    f"together, so not all of them will be stored.\n"
                )
            child.files_too_large = True

    # Ending runs

    async def _store_end(self, child: Child, error: Optional[str]) -> None:
        """Stores a run's end, and tries until that works: without it the run would
        be shown as active until the next server starts."""
        stored = await self._store_files(child.run_id, child)
        failed = False
        while True:
            try:
                await self._finish(child, error)
                break
            except Exception:
                if not failed:
                    logger.exception(
                        "The end of run %s could not be stored; it is tried again",
                        child.run_id,
                    )
                failed = True
            await asyncio.sleep(1.0)
        if stored:
            work_dir = self.work_dir(child.run_id)
            await asyncio.to_thread(shutil.rmtree, work_dir, True)

    async def _finish(self, child: Child, error: Optional[str]) -> None:
        """Stores the run's last status."""
        run_id = child.run_id
        async with self._database.write() as work:
            run = await repositories.get_run(work.connection, run_id, lock=True)
            if (
                run is None
                or run["status"] in domain.ENDED
                or run["worker_id"] != self.worker_id
            ):
                return
            if run["status"] == "starting" and child.reported:
                # Its start could not be stored when it was reported
                started = {"status": "running", "seed": child.seed}
                await repositories.update_run(work.connection, run_id, started)
            asked = run["stop_requested_at"] is not None or child.stopping
            if asked:
                # A stopping server may not have been able to store that it asked
                await self._mark_stopping(work, run_id)
            code = None if error is not None else child.exit_code
            status = domain.end_status(code, asked, child.reported)
            if status == "failed":
                error = error or await asyncio.to_thread(self._error_text, child)
            elif status == "stopped" and self._closing:
                error = f"the {self.parent} was stopped"
            values = {
                "status": status,
                "ended_at": utc_now(),
                "exit_code": child.exit_code,
                "error": error,
            }
            await repositories.update_run(work.connection, run_id, values)
            await self._with_end(work, run_id)
        child.live.end(status, error)

    async def _with_end(self, work: UnitOfWork, run_id: str) -> None:
        """What is stored in the same transaction as the end of a run."""

    def _retire(self, run_id: str) -> None:
        child = self._children.pop(run_id)
        child.live.ended = True
        published, dropped = self._ended_records
        self._ended_records = (
            published + sum(child.live.records.values()),
            dropped + child.live.dropped,
        )
        self._ended[run_id] = child.live
        self._ended_order.append(run_id)
        while len(self._ended_order) > KEPT_ENDED:
            del self._ended[self._ended_order.popleft()]

    async def _store_files(self, run_id: str, child: Optional[Child]) -> bool:
        """Copies a run's log, history and files to the storage folder. When that
        fails, the working folder stays and the sweep tries again."""
        try:
            if child is not None:
                await asyncio.to_thread(self._keep_history, child)
            await asyncio.to_thread(self._upload, run_id)
        except Exception as exc:  # also a file name that is not text
            logger.warning(
                "Run %s: its files are not stored yet: %s", run_id, reason_of(exc)
            )
            return False
        return True

    def _store_history(self, child: Child) -> None:
        key = f"{RUNS}/{child.run_id}/{_HISTORY_FILE}"
        self._storage.write(key, protocol.encode(child.live.history()))

    def _keep_history(self, child: Child) -> None:
        """Writes the last history and the movements to the working folder, where the
        sweep finds them when the storage folder cannot be used now."""
        work_dir = self.work_dir(child.run_id)
        work_dir.mkdir(parents=True, exist_ok=True)
        content = protocol.encode(child.live.history())
        (work_dir / _HISTORY_FILE).write_bytes(content)
        movements = child.live.movements
        if movements is not None:
            (work_dir / MOVEMENTS_FILE).write_bytes(protocol.encode(movements))
            child.live.movements = None

    def _upload(self, run_id: str) -> None:
        """Copies the files smallest first, up to the limit, and names the rest in the
        run's log."""
        work_dir = self.work_dir(run_id)
        for name in (_HISTORY_FILE, MOVEMENTS_FILE):
            kept = work_dir / name
            if kept.is_file():
                self._storage.write(f"{RUNS}/{run_id}/{name}", kept.read_bytes())
        files = work_dir / FILES_FOLDER
        found = sorted(
            (path.stat().st_size, path)
            for path in files.rglob("*")
            if path.is_file() and not path.is_symlink()
        )
        total, left_out = 0, []
        for size, path in found:
            name = path.relative_to(files).as_posix()
            total += size
            if total > self._settings.max_run_files:
                left_out.append(name)
                continue
            self._storage.upload(path, f"{RUNS}/{run_id}/files/{name}")
        log = work_dir / LOG_FILE
        if left_out:
            with open(log, "a", encoding="utf-8") as text:
                limit = self._settings.max_run_files // (1024 * 1024)
                text.write(
                    f"Not stored, because the run's files are larger than {limit} MB "
                    f"together: {', '.join(left_out)}\n"
                )
        if log.is_file():
            self._storage.upload(log, f"{RUNS}/{run_id}/{LOG_FILE}")

    def _error_text(self, child: Child) -> str:
        """The end of the run's log, and what the log cannot say."""
        lines = last_lines(self.work_dir(child.run_id) / LOG_FILE, _ERROR_LINES)
        if child.killed:
            lines.append(
                f"The run did not stop, so the {self.parent} killed it. Records it "
                f"had not written are lost."
            )
        elif child.exit_code == 0:
            lines.append("The process ended before the run had started.")
        elif child.exit_code is not None and child.exit_code < 0:
            lines.append(f"The process was ended by signal {-child.exit_code}.")
        return "\n".join(lines)[-_ERROR_CHARACTERS:]

    async def _sweep_loop(self) -> None:
        while True:
            try:
                await self._sweep()
            except Exception:
                logger.exception("The folders of ended runs could not be looked at")
            await asyncio.sleep(SWEEP_EVERY)

    async def _sweep(self) -> None:
        """Stores and deletes the working folders that ended runs have left, once no
        process works in them: the children of a server that was killed go on until
        their sinks have written everything. A folder that is not of a run in the
        database stays, because it may not be the server's."""
        root = self._settings.runs_dir
        folders = [p for p in root.iterdir() if p.is_dir()] if root.is_dir() else []
        names = [
            p.name
            for p in folders
            if _is_run_id(p.name) and p.name not in self._children
        ]
        if not names:
            return
        async with self._database.read() as connection:
            statuses = await repositories.statuses(connection, names)
        for run_id in names:
            if run_id in self._children or statuses.get(run_id) not in domain.ENDED:
                continue
            held = await asyncio.to_thread(take_lock, root / run_id / LOCK_FILE)
            if held is None:
                continue
            try:
                done = await self._store_files(run_id, None)
            finally:
                held.close()
            if done:
                await asyncio.to_thread(shutil.rmtree, root / run_id, True)


def _planting(evaluation: Mapping[str, Any]) -> Dict[str, Any]:
    """What the process of an evaluation is told, which is not what the fault is called."""
    fault = scoring.Planted(evaluation["fault"], evaluation["fault_at"])
    return {"steps": scoring.steps_of(evaluation["block"], fault)}


def _is_run_id(name: str) -> bool:
    try:
        return str(uuid.UUID(name)) == name
    except ValueError:
        return False


def _size(path: Path) -> int:
    """The bytes of a file, or 0 when it is missing or no file."""
    try:
        found = path.lstat()
    except OSError:
        return 0
    return found.st_size if stat.S_ISREG(found.st_mode) else 0


def _shorten(path: Path) -> None:
    """Removes the oldest lines of a log that its run goes on writing. The run always
    writes at the end, so its next line follows the ones that stay."""
    if _size(path) <= 2 * _KEPT_LOG:
        # The lines that stay are written over lines already read, so they need the room
        return
    try:
        with open(path, "r+b") as log:
            log.seek(-_KEPT_LOG, os.SEEK_END)
            kept = log.read()
            read = log.tell()
            most = _MOST_LOG // (1024 * 1024)
            note = f"Older lines are removed: the log had more than {most} MB.\n"
            log.seek(0)
            log.write(note.encode() + kept[kept.find(b"\n") + 1 :])
            end = log.tell()
            # What the run has written meanwhile follows
            while log.seek(read) and (more := log.read()):
                read += len(more)
                log.seek(end)
                log.write(more)
                end += len(more)
            log.truncate(end)
    except OSError as exc:
        logger.warning("The log %s could not be shortened: %s", path, reason_of(exc))


def last_lines(path: Path, count: int) -> List[str]:
    """The last lines of a text file, or none when it is missing.

    Args:
        path: The file.
        count: How many lines at most.
    """
    if not path.is_file():
        return []
    with open(path, "rb") as text:
        return read_tail(text, path.stat().st_size, count)


def open_standard_files() -> None:
    """Opens the input and outputs that whoever started this process has closed. The
    next file opened would otherwise take the place of one, and a run writes its log
    there."""
    for descriptor in range(3):
        try:
            os.fstat(descriptor)
        except OSError:
            os.set_inheritable(os.open(os.devnull, os.O_RDWR), True)
