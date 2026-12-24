"""The `local` executor: every run is a child process of the server."""

import asyncio
import logging
import os
import shutil
import uuid
from collections import deque
from pathlib import Path
from typing import Any, Deque, Dict, List, Optional, Set, Tuple

from desflow.server import domain, repositories
from desflow.server.child import FILES_FOLDER, LOCK_FILE, LOG_FILE, protocol
from desflow.server.config import Settings, child_environment
from desflow.server.db import Database, UnitOfWork, utc_now
from desflow.server.live import LiveRun
from desflow.server.locks import take_lock
from desflow.server.storage import RUNS, Storage, read_tail
from desflow.server.supervisor import Child

logger = logging.getLogger(__name__)

# How many runs keep their live state after they have ended
KEPT_ENDED = 20
HISTORY_EVERY = 60.0
SWEEP_EVERY = 60.0
# How long a stopping server waits for its runs, and for the ones it then kills
SHUTDOWN_WAIT = 60.0
_KILL_WAIT = 10.0
_ERROR_LINES = 50
_ERROR_CHARACTERS = 20_000


class LocalExecutor:
    """Runs simulations in child processes of this process.

    Args:
        settings: The server's settings.
        database: Its database.
        storage: Its storage folder.
    """

    def __init__(self, settings: Settings, database: Database, storage: Storage):
        self._settings = settings
        self._database = database
        self._storage = storage
        self._children: Dict[str, Child] = {}
        self._ended: Dict[str, LiveRun] = {}
        self._ended_order: Deque[str] = deque()
        self._wake = asyncio.Event()
        self._closing = False
        self._loops: List["asyncio.Task[None]"] = []
        self._tasks: Set["asyncio.Task[None]"] = set()

    async def start(self) -> None:
        """Ends the runs an earlier server left as `lost`, then begins to start
        queued runs. The caller holds the server's lock, so no other server has
        them."""
        async with self._database.write() as work:
            lost = await repositories.mark_lost(
                work.connection,
                utc_now(),
                "the server stopped while the run was active",
            )
        if lost:
            logger.warning("%d runs of an earlier server are marked as lost.", lost)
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
            logger.warning("The runs are not marked as stopping: %s", exc)
        if self._tasks:
            await asyncio.wait(self._tasks, timeout=SHUTDOWN_WAIT)
        for child in self._children.values():
            child.kill()
        if self._tasks:
            await asyncio.wait(self._tasks, timeout=_KILL_WAIT)
        for task in self._tasks:
            task.cancel()

    async def _mark_stopping(self, work: UnitOfWork, run_id: str) -> None:
        run = await repositories.get_run(work.connection, run_id)
        if run and domain.can_change(run["status"], "stopping"):
            values = {"status": "stopping", "stop_requested_at": utc_now()}
            await repositories.update_run(work.connection, run_id, values)

    def submit(self, work: UnitOfWork) -> None:
        """Has the queued runs looked at once the unit of work is committed.

        Args:
            work: The unit of work that adds a run or ends one.
        """
        work.after_commit(self._wake.set)

    def stop(self, work: UnitOfWork, run_id: str) -> None:
        """Asks a run to stop once the unit of work is committed.

        Args:
            work: The unit of work that set its status to `stopping`.
            run_id: The run.
        """

        def ask() -> None:
            child = self._children.get(run_id)
            if child is not None:
                child.live.add_status("stopping")
                self._keep(asyncio.create_task(child.stop()))

        work.after_commit(ask)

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
        child = self._children.get(run_id)
        if child is None:
            return {"applied": {}, "rejected": {}, "pending": [], "ended": True}
        answers = await child.change(values, actor, reason)
        await asyncio.wait(answers.values(), timeout=wait)
        result: Dict[str, Any] = {"applied": {}, "rejected": {}, "pending": []}
        ended = False
        for path, future in answers.items():
            answer = future.result() if future.done() else {}
            if answer is None:
                ended = True
            elif not answer:
                result["pending"].append(path)
            elif "applied" in answer:
                result["applied"][path] = answer["applied"]
            else:
                result["rejected"][path] = answer["rejected"]
        return {**result, "ended": ended}

    def live(self, run_id: str) -> Optional[LiveRun]:
        """What is held in memory about a run, or None once that is freed.

        Args:
            run_id: The run.
        """
        child = self._children.get(run_id)
        return child.live if child is not None else self._ended.get(run_id)

    def active(self) -> int:
        """How many runs have a process, or are about to have one."""
        return len(self._children)

    def work_dir(self, run_id: str) -> Path:
        """The run's working folder, which is there until its files are stored.

        Args:
            run_id: The run.
        """
        return self._settings.runs_dir / run_id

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
            except Exception:
                logger.exception("The queued runs could not be read")
                await asyncio.sleep(1.0)
                self._wake.set()

    async def _claim(self) -> Optional[Dict[str, Any]]:
        """Takes the next queued run: from here on it is `starting`."""
        run_id = None
        try:
            async with self._database.write() as work:
                run = await repositories.next_queued(work.connection)
                if run is None:
                    return None
                run_id = run["run_id"]
                # Known before the commit, so a stop that follows finds it
                self._children[run_id] = Child(run_id, self._database)
                values = {"status": "starting", "started_at": utc_now()}
                await repositories.update_run(work.connection, run_id, values)
                return {**run, **values}
        except Exception:
            if run_id is not None:
                self._children.pop(run_id, None)
            raise

    async def _run(self, run: Dict[str, Any]) -> None:
        """Runs one run from its start to its end."""
        run_id = run["run_id"]
        child = self._children[run_id]
        child.live.add_status("starting")
        error = None
        try:
            spec = await self._prepare(run)
            async with self._database.read() as connection:
                now = await repositories.get_run(connection, run_id)
            # A stop can come while the run is prepared, when there is no process
            if now is not None and now["status"] == "starting":
                pid = await child.launch(spec)
                async with self._database.write() as work:
                    await repositories.update_run(work.connection, run_id, {"pid": pid})
                await self._follow(child)
            else:
                child.exit_code = 0
        except Exception as exc:
            logger.exception("Run %s could not be started", run_id)
            error = f"{type(exc).__name__}: {exc}"
            if child.launched:
                child.kill()
                await child.wait(_KILL_WAIT)
        try:
            await self._store_end(child, error)
        finally:
            self._retire(run_id)
            self._wake.set()

    async def _prepare(self, run: Dict[str, Any]) -> Dict[str, Any]:
        """Makes the run's folders and says what its process does."""
        run_id, name, version = run["run_id"], run["simulation"], run["version"]
        async with self._database.read() as connection:
            row = await repositories.get_version(connection, name, version)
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
            "now": (due or utc_now()).isoformat(),
            "scheduled_for": due and due.isoformat(),
            "source": "schedule" if run["schedule_id"] is not None else "user",
            "actor": run["actor"],
            "reason": run["reason"],
            "work_dir": str(work_dir),
            "env": child_environment(os.environ, run_id),
        }

    async def _follow(self, child: Child) -> None:
        """Waits for a run to end, and stores its telemetry history as it goes."""
        loop = asyncio.get_running_loop()
        next_history = loop.time() + HISTORY_EVERY
        while not await child.wait(0.5):
            if loop.time() >= next_history:
                next_history = loop.time() + HISTORY_EVERY
                try:
                    await asyncio.to_thread(self._store_history, child)
                except OSError as exc:
                    logger.warning("Run %s: no history stored: %s", child.run_id, exc)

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
            run = await repositories.get_run(work.connection, run_id)
            if run is None or run["status"] in domain.ENDED:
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
                error = "the server was stopped"
            values = {
                "status": status,
                "ended_at": utc_now(),
                "exit_code": child.exit_code,
                "error": error,
            }
            await repositories.update_run(work.connection, run_id, values)
        child.live.end(status, error)

    def _retire(self, run_id: str) -> None:
        child = self._children.pop(run_id)
        child.live.ended = True
        self._ended[run_id] = child.live
        self._ended_order.append(run_id)
        while len(self._ended_order) > KEPT_ENDED:
            del self._ended[self._ended_order.popleft()]

    async def _store_files(self, run_id: str, child: Optional[Child]) -> bool:
        """Copies a run's log, history and files to the storage folder. When that
        fails, the working folder stays and the sweep tries again."""
        try:
            if child is not None:
                await asyncio.to_thread(self._store_history, child)
            await asyncio.to_thread(self._upload, run_id)
        except Exception as exc:  # also a file name that is not text
            logger.warning("Run %s: its files are not stored yet: %s", run_id, exc)
            return False
        return True

    def _store_history(self, child: Child) -> None:
        key = f"{RUNS}/{child.run_id}/telemetry.json"
        self._storage.write(key, protocol.encode(child.live.history()))

    def _upload(self, run_id: str) -> None:
        """Copies the files smallest first, up to the limit, and names the rest in the
        run's log."""
        work_dir = self.work_dir(run_id)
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
                "The run did not stop, so the server killed it. Records it had not "
                "written are lost."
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


def _is_run_id(name: str) -> bool:
    try:
        return str(uuid.UUID(name)) == name
    except ValueError:
        return False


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
