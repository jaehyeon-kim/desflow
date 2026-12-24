"""The server's side of one run: starts its process, reads its pipe, stops it, and
writes its status and its parameter changes to the database."""

import asyncio
import logging
import multiprocessing
import os
import queue
import signal
import sys
import threading
import time
from typing import Any, Dict, List, Mapping, Optional, Tuple

from sqlalchemy.exc import OperationalError

from desflow.server import child as child_module
from desflow.server import repositories
from desflow.server.child import protocol
from desflow.server.db import Database
from desflow.server.live import LiveRun, moment

logger = logging.getLogger(__name__)

# How often a message is offered to a database that does not take it, a second apart
_STORE_TRIES = 60
# How long the rest of a message may take to come once its process has ended
_REST_WAIT = 5.0
# What the database's integer column holds
_LARGEST_SEED = 2**63 - 1

# What a waiting change gets: the path, then `applied` or `rejected`, or None when the
# run ended first
Answer = Optional[Dict[str, Any]]


class Child:
    """The process of one run, from the moment the executor takes the run.

    Args:
        run_id: The run.
        database: Where its status and changes are written.

    Attributes:
        live: What the server holds in memory about the run.
        reported: Whether the run has told the server that it started.
        seed: The seed it started with, once it has reported, or None when the
            database cannot hold it.
        killed: Whether the server had to kill it.
        exit_code: The process's exit code, once it has ended.
    """

    def __init__(self, run_id: str, database: Database):
        self.run_id = run_id
        self.live = LiveRun()
        self.reported = False
        self.seed: Optional[int] = None
        self.killed = False
        self.exit_code: Optional[int] = None
        self._database = database
        self._loop = asyncio.get_running_loop()
        self._process: Any = None
        self._connection: Any = None
        # The messages for the process, and None once it has ended
        self._outgoing: "queue.SimpleQueue[Optional[Dict[str, Any]]]" = (
            queue.SimpleQueue()
        )
        self._waiting: Dict[str, "asyncio.Future[Answer]"] = {}
        self._clock: Optional[protocol.StopClock] = None
        self._ended = asyncio.Event()
        # Since when the reader waits for the rest of a message
        self._reading_since: Optional[float] = None

    async def launch(self, spec: Mapping[str, Any]) -> int:
        """Starts the process, and sends it what has waited for it.

        Args:
            spec: What to run, as `child.main` takes it.

        Returns:
            int: The process's id.
        """
        await asyncio.to_thread(self._launch, dict(spec))
        return self._process.pid

    def _launch(self, spec: Dict[str, Any]) -> None:
        context = multiprocessing.get_context("spawn")
        ours, theirs = context.Pipe()
        process = context.Process(target=child_module.main, args=(theirs, spec))
        child_module.start(process)
        # The child has its own copy; the pipe ends when the last one is closed
        theirs.close()
        self._process, self._connection = process, ours
        threading.Thread(target=self._read, daemon=True).start()
        threading.Thread(target=self._write, daemon=True).start()

    @property
    def launched(self) -> bool:
        """Whether the run has a process, or had one."""
        return self._process is not None

    @property
    def stopping(self) -> bool:
        """Whether the run was asked to stop."""
        return self._clock is not None

    async def wait(self, seconds: float) -> bool:
        """Waits for the process to end, and kills it when it was asked to stop and is
        stuck.

        Args:
            seconds: How long to wait at most.

        Returns:
            bool: Whether it has ended.
        """
        try:
            await asyncio.wait_for(self._ended.wait(), seconds)
        except TimeoutError:
            if self._clock is not None and self._clock.expired(time.monotonic()):
                self.kill()
            since = self._reading_since
            if since is not None and time.monotonic() - since > _REST_WAIT:
                self._end_message()
            return False
        return True

    async def stop(self) -> None:
        """Asks the run to stop. A second request changes nothing."""
        if self._clock is None:
            self._clock = protocol.StopClock(time.monotonic())
            self._outgoing.put({"type": "stop"})

    def kill(self) -> None:
        """Ends the process at once, and the processes it started, so records it has
        not written are lost."""
        if self._process is None or self._ended.is_set() or self.killed:
            return
        self.killed = True
        self._kill_group()
        self._process.kill()

    def _kill_group(self) -> None:
        if sys.platform != "win32":
            try:
                os.killpg(self._process.pid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                pass  # it has not made its own group yet, or the group has ended

    def _end_message(self) -> None:
        """Ends the wait for the rest of a message when the process ended while it
        wrote it. A process that the model started can hold the pipe open, so it is
        ended too."""
        if self._process.exitcode is not None:
            self._kill_group()

    async def change(
        self, values: List[Tuple[str, Any]], actor: Optional[str], reason: Optional[str]
    ) -> "Dict[str, asyncio.Future[Answer]]":
        """Sends a change of parameters.

        Args:
            values: Each path and its value, in the order they are applied.
            actor: Who makes the change.
            reason: Why.

        Returns:
            Dict[str, asyncio.Future]: For each path, what its answer will be.
        """
        answers = {}
        for path, value in values:
            command_id = f"{self.run_id}-{id(self)}-{time.monotonic_ns()}-{path}"
            answers[path] = self._waiting[command_id] = self._loop.create_future()
            message = {
                "type": "set",
                "command_id": command_id,
                "path": path,
                "value": value,
                "actor": actor,
                "reason": reason,
            }
            self._outgoing.put(message)
        if self._ended.is_set():
            self._drop_waiting()
        return answers

    # The thread that writes to the pipe, which waits when the process does not read

    def _write(self) -> None:
        while True:
            message = self._outgoing.get()
            if message is None:
                return
            try:
                self._connection.send_bytes(protocol.encode(message))
            except OSError:
                return  # the process has ended; `_read` sees it too

    # The thread that reads the pipe

    def _read(self) -> None:
        while True:
            try:
                # The pipe can stay open after the process has ended, when a process
                # that the model started holds a copy of it
                if not self._connection.poll(0.5):
                    if self._process.exitcode is None or self._connection.poll(0):
                        continue
                    break
                self._reading_since = time.monotonic()
                message_bytes = self._connection.recv_bytes()
                self._reading_since = None
                messages = protocol.decode(message_bytes)
            except (EOFError, OSError):
                break
            try:
                for message in messages:
                    self.live.take(message)
                # The thread waits until the messages are stored, so a run that sends
                # faster than the database writes is held back at the pipe
                asyncio.run_coroutine_threadsafe(
                    self._store_soon(messages), self._loop
                ).result()
            except Exception:
                logger.exception("Run %s: a message could not be stored", self.run_id)
        self._process.join()
        # Another thread that starts a process can collect this one's exit code just
        # now, and it is None until that thread has stored it
        for _ in range(500):
            if self._process.exitcode is not None:
                break
            time.sleep(0.01)
        self.exit_code = self._process.exitcode
        self._outgoing.put(None)
        self._loop.call_soon_threadsafe(self._end)

    def _end(self) -> None:
        self._ended.set()
        self._drop_waiting()

    def _drop_waiting(self) -> None:
        for answer in self._waiting.values():
            if not answer.done():
                answer.set_result(None)
        self._waiting.clear()

    async def _store_soon(self, messages: List[Dict[str, Any]]) -> None:
        """Stores messages, and tries again while the database is locked or its disk
        is full."""
        for tried in range(1, _STORE_TRIES + 1):
            try:
                return await self._store(messages)
            except OperationalError as exc:
                if tried == _STORE_TRIES:
                    raise
                if tried == 1:
                    logger.warning(
                        "Run %s: the database takes no messages: %s",
                        self.run_id,
                        exc.orig,
                    )
            await asyncio.sleep(1.0)

    async def _store(self, messages: List[Dict[str, Any]]) -> None:
        """Writes the messages that belong in the database, in one transaction, then
        answers the changes that were waiting."""
        changes = [m["change"] for m in messages if m["type"] == "change"]
        started = next((m for m in messages if m["type"] == "status"), None)
        progress = next((m for m in messages[::-1] if m["type"] == "progress"), None)
        for message in messages:
            if message["type"] == "closing" and self._clock is not None:
                self._clock.closing(
                    message["batches"], message["limit"], time.monotonic()
                )
        if changes or started or progress:
            async with self._database.write() as work:
                if started:
                    await self._store_start(work.connection, started)
                if progress:
                    values = {
                        "sim_ts": progress["sim_ts"],
                        "last_step_at": moment(progress["last_step_at"]),
                        "changes_not_stored": progress["changes_not_stored"],
                    }
                    await repositories.update_run(work.connection, self.run_id, values)
                await repositories.add_changes(
                    work.connection, [self._change_row(change) for change in changes]
                )
        for message in messages:
            if message["type"] == "answer":
                self._answer(message)

    async def _store_start(self, connection: Any, message: Dict[str, Any]) -> None:
        self.reported, seed = True, message["seed"]
        if isinstance(seed, int) and seed <= _LARGEST_SEED:
            self.seed = seed
        await repositories.update_run(connection, self.run_id, {"seed": self.seed})
        # A run that was asked to stop while it was loading stays `stopping`
        running = await repositories.update_run(
            connection, self.run_id, {"status": "running"}, status="starting"
        )
        if running:
            self.live.add_status("running")

    def _change_row(self, change: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "run_id": self.run_id,
            "applied_at": moment(change["applied_at"]),
            "sim_ts": change["sim_ts"],
            "path": change["path"],
            "old_value": change["old"],
            "new_value": change["new"],
            "source": change["source"],
            "actor": change["actor"],
            "reason": change["reason"],
        }

    def _answer(self, message: Dict[str, Any]) -> None:
        answer = self._waiting.pop(message["command_id"], None)
        if answer is not None and not answer.done():
            answer.set_result(message)
