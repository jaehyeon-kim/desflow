"""The child's end of the pipe: one thread that writes to it and one that reads.

The simulation runs in the main thread and never waits for the pipe. Messages about the
run wait in a queue that is never cut; its records wait in one that keeps the newest.
"""

import _thread
import os
import signal
import sys
import threading
import time
from collections import deque
from typing import Any, Callable, Deque, Dict, List, Optional, Tuple

from desflow.server.child import protocol

# Seconds between two progress reports, and between two batches of records
REPORT_EVERY = 5.0
SEND_EVERY = 0.1
# The newest records that wait to be sent, and the most in one batch
KEPT_RECORDS = 5000
BATCH = 500


class Link:
    """Sends the run's messages to the server and takes the server's commands.

    Args:
        connection: The child's end of the pipe.

    Attributes:
        commands: The parameter changes, and the steps of an evaluation, that wait for
            the simulation.
        stop_requested: Whether the server asked the run to stop.
        closing: Whether the run has begun to close, after which nothing interrupts it.
        offered: How many records the run has published.
    """

    def __init__(self, connection: Any):
        self._connection = connection
        self.commands: Deque[Dict[str, Any]] = deque()
        self._arrived = threading.Event()
        self.stop_requested = False
        self.closing = False
        self.offered = 0
        self._sent = 0
        self._messages: Deque[Dict[str, Any]] = deque()
        self._records: Deque[Dict[str, Any]] = deque(maxlen=KEPT_RECORDS)
        # Makes the regular reports, and says how the close goes; set by the run
        self.report: Callable[[], List[Dict[str, Any]]] = list
        self.close_state: Callable[[], Optional[Tuple[int, float]]] = lambda: None
        # Called when the server is gone
        self.on_lost: Callable[[], None] = lambda: None
        self._wake = threading.Event()
        self._ended = False
        self._broken = False
        self._writer = threading.Thread(target=self._write, daemon=True)
        self._reader = threading.Thread(target=self._read, daemon=True)

    def start(self) -> None:
        """Starts the two threads, and takes SIGINT over: it stops the run only when
        the server asked for that and the close has not begun."""
        signal.signal(signal.SIGINT, self._on_interrupt)
        self._writer.start()
        self._reader.start()

    def _on_interrupt(self, signum: int, frame: Any) -> None:
        if self.stop_requested and not self.closing:
            raise KeyboardInterrupt

    def send(self, message: Dict[str, Any]) -> None:
        """Queues a message, which is never dropped.

        Args:
            message: The message.
        """
        self._messages.append(message)

    def offer(self, record: Dict[str, Any]) -> None:
        """Queues a record; when the server cannot keep up, the oldest are dropped.

        Args:
            record: The record, as a sink receives it.
        """
        self.offered += 1
        self._records.append(record)

    def next_command(self, seconds: float) -> Optional[Dict[str, Any]]:
        """Waits for a command of the server, for a run that stands still meanwhile. The
        wait is short, because Windows does not interrupt it.

        Args:
            seconds: How long at most.
        """
        if not self.commands:
            self._arrived.wait(seconds)
        self._arrived.clear()
        return self.commands.popleft() if self.commands else None

    @property
    def dropped(self) -> int:
        """How many records were not sent."""
        return max(0, self.offered - self._sent - len(self._records))

    def close(self) -> None:
        """Sends what is left, the final report included, and waits for it."""
        self.closing = True
        self._ended = True
        self._wake.set()
        self._writer.join()

    # The writer's thread

    def _write(self) -> None:
        next_report = time.monotonic() + REPORT_EVERY
        next_close_report = 0.0
        while True:
            self._wake.wait(SEND_EVERY)
            last = self._ended
            now = time.monotonic()
            batch: List[Dict[str, Any]] = []
            if now >= next_report or last:
                next_report = now + REPORT_EVERY
                batch += self.report()
            state = self.close_state() if self.closing else None
            if state is not None and now >= next_close_report:
                next_close_report = now + REPORT_EVERY
                batch.append(
                    {"type": "closing", "batches": state[0], "limit": state[1]}
                )
            # Read after the report, which can hold what a queued message came before
            while self._messages:
                batch.append(self._messages.popleft())
            self._post(batch)
            self._post_records()
            if last:
                while self._records and not self._broken:
                    self._post_records()
                # The counts at the end, once every record has been sent or dropped
                self._post(self.report())
                return

    def _post_records(self) -> None:
        records: List[Dict[str, Any]] = []
        while self._records and len(records) < BATCH:
            records.append(self._records.popleft())
        if records:
            self._sent += len(records)
            self._post([{"type": "records", "records": records}])

    def _post(self, batch: List[Dict[str, Any]]) -> None:
        if not batch or self._broken:
            return
        try:
            data = protocol.encode(batch)
        except Exception as exc:
            if len(batch) > 1:
                for message in batch:
                    self._post([message])
            else:
                kind = batch[0]["type"]
                print(f"Not sent to the server ({kind}): {exc}", flush=True)
            return
        try:
            self._connection.send_bytes(data)
        except OSError:
            # The server is gone; the reader sees the same and stops the run
            self._broken = True

    # The reader's thread

    def _read(self) -> None:
        while True:
            try:
                message = protocol.decode(self._connection.recv_bytes())
            except (EOFError, OSError):
                self.on_lost()
                self._stop()
                self._end_by_itself()
                return
            if message["type"] == "stop":
                self._stop()
            else:
                self.commands.append(message)
                self._arrived.set()

    def _stop(self) -> None:
        if not self.stop_requested:
            self.stop_requested = True
            threading.Thread(target=self._interrupt, daemon=True).start()

    def _interrupt(self) -> None:
        """Interrupts the simulation until its close has begun: one interrupt can be
        lost inside a process of the model whose failures do not stop the run."""
        main = threading.main_thread().ident
        assert main is not None  # it runs
        while not self.closing:
            if sys.platform == "win32":
                _thread.interrupt_main()
            else:
                signal.pthread_kill(main, signal.SIGINT)
            time.sleep(1.0)

    def _end_by_itself(self) -> None:
        """Ends the process at the limits the server would kill it at, because no
        server is left to do it."""
        clock = protocol.StopClock(time.monotonic())
        while True:
            time.sleep(0.5)
            state = self.close_state() if self.closing else None
            if state is not None:
                clock.closing(state[0], state[1], time.monotonic())
            if clock.expired(time.monotonic()):
                os._exit(1)
