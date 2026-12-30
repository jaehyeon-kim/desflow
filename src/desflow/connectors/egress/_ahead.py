"""The `run` loop of the file sinks and the Iceberg sink: it prepares the batches that
wait while an earlier one is written.

A write gives the interpreter lock back many times, and a model that runs beside it keeps
the lock for 5 ms each time. A sink that takes one batch after the other so falls behind,
and the records that wait slow the run down: they fill memory, and the garbage collector
visits each of them. Preparing a batch takes the lock once, and what it leaves is small.
"""

import asyncio
import logging
import queue
import threading
from collections import deque
from typing import Any, Awaitable, Callable, Deque, List, Optional, Tuple

# Batches are prepared until those not written yet hold this many records. The others
# stay in the queue, which makes the model wait when it is full
_RECORDS_AHEAD = 500_000
# Batches that wait are joined into one write of at most this many records
_RECORDS_JOINED = 100_000
_IDLE_SECONDS = 0.1
_TAKE_SECONDS = 0.05


class WriteAhead:
    """Prepares a sink's batches in one thread and writes them, in order, in another."""

    def __init__(
        self,
        sink: Any,
        batches: queue.Queue,
        prepare: Callable[[list], Any],
        write: Callable[[Any], int],
        name: str,
        done: str,
        logger: logging.Logger,
        in_thread: Callable[..., Awaitable[Any]] = asyncio.to_thread,
        joins: Optional[Callable[[Any], bool]] = None,
        join: Optional[Callable[[List[Any]], Any]] = None,
    ):
        """
        Holds what the loop works with. `run` starts it.

        Args:
            sink: The sink, whose `active_tasks` and `lost_records` it keeps.
            batches: The sink's queue. Nothing else takes from it.
            prepare: Turns a batch into what `write` takes. It runs beside `write`, so
                it leaves the counts of the sink, such as `lost_records`, to it.
            write: Writes what `prepare` returned, and returns the files or commits made.
            name: The sink's name in a log line, such as `JSONL Writer`.
            done: What a log line says of the batches written, such as `Processed`.
            logger: The logger of the sink's module.
            in_thread: Runs `write` in a thread and waits for it.
            joins: Whether a prepared batch may be written with others in one write.
                None writes each batch alone.
            join: Makes one prepared batch of several, in their order. `joins`
                accepted each of them.
        """
        self.written = 0
        self._sink = sink
        self._batches = batches
        self._prepare = prepare
        self._write = write
        self._name = name
        self._done = done
        self._logger = logger
        self._in_thread = in_thread
        self._joins = joins
        self._join = join
        # Each batch prepared and not written: its records, and what `prepare` returned
        # or raised
        self._ready: Deque[Tuple[int, Any]] = deque()
        self._records = 0
        self._stopped = False
        self._lock = threading.Lock()

    async def run(self) -> None:
        """Writes the batches of the queue until it is cancelled. What is prepared and
        not written by then is counted in the sink's `lost_records`."""
        writer: Optional[asyncio.Future] = None
        self._sink._closed = False
        try:
            while True:
                if self._batches.qsize() and self._records < _RECORDS_AHEAD:
                    await asyncio.to_thread(self._prepare_waiting)
                if writer is not None and writer.done():
                    writer.result()
                    writer = None
                if writer is None and self._ready:
                    writer = asyncio.ensure_future(self._in_thread(self._write_ready))
                if writer is not None:
                    await asyncio.wait({writer}, timeout=_TAKE_SECONDS)
                    continue
                # The queue reads a request as "all I took is written", so an empty
                # queue is asked only now
                if not self._batches.qsize():
                    try:
                        batch = self._batches.get_nowait()
                    except queue.Empty:
                        await asyncio.sleep(_IDLE_SECONDS)
                    else:
                        # It came between the two calls
                        self._count(1, len(batch))
                        await asyncio.to_thread(self._prepare_one, batch)
        finally:
            self._stop()
            if writer is not None:
                # The wait for the thread ends, and the write in progress goes on
                writer.cancel()
                await asyncio.gather(writer, return_exceptions=True)

    def _count(self, tasks: int, records: int) -> None:
        """Adds to the batches in progress, which the end of the run waits for, and to
        the records they hold. Both threads call it."""
        with self._lock:
            self._sink.active_tasks = getattr(self._sink, "active_tasks", 0) + tasks
            self._records += records

    def _prepare_waiting(self) -> None:
        """Takes and prepares the batches that wait, up to the limit."""
        while (
            self._batches.qsize()
            and self._records < _RECORDS_AHEAD
            and not self._stopped
        ):
            # Counted first, so a batch is always either in the queue or in progress
            self._count(1, 0)
            batch = self._batches.get_nowait()
            self._count(0, len(batch))
            self._prepare_one(batch)

    def _prepare_one(self, batch: list) -> None:
        """Prepares one batch that is counted already."""
        try:
            prepared = self._prepare(batch)
        except Exception as exc:
            prepared = exc  # logged in its turn, by `_write_ready`
        with self._lock:
            if not self._stopped:
                self._ready.append((len(batch), prepared))
                return
            self._sink.lost_records += len(batch)
        self._count(-1, -len(batch))

    def _write_ready(self) -> None:
        """Writes the batches that are prepared, in order."""
        while True:
            with self._lock:
                if not self._ready:
                    return
                records, prepared = self._ready.popleft()
            taken = 1
            try:
                if isinstance(prepared, Exception):
                    raise prepared
                if self._joins is not None and self._joins(prepared):
                    waiting = self._take_joined(records)
                    if waiting:
                        assert self._join is not None  # given with `joins`
                        taken += len(waiting)
                        records += sum(count for count, _ in waiting)
                        prepared = self._join([prepared, *(one for _, one in waiting)])
                        del waiting
                written = self._write(prepared)
            except Exception as exc:
                # A batch that fails is logged, and the sink goes on
                self._logger.error(f"{self._name}: batch not written: {exc}")
                with self._lock:
                    self._sink.lost_records += records
                written = 0
            finally:
                self._count(-taken, -records)
            del prepared
            if not written:
                continue
            # Only what was written counts; log a heartbeat every 10
            self.written += written
            if self.written % 10 == 0:
                left = self._batches.qsize() + len(self._ready)
                self._logger.info(
                    f"{self._name}: {self._done} {self.written} batches. "
                    f"(~{left} batches waiting in queue)"
                )

    def _take_joined(self, records: int) -> List[Tuple[int, Any]]:
        """Takes the prepared batches that go into one write with a batch of `records`
        records: those next in line, up to the limit or to one that `joins` refuses."""
        assert self._joins is not None
        taken: List[Tuple[int, Any]] = []
        while True:
            with self._lock:
                if not self._ready:
                    return taken
                following = self._ready[0]
            records += following[0]
            if (
                records > _RECORDS_JOINED
                or isinstance(following[1], Exception)
                or not self._joins(following[1])
            ):
                return taken
            with self._lock:
                # The end of the run may have given it up meanwhile
                if not self._ready:
                    return taken
                taken.append(self._ready.popleft())

    def _stop(self) -> None:
        """Gives up the batches that are not being written yet."""
        self._sink._closed = True
        with self._lock:
            self._stopped = True
            left = [records for records, _ in self._ready]
            self._ready.clear()
            if left:
                self._sink.lost_records += sum(left)
        if left:
            self._count(-len(left), -sum(left))
