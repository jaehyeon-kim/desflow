"""A sink that works in a process of its own, for a run that makes records faster than
one process can both make and send them.

Python runs the code of one thread at a time, so a sink in the run's process takes its
time from the model. `Worker` is the run's side: it starts the process, gives it batches
and hears which of them are written. `main` is the other side: it builds the same sink
from the same arguments and runs it, so a retry, a refused record or a log line is the
same in both.

The process is started as a new Python program, not with `multiprocessing`, which would
import the user's script again and so needs it to have a `__main__` guard.
"""

import asyncio
import gc
import logging
import os
import pickle
import queue
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Mapping
from multiprocessing.connection import Connection
from typing import Any, Callable, List, Optional, Tuple

logger = logging.getLogger(__name__)

# How long a sink and its own process wait before each looks for something new, in
# real seconds: at first, and at most when nothing has come for a while.
SHORT_NAP = 0.0005
LONG_NAP = 0.02
# How long a process that was told to end may take before it is killed
_END_SECONDS = 10.0
_PLAIN = (str, int, float, bool, bytes, type(None))
# The module whose `main` runs in the process. `desflow profile` puts its own there
PROGRAM = __name__
# How many objects the sink's own process makes before Python looks for unused ones
_OBJECTS_BEFORE_A_COLLECTION = 100_000


def is_plain(value: Any) -> bool:
    """Whether a setting is data alone, which another process can build the sink from.

    A function or an object of the user's own may keep a state in the run's process, so
    a sink that has one stays there.

    Args:
        value: The setting.
    """
    if isinstance(value, Mapping):
        return all(is_plain(key) and is_plain(part) for key, part in value.items())
    if type(value) in (list, tuple):
        return all(is_plain(part) for part in value)
    return type(value) in _PLAIN


def _processors() -> int:
    """How many processors this process may use."""
    if hasattr(os, "sched_getaffinity"):
        return len(os.sched_getaffinity(0))
    return os.cpu_count() or 1


def can_work_apart() -> bool:
    """Whether a second process can start here and would have a processor to use."""
    return os.name == "posix" and bool(sys.executable) and _processors() > 1


class Worker:
    """The run's side of a sink in a process of its own.

    Args:
        factory: The class of the sink.
        arguments: What the class is called with.
        attributes: What is set on the sink after that, such as `envelope`.

    Raises:
        OSError: If the process cannot start.
    """

    def __init__(self, factory: type, arguments: dict, attributes: dict) -> None:
        self.ready = False
        # Whether the process ended, or could not build the sink
        self.gone = False
        # The error that ended the sink there
        self.error: Optional[BaseException] = None
        self.lost = 0
        self._given = 0
        self._taken = 0
        self._busy = False
        self._records: List[int] = []
        # The records of the batches taken that the sink had not written at the last word
        self._held = 0
        here, there = _pair()
        self._pipe = here
        fd = there.fileno()
        code = (
            f"import sys; sys.path[:] = {sys.path!r}; "
            f"from {PROGRAM} import main; main({fd})"
        )
        try:
            self._process = subprocess.Popen(
                [sys.executable, "-c", code],
                pass_fds=(fd,),
                stdin=subprocess.DEVNULL,
            )
        except BaseException:
            here.close()
            raise
        finally:
            there.close()
        level = logging.getLogger("desflow").getEffectiveLevel()
        self._send((factory, arguments, attributes, level))

    @property
    def waiting(self) -> int:
        """How many batches the sink has not taken, and one more while it writes."""
        return self._given - self._taken + bool(self._busy)

    @property
    def unwritten(self) -> int:
        """The records the sink has not taken, and those it had not written."""
        return sum(self._records) + self._held

    def _send(self, message: Any) -> None:
        try:
            self._pipe.send_bytes(pickle.dumps(message, 5))
        except OSError:
            self.gone = True

    def give(self, batches: List[list]) -> None:
        """Gives the sink batches to write.

        Args:
            batches: The batches, as the queue of a sink holds them.
        """
        data = pickle.dumps(batches, 5)
        self._given += len(batches)
        self._records.extend(map(len, batches))
        # The sink may take the batches before it says that it writes
        self._busy = True
        try:
            self._pipe.send_bytes(data)
        except OSError:
            self.gone = True

    def hear(self) -> None:
        """Takes in what the process has said since the last call."""
        try:
            while self._pipe.poll():
                self._note(*pickle.loads(self._pipe.recv_bytes()))
        except (EOFError, OSError):
            self.gone = True

    def _note(self, kind: str, *said: Any) -> None:
        if kind == "state":
            taken, given, busy, self.lost, self._held = said
            done = taken - self._taken
            self._taken = taken
            del self._records[:done]
            # What was given after the process spoke is not in what it said
            self._busy = busy or given < self._given
        elif kind == "log":
            name, level, text = said
            logging.getLogger(name).log(level, "%s", text)
        elif kind == "ready":
            self.ready = True
        else:
            self.error = _error_from(*said)
            self.gone = True

    def end(self) -> None:
        """Ends the sink there and its process, and takes in what it said last."""
        try:
            self._pipe.send_bytes(b"")
        except OSError:
            pass
        if not self.ready:
            # It has no record yet, so nothing waits for it to come up
            self._process.kill()
        until = time.monotonic() + _END_SECONDS
        while not self.gone and time.monotonic() < until:
            try:
                self._pipe.poll(0.1)
            except (EOFError, OSError):
                break
            self.hear()
        self._pipe.close()
        try:
            self._process.wait(max(0.1, until - time.monotonic()))
        except subprocess.TimeoutExpired:
            self._process.kill()
            self._process.wait()
        self.gone = True


def _pair() -> Tuple[Connection, Connection]:
    """The two ends of a connection between processes."""
    from multiprocessing import Pipe

    here, there = Pipe()
    return here, there  # type: ignore[return-value]


def _as_sent(error: BaseException) -> Tuple[Optional[bytes], str]:
    """An error as bytes, or as None when it cannot be copied, with its text."""
    try:
        data = pickle.dumps(error, 5)
        pickle.loads(data)
        return data, str(error)
    except Exception:
        return None, f"{type(error).__name__}: {error}"


def _error_from(data: Optional[bytes], text: str) -> BaseException:
    """The error that `_as_sent` wrote."""
    return RuntimeError(text) if data is None else pickle.loads(data)


class _Report(logging.Handler):
    """Sends each log line to the run, which writes it with its own handlers."""

    def __init__(self, say: Callable[..., None]) -> None:
        super().__init__()
        self._say = say

    def emit(self, record: logging.LogRecord) -> None:
        self._say("log", record.name, record.levelno, record.getMessage())


async def _work(pipe: Connection, sink: Any, say: Callable[..., None]) -> None:
    """Runs the sink on the batches that arrive, until the run ends it."""
    batches: queue.Queue = queue.Queue()
    given = 0
    last: Any = None
    nap = SHORT_NAP
    task = asyncio.ensure_future(sink.run(batches))
    say("ready")
    try:
        ended = False
        while not ended and not task.done():
            data = b""
            while pipe.poll():
                data = pipe.recv_bytes()
                if not data:
                    ended = True
                    break
                for batch in pickle.loads(data):
                    batches.put(batch)
                    given += 1
            # No other task runs between these reads, so they fit together
            left = batches.qsize()
            busy = bool(left or getattr(sink, "active_tasks", 0))
            state = (given - left, given, busy, sink.lost_records)
            if state != last:
                last = state
                say("state", *state, getattr(sink, "held_records", 0))
            # Longer and longer while the run sends nothing, as in a paced run
            nap = SHORT_NAP if busy or data else min(nap * 1.5, LONG_NAP)
            await asyncio.sleep(nap)
        if task.done() and not task.cancelled() and task.exception() is not None:
            say("state", given - batches.qsize(), given, False, sink.lost_records, 0)
            say("error", *_as_sent(task.exception()))
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    left = batches.qsize()
    say("state", given - left, given, bool(left), sink.lost_records, 0)


def main(fd: int) -> None:
    """Runs a sink in this process for the run at the other end of the connection.

    Args:
        fd: The connection's file descriptor.
    """
    # Ctrl-C reaches both processes. The run ends its sinks, and this one with them
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    pipe = Connection(fd)
    # What the process says waits here for a thread that sends it. The run does not read
    # while it sends batches, so a loop that waited for the run to read what it says,
    # and read no batch meanwhile, would wait for ever
    sayings: queue.SimpleQueue = queue.SimpleQueue()

    def say(*said: Any) -> None:
        sayings.put(pickle.dumps(said, 5))

    def send() -> None:
        while (data := sayings.get()) is not None:
            try:
                pipe.send_bytes(data)
            except OSError:
                return  # the run has ended

    speaker = threading.Thread(target=send, daemon=True)
    speaker.start()
    try:
        factory, arguments, attributes, level = pickle.loads(pipe.recv_bytes())
        logging.getLogger().addHandler(_Report(say))
        logging.getLogger("desflow").setLevel(level)
        try:
            sink = factory(**arguments)
            for name, value in attributes.items():
                setattr(sink, name, value)
            if hasattr(sink, "alone_in_process"):
                sink.alone_in_process()
        except Exception as error:
            say("error", *_as_sent(error))
            return
        # The records that wait here are many objects and no garbage. With Python's
        # settings its collector walked through them, and through all that was imported,
        # again and again
        gc.freeze()
        gc.set_threshold(_OBJECTS_BEFORE_A_COLLECTION)
        asyncio.run(_work(pipe, sink, say))
    except (EOFError, OSError):
        pass  # the run has ended without a word, as when it was killed
    finally:
        sayings.put(None)
        speaker.join(_END_SECONDS)
