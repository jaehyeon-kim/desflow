"""How a run hands its changes over and gets those of all runs.

`Link` is the only thing that a run knows of the others, so the way that the bytes take
can change without a change of the run. `PipeLink` goes through the main process of a job
on one computer, and `store.StoreLink` through a store that several computers reach.
"""

import _thread
import os
import pickle
import signal
import sys
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Dict, NamedTuple, Optional, Protocol

from desflow.analysis.models import RunResult
from desflow.split.memory import Collector
from desflow.split.windows import Swap, Taken

# How long a stopped run is given to close its sinks: the default drain_stall_seconds of
# 30 plus 5, as `desflow run --watch` gives it
STOP_WAIT = 35


@dataclass(frozen=True)
class RunEnd:
    """What one run of a job gives when it has ended.

    Attributes:
        index: The number of the run, from 0.
        result: What it measured.
        lost: The sinks that lost records, with how many, as
            `DynamicRealtimeEnvironment.lost_records` gives them.
    """

    index: int
    result: RunResult
    lost: Dict[str, int] = field(default_factory=dict)


class Failure(NamedTuple):
    """Why a run has failed.

    Attributes:
        message: One sentence that names the run.
        trace: The traceback, or None when the message says it all.
    """

    message: str
    trace: Optional[str] = None


class JobStopped(BaseException):
    """The run ends because the job does: another run failed, or the user stopped it. It
    is no `Exception`, so the code of a model does not catch it."""


class Link(Protocol):
    """What a run uses to reach the other runs of its job."""

    def swap(self, number: int, swap: Swap) -> Taken:
        """Hands over the changes of a window and waits for those of all runs.

        Args:
            number: The number of the window, from 1.
            swap: The changes of this run.

        Returns:
            Taken: The changes of each run that took part, in the order of the runs.

        Raises:
            JobStopped: If the job ends.
        """

    def fail(self, failure: Failure) -> None:
        """Tells the others that this run has failed.

        Args:
            failure: Why.
        """

    def closing(self) -> None:
        """Says that the run closes its sinks now, which nothing may interrupt."""


# The kinds of message that a run sends to the main process
WINDOW, FAILED, ENDED = range(3)


class PipeLink:
    """The link of a run whose main process is on the same computer.

    A thread waits for the word of the main process that the job ends, and interrupts the
    simulation. The run is then closed as Ctrl+C closes an ordinary run. When the main
    process is gone, the pipe is closed, and the run ends in the same way.

    Args:
        data: The run's end of the pipe for changes.
        control: The run's end of the pipe on which the main process ends the run.
    """

    def __init__(self, data: Any, control: Any):
        self._data = data
        self._control = control
        # This process belongs to desflow, so its collector may be set
        self._collector = Collector()
        self._stopped = False
        self._closing = False
        signal.signal(signal.SIGINT, self._interrupted)
        signal.signal(signal.SIGTERM, self._terminated)
        if sys.platform != "win32":
            # The main process blocked it, so a Ctrl+C cannot end a run that starts
            signal.pthread_sigmask(signal.SIG_UNBLOCK, [signal.SIGINT])
        threading.Thread(target=self._wait_for_stop, daemon=True).start()

    def _interrupted(self, *_: Any) -> None:
        # Ctrl+C reaches every process of a terminal. The main process alone acts on it,
        # and then tells the runs
        if self._stopped and not self._closing:
            raise JobStopped

    def _terminated(self, *_: Any) -> None:
        if not self._closing:
            raise KeyboardInterrupt

    def _wait_for_stop(self) -> None:
        orphaned = False
        try:
            self._control.recv_bytes()
        except (EOFError, OSError):
            orphaned = True
        self._stopped = True
        since = time.monotonic()
        main = threading.main_thread().ident
        assert main is not None  # it runs
        while not self._closing or orphaned:
            # Again and again, because one interrupt can be lost inside a process of the
            # model whose failures do not stop the run
            if not self._closing:
                if sys.platform == "win32":
                    _thread.interrupt_main()
                else:
                    signal.pthread_kill(main, signal.SIGINT)
            time.sleep(1.0)
            if orphaned and time.monotonic() - since > STOP_WAIT:
                os._exit(1)  # no main process is left to end a run that hangs

    def swap(self, number: int, swap: Swap) -> Taken:
        """See `Link.swap`.

        Args:
            number: The number of the window, from 1.
            swap: The changes of this run.
        """
        try:
            self._send((WINDOW, (swap, self._collector.is_due())))
            data = self._data.recv_bytes()
        except (EOFError, OSError):
            raise JobStopped from None  # the main process is gone
        if not data:
            raise JobStopped
        taken, collects = pickle.loads(data)
        if collects:
            self._collector.collect()
        return taken

    def fail(self, failure: Failure) -> None:
        """See `Link.fail`.

        Args:
            failure: Why.
        """
        self._last((FAILED, failure))

    def end(self, end: RunEnd) -> None:
        """Says that the run has ended well.

        Args:
            end: What it gives.
        """
        self._last((ENDED, end))

    def closing(self) -> None:
        """See `Link.closing`."""
        self._closing = True

    def _send(self, message: Any) -> None:
        self._data.send_bytes(pickle.dumps(message, pickle.HIGHEST_PROTOCOL))

    def _last(self, message: Any) -> None:
        try:
            self._send(message)
        except OSError:
            pass  # the main process is gone, so nobody reads it
