import asyncio
import logging
import queue
import re
import sys
import sysconfig
import warnings
import weakref
from pathlib import Path
from types import FrameType
from typing import Literal, Optional

import orjson

from desflow.connectors._threads import run_in_daemon_thread
from desflow.connectors.egress.base import BaseEgress, drop_reserved_keys

logger = logging.getLogger(__name__)

_PREFIXES = {"telemetry": "[TEL]", "event": "[EVT]", "label": "[LBL]"}
# How the text of a record begins when its stream type comes first, as in every record
# the environment makes, and the line that takes its place
_STARTS = {
    kind: (f"{{'stream_type': {kind!r}, ", f"{prefix} {{")
    for kind, prefix in _PREFIXES.items()
}


_FORMATS = ("log", "json")
# What every reserved key starts with. A regular expression finds it in a long text in a
# quarter of the time that `in` takes
_UNDERSCORES = re.compile(b"__")
# One lock for the consoles of each event loop, which is one run. Each writes in a thread,
# and the lock gives them their turns in the order they ask. Without it a run with two of
# them would print its lines in another order from one time to the next
_turns: "weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock]" = (
    weakref.WeakKeyDictionary()
)

# The folders whose frames a warning skips: the desflow package, then the standard
# library, the installed packages, such as typer under `desflow run`, and the
# command scripts, such as the `desflow` command itself
_PACKAGE = str(Path(__file__).resolve().parents[2])
_LIBRARIES = tuple(
    {
        # Each folder as written and with its links resolved, since a frame's file
        # name may use either
        form
        for name in ("stdlib", "platstdlib", "purelib", "platlib", "scripts")
        if (path := sysconfig.get_paths().get(name))
        for form in (path, str(Path(path).resolve()))
    }
)
# The folders installed packages sit in under any environment. `uv run --with` runs
# an overlay environment whose own folders `sysconfig` names, while the project's
# packages, such as typer, load from another environment's site-packages
_PACKAGE_FOLDERS = {"site-packages", "dist-packages"}


def _is_library(name: str) -> bool:
    """Whether a frame's file is in the standard library or an installed package."""
    return name.startswith(_LIBRARIES) or not _PACKAGE_FOLDERS.isdisjoint(
        Path(name).parts
    )


def _caller_level() -> int:
    """The `stacklevel` of a warning raised in `_load_libraries`, called from
    `setup_egress`: the first line of the caller's own code, such as a script's
    `app.run()`. When every frame is desflow, the standard library or an installed
    package, as under `desflow run`, it names the line of `setup_egress`."""
    level = 2
    frame: Optional[FrameType] = sys._getframe(2)
    while frame is not None:
        name = frame.f_code.co_filename
        # A frame of code with no file, such as `<string>` in a child process
        # that `desflow run --watch` starts, is no line to name
        if not name.startswith(("<", _PACKAGE)) and not _is_library(name):
            return level
        frame = frame.f_back
        level += 1
    return 2


def _shows_info(source: logging.Logger) -> bool:
    """Whether an INFO record of `source` would reach a handler that shows it.

    It reads what can be read before the run: `logging.disable`, the logger's
    `disabled` flag (which `logging.config.dictConfig` and `fileConfig` set on the
    loggers that exist when they run), its effective level, its filters, and the
    handlers of the logger and its parents while `propagate` is true. A handler
    counts when it is not a `NullHandler`, its level is at most INFO and its
    filters pass. Filters decide for each record, so they are tried on one sample
    INFO record, and a filter that reads the message may decide otherwise for the
    real records. `logging.lastResort` takes only WARNING and above, so it does not
    count.
    """
    if source.disabled or source.manager.disable >= logging.INFO:
        return False
    if source.getEffectiveLevel() > logging.INFO:
        return False
    sample = source.makeRecord(source.name, logging.INFO, "", 0, "", (), None)
    if not source.filter(sample):
        return False
    current: Optional[logging.Logger] = source
    while current is not None:
        for handler in current.handlers:
            if (
                not isinstance(handler, logging.NullHandler)
                and handler.level <= logging.INFO
                and handler.filter(sample)
            ):
                return True
        current = current.parent if current.propagate else None
    return False


def _quiet_console_message(source: logging.Logger) -> str:
    """The one warning of a `log` console whose records no handler would show. It
    names no single cause, because logging has many ways to hide a record, and lists
    the ways to show them."""
    return (
        f"ConsoleEgress writes its records as INFO log records of the logger "
        f"{source.name}, and the logging set-up would show none of them, so it "
        f'prints nothing. To see them, use ConsoleEgress(format="json") (format: '
        f"json in a blueprint); or let desflow log at INFO with "
        f"simulation.log_level: info or desflow run --log-level info; or call "
        f'logging.getLogger("{source.name}").setLevel(logging.INFO); or, when no '
        f"handler is set up, call logging.basicConfig(level=logging.INFO); and check "
        f"that logging.disable was not called, and that a logging.config.dictConfig "
        f"set disable_existing_loggers to False."
    )


class ConsoleEgress(BaseEgress):
    """
    Local egress provider that outputs simulation data to the console.

    This connector serves as a debugging and local development tool. The `log`
    format logs each batch, distinguishing telemetry metrics from discrete events
    by prefixes. The `json` format writes each record to stdout as one JSON line,
    with its `stream_type`, for a pipe such as `jq`.
    """

    def __init__(self, format: Literal["log", "json"] = "log"):
        """
        Chooses how records are written.

        Args:
            format: `log` logs each batch at INFO level, one prefixed line per
                record. `json` writes one JSON line per record to stdout at any
                log level, because it is output, not a log.

        Raises:
            ValueError: If `format` is neither `log` nor `json`.
        """
        if format not in _FORMATS:
            raise ValueError(f"format must be log or json, got {format!r}")
        self.format = format

    # The console loads no library. It overrides this hook only because
    # setup_egress calls it before the run, which is when the warning must come
    def _load_libraries(self) -> None:
        """Warns, before the run starts, when the `log` format would print nothing.

        `setup_egress` calls this for each provider before the run. The console
        imports no library, so it uses the call to check its logger. The warning is
        a Python warning, not a log record: the `desflow` logger has a
        `NullHandler`, so with no logging set up a log record goes nowhere, and a
        script run with `python FILE` would print nothing at all. Python prints a
        warning on stderr unless its filters hide it.

        It warns when `_shows_info` finds that no handler would show an INFO record
        of the console's logger, with one message that lists the ways to show the
        records. `desflow run` sets up logging at INFO, so a blueprint run gets the
        warning only when `simulation.log_level` or `--log-level` sets a higher
        level. The warning names the first line of the caller's own code, such as
        a script's `app.run()`; under `desflow run`, where no frame is the user's
        code, it names the line of `setup_egress` that prepares the sinks.
        """
        if self.format == "log" and not _shows_info(logger):
            warnings.warn(_quiet_console_message(logger), stacklevel=_caller_level())

    def _json(self, batch: list) -> str:
        """The JSON lines of a batch, without the reserved keys of the values.

        One search of the finished lines costs less than a look at the keys of every
        record, and few records have a reserved key. They all start with `__`."""
        try:
            lines = self._encoded(batch)
        except Exception:
            # The value of a reserved key may be one that JSON does not have
            lines = None
        if lines is None or (_UNDERSCORES.search(lines) and b'"__' in lines):
            lines = self._encoded(drop_reserved_keys(batch, self))
        return lines.decode()

    def _encoded(self, batch: list) -> bytes:
        """The JSON lines of a batch. With `envelope` off a line is the event's value,
        and a ground-truth record is still written whole."""
        if not self.envelope:
            batch = [
                r if r.get("stream_type") == "label" else r.get("value") for r in batch
            ]
        return b"".join(
            [orjson.dumps(r, option=orjson.OPT_APPEND_NEWLINE) for r in batch]
        )

    def _line(self, record: dict) -> str:
        """The line of a record in the `log` format: the record without its stream type,
        which the prefix names, or only its value with `envelope` off."""
        kind = record.get("stream_type", "unknown")
        if self.envelope or kind == "label":
            begins = _STARTS.get(kind)
            if begins is not None:
                # To cut the stream type off the text costs less than a copy of the
                # record without it
                text = repr(record)
                if text.startswith(begins[0]):
                    return begins[1] + text[len(begins[0]) :]
            # The record is not altered: every egress provider is handed the same
            # dictionary objects, so removing a key here would also remove it from
            # what another attached sink writes
            shown = {k: v for k, v in record.items() if k != "stream_type"}
        else:
            shown = record.get("value")  # type: ignore[assignment]
        return f"{_PREFIXES.get(kind, '[EVT]')} {shown}"

    async def run(self, egress_queue: queue.Queue) -> None:
        """
        Continuously polls the egress queue and writes each batch.

        This method implements an asynchronous polling loop. It extracts batches
        from the internal queue. With the `json` format it writes each batch to
        stdout in one write, one JSON line per record as published. With the
        `log` format it writes each batch with one log call at INFO
        level, one line per record, each line starting with a prefix:
        - [TEL]: Telemetry data (e.g., resource utilization, queue lengths).
        - [EVT]: Event data (e.g., task lifecycle transitions).
        - [LBL]: Ground-truth records, on a sink added with `when: labels`.

        One call per batch rather than per record costs far less (issue #24), so
        the logging format's prefix, such as the time and level, appears on the
        first line of each batch only.

        Args:
            egress_queue: A thread-safe queue containing lists of dictionaries
                (batches) generated by the EgressMixIn.

        Note:
            If the queue is empty, the method yields control to the asyncio
            event loop for a short duration to prevent CPU pinning.
        """
        self._stdout_closed = False
        self._stopped = False
        self.active_tasks = 0
        turn = _turns.setdefault(asyncio.get_running_loop(), asyncio.Lock())
        try:
            while True:
                if not egress_queue.qsize():
                    # Yield to the event loop
                    await asyncio.sleep(0.1)
                    continue
                # In a thread, because a reader that has paused, such as `less`, holds
                # the write, and the other sinks share this loop. It counts as in
                # progress before it takes a batch, so the end of the run waits for it
                self.active_tasks = 1
                try:
                    async with turn:
                        await run_in_daemon_thread(self._write_waiting, egress_queue)
                finally:
                    self.active_tasks = 0
        finally:
            self._stopped = True

    def _write_waiting(self, egress_queue: queue.Queue) -> None:
        """Writes the batches that wait, one after the other. One call for all of them
        costs less than a change of thread for each."""
        while not self._stopped:
            try:
                batch = egress_queue.get_nowait()
            except queue.Empty:
                return
            if batch:
                self._write(batch)

    def _write(self, batch: list) -> None:
        """Writes one batch in the format of the sink."""
        if self.format == "json":
            if self._stdout_closed:
                return
            # sys.stdout is read at each write, so a caller that replaces it, such as
            # a test runner, receives the lines
            try:
                text = self._json(batch)
            except Exception as exc:
                # A batch that cannot be encoded is logged, and the sink goes on
                logger.error(f"Console: batch not printed: {exc}")
                self.lost_records += len(batch)
                return
            try:
                sys.stdout.write(text)
                sys.stdout.flush()
            except BrokenPipeError:
                # The reader, such as `head`, has closed the pipe. The sink goes on
                # taking batches and drops them, so the run does not wait for a queue
                # that nothing drains.
                self._stdout_closed = True
            return
        if not logger.isEnabledFor(logging.INFO):
            return
        batch = drop_reserved_keys(batch, self)
        logger.info("\n".join([self._line(record) for record in batch]))
