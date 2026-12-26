import asyncio
import logging
import queue
import sys
import sysconfig
import warnings
from pathlib import Path
from types import FrameType
from typing import Any, Literal, Optional

import orjson

from desflow.connectors.egress.base import BaseEgress, drop_reserved_keys

logger = logging.getLogger(__name__)

_PREFIXES = {"telemetry": "[TEL]", "event": "[EVT]", "label": "[LBL]"}


_FORMATS = ("log", "json")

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

    def _shown(self, record: dict, shown: Optional[dict] = None) -> Any:
        """Returns what a record is written as: the record, or `shown` in its place,
        or only its value when the entry has `envelope` off. A ground-truth record is
        always written whole."""
        if not self.envelope and record.get("stream_type") != "label":
            return record.get("value")
        return record if shown is None else shown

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
        stdout_closed = False
        while True:
            try:
                # Receive a batch (list) of messages
                batch = egress_queue.get_nowait()
            except queue.Empty:
                # Yield to the event loop
                await asyncio.sleep(0.1)
                continue
            if not batch:
                continue
            if self.format == "json":
                if stdout_closed:
                    continue
                # sys.stdout is read at each write, so a caller that replaces it,
                # such as a test runner, receives the lines
                batch = drop_reserved_keys(batch, self)
                try:
                    text = "".join(
                        orjson.dumps(self._shown(r)).decode() + "\n" for r in batch
                    )
                except Exception as exc:
                    # A batch that cannot be encoded is logged, and the sink goes on
                    logger.error(f"Console: batch not printed: {exc}")
                    self.lost_records += len(batch)
                    continue
                try:
                    sys.stdout.write(text)
                    sys.stdout.flush()
                except BrokenPipeError:
                    # The reader, such as `head`, has closed the pipe. The sink goes
                    # on taking batches and drops them, so the run does not wait for
                    # a queue that nothing drains.
                    stdout_closed = True
                continue
            if not logger.isEnabledFor(logging.INFO):
                continue
            batch = drop_reserved_keys(batch, self)
            # Each line is the record without its stream type, which the prefix
            # names. The record is not altered: every egress provider is handed the
            # same dictionary objects, so removing a key here would also remove it
            # from what another attached sink writes.
            lines = [
                f"{_PREFIXES.get(data.get('stream_type', 'unknown'), '[EVT]')} "
                f"{self._shown(data, {k: v for k, v in data.items() if k != 'stream_type'})}"
                for data in batch
            ]
            logger.info("\n".join(lines))
