"""The processes that load user code: one for each run and one for each inspection.

They get no setting of the server and talk only to it, over a pipe. The modules that
load desflow are imported once the process has its own output and environment.
"""

import io
import os
import signal
import sys
import threading
import traceback
from pathlib import Path
from typing import Any, Dict, Optional

LOG_FILE = "run.log"
LOCK_FILE = ".lock"
FILES_FOLDER = "files"


def start(process: Any) -> None:
    """Starts a process of this module. Ctrl+C in the server's terminal does not reach
    it: the interrupt is held back until the process has its own session, and is
    then dropped, because the server ends the process itself.

    Args:
        process: The process, which `_set_up` prepares.
    """
    if sys.platform == "win32":
        process.start()
        return
    from multiprocessing import resource_tracker

    # Starting the tracker would let the interrupt through again
    resource_tracker.ensure_running()
    before = signal.pthread_sigmask(signal.SIG_BLOCK, [signal.SIGINT])
    try:
        process.start()
    finally:
        signal.pthread_sigmask(signal.SIG_SETMASK, before)


def main(connection: Any, spec: Dict[str, Any], output: Optional[int] = None) -> None:
    """The process of one run. It exits with 0 when the run ended or was stopped, and
    with 1 when it failed.

    Args:
        connection: The child's end of the pipe.
        spec: What to run, as `HostedRun` takes it, with its `work_dir` and `env`.
        output: Where it writes its log, or None for the file in its `work_dir`.
    """
    held = _set_up(spec, output)
    from desflow.server.child.link import Link

    link = Link(connection)
    if output is not None:
        from desflow.server.child.output import drop

        link.on_lost = drop
    try:
        link.start()
        from desflow.server.child.hosted import HostedRun

        HostedRun(spec, link).run()
    except (Exception, SystemExit, KeyboardInterrupt) as exc:
        link.closing = True
        if not _is_stop(exc, link.stop_requested):
            _print_error(exc)
            link.close()
            sys.exit(1)
        print("The run was stopped.", flush=True)
    link.close()
    held.close()


def _is_stop(exc: BaseException, stop_requested: bool) -> bool:
    """Whether the run ended because it was asked to. The interrupt can end a process
    of the model that had held the clock up, and the run then ends as too slow before
    it sees the interrupt."""
    if isinstance(exc, KeyboardInterrupt):
        return True
    late = isinstance(exc, RuntimeError) and "too slow for real time" in str(exc)
    return stop_requested and late


def inspect(connection: Any, spec: Dict[str, Any]) -> None:
    """The process of one inspection. It sends either `result` or `error`.

    Args:
        connection: The child's end of the pipe.
        spec: The `folder`, the `entry`, the `work_dir` and the `env`.
    """
    threading.Thread(target=_end_with, args=(connection,), daemon=True).start()
    _set_up(spec)
    from desflow.server.child import protocol

    answer: Dict[str, Any]
    try:
        from desflow.server.child.hosted import inspect_model

        answer = {"result": inspect_model(spec["folder"], spec["entry"])}
    except (Exception, SystemExit) as exc:
        answer = {"error": _error_text(spec, exc)}
    connection.send_bytes(protocol.encode(answer))


def _end_with(connection: Any) -> None:
    """Ends an inspection whose server is gone. The server sends nothing, so the read
    ends only with the pipe."""
    try:
        connection.recv_bytes()
    except (EOFError, OSError):
        os._exit(1)


def kill(process: Any) -> None:
    """Ends a process at once, with the processes that it started.

    Args:
        process: The `multiprocessing` process, which `_set_up` gave its own group.
    """
    if sys.platform != "win32" and process.pid is not None:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            pass  # it has not made its own group yet, or the group has ended
    process.kill()


def _set_up(spec: Dict[str, Any], output: Optional[int] = None) -> Any:
    """Gives the process its session, folder, output, environment and log, and holds
    the lock that says its folder is in use."""
    from desflow.server.locks import take_lock

    if sys.platform != "win32":
        # Its own session, so Ctrl+C in the server's terminal reaches only the server
        os.setsid()
        # Ignoring it drops one that came before
        handler = signal.signal(signal.SIGINT, signal.SIG_IGN)
        signal.pthread_sigmask(signal.SIG_UNBLOCK, [signal.SIGINT])
        signal.signal(signal.SIGINT, handler)
    work_dir = Path(spec["work_dir"])
    held = take_lock(work_dir / LOCK_FILE)
    files = work_dir / FILES_FOLDER
    files.mkdir(parents=True, exist_ok=True)
    os.chdir(files)
    log = output
    if log is None:
        flags = os.O_WRONLY | os.O_CREAT | os.O_APPEND
        log = os.open(work_dir / LOG_FILE, flags, 0o644)
    # A server without a console has neither
    for stream in (sys.__stdout__, sys.__stderr__):
        if isinstance(stream, io.TextIOWrapper):
            stream.flush()
            stream.reconfigure(
                encoding="utf-8", errors="backslashreplace", line_buffering=True
            )
    os.dup2(log, 1)
    os.dup2(log, 2)
    os.close(log)
    # New ones, because on Windows the first two may write to a console only. A line of
    # the model is in the log as soon as it is printed
    if output is None:
        sys.stdout, sys.stderr = _log_stream(1), _log_stream(2)
    else:
        from desflow.server.child import output as pipe

        sys.stdout, sys.stderr = pipe.stream(1), pipe.stream(2)
    os.environ.clear()
    os.environ.update(spec["env"])

    import logging

    from desflow.cli._common import setup_logging

    setup_logging(logging.INFO)
    return held


def _log_stream(descriptor: int) -> Any:
    return open(
        descriptor,
        "w",
        buffering=1,
        encoding="utf-8",
        errors="backslashreplace",
        closefd=False,
    )


def _print_error(exc: BaseException) -> None:
    """Writes why the run failed to its log: one line for a mistake in the model's
    file or in a start value, and the whole traceback otherwise."""
    from desflow.blueprint.loader import BlueprintError
    from desflow.server.child.hosted import RecordsLost

    if isinstance(exc, (BlueprintError, RecordsLost)):
        print(f"Error: {exc}", flush=True)
        return
    traceback.print_exception(exc)
    sys.stderr.flush()


def _error_text(spec: Dict[str, Any], exc: BaseException) -> str:
    """Why a version cannot be loaded, for the person who uploaded it."""
    from desflow.cli.check import error_place

    text = error_place(Path(spec["folder"]) / spec["entry"], exc)
    text = text.replace(f"{spec['folder']}{os.sep}", "")
    if isinstance(exc, FileNotFoundError):
        text += (
            ". A run does not work in the simulation's folder, so a main.py opens its "
            "own files with Path(__file__).parent"
        )
    return text
