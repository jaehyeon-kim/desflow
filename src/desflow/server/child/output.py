"""The pipe that a run with secrets writes its log to, in place of the file."""

import io
import os
import sys
from multiprocessing import reduction
from typing import Any, Tuple


class PipeEnd:
    """The writing end of a pipe, as an argument of a process that is started. The
    process gets it as an open descriptor.

    Args:
        descriptor: The descriptor in this process, which stays open here.
    """

    def __init__(self, descriptor: int):
        self.descriptor = descriptor

    def __reduce__(self) -> Tuple[Any, ...]:
        # As multiprocessing does it for its own connections
        if sys.platform == "win32":
            import msvcrt

            handle = msvcrt.get_osfhandle(self.descriptor)
            generic_write = 0x40000000
            return _opened, (reduction.DupHandle(handle, generic_write),)
        return _opened, (reduction.DupFd(self.descriptor),)


def _opened(copy: Any) -> int:
    """The descriptor in the new process."""
    found = copy.detach()
    if sys.platform == "win32":
        import msvcrt

        return msvcrt.open_osfhandle(found, os.O_WRONLY)
    return found


def drop() -> None:
    """Sends what the process prints from now on to nowhere, because the server that read
    the pipe is gone. A run then still writes its last records."""
    nowhere = os.open(os.devnull, os.O_WRONLY)
    os.dup2(nowhere, 1)
    os.dup2(nowhere, 2)
    os.close(nowhere)


class _Pipe(io.FileIO):
    """One of the two outputs, whose write does not fail when the reader is gone."""

    def write(self, data: Any) -> int:
        """Writes to the pipe.

        Args:
            data: What to write.
        """
        try:
            return super().write(data)
        except OSError:
            drop()
            return len(data)


def stream(descriptor: int) -> io.TextIOWrapper:
    """An output of the process that writes to the pipe line by line.

    Args:
        descriptor: 1 or 2.
    """
    return io.TextIOWrapper(
        io.BufferedWriter(_Pipe(descriptor, "w", closefd=False)),
        encoding="utf-8",
        errors="backslashreplace",
        line_buffering=True,
    )
