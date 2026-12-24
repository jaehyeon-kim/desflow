"""A lock on a file that the operating system releases when its process ends."""

import sys
from pathlib import Path
from typing import IO, Optional


def take_lock(path: Path) -> Optional[IO[bytes]]:
    """Takes the lock on a file, which is made when it is missing.

    Args:
        path: The file.

    Returns:
        Optional[IO[bytes]]: The open file, which holds the lock until it is closed, or
            None when another process holds it.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    held = open(path, "a+b")  # noqa: SIM115
    try:
        if sys.platform == "win32":
            import msvcrt

            held.seek(0)
            msvcrt.locking(held.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        held.close()
        return None
    return held
