import asyncio
import logging
import queue
import time
from pathlib import Path
from typing import Any, Dict, Optional, Tuple, Union

import yaml

from desflow.connectors._checks import checked_poll
from desflow.connectors.ingress.base import BaseIngress, parse_change

logger = logging.getLogger(__name__)

# How long after a modification time the file's bytes are still compared at each check
_RECENT_NS = 2_000_000_000


def _same(previous: Any, value: Any) -> bool:
    """Whether an entry's value is the one it had at the last valid read.

    Two NaN values are the same, because `nan == nan` is false and an entry that
    has not changed would otherwise be applied again at every edit of the file.
    """
    if isinstance(previous, float) and isinstance(value, float):
        if previous != previous and value != value:
            return True
    return bool(previous == value)


class FileIngress(BaseIngress):
    """
    Ingress provider that applies the entries of a local YAML file when you edit it.

    The file is a mapping of registry paths to values, one `path: value` line each:

        Shop.resources.packers.current_cap: 3
        Shop.arrival.orders.rate: 0.5

    The connector needs no service and no extra. It checks the file's modification
    time every `poll` wall-clock seconds and reads the file only when the time has
    changed. The file as it stands when the run starts counts as a first read.

    An entry is applied when it first appears or when its value differs from the
    last valid read. An entry that is removed changes nothing. A file that does not
    exist yet, or is empty, is waited for without a log line. A file that is not valid
    YAML, or is not a mapping, is logged as one WARNING line and skipped, and the next valid read
    is compared with the last valid one. An entry with an empty path or a null value
    is logged as one WARNING line and skipped, as the other ingress connectors do.

    Attributes:
        path (Path): The file to watch.
        poll (float): Wall-clock seconds between checks of the file's modification
            time.
    """

    def __init__(self, path: Union[str, Path], poll: float = 1.0):
        """
        Initializes the FileIngress.

        Args:
            path: The YAML file to watch. A relative path is relative to the
                working directory of the run.
            poll: Wall-clock seconds between checks of the file's modification
                time. The default is 1.0 second, so a saved edit lands within
                about one second; pass a smaller value for a faster reaction.
        """
        self.path = Path(path)
        self.poll = checked_poll(poll, "poll")

    async def run(self, ingress_queue: queue.Queue) -> None:
        """
        Watches the file and puts each new or changed entry on the queue.

        Args:
            ingress_queue: A thread-safe queue used to transmit the (path, value)
                updates to the SimulationRegistry.
        """
        modified: Optional[Tuple[int, int]] = None
        seen: Optional[bytes] = None
        previous: Dict[Any, Any] = {}
        away = False
        try:
            while True:
                try:
                    stat = self.path.stat()
                except FileNotFoundError:
                    # Waited for without a log line; a file created later is read
                    modified = None
                except OSError as error:
                    # Such as a network drive that is away for a moment
                    if not away:
                        logger.warning(
                            f"Cannot look at the ingress file {self.path}: {error}. "
                            f"It is tried again every {self.poll:g} s"
                        )
                    away, modified = True, None
                else:
                    away = False
                    stamp = (stat.st_mtime_ns, stat.st_size)
                    # A second save within one tick of the file system's clock keeps
                    # the modification time, and can keep the size. While the file
                    # is that new, its bytes are compared at each check.
                    recent = time.time_ns() - stat.st_mtime_ns < _RECENT_NS
                    if stamp != modified or recent:
                        try:
                            content: Optional[bytes] = self.path.read_bytes()
                        except OSError:
                            content = None
                        if stamp != modified or content != seen:
                            modified = stamp
                            seen = content
                            entries = self._read(content)
                            if entries is not None:
                                self._put_changes(entries, previous, ingress_queue)
                                previous = entries
                await asyncio.sleep(self.poll)
        except asyncio.CancelledError:
            pass

    def _read(self, content: Optional[bytes]) -> Optional[Dict[Any, Any]]:
        """Returns the mapping in the bytes read from the file, or None after logging
        why it is not valid. The bytes are the ones `run` compares, so what is applied
        is what was seen. None means the file could not be read."""
        if content is None:
            logger.warning(
                f"Skipped the ingress file {self.path}: it could not be read"
            )
            return None
        try:
            data = yaml.safe_load(content.decode("utf-8"))
        except (UnicodeDecodeError, yaml.YAMLError) as exc:
            logger.warning(f"Skipped the ingress file {self.path}: {exc}")
            return None
        if data is None:
            # An empty file, which an editor can leave for a moment while it saves,
            # holds no entries and is not an error.
            return None
        if not isinstance(data, dict):
            logger.warning(
                f"Skipped the ingress file {self.path}: expected a mapping of"
                f" paths to values, got {type(data).__name__}"
            )
            return None
        return data

    def _put_changes(
        self,
        entries: Dict[Any, Any],
        previous: Dict[Any, Any],
        ingress_queue: queue.Queue,
    ) -> None:
        """Puts the entries that are new or differ from the last valid read."""
        for path, value in entries.items():
            if path in previous and _same(previous[path], value):
                continue
            try:
                ingress_queue.put(parse_change({"path": path, "value": value}))
            except ValueError as exc:
                logger.warning(
                    f"Skipped an entry of the ingress file {self.path}: {exc}"
                )
