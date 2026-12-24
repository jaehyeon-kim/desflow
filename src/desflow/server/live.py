"""What the server holds in memory about a run: its newest records and its state now."""

import threading
from collections import deque
from datetime import datetime, timezone
from typing import Any, Deque, Dict, List, Mapping, Optional, Tuple

from desflow.server.child.protocol import History

KEPT_RECORDS = 5000

Item = Tuple[int, str, Dict[str, Any]]


class LiveRun:
    """The live state of one run. The thread that reads the run's pipe writes it, and
    the routes and pages read it.

    Attributes:
        values: The current value of each parameter.
        telemetry: The latest value of each telemetry name.
        sim_ts: The simulation clock at the last report.
        last_step_at: When the simulation last moved.
        batches_left: The batches the sinks still have to write, once the run closes.
        records: How many events and telemetry records the run has published.
        dropped: How many records did not reach the server.
        ended: Whether the run has ended.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._items: Deque[Item] = deque(maxlen=KEPT_RECORDS)
        self._number = 0
        self._history = History(10.0)
        self.values: Dict[str, Any] = {}
        self.telemetry: Dict[str, Any] = {}
        self.sim_ts: Optional[float] = None
        self.last_step_at: Optional[datetime] = None
        self.batches_left: Optional[int] = None
        self.records: Dict[str, int] = {"events": 0, "telemetry": 0}
        self.dropped = 0
        self.ended = False

    def take(self, message: Mapping[str, Any]) -> None:
        """Takes one message of the run.

        Args:
            message: The message, as `child/protocol.py` describes.
        """
        kind = message["type"]
        with self._lock:
            if kind == "records":
                for record in message["records"]:
                    self._add(record["stream_type"], record)
                    if record["stream_type"] == "telemetry":
                        self.telemetry[record["path_id"]] = record["value"]
            elif kind == "status":
                self.values.update(message["values"])
            elif kind == "change":
                self.values[message["change"]["path"]] = message["change"]["new"]
                self._add("change", message["change"])
            elif kind == "progress":
                self.values.update(message["values"])
                self.sim_ts = message["sim_ts"]
                self.last_step_at = moment(message["last_step_at"])
                self.records = {
                    "events": message["events"],
                    "telemetry": message["telemetry"],
                }
                self.dropped = message["dropped"]
            elif kind == "history":
                self._history.merge(message)
            elif kind == "closing":
                self.batches_left = message["batches"]

    def add_status(self, status: str, error: Optional[str] = None) -> None:
        """Adds a change of the run's status to its stream.

        Args:
            status: The new status.
            error: Why it failed, when it did.
        """
        with self._lock:
            self._add("status", {"status": status, "error": error})

    def end(self, status: str, error: Optional[str]) -> None:
        """Marks the run as ended, after which its stream closes.

        Args:
            status: Its last status.
            error: Why it failed, when it did.
        """
        self.add_status(status, error)
        self.ended = True

    def since(self, number: int, kinds: Optional[List[str]] = None) -> List[Item]:
        """The items after a number that are still held, oldest first.

        Args:
            number: The number of the last item the reader has, or 0.
            kinds: The kinds to give, or None for all.
        """
        with self._lock:
            newest = self._number - number
            if newest <= 0:
                return []
            skip = max(0, len(self._items) - newest)
            items = list(self._items)[skip:]
        return [item for item in items if kinds is None or item[1] in kinds]

    @property
    def last_number(self) -> int:
        """The number of the newest item, or 0."""
        return self._number

    def history(self) -> Dict[str, Any]:
        """The telemetry history so far, in the shape the API gives."""
        with self._lock:
            return self._history.document()

    def _add(self, kind: str, data: Dict[str, Any]) -> None:
        self._number += 1
        self._items.append((self._number, kind, data))


def moment(seconds: float) -> datetime:
    """A time in seconds since 1970 as a time in UTC.

    Args:
        seconds: The seconds.
    """
    return datetime.fromtimestamp(seconds, timezone.utc)
