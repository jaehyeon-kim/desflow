"""What the server holds in memory about a run: its newest records and its state now."""

import threading
import time
from collections import deque
from datetime import datetime, timezone
from typing import Any, Deque, Dict, List, Mapping, Optional, Tuple

from desflow.server.child.protocol import History, encode
from desflow.server.domain import with_keys

KEPT_RECORDS = 5000
# The same in bytes, for a run with large records
_KEPT_BYTES = 10 * 1024 * 1024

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
        log: The last lines of the run's log, when a worker sends them.
        movements: The way of each entity through the run, from its end until it is
            stored.
        ended: Whether the run has ended.
        simulation: The run's simulation, in the process that runs it.
        sim_id: The model's sim id, once the run has reported it.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._items: Deque[Item] = deque()
        self._sizes: Deque[int] = deque()
        self._size = 0
        self._number = 0
        self._history = History(10.0)
        self.values: Dict[str, Any] = {}
        self.telemetry: Dict[str, Any] = {}
        self.sim_ts: Optional[float] = None
        self.last_step_at: Optional[datetime] = None
        self.batches_left: Optional[int] = None
        self.records: Dict[str, int] = {"events": 0, "telemetry": 0}
        self.dropped = 0
        self.log: Optional[List[str]] = None
        self.movements: Optional[Dict[str, Any]] = None
        self.ended = False
        self.simulation: Optional[str] = None
        self.sim_id: Optional[str] = None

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
                self.sim_id = message.get("sim_id")
                self.values.update(message["values"])
            elif kind == "change":
                change = message["change"]
                path, key, new = change["path"], change.get("key"), change["new"]
                if key is not None:
                    entry = [] if change.get("removed") else [new]
                    new = with_keys(self.values.get(path), {key: entry})
                self.values[path] = new
                self._add("change", change)
            elif kind == "progress":
                self.values.update(message["values"])
                for path, entries in message.get("entries", {}).items():
                    self.values[path] = with_keys(self.values.get(path), entries)
                self.sim_ts = message["sim_ts"]
                self.last_step_at = moment(message["last_step_at"])
                self.records = {
                    "events": message["events"],
                    "telemetry": message["telemetry"],
                }
                self.dropped = message["dropped"]
            elif kind == "history":
                self._history.merge(message)
            elif kind == "movements":
                self.movements = message["movements"]
            elif kind == "closing":
                self.batches_left = message["batches"]
            elif kind == "new_status":
                self._add("status", message["data"])
            elif kind == "log":
                self.log = message["lines"]
            elif kind == "state":
                self._take_state(message)

    def _take_state(self, message: Mapping[str, Any]) -> None:
        self.values.update(message["values"])
        self.telemetry.update(message["telemetry"])
        self.records = message["counts"]
        self.dropped = message["dropped"]
        self.batches_left = message["batches"]

    def take_row(self, content: Mapping[str, Any], history: bool = True) -> None:
        """Takes a row of messages that the run's worker has written.

        Args:
            content: What `OutgoingRun.unsent` gave.
            history: Whether to take its part of the telemetry history. Each part goes on
                from the one before, so it is left out when rows after it are deleted.
        """
        with self._lock:
            # Rows before this one may have been deleted, with their items
            self._number = max(self._number, content["after"])
        for message in content["messages"]:
            if history or message["type"] != "history":
                self.take(message)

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

    def readings(self) -> Dict[str, Any]:
        """A copy of the latest value of each telemetry name, for another thread."""
        with self._lock:
            return dict(self.telemetry)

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
        size = len(encode(data))
        self._items.append((self._number, kind, data))
        self._sizes.append(size)
        self._size += size
        while len(self._items) > KEPT_RECORDS or (
            self._size > _KEPT_BYTES and len(self._items) > 1
        ):
            self._items.popleft()
            self._size -= self._sizes.popleft()


# The most records in one row, and how long rows without records are kept: longer than
# the minute between two stored histories and between two `state` messages
ROW_RECORDS = 500
KEPT_SECONDS = 180.0
_STATE_EVERY = 60.0


class OutgoingRun(LiveRun):
    """The live state of a run in its worker, which also makes the rows of messages that
    the server reads.

    A row holds the messages of about one second. Its records are cut to the newest ones,
    and `state` messages repeat what is known, so the server can begin to read at any row.
    """

    def __init__(self) -> None:
        super().__init__()
        self._messages: List[Mapping[str, Any]] = []
        self._rows: Deque[Tuple[int, Dict[str, Any]]] = deque()
        self._row_number = 0
        self._sent_items = 0
        self._left_out = 0
        self._next_state = 0.0
        # The number, the last item and the time of each row in the database
        self._stored: List[Tuple[int, Optional[int], float]] = []

    def take(self, message: Mapping[str, Any]) -> None:
        """Takes one message of the run, and keeps it for the server.

        Args:
            message: The message, as `child/protocol.py` describes.
        """
        if message["type"] == "observation":
            return  # it is stored with the evaluation
        if message["type"] == "progress":
            message = {**message, "dropped": message["dropped"] + self._left_out}
        super().take(message)
        if message["type"] == "movements":
            return  # the worker stores them, and the server reads them from there
        with self._lock:
            self._messages.append(message)

    def add_status(self, status: str, error: Optional[str] = None) -> None:
        """Adds a change of the run's status, for the server too.

        Args:
            status: The new status.
            error: Why it failed, when it did.
        """
        data = {"status": status, "error": error}
        self.take({"type": "new_status", "data": data})

    def end(self, status: str, error: Optional[str]) -> None:
        """Marks the run as ended. The server reads that from the run's row.

        Args:
            status: Its last status.
            error: Why it failed, when it did.
        """
        self.ended = True

    def unsent(self) -> List[Tuple[int, Dict[str, Any]]]:
        """The number and content of each row that is not in the database yet, with a
        new one for the messages since the last call."""
        now = time.monotonic()
        with self._lock:
            messages, self._messages = self._messages, []
            messages = self._cut(messages)
            if messages and now >= self._next_state:
                self._next_state = now + _STATE_EVERY
                messages.append(self._state(self.telemetry))
        if messages:
            self._row_number += 1
            content = {"after": self._sent_items, "messages": messages}
            self._sent_items += sum(map(_items, messages))
            self._rows.append((self._row_number, content))
        return list(self._rows)

    def sent(self, number: int) -> None:
        """Notes that the rows up to a number are in the database.

        Args:
            number: The number of the last one.
        """
        now = time.monotonic()
        while self._rows and self._rows[0][0] <= number:
            row, content = self._rows.popleft()
            items = sum(map(_items, content["messages"]))
            last = content["after"] + items if items else None
            self._stored.append((row, last, now))

    def not_needed(self) -> List[int]:
        """The numbers of the rows that can be deleted, each given once: old ones
        without items, or with items before the newest that the server keeps."""
        old = time.monotonic() - KEPT_SECONDS
        oldest = self._sent_items - KEPT_RECORDS
        kept, numbers = [], []
        for row in self._stored:
            number, last, at = row
            if at < old and (last is None or last <= oldest):
                numbers.append(number)
            else:
                kept.append(row)
        self._stored = kept
        return numbers

    def _cut(self, messages: List[Mapping[str, Any]]) -> List[Mapping[str, Any]]:
        """The messages with the newest records only, and the last value of each
        telemetry name among the records left out."""
        left = ROW_RECORDS
        kept: List[Mapping[str, Any]] = []
        lost: Dict[str, Any] = {}
        for message in reversed(messages):
            if message["type"] == "records":
                records = message["records"]
                first = max(0, len(records) - left)
                for record in records[:first]:
                    if record["stream_type"] == "telemetry":
                        name = record["path_id"]
                        lost[name] = self.telemetry[name]
                self._left_out += first
                records = records[first:]
                left -= len(records)
                if not records:
                    continue
                message = {"type": "records", "records": records}
            kept.append(message)
        kept.reverse()
        return [*kept, self._state(lost)] if lost else kept

    def _state(self, telemetry: Mapping[str, Any]) -> Dict[str, Any]:
        return {
            "type": "state",
            "values": dict(self.values),
            "telemetry": dict(telemetry),
            "counts": dict(self.records),
            "dropped": self.dropped,
            "batches": self.batches_left,
        }


def _items(message: Mapping[str, Any]) -> int:
    """How many items of a run's stream a message adds."""
    kind = message["type"]
    if kind == "records":
        return len(message["records"])
    return 1 if kind in ("change", "new_status") else 0


def moment(seconds: float) -> datetime:
    """A time in seconds since 1970 as a time in UTC.

    Args:
        seconds: The seconds.
    """
    return datetime.fromtimestamp(seconds, timezone.utc)
