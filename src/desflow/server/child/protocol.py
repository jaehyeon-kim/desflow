"""What a run's process and the server send each other, and the rules both follow.

A message is a JSON object with a `type`. The run sends lists of them; the server
sends one at a time.
"""

import math
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

import orjson

# How long a run is given to begin its close once it was asked to stop
STOP_WAIT = 30.0
# What a close may take beyond the waits for the sinks
CLOSE_MARGIN = 30.0
_OPTIONS = orjson.OPT_NON_STR_KEYS | orjson.OPT_SERIALIZE_NUMPY


def encode(message: Any) -> bytes:
    """A message as JSON. Infinity becomes null, and a value JSON cannot hold its
    text.

    Args:
        message: The message.
    """
    try:
        return orjson.dumps(message, default=str, option=_OPTIONS)
    except TypeError:
        return orjson.dumps(_holdable(message), default=str, option=_OPTIONS)


def _holdable(value: Any) -> Any:
    """A value whose whole numbers of more than 64 bits, and text that is not valid
    Unicode, are replaced with text that JSON can hold."""
    if isinstance(value, dict):
        return {_holdable(key): _holdable(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_holdable(item) for item in value]
    if isinstance(value, str):
        return value.encode("utf-8", "backslashreplace").decode()
    if isinstance(value, int) and not -(2**63) <= value < 2**63:
        return str(value)
    return value


def decode(data: bytes) -> Any:
    """The message `encode` wrote.

    Args:
        data: The JSON.
    """
    return orjson.loads(data)


def json_value(value: Any) -> Any:
    """A parameter's value as JSON holds it: a value with no limit is null.

    Args:
        value: The value.
    """
    return decode(encode(value))


def close_limit(sinks: int, drain_stall_seconds: float) -> float:
    """How long a close may go without writing a batch before it counts as stuck: it
    waits `drain_stall_seconds` for each sink in turn, and twice more for the queues
    and the sinks' own tasks.

    Args:
        sinks: How many sinks the run has.
        drain_stall_seconds: The run's setting.
    """
    return (sinks + 2) * drain_stall_seconds + CLOSE_MARGIN


class StopClock:
    """Decides when a run that was asked to stop is stuck and has to be killed.

    Args:
        now: The time it was asked, in seconds of a clock that only goes forward.
    """

    def __init__(self, now: float):
        self._deadline = now + STOP_WAIT
        self._fewest: Optional[int] = None

    def closing(self, batches: int, limit: float, now: float) -> None:
        """Takes a report of the close. Fewer batches than ever before give the run
        its whole limit again.

        Args:
            batches: The batches its sinks still have to write.
            limit: The run's `close_limit`.
            now: The time now, on the same clock.
        """
        if self._fewest is None or batches < self._fewest:
            self._fewest = batches
            self._deadline = now + limit

    def expired(self, now: float) -> bool:
        """Whether the run is stuck.

        Args:
            now: The time now, on the same clock.
        """
        return now > self._deadline


Point = Tuple[float, float]


def thinned(points: Sequence[Sequence[float]], most: int) -> List[List[float]]:
    """At most so many of the points, evenly chosen, with the first and the last.

    Args:
        points: The points, oldest first.
        most: How many, at least 2.
    """
    if len(points) <= most:
        return [list(point) for point in points]
    last = len(points) - 1
    return [list(points[round(n * last / (most - 1))]) for n in range(most)]


class Series:
    """A telemetry value over the run: the last reading in each interval of
    simulation time. When it reaches its limit, the interval doubles.

    Attributes:
        interval: The interval in simulation seconds.
        points: The time and value of each reading kept, oldest first.
    """

    LIMIT = 1000

    def __init__(self, interval: float):
        self.interval = interval
        self.points: List[Point] = []
        # The time of the last point sent, whose interval may still get a later one
        self._sent: Optional[float] = None

    def add(self, at: float, value: float) -> None:
        """Adds a reading.

        Args:
            at: Its simulation time.
            value: Its value.
        """
        points = self.points
        if points and self._slot(points[-1][0]) == self._slot(at):
            points[-1] = (at, value)
            return
        points.append((at, value))
        while len(self.points) > self.LIMIT:
            self.interval *= 2
            self._thin()

    def unsent(self) -> Dict[str, Any]:
        """The points added or replaced since the last call, for `merge`."""
        points = self.points
        first = 0
        if self._sent is not None:
            slot = self._slot(self._sent)
            first = len(points)
            while first and self._slot(points[first - 1][0]) >= slot:
                first -= 1
        self._sent = points[-1][0]
        return {"interval": self.interval, "points": points[first:]}

    def merge(self, message: Mapping[str, Any]) -> None:
        """Brings this copy up to date with what `unsent` gave at the other end.

        Args:
            message: The interval and the points.
        """
        if message["interval"] != self.interval:
            self.interval = message["interval"]
            self._thin()
        new = [(at, value) for at, value in message["points"]]
        if new:
            slot = self._slot(new[0][0])
            while self.points and self._slot(self.points[-1][0]) >= slot:
                self.points.pop()
            self.points += new

    def _slot(self, at: float) -> int:
        return math.floor(at / self.interval)

    def _thin(self) -> None:
        kept: Dict[int, Point] = {self._slot(p[0]): p for p in self.points}
        self.points = list(kept.values())


class History:
    """The telemetry of a run, one `Series` for each of the first `PATHS` names.

    Args:
        interval: The interval each series starts with.
    """

    PATHS = 500
    # Names past the limit are counted up to this many, so the count needs little
    # memory whatever the model publishes
    COUNTED = 10_000

    def __init__(self, interval: float):
        self._interval = interval
        self.series: Dict[str, Series] = {}
        self._changed: Dict[str, None] = {}
        self._left_out: "set[str]" = set()
        self.omitted = 0

    def add(self, path: str, at: float, value: Any) -> None:
        """Adds a reading, when its value is a number.

        Args:
            path: The telemetry name.
            at: The simulation time.
            value: The value.
        """
        if type(value) not in (int, float) or not math.isfinite(value):
            return
        series = self.series.get(path)
        if series is None:
            if len(self.series) >= self.PATHS:
                if len(self._left_out) < self.COUNTED:
                    self._left_out.add(path)
                    self.omitted = len(self._left_out)
                return
            series = self.series[path] = Series(self._interval)
        series.add(at, value)
        self._changed[path] = None

    def unsent(self) -> Dict[str, Any]:
        """The news of every series since the last call, or an empty mapping."""
        changed, self._changed = self._changed, {}
        if not changed:
            return {}
        return {
            "omitted_paths": self.omitted,
            "series": {path: self.series[path].unsent() for path in changed},
        }

    def merge(self, message: Mapping[str, Any]) -> None:
        """Brings this copy up to date with what `unsent` gave at the other end.

        Args:
            message: What it gave.
        """
        self.omitted = message["omitted_paths"]
        for path, news in message["series"].items():
            series = self.series.setdefault(path, Series(news["interval"]))
            series.merge(news)

    def document(self) -> Dict[str, Any]:
        """The whole history as the server's API and its file give it."""
        return {
            "omitted_paths": self.omitted,
            "series": {
                path: {"interval": series.interval, "points": list(series.points)}
                for path, series in self.series.items()
            },
        }
