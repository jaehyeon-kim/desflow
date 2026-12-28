"""Streams: messages of an ingress connector that start entities during a run.

An ingress connector with an `arrival` puts each message on the ingress queue as a
`StreamMessage`. The environment's monitor moves it to the `MessageStream` of that
arrival, where the arrival's loop, or a low-level process that yields
`env.stream(name)`, takes it. `StreamReader` turns a message into the attributes of an
entity, for the builder's `add_arrival_stream` and a YAML arrival's `stream`.
"""

import logging
from collections import deque
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Callable, Deque, Dict, List, Mapping, Optional
from typing import Sequence, Union

import simpy

from desflow.core.replay import TIMESTAMP, check_fields, simulation_time

if TYPE_CHECKING:
    from desflow.core.environment import DynamicRealtimeEnvironment

logger = logging.getLogger(__name__)

ON_LATE = ("keep", "drop")


def worth_logging(count: int) -> bool:
    """Whether the `count`-th time something happens is logged: the 1st, 10th, 100th
    and 1,000th, then every 10,000th, so a busy stream does not fill the log.

    Args:
        count: How many times it has happened.
    """
    return count in (1, 10, 100, 1000) or count % 10000 == 0


class NextMessage(simpy.Event):
    """The wait for the next message of a stream, which `env.stream(name)` returns.

    It succeeds with the message, as the connector decoded it.
    """

    def cancel(self) -> None:
        """Withdraws the wait, so the next message goes to the next one. A process
        that was interrupted, or stopped waiting for another reason, calls it, as it
        cancels a SimPy request. It does nothing once a message has come."""
        if not self.triggered and not self.withdrawn:
            self.withdrawn = True
            self.on_cancel()

    withdrawn = False
    on_cancel: Callable[[], None] = staticmethod(lambda: None)


class MessageStream:
    """The messages of one arrival that wait for a process to take them.

    Attributes:
        name: The arrival's name.
        accept: Reads a message as it is delivered and returns what the process gets,
            or None to leave the message out. None hands over every message as it is.
        open: Whether more messages can start something. It keeps a run with no end
            of its own going.
        starts_at: The simulation time from which a process gets messages. One that
            comes earlier waits.
    """

    def __init__(self, env: "DynamicRealtimeEnvironment", name: str) -> None:
        self.name = name
        self.accept: Optional[Callable[[Any], Any]] = None
        self.open = True
        self.starts_at = 0.0
        # When the messages that wait are handed over, once that is planned
        self._opens_at: Optional[float] = None
        self._env = env
        self._held: Deque[Any] = deque()
        self._ready: Deque[Any] = deque()
        self._waits: Deque[NextMessage] = deque()
        # The events that carry a message a process has not received yet
        self._carried: List[simpy.Event] = []
        self._lost = 0
        # The messages that came after the stream closed, which are only counted
        self._late = 0
        # How many carried events there may be before those processed are taken out
        self._prune_at = 64

    @property
    def unread(self) -> int:
        """How many messages no process has received."""
        carried = self._lost if not self.open else self._on_the_way()
        return len(self._held) + len(self._ready) + carried + self._late

    def _on_the_way(self) -> int:
        self._carried = [event for event in self._carried if not event.processed]
        return len(self._carried)

    def carry(self, event: simpy.Event) -> None:
        """Notes that an event carries a message, until it is processed.

        Args:
            event: The event, which has succeeded with it.
        """
        if len(self._carried) >= self._prune_at:
            self._prune_at = max(64, 2 * self._on_the_way())
        self._carried.append(event)

    def add(self, message: Any) -> None:
        """Adds a message, which waits until `deliver`.

        Args:
            message: The decoded message.
        """
        if self.open:
            self._held.append(message)
        else:
            self._late += 1

    def deliver(self) -> None:
        """Reads the messages that wait, in order, and gives each to a waiting
        process."""
        while self.open and self._held:
            message = self._held.popleft()
            if self.accept is not None:
                message = self.accept(message)
                if message is None:
                    continue
            self._ready.append(message)
        self._hand_over()

    def next(self) -> NextMessage:
        """The wait for the next message."""
        event = NextMessage(self._env)
        event.on_cancel = lambda: self._waits.remove(event)
        self._waits.append(event)
        self._hand_over()
        return event

    def _hand_over(self) -> None:
        if self._env.now < self.starts_at:
            if self._opens_at != self.starts_at:
                self._opens_at = self.starts_at
                opens = self._env.internal_timeout(self.starts_at - self._env.now)
                opens.callbacks.append(lambda _: self._hand_over())
            return
        while self.open and self._ready and self._waits:
            event = self._waits.popleft()
            event.succeed(self._ready.popleft())
            self.carry(event)

    def drop_ready(self) -> None:
        """Leaves out the messages that wait for a process, for a source that goes
        off."""
        self._ready.clear()

    def close(self) -> None:
        """Ends the stream: the messages that wait, and any later one, start nothing."""
        if self.open:
            self._lost = self._on_the_way()
            self.open = False


@dataclass
class StreamReader:
    """How the messages of a stream become the attributes of its entities.

    Args:
        arrival: The arrival's name, for the log.
        fields: The fields each entity carries, or `all`.
        time: The field with the message's date and time, or None.
        max_lateness: How many seconds a message may be older than the simulation
            clock before it counts as late.
        on_late: `keep` starts an entity for a late message, and `drop` does not.

    Raises:
        ValueError: If a setting is malformed, or `max_lateness` or `on_late` is given
            with no `time`.
    """

    arrival: str
    fields: Union[str, Sequence[str]] = "all"
    time: Optional[str] = None
    max_lateness: float = 0.0
    on_late: str = "keep"

    def __post_init__(self) -> None:
        check_fields(self.fields)
        if self.on_late not in ON_LATE:
            raise ValueError(f"on_late must be keep or drop, got {self.on_late!r}")
        if self.time is None and (self.max_lateness or self.on_late == "drop"):
            raise ValueError(
                "max_lateness and on_late compare a message's time with the clock, so "
                "they need time, the field that holds it"
            )
        self.skipped = 0
        self.late = 0

    def read(
        self, message: Any, env: "DynamicRealtimeEnvironment"
    ) -> Optional[Dict[str, Any]]:
        """The attributes a message gives its entity, or None when it starts nobody.

        Args:
            message: The decoded message.
            env: The run's environment, whose clock a message's time is compared with.
        """
        if not isinstance(message, Mapping):
            self.skip(f"it is a {type(message).__name__}, not an object")
            return None
        names: List[Any] = list(message if self.fields == "all" else self.fields)
        missing = [name for name in names if name not in message]
        if missing:
            self.skip(f"it has no field {', '.join(missing)}")
            return None
        if self.time is not None:
            when = simulation_time(
                message.get(self.time), TIMESTAMP, env.start_datetime, 0.0
            )
            if when is None:
                self.skip(f"its {self.time} is missing or not a date and time")
                return None
            if env.now - when > self.max_lateness:
                self.late += 1
                if self.on_late == "drop":
                    if worth_logging(self.late):
                        logger.warning(
                            f"Arrival '{self.arrival}' dropped a message that is "
                            f"{env.now - when:g} s late; {self.late} dropped so far."
                        )
                    return None
        return {str(name): message[name] for name in names}

    def skip(self, reason: str) -> None:
        """Counts a message that cannot start an entity, and logs why.

        Args:
            reason: Why, as the end of a sentence.
        """
        self.skipped += 1
        if worth_logging(self.skipped):
            logger.warning(
                f"Arrival '{self.arrival}' skipped a message because {reason}; "
                f"{self.skipped} skipped so far."
            )

    def report(self) -> None:
        """Logs, once at the end of a run, how many messages were skipped, and how many
        were late."""
        if self.skipped:
            logger.info(f"Arrival '{self.arrival}' skipped {self.skipped} messages.")
        if self.late:
            did = "kept" if self.on_late == "keep" else "dropped"
            logger.info(
                f"Arrival '{self.arrival}' {did} {self.late} messages that were more "
                f"than {self.max_lateness:g} s late."
            )


def pace_problem(factor: float, go_live: Any) -> Optional[str]:
    """Why a run cannot take messages at its pace, or None when it can.

    Args:
        factor: Real seconds in one simulation second.
        go_live: The run's `go_live_at`, or None.
    """
    if factor or go_live is not None:
        return None
    return (
        "a stream needs a paced run: at factor 0 the clock does not wait for messages; "
        "set factor above 0, or go_live_at"
    )
