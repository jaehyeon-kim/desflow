import asyncio
import contextlib
import functools
import logging
import math
import queue
import threading
import time
from dataclasses import dataclass, field
from decimal import Decimal
from datetime import datetime, timedelta, tzinfo
from datetime import timezone as dt_timezone
from typing import Any, Callable, Dict, Iterator, List, Mapping, Optional, Set
from typing import Tuple, Union
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import numpy as np
from pydantic import TypeAdapter
from pydantic_core import to_jsonable_python

import simpy.rt
from simpy import Environment, Event, Process, RealtimeEnvironment, Timeout
from simpy.events import URGENT
from simpy.core import EmptySchedule

from desflow.config import DEFAULT_STATS_INTERVAL, UNHANDLED_FAILURE_POLICIES
from desflow.connectors.ingress.base import KeyedChange, StreamMessage, stream_of
from desflow.internal import (
    InternalEvent,
    InternalProcess,
    InternalTimeout,
    is_change,
    is_move,
    is_internal,
)
from desflow.core.faults import FaultStage, SinkFaults
from desflow.core.observer import WAIT_SLICE, RunObserver
from desflow.core.registry import SimulationRegistry
from desflow.core.rules import checked_datetime
from desflow.core.sinks import Sink
from desflow.core.statistics import Statistics
from desflow.core.visits import ObservedVisits, SharedVisits, Visits
from desflow.core.decisions import Decision, DecisionDesk, Source
from desflow.core.streams import MessageStream, NextMessage, pace_problem
from desflow.utils import (
    checked_count,
    checked_factor,
    checked_interval,
    checked_seconds,
)

logger = logging.getLogger(__name__)

# EventPayload.key and TelemetryPayload.path_id are declared `str`, so building the
# model coerced them: bytes were decoded and an int was rejected with a
# ValidationError. Building the dict directly skipped that, which let a non-string
# key reach the sinks. This is the validator those fields used, so it agrees by
# construction rather than by imitation.
_KEY_ADAPTER = TypeAdapter(str)


def resolve_zone(name: Optional[str], start: Optional[datetime] = None) -> tzinfo:
    """
    The time zone a run writes its timestamps in.

    Args:
        name: An IANA time zone name, such as `UTC` or `Australia/Sydney`.
        start: The run's `logical_start_time`, whose zone applies when no name is
            given.

    Returns:
        tzinfo: The named zone; else the zone of `start` if it has one; else UTC.

    Raises:
        ValueError: If `name` is not an IANA time zone name.
    """
    if name:
        try:
            return ZoneInfo(name)
        except (ZoneInfoNotFoundError, ValueError):
            raise ValueError(
                f"timezone {name!r} is not an IANA time zone name; use a name such "
                f"as UTC, Europe/London or Australia/Sydney"
            ) from None
    if start is not None and start.tzinfo is not None:
        return start.tzinfo
    return dt_timezone.utc


def _report_stopped(kind: str, provider: Any) -> Callable[[Any], None]:
    """A callback that logs, at ERROR, a connector task that stopped with an error.

    A connector runs as an asyncio task nobody awaits, so an error such as a
    missing package would otherwise stop it with no message.
    """

    def report(task: Any) -> None:
        if task.cancelled() or task.exception() is None:
            return
        logger.error(f"{kind} {type(provider).__name__} stopped: {task.exception()}")

    return report


def in_zone(moment: datetime, zone: tzinfo) -> datetime:
    """Returns a datetime without an offset read in `zone`; one with an offset as given.

    Args:
        moment: The datetime.
        zone: The zone a datetime without an offset is read in.

    Returns:
        datetime: A datetime with a time zone.
    """
    return moment.replace(tzinfo=zone) if moment.tzinfo is None else moment


def _jsonable(value: Any) -> Any:
    """Serializes `value` exactly as `model_dump(mode="json")` did in 0.12.0.

    Two `to_jsonable_python` defaults disagree with the model dump, so both are set
    back. `by_alias` defaults to True here and to False in the dump, which renamed
    every field of a model that declares a serialization alias. `inf_nan_mode`
    defaults to "constants" here and to "null" in the dump, which let a NaN or an
    infinity through as a float instead of None.

    `inf_nan_mode` reaches only plain values. A Pydantic model, at any depth, writes its
    own fields with its own settings and keeps a NaN as a float (pydantic 2.12), so a
    value that holds anything but plain values is cleaned once more. A flat mapping of
    plain values, the usual payload, skips that pass.
    """
    value = _numpy_to_python(value)
    result = to_jsonable_python(value, by_alias=False, inf_nan_mode="null")
    if isinstance(value, dict) and all(isinstance(v, _PLAIN) for v in value.values()):
        return result
    return _finite(result)


_PLAIN = (str, int, float, bool, type(None))


def _numpy_to_python(value: Any) -> Any:
    """A NumPy scalar as its Python value and an array as a list, at any depth of a
    mapping, list, tuple or set, because `to_jsonable_python` knows no NumPy type.

    A `Decimal` NaN or infinity becomes None here, because `to_jsonable_python` writes
    a `Decimal` as text, so the text "NaN" would reach the record."""
    if isinstance(value, Decimal) and not value.is_finite():
        return None
    if isinstance(value, np.generic):
        value = value.item()
        return None if isinstance(value, Decimal) and not value.is_finite() else value
    if isinstance(value, np.ndarray):
        return value.tolist()
    if isinstance(value, dict):
        return {key: _numpy_to_python(part) for key, part in value.items()}
    if isinstance(value, (list, tuple, set, frozenset)):
        return [_numpy_to_python(part) for part in value]
    return value


def _finite(value: Any) -> Any:
    """Replaces every NaN or infinity in a JSON-ready value with None."""
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, dict):
        return {k: _finite(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_finite(v) for v in value]
    return value


# Pacing a run takes after `go_live_at`. It is fixed rather than configurable because
# `go_live_at` names a moment, not a speed: going live means one simulated second per
# real second. A second speed setting would be a general scheduled change of `factor`,
# which is a different feature.
LIVE_FACTOR = 1.0

# A timer flush holding less than this share of `batch_size` is one where the size
# did not govern. A quarter is low enough that ordinary variation does not count.
_STARVED_BATCH_RATIO = 0.25
# How many of those in a row before saying so. High enough that a slow opening or a
# brief lull is not mistaken for a misconfiguration.
_STARVED_FLUSHES_BEFORE_WARNING = 20
# How long teardown waits for the ingress thread to cancel its connectors and end
_INGRESS_STOP_SECONDS = 5.0
_EGRESS_STOP_SECONDS = 5.0


class RegistryMixIn:
    """
    MixIn to attach a central SimulationRegistry to the environment.
    """

    def setup_registry(self):
        """Initializes the SimulationRegistry and binds it to the environment."""
        self.registry = SimulationRegistry(self)  # type: ignore[arg-type]


class _SourceQueue:
    """The queue one ingress provider puts on: it adds the provider's class name.

    A `(path, value)` pair goes on the one shared queue as `(path, value, actor)`,
    and a `KeyedChange` with its `actor` set, so the monitor keeps one arrival order
    across providers and tells the registry who sent each change. Every other
    attribute is the shared queue's own.
    """

    def __init__(self, shared: "queue.Queue[Any]", actor: str):
        self._shared = shared
        self._actor = actor

    def put(self, item: Any, block: bool = True, timeout: Optional[float] = None):
        """Puts `item` with the actor added, as `queue.Queue.put` does."""
        self._shared.put(self._signed(item), block, timeout)

    def put_nowait(self, item: Any):
        """Puts `item` with the actor added, as `queue.Queue.put_nowait` does."""
        self._shared.put_nowait(self._signed(item))

    def _signed(self, item: Any) -> Any:
        """The item with the actor added. A stream message changes no parameter, so it
        has none."""
        if isinstance(item, StreamMessage):
            return item
        if isinstance(item, KeyedChange):
            return KeyedChange(*item, item.key, self._actor)
        return (*item, self._actor)

    def __getattr__(self, name: str) -> Any:
        # A copy or an unpickled object has no `_shared` yet, so asking for it here
        # would call this method again without end.
        if name == "_shared":
            raise AttributeError(name)
        return getattr(self._shared, name)


class IngressMixIn:
    """
    Handles background I/O for Ingress (Incoming updates).

    This MixIn manages a background thread and an asyncio event loop to
    continuously poll external sources (like Kafka or Redis) for state changes
    without blocking the main SimPy execution loop.
    """

    # The sources of the run's decisions, None in a run that asks for none
    _decisions: Optional[DecisionDesk] = None
    # The streams of the run, and the arrivals whose messages a connector of it sends
    _streams: Dict[str, MessageStream]
    _streamed: Set[str]

    def stream(self, arrival: str) -> NextMessage:
        """
        The wait for the next message of a stream, for a low-level process.

        `message = yield env.stream("orders")` gives the next message of the ingress
        connector whose `arrival` is `orders`, as the connector decoded it. Messages
        come in the order the connector received them, and one that arrives while no
        process waits is kept for the next. In a run without that connector the wait
        never ends. Call `cancel()` on a wait that is given up.

        The stream keeps `env.run()` going when no process is left, because a message
        may still come. Give the run an end, such as
        `env.run(until=env.process(loop()))`, which ends it with that process.

        Args:
            arrival: The `arrival` of the connector.

        Returns:
            NextMessage: An event that succeeds with the message.
        """
        return self._message_stream(arrival).next()

    def setup_decisions(
        self, sources: Mapping[str, Source], ingress: bool = True
    ) -> None:
        """
        Starts what answers the run's decisions, in a background thread.

        Args:
            sources: Each source under its name, such as a `KafkaDecisions`, a
                `PythonDecisions` or a `DecisionLog`.
            ingress: False gives the default for each decision of a source outside
                the process, as a run without its ingress does.
        """
        self._decisions = DecisionDesk(self, sources, ingress)  # type: ignore[arg-type]

    def decide(
        self,
        source: str,
        send: Optional[Mapping[str, Any]] = None,
        *,
        key: Any = "",
        task: str = "",
        visit: Optional[int] = None,
        instance: Any = None,
        timeout: Optional[float] = None,
        default: Any = None,
    ) -> Decision:
        """
        Asks a source for a decision, for a low-level process.

        `verdict = yield env.decide("reviewer", {"amount": 20}, key="order-1",
        task="review", default="accept")` gives the answer. While the factor is 0 the
        clock stops until it comes; in a paced run the clock goes on. Each answer is
        published as an event with the status `decided`. Call `cancel()` on a wait
        that is given up, which publishes one with the status `undecided`.

        Args:
            source: The name of a source given to `setup_decisions`.
            send: The values the source decides on.
            key: The key of the entity the decision is about.
            task: A name for the step that asks.
            visit: The number of the entity's visit to the step. By default it is
                counted here.
            instance: An instance id, for the event record.
            timeout: Simulation seconds after which `default` is the answer. At
                factor 0 the clock stands still, and the source's `wait_limit` in
                real seconds applies instead.
            default: The answer when none came.

        Returns:
            Decision: An event that succeeds with the answer.

        Raises:
            ValueError: If there is no source of that name, or `timeout` is not a
                number of seconds above 0.
        """
        return self.decisions.ask(
            source,
            send,
            key=key,
            task=task,
            visit=visit,
            instance=instance,
            timeout=timeout,
            default=default,
        )

    @property
    def decisions(self) -> DecisionDesk:
        """DecisionDesk: The sources of the run's decisions and its open requests.

        Raises:
            ValueError: If `setup_decisions` was not called.
        """
        if self._decisions is None:
            raise ValueError("the run has no decisions; call setup_decisions first")
        return self._decisions

    def _message_stream(self, arrival: str) -> MessageStream:
        """The messages of an arrival, which the builder's arrival loop reads.

        Args:
            arrival: The `arrival` of the connector.
        """
        if arrival not in self._streams:
            self._streams[arrival] = MessageStream(self, arrival)  # type: ignore[arg-type]
        return self._streams[arrival]

    def _awaits_messages(self) -> bool:
        """Whether an open stream has a connector or a decision is open, so a run with
        no end of its own goes on while no model event is left."""
        if self._decisions is not None and self._decisions.waits:
            return True
        return any(
            stream.open and stream.name in self._streamed
            for stream in self._streams.values()
        )

    def setup_ingress(self, providers: List):
        """
        Initializes the ingress queues and starts the background listener threads.

        Args:
            providers (List[BaseIngress]): A list of initialized ingress connector instances.

        Raises:
            ValueError: If a connector has an `arrival` and the run is at factor 0 with
                no `go_live_at`, because its clock does not wait for messages.
        """
        self._streamed = {
            name for name in map(stream_of, providers) if name is not None
        }
        if self._streamed:
            problem = pace_problem(self.factor, self._go_live_sim_time)  # type: ignore[attr-defined]
            if problem is not None:
                raise ValueError(problem)
        for name in self._streamed:
            self._message_stream(name)
        self.ingress_queue: queue.Queue[Any] = queue.Queue()
        self.ingress_providers = providers
        # The paths whose messages had a key they do not take, each warned of once
        self._keys_ignored: Set[str] = set()
        self._ingress_loop: Optional[asyncio.AbstractEventLoop] = (
            None  # Store loop reference
        )
        self._ingress_stop = threading.Event()
        self._ingress_thread = threading.Thread(
            target=self._run_ingress_loop, daemon=True
        )
        self._ingress_thread.start()
        self.start_internal(self._ingress_monitor())  # type: ignore[attr-defined]

    def _run_ingress_loop(self):
        """Internal: Runs the asyncio event loop for ingress providers in a background thread."""
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        self._ingress_loop = loop

        # Keep a list of the running tasks
        tasks = [
            loop.create_task(
                provider.run(_SourceQueue(self.ingress_queue, type(provider).__name__))
            )
            for provider in self.ingress_providers
        ]
        for provider, task in zip(self.ingress_providers, tasks):
            task.add_done_callback(_report_stopped("Ingress", provider))

        try:
            # Run the loop until teardown() calls loop.stop(). A teardown that came
            # before the loop was stored found nothing to stop, and left the flag
            if not self._ingress_stop.is_set():
                loop.run_forever()
        finally:
            try:
                # Cancel all pending tasks
                for task in tasks:
                    task.cancel()
                # Briefly run the loop again to let the CancelledError propagate
                # cleanly. A stop that teardown queued before this thread skipped
                # `run_forever` ends the first attempt early, so it runs again
                cancelled = asyncio.gather(*tasks, return_exceptions=True)
                for _ in range(3):
                    try:
                        loop.run_until_complete(cancelled)
                        break
                    except RuntimeError:
                        if cancelled.done():
                            break
            finally:
                # Safely close the loop
                loop.close()

    def _ingress_monitor(self):
        """Internal: A SimPy process that checks the thread-safe queue for new data."""
        while True:
            while True:
                try:
                    item = self.ingress_queue.get_nowait()
                except queue.Empty:
                    break  # Queue is empty, exit the inner loop
                if isinstance(item, KeyedChange):
                    self._apply_keyed(item)
                    continue
                if isinstance(item, StreamMessage):
                    self._message_stream(item.arrival).add(item.data)
                    continue
                path, value, *rest = item
                actor = rest[0] if rest else None
                logger.debug(f"Ingress update received: {path} = {value}")
                self.registry.update(  # type: ignore[attr-defined]
                    path, value, source="ingress", actor=actor
                )
            # During a backfill the messages wait until the run is live
            if self._streams and self._go_live_sim_time is None:  # type: ignore[attr-defined]
                for stream in self._streams.values():
                    stream.deliver()
            yield self.internal_timeout(0.1)  # type: ignore[attr-defined]

    def _apply_keyed(self, item: KeyedChange) -> None:
        """Applies a change of one key. A path that holds no mapping takes the value as
        if the message had no key, because a sender may have used `key` for something
        else before it had a meaning here."""
        registry = self.registry  # type: ignore[attr-defined]
        (path, value), key = item, item.key
        if registry.holds_mapping(path):
            registry.update(path, value, source="ingress", actor=item.actor, key=key)
            return
        if path not in self._keys_ignored:
            self._keys_ignored.add(path)
            logger.warning(
                f"An ingress message for '{path}' has a key, and the path holds no "
                "mapping, so the key is ignored"
            )
        if value is None:
            logger.warning(
                f"Skipped an ingress message for '{path}': its value is null"
            )
            return
        registry.update(path, value, source="ingress", actor=item.actor)

    def teardown_ingress(self):
        """Safely stops the background ingress event loop."""
        logger.info("Tearing down ingress connectors...")
        stop = getattr(self, "_ingress_stop", None)
        if stop is None:
            return
        # The flag first, then the loop: a thread that has not stored its loop yet
        # reads the flag after storing it, and a thread that has stored it is stopped
        # here, also when it has not started running it (`stop` then ends its first
        # pass)
        stop.set()
        loop = self._ingress_loop
        if loop is not None:
            try:
                loop.call_soon_threadsafe(loop.stop)
            except RuntimeError:
                pass  # the loop is closed: the thread has already ended
        self._ingress_thread.join(timeout=_INGRESS_STOP_SECONDS)
        self._report_unread()

    def _report_unread(self) -> None:
        """Logs how many messages of each stream came and started nothing."""
        unread = {name: stream.unread for name, stream in self._streams.items()}
        while True:
            try:
                item = self.ingress_queue.get_nowait()
            except queue.Empty:
                break
            if isinstance(item, StreamMessage):
                unread[item.arrival] = unread.get(item.arrival, 0) + 1
        for name, count in unread.items():
            if count:
                logger.warning(
                    f"The run ended with {count} messages for arrival '{name}' that "
                    "started no entity"
                )


class _Batches(queue.Queue):
    """A sink's queue of batches that knows whether the sink holds a batch it has not
    written yet.

    Every sink's `run` loop is sequential: it takes a batch, writes it, and only then
    asks for the next. A batch is therefore in hand from the moment the sink takes it
    until the sink asks again, whether that ask finds a batch or finds the queue
    empty. The take is counted under the queue's own lock, in `_get`, so `drained`
    never sees a batch that has left the queue and is not yet counted.
    """

    def __init__(self, maxsize: int = 0) -> None:
        super().__init__(maxsize)
        self.in_hand = False
        # The records of the batch taken last
        self.taken = 0

    def get(self, block: bool = True, timeout: Optional[float] = None) -> Any:
        # The sink asks again, so the batch it took before is written.
        self.in_hand = False
        return super().get(block, timeout)

    def _get(self) -> Any:
        item = super()._get()
        self.in_hand = True
        self.taken = len(item)
        return item

    def drained(self) -> bool:
        """Whether every batch put in the queue has been taken and written."""
        with self.mutex:
            return not self._qsize() and not self.in_hand


@dataclass
class _SinkRun:
    """One sink of a run: its settings, with the batch size and flush interval it
    uses, the queue of batches its thread reads, its buffer, and how many timer
    flushes in a row came in far below its batch size.

    Attributes:
        sink: The sink's settings, with the batch size and flush interval it
            resolved to, so neither is None here.
        batches: The batches waiting for the sink's thread; its own lock guards it.
        buffer: The records not flushed yet.
        starved_flushes: Timer flushes in a row far below the batch size.
        starved_totals: The records of those flushes.
        starvation_warned: Whether the warning that the batch size never governs
            has been logged.
        stage: The sink's delivery faults, or None.
        failed: Whether the sink stopped with an error, or did not finish a write
            before the run ended.
        dropped: The records of the batch a sink held when it stopped with an error.
    """

    sink: Sink
    batches: "queue.Queue[Any]"
    buffer: List[Dict[str, Any]] = field(default_factory=list)
    starved_flushes: int = 0
    starved_totals: int = 0
    starvation_warned: bool = False
    stage: Optional[FaultStage] = None
    failed: bool = False
    dropped: int = 0

    @property
    def visits(self) -> bool:
        """Whether the sink takes the records of visits, and no event."""
        return getattr(self.sink.provider, "takes_visits", False)

    def note_failure(self, task: Any) -> None:
        """Notes that the sink's task stopped with an error, and counts the batch it
        had taken, which no sink writes after that."""
        if task.cancelled() or task.exception() is None:
            return
        self.failed = True
        if isinstance(self.batches, _Batches) and self.batches.in_hand:
            self.dropped = self.batches.taken

    def lost(self) -> int:
        """The records of the run that the sink should have written and did not: what
        it counted itself, and what still waits for it after the teardown."""
        with self.batches.mutex:
            waiting = sum(len(batch) for batch in self.batches.queue)
        held = len(self.stage.held) if self.stage is not None else 0
        counted = getattr(self.sink.provider, "lost_records", 0)
        return counted + self.dropped + waiting + len(self.buffer) + held


class EgressMixIn:
    """
    Handles high-throughput data egress to external systems.

    This MixIn manages a background thread to asynchronously push telemetry
    and event data to destinations like Kafka, Redis, or PostgreSQL. It uses
    a buffered approach to maximize throughput.
    """

    # The program that hosts the run, and the time its records start at
    _observer: Optional[RunObserver] = None
    _observed_from: float = -math.inf
    # The visits of entities, when a sink or the run's observer takes them
    visits: Optional[Visits] = None
    # True while a change is made whose own ground-truth record follows
    labels_change = False
    # True while a record is published that sinks receive during the warm-up too
    _keep_in_warmup = False

    def setup_egress(
        self,
        providers: List,
        batch_size: int = 500,
        flush_interval: float = 1.0,
        lag_monitor_interval: Union[float, str, None] = "auto",
        max_queued_batches: int = 2000,
        drain_stall_seconds: float = 30.0,
        predicates: Optional[List[Optional[Callable[[Dict[str, Any]], bool]]]] = None,
        batch_sizes: Optional[List[Optional[int]]] = None,
        flush_intervals: Optional[List[Optional[float]]] = None,
        labels: Optional[List[bool]] = None,
        warmup: Optional[float] = None,
        envelopes: Optional[List[bool]] = None,
        traces: Optional[List[bool]] = None,
        faults: Optional[List[Optional[SinkFaults]]] = None,
    ):
        """
        Initializes the egress buffers and starts the background publisher threads.

        It first calls each provider's `_load_libraries()` in the calling thread. In a
        strict environment it then moves `real_start` forward by the time that takes,
        so the load is not counted as lag, and a paced run's records trail the wall
        clock by the load time. A run with `strict` False counts the load as lag and
        catches up, so its records stay on the wall clock.

        Args:
            providers (List[BaseEgress]): A list of initialized egress connector instances.
            batch_size (int, optional): The maximum number of events to buffer before flushing. Defaults to 500.
            flush_interval (float, optional): Maximum simulation seconds to wait before
                forcing a flush. Defaults to 1.0. Ignored when `factor` is 0, because
                simulation time is then detached from the wall clock and the interval
                bounds nothing, so `batch_size` alone decides when a batch is sent.
            lag_monitor_interval (float, optional): Simulation seconds between
                `system.simulation.lag_seconds` records. `"auto"`, the default, is
                off at `factor` 0, where lag means nothing, and 1.0 otherwise; a
                run at `factor` 0 that goes live starts it at the go-live instant.
                None or 0 turns it off.
            max_queued_batches (int, optional): Upper bound on batches waiting for the
                egress threads. A full queue blocks the producer, so a sink that cannot
                keep up slows the simulation rather than accumulating a backlog that
                teardown would have to discard. Defaults to 2000.
            drain_stall_seconds (float, optional): At teardown every queue is drained
                until empty. The wait is abandoned only if a queue stops shrinking for
                this long, so a slow sink finishes rather than losing its tail.
                Defaults to 30.0.
            predicates (List, optional): One entry per provider, aligned by position.
                A callable takes a record and returns True to send it to that provider.
                None means that provider receives every record. Defaults to None, which
                is every provider receiving everything.
            batch_sizes (List, optional): One entry per provider, aligned by position.
                None falls back to `batch_size`. A stream sink wants a small value and
                a lake sink a large one, because the batch is the file and, for
                Iceberg, the commit.
            flush_intervals (List, optional): One entry per provider, aligned by
                position. None falls back to `flush_interval`.
            labels (List, optional): One entry per provider, aligned by position.
                True makes it a labels sink, which receives the ground-truth records
                from `publish_label` and nothing else; every other provider never
                receives them. Defaults to None, which is no labels sink.
            warmup (float, optional): The length of the warm-up, in simulation seconds
                from now, the start of the run when the egress is set up with the
                model. No provider receives a record stamped before it ends, and the
                built-in statistics are reset then. Defaults to None, no warm-up.
            envelopes (List, optional): One entry per provider, aligned by position.
                False makes it a plain-output provider: it receives no telemetry and
                no `queued` or `started` record, and the sink writes each event's
                value without the record around it. Defaults to None, which is every
                provider receiving the whole record.
            traces (List, optional): One entry per provider, aligned by position.
                True makes it a trace sink, which receives the event trace
                (`trace_events`) and nothing else; every other provider never
                receives it. Defaults to None, which is no trace sink.
            faults (List, optional): One entry per provider, aligned by position:
                its delivery faults (`SinkFaults`), or None for a sink that receives
                each record once and in order. Defaults to None, no faults.

        Raises:
            ValueError: If a per-provider list has the wrong length, or `batch_size`,
                `flush_interval`, `drain_stall_seconds` or an entry of `batch_sizes`
                or `flush_intervals` is not a whole number of 1 or more (a batch size)
                or a number of seconds above 0 (an interval), as `add_egress` and
                `with_batching` refuse it.

        Each provider has a queue of its own, so each receives every batch.
        """
        batch_size = checked_count(batch_size, "egress batch_size")
        flush_interval = checked_interval(flush_interval, "egress flush_interval")
        drain_stall_seconds = checked_interval(
            drain_stall_seconds, "egress drain_stall_seconds"
        )
        batch_sizes = self._checked_entries(batch_sizes, checked_count, "batch_sizes")
        flush_intervals = self._checked_entries(
            flush_intervals, checked_interval, "flush_intervals"
        )
        # Each provider imports its libraries here, before the run, and not in the
        # egress thread: a first import holds the interpreter lock while it loads,
        # which in a paced run stops the simulation and fails a strict one
        self._load_provider_libraries(providers)
        given, sizes, intervals, label_flags, trace_flags, envelope_flags = (
            self._resolve_sink_settings(
                providers,
                batch_size,
                flush_interval,
                drain_stall_seconds,
                predicates,
                batch_sizes,
                flush_intervals,
                labels,
                envelopes,
                traces,
            )
        )
        given = self._set_warmup_and_lag(warmup, lag_monitor_interval, given)
        # One buffer and one queue per provider. The buffers were shared until
        # batching moved behind the fan-out, which meant a single cadence for every
        # sink and no way to give a stream sink low latency while a lake sink built
        # large files.
        self._egress_sinks: List[_SinkRun] = [
            _SinkRun(
                Sink(provider, predicate, size, interval, label, trace, envelope),
                _Batches(maxsize=max_queued_batches),
            )
            for provider, predicate, size, interval, label, trace, envelope in zip(
                providers,
                given,
                sizes,
                intervals,
                label_flags,
                trace_flags,
                envelope_flags,
            )
        ]
        self._egress_traced = any(trace_flags)
        stages = self._resolve_per_provider(faults, None, len(providers), "faults")
        named = [one.name for one in stages if one is not None]
        for name in named:
            if named.count(name) > 1:
                raise ValueError(f"two egress providers have faults under {name!r}")
        for run, one in zip(self._egress_sinks, stages):
            if one is not None and (run.sink.label or run.sink.trace or run.visits):
                raise ValueError(
                    "faults act on event records, which this provider does not receive"
                )
        for index, given_faults in enumerate(stages):
            if given_faults is not None:
                self._egress_sinks[index].stage = given_faults.start(
                    self, functools.partial(self._buffer, index), warmup or 0.0
                )
        if any(run.visits for run in self._egress_sinks):
            self._tell_visits(Visits(self))  # type: ignore[arg-type]
        self._egress_loop: Optional[asyncio.AbstractEventLoop] = (
            None  # Store loop reference
        )

        self._start_egress(len(providers))

    def _tell_visits(self, listener: Visits) -> None:
        """Has a listener told of the visits of entities, beside one that is told."""
        if self.visits is not None:
            listener = SharedVisits([self.visits, listener])
        self.visits = listener
        self.stats.visits = listener  # type: ignore[attr-defined]

    def _load_provider_libraries(self, providers: List[Any]) -> None:
        """Loads each provider's client library, before any egress attribute is set."""
        loading_began = simpy.rt.monotonic()
        for provider in providers:
            load = getattr(provider, "_load_libraries", None)
            if load is not None:
                load()
        # The environment has read its clock already, so a strict one moves its
        # wall-clock anchor forward by the load time, which is then not counted as
        # lag, whichever API calls this. This is the rule of the `sync()` that
        # `SimulationContext` makes after the build. A run that is not strict counts
        # the load as lag and catches up, as in 0.28.0. Both come first, so a load
        # that raises leaves no egress attribute set
        if getattr(self, "strict", False) and hasattr(self, "real_start"):
            self.real_start += simpy.rt.monotonic() - loading_began

    def _resolve_sink_settings(
        self,
        providers: List[Any],
        batch_size: int,
        flush_interval: float,
        drain_stall_seconds: Any,
        predicates: Any,
        batch_sizes: Any,
        flush_intervals: Any,
        labels: Any,
        envelopes: Any,
        traces: Any,
    ) -> Tuple[List[Any], List[int], List[float], List[bool], List[bool], List[bool]]:
        """Each provider's predicate, batch size, flush interval and flags, matched by
        position; a provider with `envelope: false` is told so."""
        self.egress_drain_stall_seconds = drain_stall_seconds
        given: List[Optional[Callable[[Dict[str, Any]], bool]]] = (
            list(predicates) if predicates else [None] * len(providers)
        )
        if len(given) != len(providers):
            raise ValueError(
                f"predicates has {len(given)} entries for "
                f"{len(providers)} providers; they are matched by position"
            )
        # The fallback a provider gets when it names no value of its own. Read
        # egress_batch_sizes and egress_flush_intervals for what each one actually
        # uses, since either can differ from this.
        self.egress_batch_size = batch_size
        self.egress_flush_interval = flush_interval
        sizes: List[int] = self._resolve_per_provider(
            batch_sizes, batch_size, len(providers), "batch_sizes"
        )
        intervals: List[float] = self._resolve_per_provider(
            flush_intervals, flush_interval, len(providers), "flush_intervals"
        )
        label_flags = [
            bool(flag)
            for flag in self._resolve_per_provider(
                labels, False, len(providers), "labels"
            )
        ]
        trace_flags = [
            bool(flag)
            for flag in self._resolve_per_provider(
                traces, False, len(providers), "traces"
            )
        ]
        envelope_flags = [
            bool(flag)
            for flag in self._resolve_per_provider(
                envelopes, True, len(providers), "envelopes"
            )
        ]
        for provider, envelope in zip(providers, envelope_flags):
            # Set for every provider, so one reused from an earlier run with
            # `envelope=False` writes whole records again
            provider.envelope = envelope
            if not envelope:
                logger.info(
                    "%s has envelope: false, so it skips telemetry and the queued "
                    "and started records, and writes each event's value alone.",
                    type(provider).__name__,
                )
        return given, sizes, intervals, label_flags, trace_flags, envelope_flags

    def _set_warmup_and_lag(
        self, warmup: Optional[float], lag_monitor_interval: Any, given: List[Any]
    ) -> List[Any]:
        """Sets the warm-up, which drops the records before it, and the lag
        monitor's interval. Returns the predicates with the warm-up applied."""
        self.egress_warmup = warmup
        if warmup is not None:
            # The warm-up counts from the start of the run, as the statistics reset
            # below does, so a run with an initial_time drops the right records
            given = [
                _after_warmup(self.now + warmup, predicate)  # type: ignore[attr-defined]
                for predicate in given
            ]
            self.start_internal(self._end_warmup(warmup))  # type: ignore[attr-defined]
        # "auto": off while the clock is detached from the wall clock, once a second
        # otherwise; a run that goes live starts it when it does
        self._lag_on_go_live = False
        if isinstance(lag_monitor_interval, str):
            if lag_monitor_interval != "auto":
                raise ValueError(
                    "lag_monitor_interval must be a number of seconds, None or "
                    f"'auto', got {lag_monitor_interval!r}"
                )
            if getattr(self, "factor", 1.0):
                lag_monitor_interval = 1.0
            else:
                lag_monitor_interval = None
                self._lag_on_go_live = True
        self.egress_lag_monitor_interval: Optional[float] = lag_monitor_interval
        return given

    def _start_egress(self, count: int) -> None:
        """Starts the egress thread, the periodic flush of each of the `count`
        providers and the lag monitor."""
        # A provider reused from an earlier run was told that teardown began. It starts
        # this run active.
        for run in self._egress_sinks:
            run.sink.provider._ending = False
            run.sink.provider.lost_records = 0
        # Start the background thread for the providers
        self._egress_thread = threading.Thread(
            target=self._run_egress_loop, daemon=True
        )
        self._egress_thread.start()

        # Start background processes.
        # The periodic flush waits in simulation time, so at factor=0 it fires as fast
        # as the machine advances the clock and batch_size never governs. A 5,000
        # second run with batch_size=500 produced about 5,000 batches of 33 records
        # instead of 330 of 500, measured in issue #5. There is no wall clock to bound
        # latency against when factor is 0, so the timer has nothing to achieve and is
        # not started. Teardown flushes whatever is left in the buffer.
        self._periodic_flush_running = bool(getattr(self, "factor", 1.0))
        if self._periodic_flush_running:
            for index in range(count):
                self.start_internal(self._periodic_flush(index))  # type: ignore[attr-defined]
        # Only start the lag monitor if an interval > 0 is provided
        if self.egress_lag_monitor_interval and self.egress_lag_monitor_interval > 0:
            self.start_internal(self._lag_monitor())  # type: ignore[attr-defined]

    def _end_warmup(self, warmup: float):
        """Internal: resets the built-in statistics when the warm-up ends.

        It is started with the egress, before the statistics' own timer reaches the
        same time, so a publication due at that moment already reads the reset values.
        """
        yield self.internal_timeout(warmup)  # type: ignore[attr-defined]
        self.stats.reset()  # type: ignore[attr-defined]

    @property
    def _event_buffer(self) -> List[Dict[str, Any]]:
        """The first provider's buffer, kept so single-sink callers and tests still read.

        Each provider buffers separately, in its own record in `_egress_sinks`, so
        that a stream sink and a lake sink can flush at different sizes.
        """
        return self._egress_sinks[0].buffer

    @property
    def egress_queue(self) -> "queue.Queue[Any]":
        """The first provider's queue, kept so single-sink callers and tests still read.

        Each provider has its own queue. With one provider the two are the same
        thing. With several, this returns only the first.
        """
        return self._egress_sinks[0].batches

    def _sink_runs(self, name: str) -> List[_SinkRun]:
        """The per-sink records the `egress_*` views read.

        Raises:
            AttributeError: If `setup_egress` has not run, naming the public view
                `name`, as a plain attribute that is not set would.
        """
        try:
            return self._egress_sinks
        except AttributeError:
            raise AttributeError(
                f"'{type(self).__name__}' object has no attribute '{name}'"
            ) from None

    @property
    def egress_providers(self) -> List[Any]:
        """The egress providers, in the order they were set up. A new list at each
        read, from the per-sink records."""
        return [run.sink.provider for run in self._sink_runs("egress_providers")]

    @property
    def egress_queues(self) -> "List[queue.Queue[Any]]":
        """Each provider's queue of batches, in the order of `egress_providers`."""
        return [run.batches for run in self._sink_runs("egress_queues")]

    @property
    def egress_predicates(self) -> List[Optional[Callable[[Dict[str, Any]], bool]]]:
        """Each provider's predicate, with the warm-up applied; None sends every
        record."""
        return [run.sink.predicate for run in self._sink_runs("egress_predicates")]

    @property
    def egress_batch_sizes(self) -> List[int]:
        """The batch size each provider uses, in the order they were set up."""
        runs = self._sink_runs("egress_batch_sizes")
        return [run.sink.batch_size for run in runs]  # type: ignore[misc]

    @property
    def egress_flush_intervals(self) -> List[float]:
        """The flush interval each provider uses, in the order they were set up."""
        runs = self._sink_runs("egress_flush_intervals")
        return [run.sink.flush_interval for run in runs]  # type: ignore[misc]

    @property
    def egress_labels(self) -> List[bool]:
        """Whether each provider is a labels sink."""
        return [run.sink.label for run in self._sink_runs("egress_labels")]

    @property
    def egress_traces(self) -> List[bool]:
        """Whether each provider is a trace sink."""
        return [run.sink.trace for run in self._sink_runs("egress_traces")]

    @property
    def egress_envelopes(self) -> List[bool]:
        """Whether each provider writes each record whole."""
        return [run.sink.envelope for run in self._sink_runs("egress_envelopes")]

    def _lag_monitor(self, delay: float = 0.0):
        """Internal: Monitors how far the simulation time has drifted from the real-world clock."""
        if delay > 0:
            yield self.internal_timeout(delay)  # type: ignore[attr-defined]
        while True:
            # How far behind its pace the run is: the real time now, less the real
            # time the head of the clock is due at (`step` paces the same way), so a
            # run that keeps its pace reads about 0 whatever its factor and however
            # far back its logical start time is
            factor = self._factor  # type: ignore[attr-defined]
            if factor:
                due = self.real_start + (self.now - self.env_start) * factor  # type: ignore[attr-defined]
                lag = max(0.0, simpy.rt.monotonic() - due)
            else:
                lag = 0.0  # an unpaced run has no pace to fall behind

            # Publish this system health metric automatically
            self.publish_telemetry("system.simulation.lag_seconds", round(lag, 3))

            # Yield based on the configurable interval
            yield self.internal_timeout(self.egress_lag_monitor_interval)  # type: ignore[attr-defined]

    def _run_egress_loop(self):
        """Internal: Runs the asyncio event loop for egress providers in a background thread."""
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        self._egress_loop = loop

        # Keep a list of the running tasks
        # One queue per provider, so every provider sees every batch routed to it.
        # Sharing one queue made them competing consumers of the same batches.
        tasks = [
            loop.create_task(run.sink.provider.run(run.batches))
            for run in self._egress_sinks
        ]
        for run, task in zip(self._egress_sinks, tasks):
            task.add_done_callback(_report_stopped("Egress", run.sink.provider))
            task.add_done_callback(run.note_failure)

        try:
            # Run the loop until teardown() calls loop.stop()
            loop.run_forever()
        finally:
            # Cancel all pending tasks
            for task in tasks:
                task.cancel()
            # Briefly run the loop again to let the CancelledError propagate cleanly
            loop.run_until_complete(asyncio.gather(*tasks, return_exceptions=True))
            # Safely close the loop
            loop.close()

    @staticmethod
    def _checked_entries(values, check, name):
        """Internal: a per-provider list with each entry that is not None checked."""
        if values is None:
            return None
        return [
            None if value is None else check(value, f"egress {name}[{index}]")
            for index, value in enumerate(values)
        ]

    @staticmethod
    def _resolve_per_provider(values, default, count, name):
        """Internal: fill per-provider overrides, falling back to the shared default."""
        if values is None:
            return [default] * count
        if len(values) != count:
            raise ValueError(
                f"{name} has {len(values)} entries for {count} providers; "
                "they are matched by position"
            )
        return [default if value is None else value for value in values]

    def _periodic_flush(self, index: int):
        """Internal: SimPy process flushing one provider's buffer on its own interval."""
        while True:
            yield self.internal_timeout(self._egress_sinks[index].sink.flush_interval)  # type: ignore[attr-defined]
            self._note_timer_flush(index)
            self._flush_buffer(index)

    def _note_timer_flush(self, index: int):
        """Internal: warn once when `batch_size` never governs for a provider.

        The two limits are an OR, so the effective batch is the smaller of
        `batch_size` and what arrives within `flush_interval`. A high size with a
        short interval means the size does nothing, and no configuration-time check
        can catch it because the arrival rate is unknown until the run starts.
        Consecutive rather than cumulative, so a quiet period does not trip it.
        """
        run = self._egress_sinks[index]
        if run.starvation_warned:
            return
        pending = len(run.buffer)
        target = run.sink.batch_size
        assert target is not None  # setup_egress resolves it
        if pending and pending < target * _STARVED_BATCH_RATIO:
            run.starved_flushes += 1
            run.starved_totals += pending
            if run.starved_flushes >= _STARVED_FLUSHES_BEFORE_WARNING:
                average = run.starved_totals / run.starved_flushes
                logger.warning(
                    "%s (provider %d) flushed on its timer %d times in a row "
                    "averaging %.0f records against a batch_size of %d, so batch_size "
                    "never governs for this sink. Raise flush_interval or lower "
                    "batch_size.",
                    type(run.sink.provider).__name__,
                    index,
                    run.starved_flushes,
                    average,
                    target,
                )
                run.starvation_warned = True
        else:
            run.starved_flushes = 0
            run.starved_totals = 0

    def _flush_buffer(self, index: Optional[int] = None):
        """Internal: Pushes one provider's buffered data to its thread-safe queue.

        With no index every provider is flushed, which is what teardown needs.

        The queue is bounded, so a sink that cannot keep up slows the simulation
        rather than accumulating a backlog. A sink that has stopped consuming
        altogether would otherwise block here forever, so the wait is capped and
        the failure is raised instead of hidden.
        """
        if index is None:
            # A sink that has stopped consuming must not keep the sinks after it from
            # receiving their records, so each is tried and the first failure is
            # raised once all have been
            failure: Optional[RuntimeError] = None
            for position in range(len(self._egress_sinks)):
                try:
                    self._flush_buffer(position)
                except RuntimeError as error:
                    failure = failure or error
            if failure is not None:
                raise failure
            return

        run = self._egress_sinks[index]
        batch = run.buffer
        if not batch:
            return

        logger.debug("Flushing %d events to egress provider %d.", len(batch), index)
        stall_limit = getattr(self, "egress_drain_stall_seconds", 30.0)

        # The predicate was applied on the way in, so the buffer already holds only
        # what this provider takes.
        try:
            # Nothing takes a batch from the queue of a sink that stopped with an error
            run.batches.put(batch, timeout=0 if run.failed else stall_limit)
        except queue.Full:
            logger.error(
                "The queue of %s is full, and the sink has stopped consuming. "
                "Stopping rather than discarding events.",
                type(run.sink.provider).__name__,
            )
            raise RuntimeError(
                "Egress queue full: the sink stopped consuming events"
            ) from None

        run.buffer = []

    def _append_record(
        self,
        record: Dict[str, Any],
        lifecycle: bool = False,
        observed_only: bool = False,
    ):
        """Internal: routes one record into each provider's buffer.

        Predicates are tested here rather than at flush time, so a record is tested
        once on the way in instead of against every predicate at fan-out. A
        ground-truth record goes only to labels sinks, a trace record only to trace
        sinks, and every other record only to the others. A visit goes only to a
        provider that takes visits, which takes no event. A provider with `envelope`
        off takes no telemetry record and no record of `lifecycle`, a task's
        `queued` or `started`. The run's observer takes every record but the trace
        once the warm-up is over, and a record that is `observed_only` goes to it
        alone.
        """
        is_label = record["stream_type"] == "label"
        is_trace = record["stream_type"] == "trace"
        is_visit = record["stream_type"] == "visit"
        observer = self._observer
        if observer is not None and not is_trace and not is_visit:
            if record["sim_ts"] >= self._observed_from:
                observer.on_record(record)
        if observed_only:
            return
        for index, run in enumerate(self._egress_sinks):
            sink = run.sink
            if sink.label is not is_label:
                continue
            if sink.trace is not is_trace:
                continue
            if self.visits is not None:
                if is_visit if not run.visits else record["stream_type"] == "event":
                    continue
            if (
                not sink.envelope
                and not is_label
                and (lifecycle or record["stream_type"] == "telemetry")
            ):
                continue
            predicate = sink.predicate
            if self._keep_in_warmup:
                # What `_after_warmup` asks once the warm-up is over
                predicate = getattr(predicate, "after", predicate)
            if predicate is not None and not predicate(record):
                continue
            # A decision's record is never faulted, because a log that lacks one
            # cannot repeat a run
            if run.stage is not None and not self._keep_in_warmup:
                run.stage.receive(record)
            else:
                self._buffer(index, record)

    def _buffer(self, index: int, record: Dict[str, Any]) -> None:
        """Internal: puts a record into one provider's buffer, and sends the buffer
        when it is full."""
        run = self._egress_sinks[index]
        run.buffer.append(record)
        if len(run.buffer) >= run.sink.batch_size:  # type: ignore[operator]
            self._flush_buffer(index)

    def publish_telemetry(self, path_id: str, value: Any):
        """Publishes a low-volume telemetry metric (e.g., utilization, queue length).

        It goes to the sinks in the same batches as the events. Nothing happens when no
        egress is set up.

        Args:
            path_id: The value's name, written as the record's `path_id`.
            value: The value, made a JSON value on the way out, as an event's is.
        """
        self._publish_reading(path_id, value)

    def _publish_reading(self, path_id: str, value: Any, observed_only: bool = False):
        """Publishes a telemetry value, to the run's observer alone when
        `observed_only` is true."""
        if not hasattr(self, "_egress_sinks"):
            return  # Fail silently if no egress is configured

        # Built directly rather than through TelemetryPayload. See publish_event.
        self._append_record(
            {
                "stream_type": "telemetry",
                "sim_ts": float(self.now),  # type: ignore[attr-defined]
                "timestamp": self._get_iso_timestamp(self.start_datetime, self.now),  # type: ignore[attr-defined]
                "path_id": (
                    path_id
                    if type(path_id) is str
                    else _KEY_ADAPTER.validate_python(path_id)
                ),
                "value": _jsonable(value),
            },
            observed_only=observed_only,
        )

    def publish_event(
        self,
        event_key: str,
        value: Any,
        task: Optional[str] = None,
        instance: Any = None,
        key: Any = None,
        lifecycle: bool = False,
    ):
        """
        Buffers a high-volume discrete event (e.g., a task starting or finishing).

        Events are buffered and flushed either when `batch_size` is reached
        or when `flush_interval` occurs to optimize external I/O throughput.

        Args:
            event_key (str): The record key: the entity's key, such as `orders-1`.
            value (Any): A dictionary or a Pydantic model containing the event
                payload, or None, which a Kafka sink with `envelope` off sends as a
                tombstone. It is made JSON-serializable on the way out, so a nested
                model is flattened and a datetime becomes an ISO string, exactly as
                before.
            task (str, optional): The name of the task the event belongs to, written
                as the record's `task` field, so the payload stays the user's own.
            instance (Any, optional): The task's instance id, written as the record's
                `instance` field.
            key (Any, optional): The record's key, when it is not `event_key`: a
                task's `key_field` gives the message key this way.
            lifecycle (bool, optional): True for a task's `queued` or `started`
                record, which a provider with `envelope` off does not receive.
        """
        if not hasattr(self, "_egress_sinks"):
            return  # Fail silently if no egress is configured

        # Built directly rather than through EventPayload.model_dump(mode="json").
        # Constructing and dumping the model costs 1,790 ns per record against 980 ns
        # for this dict, on a four-field event. About 550 ns of each is the timestamp
        # formatting below, which both paths run.
        #
        # Every coercion the model performed is reproduced here, because each one
        # changed what the sinks received. `sim_ts` was declared `float`, so an integer
        # simulation clock was published as 0.0 rather than 0, and a numpy float was
        # published as a plain float that orjson can serialize. `key` was declared
        # `str`. `value` goes through `_jsonable`, which is `to_jsonable_python` with
        # the two defaults that disagree with the model dump set back. Keys and their
        # order match what the model produced. EventPayload remains the published
        # schema and is what the Avro and documentation paths describe.
        if key is not None:
            event_key = key
        self._append_record(
            {
                "stream_type": "event",
                "sim_ts": float(self.now),  # type: ignore[attr-defined]
                "timestamp": self._get_iso_timestamp(self.start_datetime, self.now),  # type: ignore[attr-defined]
                "key": (
                    event_key
                    if type(event_key) is str
                    else _KEY_ADAPTER.validate_python(event_key)
                ),
                "task": task,
                "instance": instance,
                "value": _jsonable(value),
            },
            lifecycle,
        )

    def publish_decision(
        self, key: str, value: Dict[str, Any], task: Optional[str], instance: Any
    ) -> None:
        """Publishes the event record of how a request for a decision ended. Sinks
        receive it during the warm-up too, because a log with a decision missing cannot
        repeat a run.

        Args:
            key: The entity's key.
            value: The decision, with the status `decided` or `undecided`.
            task: The name of the task that asked, or None.
            instance: The task's instance id.
        """
        self._keep_in_warmup = True
        try:
            self.publish_event(key, value, task=task, instance=instance)
        finally:
            self._keep_in_warmup = False

    @staticmethod
    def json_value(value: Any) -> Any:
        """A value as it is written in a record: plain JSON values at any depth.

        Args:
            value: The value.
        """
        return _jsonable(value)

    def publish_label(
        self,
        label: Dict[str, Any],
        path: Optional[str] = None,
        old: Any = None,
        new: Any = None,
    ):
        """
        Publishes a ground-truth record: what the simulation changed, and why.

        It goes only to labels sinks (`when: labels` in YAML, `when="labels"` in
        `add_egress`), so detectors and agents can be scored against it while the
        pipeline under test never sees it. Fields and order match `LabelPayload`.

        Args:
            label (Dict[str, Any]): The step's `record` mapping, such as
                `{"fault": "slow_packing"}`.
            path (str, optional): The registry path the step changed, or None.
            old (Any, optional): The value before the change.
            new (Any, optional): The value after the change.
        """
        if not hasattr(self, "_egress_sinks"):
            return  # Fail silently if no egress is configured

        self._append_record(
            {
                "stream_type": "label",
                "sim_ts": float(self.now),  # type: ignore[attr-defined]
                "timestamp": self._get_iso_timestamp(self.start_datetime, self.now),  # type: ignore[attr-defined]
                "path": path,
                "old": _jsonable(old),
                "new": _jsonable(new),
                "label": _jsonable(label),
            }
        )

    def _get_iso_timestamp(self, start_time: datetime, sim_now: float) -> str:
        """Internal: Converts simulation time to the ISO text of the logical time.

        The clock runs in UTC, so a daylight-saving change never adds or drops
        simulation time, and the text is written in the run's zone (`self.zone`)
        with its offset: `(start_time.astimezone(UTC) + timedelta(seconds=sim_now))
        .astimezone(zone).isoformat(timespec="milliseconds")`. A start without a
        zone is read in the run's zone, as the environment reads one. The text is
        built cheaply: the date and
        time up to the second, and the offset after it, are formatted once per
        second of the clock and kept, and only the milliseconds are added for each
        record.
        """
        # timedelta(seconds=x) splits x into whole seconds and a fraction, and rounds
        # the fraction to microseconds, half to even; this does the same
        whole = math.trunc(sim_now)
        micros = whole * 1_000_000 + round((sim_now - whole) * 1_000_000)
        seconds, micro = divmod(start_time.microsecond + micros, 1_000_000)
        cache = self.__dict__.get("_timestamp_cache")
        if cache is None or cache[0] != seconds or cache[1] is not start_time:
            zone = self.__dict__.get("zone") or start_time.tzinfo or dt_timezone.utc
            base = in_zone(start_time, zone).replace(microsecond=0)
            utc = base.astimezone(dt_timezone.utc) + timedelta(seconds=seconds)
            moment = utc.astimezone(zone)
            text = moment.isoformat(timespec="seconds")
            # The date and time take the first 19 characters; an offset follows
            cache = (seconds, start_time, text[:19], text[19:])
            self._timestamp_cache: Tuple[int, datetime, str, str] = cache
        return f"{cache[2]}.{micro // 1000:03d}{cache[3]}"

    def flush_egress(self) -> None:
        """Sends the records published so far and waits until each sink has written its own.

        A run publishes to a buffer, and the sinks write from another thread, so a sink
        can still be writing records of a time the simulation has passed. Call this
        between two segments of a run, such as after `SimulationContext.advance()`,
        when something outside the run must see every record of the segment before the
        run goes on: another process that writes to the same Kafka topic, or a reader
        of the sink. The sinks keep running, and the run goes on as before. A Kafka sink
        has written a record when the broker has confirmed it. A sink is done with a
        batch when it asks its queue for the next one, whether the write succeeded or
        was logged as failed. A record that a delivery fault delays is not waited for:
        it is sent at its later simulation time.

        Raises:
            RuntimeError: If a sink stopped with an error, or writes nothing for
                `egress_drain_stall_seconds` (30 by default), while it still has
                records to write. The other sinks have written theirs in the first
                case.
        """
        if not hasattr(self, "_egress_sinks"):
            return
        self._flush_buffer()
        stall_limit = getattr(self, "egress_drain_stall_seconds", 30.0)

        def waiting() -> int:
            return sum(
                run.batches.qsize() + (0 if run.batches.drained() else 1)
                for run in self._egress_sinks
                if isinstance(run.batches, _Batches) and not run.failed
            )

        remaining, requests = waiting(), self._sink_tasks()
        last_progress = time.time()
        while remaining:
            time.sleep(0.001)
            current, tasks = waiting(), self._sink_tasks()
            if current < remaining or tasks < requests:
                last_progress = time.time()
            elif time.time() - last_progress > stall_limit:
                stalled = [
                    type(run.sink.provider).__name__
                    for run in self._egress_sinks
                    if isinstance(run.batches, _Batches) and not run.batches.drained()
                ]
                raise RuntimeError(
                    f"flush_egress waited {stall_limit:g} s with no progress; "
                    f"{', '.join(stalled)} still has records to write"
                )
            remaining, requests = current, tasks
        failed = [
            type(run.sink.provider).__name__
            for run in self._egress_sinks
            if run.failed
            and isinstance(run.batches, _Batches)
            and not run.batches.drained()
        ]
        if failed:
            raise RuntimeError(
                f"{', '.join(failed)} stopped with an error and still has records to "
                f"write. The log says why"
            )

    def _sink_tasks(self) -> int:
        """Counts the writes the sinks have begun and not finished.

        A batch can take many writes, such as one HTTP request for each record, so a
        fall in the count is progress while the queue stays as long as it was. A sink
        that stopped with an error finishes none.
        """
        return sum(
            getattr(run.sink.provider, "active_tasks", 0)
            for run in getattr(self, "_egress_sinks", [])
            if not run.failed
        )

    @property
    def lost_records(self) -> Dict[str, int]:
        """The sinks that did not write every record, once the run has ended.

        Read it after `run()`, `finish()` or `teardown()`, which wait for the sinks. A
        record that a rule of the sink leaves out, such as one with no route, is not
        lost.

        Returns:
            Dict[str, int]: The class name of each sink that lost records, with how
                many. The number is 0 when a sink did not finish a write and how many
                records that cost is not known. Empty when every sink wrote all it was
                given.
        """
        lost: Dict[str, int] = {}
        for run in getattr(self, "_egress_sinks", []):
            count = run.lost()
            if count or run.failed:
                name = type(run.sink.provider).__name__
                lost[name] = lost.get(name, 0) + count
        return lost

    def teardown_egress(self):
        """Flushes final buffer contents and safely stops the egress event loop."""
        logger.info("Tearing down egress connectors, flushing final events...")
        if hasattr(self, "_egress_sinks"):
            stages = [run.stage for run in self._egress_sinks if run.stage is not None]
            last: List[Callable[[], None]] = [stage.finish for stage in stages]
            if self.visits is not None:
                last.insert(0, self.visits.close)
            stopped = False
            for step in (*last, self._flush_buffer):
                try:
                    step()
                except RuntimeError:
                    # A sink that has stopped consuming makes its final flush
                    # impossible. The other sinks still get theirs
                    stopped = True
            if stopped:
                logger.warning(
                    "Could not flush the final %d events: a sink is not consuming.",
                    sum(len(run.buffer) for run in self._egress_sinks)
                    + sum(len(stage.held) for stage in stages),
                )

        # Drain the queue to empty. A fixed deadline here silently discarded the
        # backlog of any sink slower than the simulation, so the wait ends only when
        # the queue stops shrinking.
        if hasattr(self, "_egress_sinks"):
            for run in self._egress_sinks:
                # A sink whose service is down drops its backlog now, not one batch
                # for every second of back-off
                run.sink.provider._ending = True
            stall_limit = getattr(self, "egress_drain_stall_seconds", 30.0)

            def total_queued() -> int:
                # What a sink that stopped with an error leaves is never taken
                return sum(
                    run.batches.qsize() for run in self._egress_sinks if not run.failed
                )

            remaining, requests = total_queued(), self._sink_tasks()
            last_progress = time.time()
            last_report = time.time()

            # Every queue has to drain, so progress is measured on the total. One slow
            # sink no longer ends the wait for the others.
            while total_queued() > 0:
                time.sleep(0.1)
                current, tasks = total_queued(), self._sink_tasks()
                fell, requests = tasks < requests, tasks
                if current < remaining or fell:
                    remaining = min(current, remaining)
                    last_progress = time.time()
                elif time.time() - last_progress > stall_limit:
                    break
                if time.time() - last_report > 5.0:
                    last_report = time.time()
                    logger.info("Draining egress queues, %d batches left.", current)

            left: Dict[str, int] = {}
            for run in self._egress_sinks:
                if waiting := run.batches.qsize():
                    name = type(run.sink.provider).__name__
                    left[name] = left.get(name, 0) + waiting
            if left:
                logger.warning(
                    "Egress queues stopped draining with %d batches left, so some final "
                    "records are lost. A sink has stopped or is not keeping up: %s",
                    sum(left.values()),
                    ", ".join(f"{name}={count}" for name, count in left.items()),
                )
            if self._egress_sinks and not total_queued():
                # Give the final pyarrow operation a half-second to safely close the file
                time.sleep(0.5)

        # Properly wait for any executing I/O threads to finish their awaited tasks
        # by checking if any provider has active tasks in progress
        stall_limit = getattr(self, "egress_drain_stall_seconds", 30.0)
        outstanding = None
        last_progress = time.time()
        while True:
            active = self._sink_tasks()
            if active == 0:
                break
            if outstanding is None or active < outstanding:
                outstanding = active
                last_progress = time.time()
            elif time.time() - last_progress > stall_limit:
                logger.warning(
                    "Egress providers stopped finishing tasks, %d still active.", active
                )
                for run in self._egress_sinks:
                    if getattr(run.sink.provider, "active_tasks", 0):
                        run.failed = True
                break
            time.sleep(0.1)

        loop = getattr(self, "_egress_loop", None)
        if loop and loop.is_running():
            loop.call_soon_threadsafe(loop.stop)
            # The thread cancels each provider task after the loop stops, so a
            # sink's close code (a producer stop, a pool close) runs after this
            # point; wait for it, as `teardown_ingress` does
            thread = getattr(self, "_egress_thread", None)
            if thread is not None:
                thread.join(timeout=_EGRESS_STOP_SECONDS)


def _after_warmup(
    warmup: float, predicate: Optional[Callable[[Dict[str, Any]], bool]]
) -> Callable[[Dict[str, Any]], bool]:
    """A predicate that refuses records before `warmup`, then asks `predicate`."""

    def accept(record: Dict[str, Any]) -> bool:
        if record["sim_ts"] < warmup:
            return False
        return predicate is None or predicate(record)

    accept.after = predicate  # type: ignore[attr-defined]
    return accept


class StatisticsMixIn:
    """
    Gives the environment its built-in statistics, `stats`, and their timer.
    """

    def _create_statistics(self):
        """Creates the statistics, which collect nothing until `setup_stats`."""
        self.stats = Statistics(self)

    def setup_stats(
        self,
        sim_id: str,
        level: str = "basic",
        interval: float = DEFAULT_STATS_INTERVAL,
    ):
        """
        Switches the built-in statistics on and publishes them as telemetry.

        They are published every `interval` simulation seconds and once more at
        teardown. When the timer has already published at the teardown's time, the
        teardown publishes only the values that changed since. Call it before
        building resources, stores and containers, or after: each one adds itself
        to `stats` when it is built.

        Args:
            sim_id (str): The first part of every name, as in
                `<sim_id>.stats.resources.<name>.utilization`.
            level (str): `none`, `minimal`, `basic`, `typical` or `all`.
            interval (float): Simulation seconds between publications. Defaults to 10.

        Raises:
            ValueError: If the level is unknown or the interval is not positive.
        """
        self.stats.configure(sim_id, level, interval)
        if self.stats.enabled:
            self.start_internal(self._publish_stats())  # type: ignore[attr-defined]

    def _publish_stats(self):
        """Internal: publishes the statistics every interval."""
        while True:
            yield self.internal_timeout(self.stats.interval)  # type: ignore[attr-defined]
            self.stats.publish()


def _resolve_strict(
    strict: Optional[bool], factor: float, go_live_at: Optional[datetime]
) -> bool:
    """Gives `strict` its value when the run leaves it unset.

    Args:
        strict: True, False, or None to decide from the pacing.
        factor: The real-time factor.
        go_live_at: The logical instant at which pacing switches to real time.

    Returns:
        bool: `strict` as given; when None, True for a run that is paced or goes
            live, and False at `factor` 0 with no `go_live_at`.
    """
    if strict is not None:
        return strict
    return bool(factor) or go_live_at is not None


# The public name of an event in a `trace` record, by the name of a class in the
# event's class tree. SimPy's own names are kept where SimPy has one. A class of
# desflow's own gets a public name here, so a record never carries a private or an
# internal class name, and renaming a class does not change a record.
TRACE_EVENT_NAMES: Dict[str, str] = {
    "Initialize": "Initialize",
    "Process": "Process",
    "Timeout": "Timeout",
    "Condition": "Condition",
    "Interruption": "Interruption",
    "Request": "Request",
    "PriorityRequest": "Request",
    "DynamicResourceRequest": "Request",
    "Release": "Release",
    "DynamicRelease": "Release",
    "Get": "Get",
    "StoreGet": "Get",
    "FilterStoreGet": "Get",
    "ContainerGet": "Get",
    "DynamicStoreGet": "Get",
    "DynamicFilterStoreGet": "Get",
    "DynamicContainerGet": "Get",
    "Put": "Put",
    "StorePut": "Put",
    "ContainerPut": "Put",
    "DynamicStorePut": "Put",
    "DynamicContainerPut": "Put",
    "_Suspension": "Suspension",
    "Event": "Event",
}


def trace_event_name(event: Any) -> str:
    """The public name of an event in a `trace` record.

    Args:
        event: The event the environment is about to process.

    Returns:
        str: The name from `TRACE_EVENT_NAMES` of the nearest class in the event's class
        tree that has one, and `Event` when none does.
    """
    for kind in type(event).__mro__:
        named = TRACE_EVENT_NAMES.get(kind.__name__)
        if named is not None:
            return named
    return "Event"


def trigger(event: Event, ok: bool = True, value: Any = None) -> Event:
    """Marks an event triggered with its outcome, without scheduling it, so the
    caller schedules it with its own priority and delay. This and `schedule_urgent`
    are the only places that write SimPy's private event fields.

    Args:
        event: A pending event.
        ok: Whether the event succeeds.
        value: The event's value, or its exception when it fails.

    Returns:
        Event: The event.
    """
    event._ok, event._value = ok, value
    return event


def schedule_urgent(
    env: Environment,
    event: Event,
    delay: float = 0.0,
    *,
    ok: bool = True,
    value: Any = None,
) -> Event:
    """Triggers an event and schedules it urgent after a delay, so it runs before the
    normal events of its time, as SimPy schedules its own `until`.

    Args:
        env: The environment that processes the event.
        event: A pending event: desflow's own (`internal_event()`) or a model event.
        delay: Simulation seconds from now.
        ok: Whether the event succeeds.
        value: The event's value, or its exception when it fails.

    Returns:
        Event: The event.
    """
    trigger(event, ok, value)
    env.schedule(event, URGENT, delay)
    return event


@contextlib.contextmanager
def end_is_set(env: "DynamicRealtimeEnvironment") -> Iterator[None]:
    """Marks a run whose end is its own event, so a run to that event does not end
    with SimPy's `RuntimeError` when no model event is left before it.

    Args:
        env: The environment that runs.
    """
    previous, env._end_is_set = env._end_is_set, True
    try:
        yield
    finally:
        env._end_is_set = previous


class DynamicRealtimeEnvironment(
    RealtimeEnvironment, RegistryMixIn, IngressMixIn, EgressMixIn, StatisticsMixIn
):
    """
    SimPy's `RealtimeEnvironment` with a registry of parameters, sinks, ingress and
    statistics.

    A low-level model makes one itself. The builder API and YAML make it for you, and
    give it as `context.env`.

    Attributes:
        start_datetime (datetime): The logical start time: `logical_start_time`, or the
            wall-clock time the environment was made when that is not given, with its
            time zone.
        zone (tzinfo): The time zone timestamps are written in.
    """

    def __init__(
        self,
        initial_time=0,
        factor=1.0,
        strict: Optional[bool] = None,
        logical_start_time: Optional[datetime] = None,
        go_live_at: Optional[datetime] = None,
        timezone: Optional[str] = None,
        on_unhandled_failure: str = "stop",
    ):
        """
        Initializes the real-time simulation environment.

        Args:
            initial_time (float, optional): The initial simulation time. Defaults to 0.
            factor (float, optional): The real-time factor (e.g., 1.0 = 1 sim second per real second). Defaults to 1.0.
            strict (bool, optional): If True, a step raises `RuntimeError` when the
                run is more than `factor` real seconds behind the wall clock, as SimPy's
                `RealtimeEnvironment` does. At `factor` 0 that is any step once the
                wall clock has moved, as in SimPy; before `go_live_at` it is never
                checked. Pass False for a live run whose sinks can block. `sync()`
                moves only the wall-clock anchor to now; `resume_pacing()` moves both
                anchors. By default (None) it is True for a paced run or one with
                `go_live_at`, and False at `factor` 0 with no `go_live_at`, where an
                unpaced run has no wall clock to fall behind.
            logical_start_time (datetime, optional): Overrides the environment's base clock.
                Crucial for historical backfilling (e.g., generating data from last week).
            go_live_at (datetime, optional): Logical instant at which pacing switches to
                real time. Until then the run uses `factor`, which is usually 0.0 so a
                backdated history is produced as fast as the machine allows. From that
                instant one simulated second takes one real second, so a backfill and a
                live tail run in one process instead of two.
            timezone (str, optional): An IANA time zone name, such as
                `Australia/Sydney`, that timestamps are written in, with their
                offset. By default the zone of `logical_start_time`, or UTC. A
                `logical_start_time` or `go_live_at` without an offset is read in it,
                and the default start is now in it.
            on_unhandled_failure (str, optional): `stop` or `continue`. Under `stop`
                a one-shot signal failure that nobody waits for raises `SignalFailed`
                and stops the run. Under `continue` it is defused and the run goes on.
                Defaults to `stop`.

        The clock runs in UTC, so a daylight-saving change in the zone never adds or
        drops simulation time. An instant at or before the start of the run makes the
        whole run real time.

        Raises:
            ValueError: If `factor` is not a finite number of 0 or more, `initial_time`
                is not a number of seconds, `timezone` is not an IANA time zone name,
                or `on_unhandled_failure` is not `stop` or `continue`.
        """
        factor = checked_factor(factor)
        initial_time = checked_seconds(
            initial_time, "initial_time", ends=True, below_zero=True
        )
        if on_unhandled_failure not in UNHANDLED_FAILURE_POLICIES:
            raise ValueError(
                "on_unhandled_failure must be one of "
                + ", ".join(UNHANDLED_FAILURE_POLICIES)
            )
        self.on_unhandled_failure = on_unhandled_failure
        checked_datetime(logical_start_time, "logical_start_time")
        checked_datetime(go_live_at, "go_live_at")
        self.zone: tzinfo = resolve_zone(timezone, logical_start_time)
        # Whether the model gives its start, which steps at a time of day need
        self.start_is_given = logical_start_time is not None
        # The custom time, or the moment the script runs, in the run's zone
        self.start_datetime = (
            in_zone(logical_start_time, self.zone)
            if logical_start_time is not None
            else datetime.now(self.zone)
        )

        super().__init__(
            initial_time=initial_time,
            factor=factor,
            strict=_resolve_strict(strict, factor, go_live_at),
        )

        # True when `trace_events` is on: each model event processed is published as a
        # `trace` record to the trace sinks
        self._trace_on = False
        self._streams = {}
        self._streamed = set()
        # True while `run()` is stepping, when `step()` processes every event
        self._in_run = False
        # True while a run has no end of its own: `step()` then ends the run when
        # no model event is left
        self._until_none = False
        # Called once when no model event is left in a run that has an end of its own
        # to reach, so a drain with no limit ends when no entity can move
        self._when_idle: Optional[Callable[[], bool]] = None
        # Whether an entity has moved since `_when_idle` last read and cleared this
        self._moved = False
        # True while a run has an end of its own that `run()` does not see: set by
        # `SimulationContext` while it runs, as it sets `_until_none` itself, and by
        # `_run_low_level` of `analysis.models` while a model with a `stop` runs to
        # its `until`
        self._end_is_set = False
        # The event `run()` is running to, so a step knows it is already triggered
        self._until_event: Optional[Event] = None
        self._go_live_sim_time: Optional[float] = None
        if go_live_at is not None:
            self._go_live_sim_time = self._resolve_go_live_time(
                in_zone(go_live_at, self.zone), float(initial_time)
            )

        self.setup_registry()
        self._create_statistics()
        # Functions called after every change a shared condition can read
        self._change_watchers: List[Callable[[], None]] = []
        # The ones among them that also read the length of a queue
        self._queue_watchers: List[Callable[[], None]] = []
        # What the run's observer is called with before each event
        self._before_step: Optional[Callable[[], None]] = None

    def _observe(self, observer: RunObserver, warmup: Optional[float] = None) -> None:
        """Gives the run an observer. `SimulationContext` calls it as it builds a run
        that a program such as `desflow serve` hosts.

        Args:
            observer: The functions the run calls.
            warmup: The run's warm-up, in simulation seconds from now; the observer
                receives no record from before its end, as a sink does not.
        """
        self._observer = observer
        self._before_step = observer.before_step
        if warmup is not None:
            self._observed_from = self.now + warmup
        if observer.on_visit is not None:
            self._tell_visits(ObservedVisits(self, observer, self._observed_from))
        if not hasattr(self, "_egress_sinks"):
            # A model with no sinks still publishes to its observer, and has nothing
            # to flush or to watch when it goes live
            self._egress_sinks = []
            self._periodic_flush_running = True
            self._lag_on_go_live = False

    def watch_changes(self, callback: Callable[[], None], queues: bool = False) -> None:
        """
        Calls `callback` after every change a shared condition can read.

        A change is a store or container level, a resource's capacity or use, a
        registry update or a signal firing. A wait on a condition, such as
        `{condition: "level.stock >= 5"}`, watches this way and checks its condition
        again after each one, as a SimPy loop over a fresh "changed" event would.

        A change of the length of a store's or container's `put_queue` or
        `get_queue` is not one of these: it calls only the functions added with
        `queues=True`, so a condition that does not read a queue is not checked
        again for it.

        Args:
            callback: A function of no arguments.
            queues: True to call it also after a change of the length of a
                store's or container's put or get queue. A condition that reads
                `putters.`, `getters.`, `count()` or `items()` is watched this way.
                Defaults to False.
        """
        self._change_watchers.append(callback)
        if queues:
            self._queue_watchers.append(callback)

    def unwatch_changes(self, callback: Callable[[], None]) -> None:
        """Stops calling a function that `watch_changes` added; does nothing if it is gone.

        Args:
            callback: The function `watch_changes` was given.
        """
        if callback in self._change_watchers:
            self._change_watchers.remove(callback)
        if callback in self._queue_watchers:
            self._queue_watchers.remove(callback)

    def notify_change(self) -> None:
        """Calls every function `watch_changes` added. Resources, the registry and
        signals call it after each change, and tasks after each one finishes."""
        if self._change_watchers:
            for callback in list(self._change_watchers):
                callback()

    def notify_queue_change(self) -> None:
        """Calls the functions `watch_changes` added with `queues=True`. A store or
        container calls it after the length of its `put_queue` or `get_queue`
        changes; it does not change the holder's statistics."""
        if self._queue_watchers:
            for callback in list(self._queue_watchers):
                callback()

    def _resolve_go_live_time(self, go_live_at: datetime, initial_time: float) -> float:
        """Converts the go-live instant into a simulation time, on the logical clock.

        Simulation seconds are counted from `start_datetime`, the same mapping that
        stamps every published record, so the switch lands on the timestamps the sink
        receives rather than on however long the run has been executing.
        """
        # Both have a zone; in UTC, as the clock runs, so a daylight-saving change
        # between them counts as the real time it is
        offset = (
            go_live_at.astimezone(dt_timezone.utc)
            - self.start_datetime.astimezone(dt_timezone.utc)
        ).total_seconds()
        if offset < initial_time:
            logger.warning(
                "go_live_at (%s) is before the start of the run (%s), so the whole run "
                "is paced in real time.",
                go_live_at,
                self.start_datetime,
            )
            return initial_time
        return offset

    def _start_live_pacing(self, go_live_sim_time: float) -> None:
        """Switches pacing to real time, anchored at the go-live instant.

        `env_start` and `real_start` map simulation seconds onto the wall clock, and
        simpy sets them once when the environment is built. Leaving them there would
        make the first paced event wait out the whole backfill in real seconds, so the
        anchor moves to the go-live instant and to now, read from `simpy.rt.monotonic`
        as SimPy's `sync()` reads it.
        """
        self.env_start = go_live_sim_time
        self.real_start = simpy.rt.monotonic()
        # `factor` is a read-only property in simpy, so its backing attribute is the
        # only way to change pacing during a run. `step` reads it on every call, so the
        # new value applies from the next event onwards.
        self._factor = LIVE_FACTOR
        self._go_live_sim_time = None

        # setup_egress skips the periodic flush at factor=0, because a timer in
        # simulation seconds fires constantly when the clock is detached and
        # batch_size never governs. Now that the clock is paced again the timer is
        # meaningful, and without it a live tail only reaches its sink at teardown
        # rather than as events happen, which is the whole point of going live.
        # A run that started at a non-zero factor already has its timers, and starting
        # a second set would flush each buffer twice per interval.
        if hasattr(self, "_egress_sinks") and not self._periodic_flush_running:
            for index in range(len(self._egress_sinks)):
                self.start_internal(self._periodic_flush(index))
            self._periodic_flush_running = True
        if hasattr(self, "_egress_sinks") and self._lag_on_go_live:
            self.egress_lag_monitor_interval = 1.0
            # The switch runs just before the first event at or after go-live, so
            # the first reading waits for the go-live instant itself
            self.start_internal(self._lag_monitor(go_live_sim_time - self.now))
            self._lag_on_go_live = False

        logger.info(
            "Logical clock reached go-live at %s; pacing switched to real time.",
            self._get_iso_timestamp(self.start_datetime, go_live_sim_time),
        )

    def resume_pacing(self) -> None:
        """Restarts pacing from the current simulation time and the wall clock now.

        After a pause, such as a debugger stop or a wait between `advance()` calls,
        the wall clock is ahead of the simulation. The next paced event would run at
        once, or raise under `strict`. Calling this makes the next event wait `factor`
        real seconds for each simulation second after `now`. SimPy's `sync()` moves
        only the wall-clock anchor, so it is not enough on its own once `now` has
        moved. At `factor` 0 the call changes nothing a run reads.
        """
        self.env_start = self.now
        self.real_start = simpy.rt.monotonic()

    def start_internal(self, generator: Any) -> Process:
        """Starts a process of desflow's own, which `step()` and `peek()` do not count.

        Args:
            generator: The process's generator.

        Returns:
            simpy.Process: The started process.
        """
        return InternalProcess(self, generator)

    def internal_timeout(self, delay: float, value: Any = None) -> Timeout:
        """A timeout of desflow's own, which `step()` and `peek()` do not count.

        Args:
            delay: Simulation seconds from now.
            value: What the process that waits receives.

        Returns:
            simpy.Timeout: The scheduled timeout.
        """
        return InternalTimeout(self, delay, value)

    def internal_event(self) -> Event:
        """An event of desflow's own, which `step()` and `peek()` do not count.

        Returns:
            simpy.Event: A pending event.
        """
        return InternalEvent(self)

    def peek(self) -> float:
        """Returns the time of the next model event, or infinity if there is none.

        The queue also holds desflow's own events (statistics readings, flush timers,
        capacity watchers), which `peek()` skips, as `step()` does. `run()` processes
        every event, and so does a model with no desflow events in its queue.

        Returns:
            float: A simulation time, or infinity.
        """
        head = Environment.peek(self)
        if not self._queue or not is_internal(self._queue[0][3]):
            return head
        return min(
            (entry[0] for entry in self._queue if not is_internal(entry[3])),
            default=math.inf,
        )

    def step(self) -> None:
        """Processes the next model event, after the events of desflow's own due before it.

        The events of desflow's own, such as a statistics reading or a flush timer,
        run in the same call, in queue order, so the model sees the same sequence
        `run()` gives. Inside `run()` this processes one event, whichever it is, as
        SimPy's `run()` calls it for every event in the one queue.

        Raises:
            simpy.core.EmptySchedule: If no model event is left. The events of
                desflow's own stay in the queue for a later `run()` or `finish()`.
                Inside a run with no end of its own, `run()` ends there too.
        """
        if self._before_step is not None:
            self._before_step()
        if self._in_run:
            idle_matters = self._until_none or self._when_idle is not None
            if (
                idle_matters
                and math.isinf(self.peek())
                and not self._ending()
                and not self._awaits_messages()
                and not self._change_is_due()
            ):
                if self._until_none:
                    # A run with no end of its own ends when no model event is left,
                    # as SimPy's does; the events of desflow's own would go on for ever
                    raise EmptySchedule
                idle, self._when_idle = self._when_idle, None
                if idle is not None and idle():
                    self._when_idle = idle  # it asks to be called again
            elif self._when_idle is not None and self._queue and not self._moved:
                self._moved = is_move(self._queue[0][-1])
            if self._factor or self._go_live_sim_time is not None or self.strict:
                self._step_event()
            else:
                # The unpaced run, which is `_step_event()` without its checks,
                # kept here because it runs once for every event
                if self._trace_on:
                    self._trace_head()
                Environment.step(self)
            return
        if math.isinf(self.peek()):
            while self._change_is_due():
                self._step_event()
            if math.isinf(self.peek()):
                raise EmptySchedule
        while is_internal(self._step_event()):
            pass

    def _change_is_due(self) -> bool:
        """Whether a registry change has not reached its resource yet. It is brought by
        an event of desflow's own, and a new capacity can let waiting work go on, so a
        run with no model event left is not at its end before that.

        It is called only when no model event is left, and the queue is short then."""
        return any(is_change(entry[-1]) for entry in self._queue)

    def run(self, until: Any = None) -> Any:
        """Runs to `until`, a time or an event, as SimPy's `run()` does.

        Args:
            until: A time, an event, or None to run until no model event is left.
                The events of desflow's own, such as statistics readings and flush
                timers, do not keep the run going. A run to an event that is not
                triggered when no model event is left, and no ingress is set up,
                raises SimPy's `RuntimeError`. While an ingress is set up, a run to
                an event goes on, because a change the ingress sends can trigger it.

        Returns:
            Any: The value of the `until` event, or None for a time.
        """
        previous, self._in_run = self._in_run, True
        previous_open, previous_event = self._until_none, self._until_event
        if not self._end_is_set:
            # A run to an event ends with SimPy's RuntimeError when no model event is
            # left, as a run of `SimulationContext` does, instead of on the timers of
            # desflow's own for ever. An ingress is a source of model events, so
            # while one is set up the run goes on
            to_an_event = isinstance(until, Event) and not getattr(
                self, "ingress_providers", None
            )
            self._until_none = previous_open or until is None or to_an_event
        self._until_event = until if isinstance(until, Event) else previous_event
        try:
            return super().run(until)
        finally:
            self._in_run = previous
            self._until_none = previous_open
            self._until_event = previous_event

    def _ending(self) -> bool:
        """Whether the event the run is going to is triggered and waits to be processed,
        such as the end of a `stop`, which is one of desflow's own events."""
        return self._until_event is not None and self._until_event.triggered

    def _step_event(self) -> Event:
        """Processes the head of the queue, whichever kind of event it is.

        Applies the pending go-live switch against the head's time, then waits for the
        wall clock and checks `strict` as SimPy's real-time step does (`rt.py`), then
        processes the head. SimPy's `RealtimeEnvironment.step` is not called, because
        it reads the public `peek()`, which skips the events of desflow's own.

        The go-live check sits here rather than in a scheduled process so that
        `go_live_at` adds no event of its own. A run that empties its schedule before
        the go-live instant still ends there instead of being held open by the switch.

        Returns:
            simpy.Event: The event it processed, read after the go-live switch, which
                may have put events of desflow's own ahead of the one that was the head.

        Raises:
            simpy.core.EmptySchedule: If the queue is empty.
        """
        try:
            head = self._queue[0][0]
        except IndexError:
            raise EmptySchedule from None
        go_live_sim_time = self._go_live_sim_time
        if (
            go_live_sim_time is not None
            and head >= go_live_sim_time
            and not math.isinf(head)
        ):
            self._start_live_pacing(go_live_sim_time)
            # The switch scheduled the flush timers and the lag monitor at `now`, so
            # the event to process and to wait for may be one of them, not the one
            # read above
            head = self._queue[0][0]
        factor = self._factor
        # At factor 0 there is no wall clock to wait for, so SimPy's own step runs
        # without the real-time arithmetic (issue #24, fix 4), unless `strict` was
        # asked for: then the check of SimPy's `RealtimeEnvironment` runs, which
        # raises once the wall clock has moved, and there is nothing to sleep for.
        # Before `go_live_at` the check is off, as the run is unpaced until then.
        # After the go-live switch a timer it scheduled at `now` is before the
        # go-live instant, so it is not a step that fell behind and is not checked.
        if factor or (self.strict and self._go_live_sim_time is None):
            real_time = self.real_start + (head - self.env_start) * factor
            if (
                self.strict
                and head >= self.env_start
                and simpy.rt.monotonic() - real_time > factor
            ):
                delta = simpy.rt.monotonic() - real_time
                raise RuntimeError(f"Simulation too slow for real time ({delta:.3f}s).")
            while True:
                delta = real_time - simpy.rt.monotonic()
                if delta <= 0:
                    break
                if self._observer is None:
                    simpy.rt.sleep(delta)
                    continue
                simpy.rt.sleep(min(delta, WAIT_SLICE))
                if self._observer.while_waiting():
                    # An event of desflow's own at the time the clock has reached is
                    # now the head, or shares the head's time and is urgent
                    self._call_observer_now(head)
                    return self._step_event()
        event = self._queue[0][3]
        if self._trace_on:
            self._trace_head()
        Environment.step(self)
        return event

    def _call_observer_now(self, head: float) -> None:
        """Schedules the observer's `before_step` at the simulation time the wall
        clock has reached, which is never after `head`, the next event's time."""
        passed = (simpy.rt.monotonic() - self.real_start) / self._factor
        at = min(max(self.env_start + passed, self.now), head)
        event = schedule_urgent(self, self.internal_event(), at - self.now)
        event.callbacks.append(lambda _: self._before_step and self._before_step())

    def trace_events(self, on: bool = True) -> None:
        """Switches the event trace on or off.

        While it is on, each model event is published as a `trace` record just before
        the environment processes it, so before its callbacks run, as the SimPy
        monitoring guide's patched `env.step` records it. The events of desflow's own
        (a statistics reading, a flush timer) are not traced. A trace record goes only
        to the sinks added as trace sinks, and a run with none publishes none.

        Args:
            on: True to trace, False to stop.
        """
        self._trace_on = bool(on)

    def _trace_head(self) -> None:
        """Publishes the `trace` record of the event `step` is about to process, unless
        it is one of desflow's own or no sink asks for the trace."""
        if not self._queue or not getattr(self, "_egress_traced", False):
            return
        when, priority, event_id, event = self._queue[0]
        if is_internal(event):
            return
        self._append_record(
            {
                "stream_type": "trace",
                "sim_ts": float(when),
                "timestamp": self._get_iso_timestamp(self.start_datetime, when),
                "path_id": "trace",
                "value": {
                    "priority": priority,
                    "event_id": event_id,
                    "event": trace_event_name(event),
                },
            }
        )

    def teardown(self):
        """
        Gracefully terminates the environment.

        Ensures that any remaining data in event buffers is flushed to the
        egress connectors, and that background asyncio threads for both
        ingress and egress are cleanly stopped. Should be called in a `finally` block.
        """
        logger.info("Environment teardown initiated.")
        # When a last step of the run raises, the flush and the thread stops still run,
        # and the error still reaches the caller
        try:
            if self._decisions is not None:
                self._decisions.finish()
            if self._observer is not None:
                self._observer.on_close()
            # The last publication of the built-in statistics, at the end of the run
            if self.stats.enabled:
                self.stats.publish()
        finally:
            try:
                if hasattr(self, "teardown_egress"):
                    self.teardown_egress()
            finally:
                if hasattr(self, "teardown_ingress"):
                    self.teardown_ingress()
                if self._decisions is not None:
                    self._decisions.close()
        logger.info("Environment teardown complete.")
