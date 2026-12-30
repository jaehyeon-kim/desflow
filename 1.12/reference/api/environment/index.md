# Environment

The clock, the registry of parameters, and the records. [Python API](https://jaehyeon.me/desflow/latest/reference/api/index.md) lists every name.

## Environment

### desflow.DynamicRealtimeEnvironment

```python
DynamicRealtimeEnvironment(
    initial_time=0,
    factor=1.0,
    strict=None,
    logical_start_time=None,
    go_live_at=None,
    timezone=None,
    on_unhandled_failure="stop",
)
```

Bases: `RealtimeEnvironment`, `RegistryMixIn`, `IngressMixIn`, `EgressMixIn`, `StatisticsMixIn`

SimPy's `RealtimeEnvironment` with a registry of parameters, sinks, ingress and statistics.

A low-level model makes one itself. The builder API and YAML make it for you, and give it as `context.env`.

Attributes:

| Name             | Type       | Description                                                                                                                             |
| ---------------- | ---------- | --------------------------------------------------------------------------------------------------------------------------------------- |
| `start_datetime` | `datetime` | The logical start time: logical_start_time, or the wall-clock time the environment was made when that is not given, with its time zone. |
| `zone`           | `tzinfo`   | The time zone timestamps are written in.                                                                                                |

Initializes the real-time simulation environment.

Parameters:

| Name                   | Type       | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | Default  |
| ---------------------- | ---------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | -------- |
| `initial_time`         | `float`    | The initial simulation time. Defaults to 0.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | `0`      |
| `factor`               | `float`    | The real-time factor (e.g., 1.0 = 1 sim second per real second). Defaults to 1.0.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        | `1.0`    |
| `strict`               | `bool`     | If True, a step raises RuntimeError when the run is more than factor real seconds behind the wall clock, as SimPy's RealtimeEnvironment does. At factor 0 that is any step once the wall clock has moved, as in SimPy; before go_live_at it is never checked. Pass False for a live run whose sinks can block. sync() moves only the wall-clock anchor to now; resume_pacing() moves both anchors. By default (None) it is True for a paced run or one with go_live_at, and False at factor 0 with no go_live_at, where an unpaced run has no wall clock to fall behind. | `None`   |
| `logical_start_time`   | `datetime` | Overrides the environment's base clock. Crucial for historical backfilling (e.g., generating data from last week).                                                                                                                                                                                                                                                                                                                                                                                                                                                       | `None`   |
| `go_live_at`           | `datetime` | Logical instant at which pacing switches to real time. Until then the run uses factor, which is usually 0.0 so a backdated history is produced as fast as the machine allows. From that instant one simulated second takes one real second, so a backfill and a live tail run in one process instead of two.                                                                                                                                                                                                                                                             | `None`   |
| `timezone`             | `str`      | An IANA time zone name, such as Australia/Sydney, that timestamps are written in, with their offset. By default the zone of logical_start_time, or UTC. A logical_start_time or go_live_at without an offset is read in it, and the default start is now in it.                                                                                                                                                                                                                                                                                                          | `None`   |
| `on_unhandled_failure` | `str`      | stop or continue. Under stop a one-shot signal failure that nobody waits for raises SignalFailed and stops the run. Under continue it is defused and the run goes on. Defaults to stop.                                                                                                                                                                                                                                                                                                                                                                                  | `'stop'` |

The clock runs in UTC, so a daylight-saving change in the zone never adds or drops simulation time. An instant at or before the start of the run makes the whole run real time.

Raises:

| Type         | Description                                                                                                                                                                      |
| ------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ValueError` | If factor is not a finite number of 0 or more, initial_time is not a number of seconds, timezone is not an IANA time zone name, or on_unhandled_failure is not stop or continue. |

Source code in `src/desflow/core/environment.py`

```python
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
    # Whether `run()` processes the events and no trace lists them, so the number of
    # events that do one piece of work is not seen
    self.is_stepping = False
    # The step `settle_step` put in place of `step`, or None
    self._plain_step: Any = None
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
```

#### Attributes

##### lost_records

```python
lost_records
```

The sinks that did not write every record, once the run has ended.

Read it after `run()`, `finish()` or `teardown()`, which wait for the sinks. A record that a rule of the sink leaves out, such as one with no route, is not lost.

Returns:

| Type             | Description                                                                                                                                                                                                                   |
| ---------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `Dict[str, int]` | Dict\[str, int\]: The class name of each sink that lost records, with how many. The number is 0 when a sink did not finish a write and how many records that cost is not known. Empty when every sink wrote all it was given. |

#### Methods:

##### setup_ingress

```python
setup_ingress(providers)
```

Initializes the ingress queues and starts the background listener threads.

Parameters:

| Name        | Type                | Description                                        | Default    |
| ----------- | ------------------- | -------------------------------------------------- | ---------- |
| `providers` | `List[BaseIngress]` | A list of initialized ingress connector instances. | *required* |

Raises:

| Type         | Description                                                                                                                |
| ------------ | -------------------------------------------------------------------------------------------------------------------------- |
| `ValueError` | If a connector has an arrival and the run is at factor 0 with no go_live_at, because its clock does not wait for messages. |

Source code in `src/desflow/core/environment.py`

```python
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
```

##### setup_egress

```python
setup_egress(
    providers,
    batch_size=500,
    flush_interval=1.0,
    lag_monitor_interval="auto",
    max_queued_batches=2000,
    drain_stall_seconds=30.0,
    predicates=None,
    batch_sizes=None,
    flush_intervals=None,
    labels=None,
    warmup=None,
    envelopes=None,
    traces=None,
    faults=None,
)
```

Initializes the egress buffers and starts the background publisher threads.

It first calls each provider's `_load_libraries()` in the calling thread. In a strict environment it then moves `real_start` forward by the time that takes, so the load is not counted as lag, and a paced run's records trail the wall clock by the load time. A run with `strict` False counts the load as lag and catches up, so its records stay on the wall clock.

Parameters:

| Name                   | Type               | Description                                                                                                                                                                                                                                                                               | Default    |
| ---------------------- | ------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `providers`            | `List[BaseEgress]` | A list of initialized egress connector instances.                                                                                                                                                                                                                                         | *required* |
| `batch_size`           | `int`              | The maximum number of events to buffer before flushing. Defaults to 500.                                                                                                                                                                                                                  | `500`      |
| `flush_interval`       | `float`            | Maximum simulation seconds to wait before forcing a flush. Defaults to 1.0. Ignored when factor is 0, because simulation time is then detached from the wall clock and the interval bounds nothing, so batch_size alone decides when a batch is sent.                                     | `1.0`      |
| `lag_monitor_interval` | `float`            | Simulation seconds between system.simulation.lag_seconds records. "auto", the default, is off at factor 0, where lag means nothing, and 1.0 otherwise; a run at factor 0 that goes live starts it at the go-live instant. None or 0 turns it off.                                         | `'auto'`   |
| `max_queued_batches`   | `int`              | Upper bound on batches waiting for the egress threads. A full queue blocks the producer, so a sink that cannot keep up slows the simulation rather than accumulating a backlog that teardown would have to discard. Defaults to 2000.                                                     | `2000`     |
| `drain_stall_seconds`  | `float`            | At teardown every queue is drained until empty. The wait is abandoned only if a queue stops shrinking for this long, so a slow sink finishes rather than losing its tail. Defaults to 30.0.                                                                                               | `30.0`     |
| `predicates`           | `List`             | One entry per provider, aligned by position. A callable takes a record and returns True to send it to that provider. None means that provider receives every record. Defaults to None, which is every provider receiving everything.                                                      | `None`     |
| `batch_sizes`          | `List`             | One entry per provider, aligned by position. None falls back to batch_size. A stream sink wants a small value and a lake sink a large one, because the batch is the file and, for Iceberg, the commit.                                                                                    | `None`     |
| `flush_intervals`      | `List`             | One entry per provider, aligned by position. None falls back to flush_interval.                                                                                                                                                                                                           | `None`     |
| `labels`               | `List`             | One entry per provider, aligned by position. True makes it a labels sink, which receives the ground-truth records from publish_label and nothing else; every other provider never receives them. Defaults to None, which is no labels sink.                                               | `None`     |
| `warmup`               | `float`            | The length of the warm-up, in simulation seconds from now, the start of the run when the egress is set up with the model. No provider receives a record stamped before it ends, and the built-in statistics are reset then. Defaults to None, no warm-up.                                 | `None`     |
| `envelopes`            | `List`             | One entry per provider, aligned by position. False makes it a plain-output provider: it receives no telemetry and no queued or started record, and the sink writes each event's value without the record around it. Defaults to None, which is every provider receiving the whole record. | `None`     |
| `traces`               | `List`             | One entry per provider, aligned by position. True makes it a trace sink, which receives the event trace (trace_events) and nothing else; every other provider never receives it. Defaults to None, which is no trace sink.                                                                | `None`     |
| `faults`               | `List`             | One entry per provider, aligned by position: its delivery faults (SinkFaults), or None for a sink that receives each record once and in order. Defaults to None, no faults.                                                                                                               | `None`     |

Raises:

| Type         | Description                                                                                                                                                                                                                                                                              |
| ------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ValueError` | If a per-provider list has the wrong length, or batch_size, flush_interval, drain_stall_seconds or an entry of batch_sizes or flush_intervals is not a whole number of 1 or more (a batch size) or a number of seconds above 0 (an interval), as add_egress and with_batching refuse it. |

Each provider has a queue of its own, so each receives every batch.

Source code in `src/desflow/core/environment.py`

```python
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

    direct = self._direct = self._direct_sinks()
    self._only = direct[0] if direct is not None and len(direct) == 1 else None

    self._start_egress(len(providers))
```

##### publish_telemetry

```python
publish_telemetry(path_id, value)
```

Publishes a low-volume telemetry metric (e.g., utilization, queue length).

It goes to the sinks in the same batches as the events. Nothing happens when no egress is set up.

Parameters:

| Name      | Type  | Description                                                    | Default    |
| --------- | ----- | -------------------------------------------------------------- | ---------- |
| `path_id` | `str` | The value's name, written as the record's path_id.             | *required* |
| `value`   | `Any` | The value, made a JSON value on the way out, as an event's is. | *required* |

Source code in `src/desflow/core/environment.py`

```python
def publish_telemetry(self, path_id: str, value: Any):
    """Publishes a low-volume telemetry metric (e.g., utilization, queue length).

    It goes to the sinks in the same batches as the events. Nothing happens when no
    egress is set up.

    Args:
        path_id: The value's name, written as the record's `path_id`.
        value: The value, made a JSON value on the way out, as an event's is.
    """
    self._publish_reading(path_id, value)
```

##### publish_event

```python
publish_event(
    event_key,
    value,
    task=None,
    instance=None,
    key=None,
    lifecycle=False,
    made=False,
)
```

Buffers a high-volume discrete event (e.g., a task starting or finishing).

Events are buffered and flushed either when `batch_size` is reached or when `flush_interval` occurs to optimize external I/O throughput.

Parameters:

| Name        | Type   | Description                                                                                                                                                                                                                                                             | Default    |
| ----------- | ------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `event_key` | `str`  | The record key: the entity's key, such as orders-1.                                                                                                                                                                                                                     | *required* |
| `value`     | `Any`  | A dictionary or a Pydantic model containing the event payload, or None, which a Kafka sink with envelope off sends as a tombstone. It is made JSON-serializable on the way out, so a nested model is flattened and a datetime becomes an ISO string, exactly as before. | *required* |
| `task`      | `str`  | The name of the task the event belongs to, written as the record's task field, so the payload stays the user's own.                                                                                                                                                     | `None`     |
| `instance`  | `Any`  | The task's instance id, written as the record's instance field.                                                                                                                                                                                                         | `None`     |
| `key`       | `Any`  | The record's key, when it is not event_key: a task's key_field gives the message key this way.                                                                                                                                                                          | `None`     |
| `lifecycle` | `bool` | True for a task's queued or started record, which a provider with envelope off does not receive.                                                                                                                                                                        | `False`    |
| `made`      | `bool` | True for a value made for this record alone, which nothing changes later, so it is not copied.                                                                                                                                                                          | `False`    |

Source code in `src/desflow/core/environment.py`

```python
def publish_event(
    self,
    event_key: str,
    value: Any,
    task: Optional[str] = None,
    instance: Any = None,
    key: Any = None,
    lifecycle: bool = False,
    made: bool = False,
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
        made (bool, optional): True for a value made for this record alone, which
            nothing changes later, so it is not copied.
    """
    direct = self._direct
    if direct is None and not hasattr(self, "_egress_sinks"):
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
    now = self._now  # type: ignore[attr-defined]
    last = self._last_timestamp
    # Several records of one instant have one text
    stamp = (
        last[2]
        if last is not None and last[0] == now and last[1] is self.start_datetime  # type: ignore[attr-defined]
        else self._get_iso_timestamp(self.start_datetime, now)  # type: ignore[attr-defined]
    )
    record = {
        "stream_type": "event",
        "sim_ts": now if type(now) is float else float(now),
        "timestamp": stamp,
        "key": (
            event_key
            if type(event_key) is str
            else _KEY_ADAPTER.validate_python(event_key)
        ),
        "task": task,
        "instance": instance,
        "value": _jsonable(value, made),
    }
    if direct is None:
        self._append_record(record, lifecycle)
        return
    try:
        for run, index, size in direct:
            buffer = run.buffer
            buffer.append(record)
            if len(buffer) >= size:
                self._flush_buffer(index)
    except RuntimeError:
        # The sinks after one that stopped still get the record
        for later, position, _ in direct:
            if position > index:
                later.buffer.append(record)
        raise
```

##### stream

```python
stream(arrival)
```

The wait for the next message of a stream, for a low-level process.

`message = yield env.stream("orders")` gives the next message of the ingress connector whose `arrival` is `orders`, as the connector decoded it. Messages come in the order the connector received them, and one that arrives while no process waits is kept for the next. In a run without that connector the wait never ends. Call `cancel()` on a wait that is given up.

The stream keeps `env.run()` going when no process is left, because a message may still come. Give the run an end, such as `env.run(until=env.process(loop()))`, which ends it with that process.

Parameters:

| Name      | Type  | Description                   | Default    |
| --------- | ----- | ----------------------------- | ---------- |
| `arrival` | `str` | The arrival of the connector. | *required* |

Returns:

| Name          | Type          | Description                              |
| ------------- | ------------- | ---------------------------------------- |
| `NextMessage` | `NextMessage` | An event that succeeds with the message. |

Source code in `src/desflow/core/environment.py`

```python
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
```

##### decide

```python
decide(
    source,
    send=None,
    *,
    key="",
    task="",
    visit=None,
    instance=None,
    timeout=None,
    default=None,
)
```

Asks a source for a decision, for a low-level process.

`verdict = yield env.decide("reviewer", {"amount": 20}, key="order-1", task="review", default="accept")` gives the answer. While the factor is 0 the clock stops until it comes; in a paced run the clock goes on. Each answer is published as an event with the status `decided`. Call `cancel()` on a wait that is given up, which publishes one with the status `undecided`.

Parameters:

| Name       | Type                          | Description                                                                                                                                            | Default    |
| ---------- | ----------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------ | ---------- |
| `source`   | `str`                         | The name of a source given to setup_decisions.                                                                                                         | *required* |
| `send`     | `Optional[Mapping[str, Any]]` | The values the source decides on.                                                                                                                      | `None`     |
| `key`      | `Any`                         | The key of the entity the decision is about.                                                                                                           | `''`       |
| `task`     | `str`                         | A name for the step that asks.                                                                                                                         | `''`       |
| `visit`    | `Optional[int]`               | The number of the entity's visit to the step. By default it is counted here.                                                                           | `None`     |
| `instance` | `Any`                         | An instance id, for the event record.                                                                                                                  | `None`     |
| `timeout`  | `Optional[float]`             | Simulation seconds after which default is the answer. At factor 0 the clock stands still, and the source's wait_limit in real seconds applies instead. | `None`     |
| `default`  | `Any`                         | The answer when none came.                                                                                                                             | `None`     |

Returns:

| Name       | Type       | Description                             |
| ---------- | ---------- | --------------------------------------- |
| `Decision` | `Decision` | An event that succeeds with the answer. |

Raises:

| Type         | Description                                                                        |
| ------------ | ---------------------------------------------------------------------------------- |
| `ValueError` | If there is no source of that name, or timeout is not a number of seconds above 0. |

Source code in `src/desflow/core/environment.py`

```python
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
```

##### watch_changes

```python
watch_changes(callback, queues=False)
```

Calls `callback` after every change a shared condition can read.

A change is a store or container level, a resource's capacity or use, a registry update or a signal firing. A wait on a condition, such as `{condition: "level.stock >= 5"}`, watches this way and checks its condition again after each one, as a SimPy loop over a fresh "changed" event would.

A change of the length of a store's or container's `put_queue` or `get_queue` is not one of these: it calls only the functions added with `queues=True`, so a condition that does not read a queue is not checked again for it.

Parameters:

| Name       | Type                 | Description                                                                                                                                                                                           | Default    |
| ---------- | -------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `callback` | `Callable[[], None]` | A function of no arguments.                                                                                                                                                                           | *required* |
| `queues`   | `bool`               | True to call it also after a change of the length of a store's or container's put or get queue. A condition that reads putters., getters., count() or items() is watched this way. Defaults to False. | `False`    |

Source code in `src/desflow/core/environment.py`

```python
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
```

##### unwatch_changes

```python
unwatch_changes(callback)
```

Stops calling a function that `watch_changes` added; does nothing if it is gone.

Parameters:

| Name       | Type                 | Description                           | Default    |
| ---------- | -------------------- | ------------------------------------- | ---------- |
| `callback` | `Callable[[], None]` | The function watch_changes was given. | *required* |

Source code in `src/desflow/core/environment.py`

```python
def unwatch_changes(self, callback: Callable[[], None]) -> None:
    """Stops calling a function that `watch_changes` added; does nothing if it is gone.

    Args:
        callback: The function `watch_changes` was given.
    """
    if callback in self._change_watchers:
        self._change_watchers.remove(callback)
    if callback in self._queue_watchers:
        self._queue_watchers.remove(callback)
```

##### notify_queue_change

```python
notify_queue_change()
```

Calls the functions `watch_changes` added with `queues=True`. A store or container calls it after the length of its `put_queue` or `get_queue` changes; it does not change the holder's statistics.

Source code in `src/desflow/core/environment.py`

```python
def notify_queue_change(self) -> None:
    """Calls the functions `watch_changes` added with `queues=True`. A store or
    container calls it after the length of its `put_queue` or `get_queue`
    changes; it does not change the holder's statistics."""
    if self._queue_watchers:
        for callback in list(self._queue_watchers):
            callback()
```

##### resume_pacing

```python
resume_pacing()
```

Restarts pacing from the current simulation time and the wall clock now.

After a pause, such as a debugger stop or a wait between `advance()` calls, the wall clock is ahead of the simulation. The next paced event would run at once, or raise under `strict`. Calling this makes the next event wait `factor` real seconds for each simulation second after `now`. SimPy's `sync()` moves only the wall-clock anchor, so it is not enough on its own once `now` has moved. At `factor` 0 the call changes nothing a run reads.

Source code in `src/desflow/core/environment.py`

```python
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
```

##### teardown

```python
teardown()
```

Gracefully terminates the environment.

Ensures that any remaining data in event buffers is flushed to the egress connectors, and that background asyncio threads for both ingress and egress are cleanly stopped. Should be called in a `finally` block.

Source code in `src/desflow/core/environment.py`

```python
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
```

### Statistics of a Run

`env.stats.readings()` returns every statistic that the level publishes, as a dictionary from its name to its value. With the builder it is `app.env.stats.readings()`. [Statistic Definitions](https://jaehyeon.me/desflow/latest/run-a-study/measure-one-run/statistic-definitions/index.md) lists the names. A statistic of a task appears once the task has something to count.

## Registry and Parameters

### desflow.SimulationRegistry

```python
SimulationRegistry(env)
```

A central registry that maps dot-notation paths to dynamic simulation parameters.

A message (from Kafka or Redis, for example), a scenario step or your own code changes a parameter here while the simulation runs, and the registry passes each change to the SimPy processes that use it.

Attributes:

| Name        | Type                                  | Description                                                                                   |
| ----------- | ------------------------------------- | --------------------------------------------------------------------------------------------- |
| `env`       | `Environment`                         | The active SimPy environment.                                                                 |
| `on_change` | `List[Callable[[ParamChange], None]]` | Callbacks that receive a ParamChange for every accepted change, in the order they were added. |

Source code in `src/desflow/core/registry.py`

```python
def __init__(self, env: Environment):
    self.env = env
    self._values: Dict[str, DynamicValue] = {}
    self._configs: Dict[str, Any] = {}
    # What each path is, recorded when it is registered, so no reader works it
    # out from the text of the path
    self._kinds: Dict[str, _PathKind] = {}
    # Called with a `ParamChange` for every accepted change, in the order added
    self.on_change: List[Callable[[ParamChange], None]] = []
```

#### Methods:

##### change

```python
change(
    path,
    value,
    *,
    source=None,
    actor=None,
    reason=None,
    key=None,
)
```

Changes a value as `update` does, and reports what happened.

The checks are the ones `update` runs. Where `update` logs a refusal and goes on, `change` raises `ParamRejected`, for a caller that must know. A value that is cast or clamped is accepted, and `ParamChange.new` shows the value stored. Every `on_change` callback receives the change before `change` returns.

Parameters:

| Name     | Type            | Description                                                                                                          | Default    |
| -------- | --------------- | -------------------------------------------------------------------------------------------------------------------- | ---------- |
| `path`   | `str`           | The dot-notation path to change.                                                                                     | *required* |
| `value`  | `Any`           | The new value.                                                                                                       | *required* |
| `source` | `Optional[str]` | Where the change came from, such as "ingress".                                                                       | `None`     |
| `actor`  | `Optional[str]` | Who made the change.                                                                                                 | `None`     |
| `reason` | `Optional[str]` | Why the change was made.                                                                                             | `None`     |
| `key`    | `Optional[str]` | The one key of a mapping variable to set to value, or to remove when value is None. The other keys stay as they are. | `None`     |

Returns:

| Name          | Type          | Description                                                 |
| ------------- | ------------- | ----------------------------------------------------------- |
| `ParamChange` | `ParamChange` | The old value, the value stored and the time of the change. |

Raises:

| Type            | Description                                                                                                                                                                                    |
| --------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ParamRejected` | If the path does not exist, the value cannot be converted to the stored type, a distribution parameter is out of its range, or a key is given for a path that holds no mapping or is not text. |

Source code in `src/desflow/core/registry.py`

```python
def change(
    self,
    path: str,
    value: Any,
    *,
    source: Optional[str] = None,
    actor: Optional[str] = None,
    reason: Optional[str] = None,
    key: Optional[str] = None,
) -> ParamChange:
    """
    Changes a value as `update` does, and reports what happened.

    The checks are the ones `update` runs. Where `update` logs a refusal and goes
    on, `change` raises `ParamRejected`, for a caller that must know. A value that
    is cast or clamped is accepted, and `ParamChange.new` shows the value stored.
    Every `on_change` callback receives the change before `change` returns.

    Args:
        path (str): The dot-notation path to change.
        value (Any): The new value.
        source (Optional[str]): Where the change came from, such as `"ingress"`.
        actor (Optional[str]): Who made the change.
        reason (Optional[str]): Why the change was made.
        key (Optional[str]): The one key of a mapping variable to set to `value`,
            or to remove when `value` is None. The other keys stay as they are.

    Returns:
        ParamChange: The old value, the value stored and the time of the change.

    Raises:
        ParamRejected: If the path does not exist, the value cannot be converted
            to the stored type, a distribution parameter is out of its range, or
            a `key` is given for a path that holds no mapping or is not text.
    """
    return self._apply(path, value, source, actor, reason, key)
```

##### check_value

```python
check_value(path, new_value)
```

The value a path accepts for `new_value`, cast to the path's type.

The one check a change, a scenario step and an `on:` action share, so each refuses the same values with the same text. A capacity, `max_cap` or queue limit is a whole number of 0 or more (a container's capacity any number of 0 or more), read from text only when the text is such a number; a container level is a finite number; a true-or-false path takes `true`, `false` or the text "true" or "false"; a variable takes `true` as 1, and a distribution parameter refuses it.

Parameters:

| Name        | Type  | Description          | Default    |
| ----------- | ----- | -------------------- | ---------- |
| `path`      | `str` | The registered path. | *required* |
| `new_value` | `Any` | The value to write.  | *required* |

Raises:

| Type            | Description                                                                                          |
| --------------- | ---------------------------------------------------------------------------------------------------- |
| `ParamRejected` | For an unknown path, a value the path refuses, or a distribution parameter the distribution refuses. |

Source code in `src/desflow/core/registry.py`

```python
def check_value(self, path: str, new_value: Any) -> Any:
    """The value a path accepts for `new_value`, cast to the path's type.

    The one check a change, a scenario step and an `on:` action share, so each
    refuses the same values with the same text. A capacity, `max_cap` or queue
    limit is a whole number of 0 or more (a container's capacity any number of 0
    or more), read from text only when the text is such a number; a container
    level is a finite number; a true-or-false path takes `true`, `false` or the
    text "true" or "false"; a variable takes `true` as 1, and a
    distribution parameter refuses it.

    Args:
        path: The registered path.
        new_value: The value to write.

    Raises:
        ParamRejected: For an unknown path, a value the path refuses, or a
            distribution parameter the distribution refuses.
    """
    return self._checked_value(path, new_value, distribution_rules=True)
```

##### configs

```python
configs()
```

Returns every configuration object by its path, such as `Shop.service.packing`.

An experiment records them as the model's compiled parameters. The objects are the live ones, so read them rather than change them.

Returns:

| Type             | Description                                                                                                               |
| ---------------- | ------------------------------------------------------------------------------------------------------------------------- |
| `Dict[str, Any]` | Dict\[str, Any\]: Path to DistributionConfig, CapacityConfig or the variables mapping, in the order they were registered. |

Source code in `src/desflow/core/registry.py`

```python
def configs(self) -> Dict[str, Any]:
    """
    Returns every configuration object by its path, such as `Shop.service.packing`.

    An experiment records them as the model's compiled parameters. The objects
    are the live ones, so read them rather than change them.

    Returns:
        Dict[str, Any]: Path to `DistributionConfig`, `CapacityConfig` or the
            variables mapping, in the order they were registered.
    """
    return dict(self._configs)
```

##### copy_configs

```python
copy_configs()
```

Replaces every configuration object by a copy, so a later change no longer reaches the objects that were registered. An object that another one holds, such as a named unit of a resource, stays the same object in both copies.

Source code in `src/desflow/core/registry.py`

```python
def copy_configs(self) -> None:
    """Replaces every configuration object by a copy, so a later change no longer
    reaches the objects that were registered. An object that another one holds, such
    as a named unit of a resource, stays the same object in both copies."""
    copied: Dict[int, Any] = {}
    self._configs = {
        path: dict(config)
        if isinstance(config, dict)
        else copy.deepcopy(config, copied)
        for path, config in self._configs.items()
    }
```

##### get

```python
get(path)
```

Retrieve the `DynamicValue` object at a specific path.

Parameters:

| Name   | Type  | Description                                               | Default    |
| ------ | ----- | --------------------------------------------------------- | ---------- |
| `path` | `str` | The dot-notation path (e.g., 'Shop.arrival.orders.rate'). | *required* |

Returns:

| Name           | Type           | Description                                     |
| -------------- | -------------- | ----------------------------------------------- |
| `DynamicValue` | `DynamicValue` | The wrapper object for the requested parameter. |

Raises:

| Type       | Description                                 |
| ---------- | ------------------------------------------- |
| `KeyError` | If the path does not exist in the registry. |

Source code in `src/desflow/core/registry.py`

```python
def get(self, path: str) -> DynamicValue:
    """
    Retrieve the `DynamicValue` object at a specific path.

    Args:
        path (str): The dot-notation path (e.g., 'Shop.arrival.orders.rate').

    Returns:
        DynamicValue: The wrapper object for the requested parameter.

    Raises:
        KeyError: If the path does not exist in the registry.
    """
    if path not in self._values:
        raise KeyError(f"Path '{path}' not found in Simulation Registry.")
    return self._values[path]
```

##### get_config

```python
get_config(path)
```

Retrieve the live configuration object (e.g., `DistributionConfig`).

Parameters:

| Name   | Type  | Description                                           | Default    |
| ------ | ----- | ----------------------------------------------------- | ---------- |
| `path` | `str` | The dot-notation path (e.g., 'Shop.service.packing'). | *required* |

Returns:

| Name  | Type  | Description                            |
| ----- | ----- | -------------------------------------- |
| `Any` | `Any` | The synchronized configuration object. |

Raises:

| Type       | Description                                        |
| ---------- | -------------------------------------------------- |
| `KeyError` | If the config path does not exist in the registry. |

Source code in `src/desflow/core/registry.py`

```python
def get_config(self, path: str) -> Any:
    """
    Retrieve the live configuration object (e.g., `DistributionConfig`).

    Args:
        path (str): The dot-notation path (e.g., 'Shop.service.packing').

    Returns:
        Any: The synchronized configuration object.

    Raises:
        KeyError: If the config path does not exist in the registry.
    """
    try:
        return self._configs[path]
    except KeyError:
        raise KeyError(
            f"Config path '{path}' not found in Simulation Registry."
        ) from None
```

##### holds_mapping

```python
holds_mapping(path)
```

Whether `path` holds a mapping, so a change of it may take a `key`.

Parameters:

| Name   | Type  | Description      | Default    |
| ------ | ----- | ---------------- | ---------- |
| `path` | `str` | A registry path. | *required* |

Returns:

| Name   | Type   | Description                                              |
| ------ | ------ | -------------------------------------------------------- |
| `bool` | `bool` | True for a registered path whose value is a mapping now. |

Source code in `src/desflow/core/registry.py`

```python
def holds_mapping(self, path: str) -> bool:
    """
    Whether `path` holds a mapping, so a change of it may take a `key`.

    Args:
        path (str): A registry path.

    Returns:
        bool: True for a registered path whose value is a mapping now.
    """
    return path in self._values and isinstance(self._values[path].value, dict)
```

##### is_queue_limit

```python
is_queue_limit(path)
```

Whether `path` is a resource's `queue_limit`, as registered.

Parameters:

| Name   | Type  | Description      | Default    |
| ------ | ----- | ---------------- | ---------- |
| `path` | `str` | A registry path. | *required* |

Returns:

| Name   | Type   | Description                             |
| ------ | ------ | --------------------------------------- |
| `bool` | `bool` | True for a registered queue_limit path. |

Source code in `src/desflow/core/registry.py`

```python
def is_queue_limit(self, path: str) -> bool:
    """
    Whether `path` is a resource's `queue_limit`, as registered.

    Args:
        path (str): A registry path.

    Returns:
        bool: True for a registered `queue_limit` path.
    """
    registered = self._kinds.get(path)
    return (
        registered is not None
        and registered.kind == "resources"
        and registered.attr == "queue_limit"
    )
```

##### paths

```python
paths()
```

Returns every value path, such as `Shop.resources.packers.current_cap`.

Returns:

| Type        | Description                                                                    |
| ----------- | ------------------------------------------------------------------------------ |
| `List[str]` | List\[str\]: The paths get and update take, in the order they were registered. |

Source code in `src/desflow/core/registry.py`

```python
def paths(self) -> List[str]:
    """
    Returns every value path, such as `Shop.resources.packers.current_cap`.

    Returns:
        List[str]: The paths `get` and `update` take, in the order they were
            registered.
    """
    return list(self._values)
```

##### register_breakdown

```python
register_breakdown(sim_id, name, breakdown)
```

Registers a resource's time to failure and repair time.

Parameters:

| Name        | Type  | Description                                                                                | Default    |
| ----------- | ----- | ------------------------------------------------------------------------------------------ | ---------- |
| `sim_id`    | `str` | The simulation ID.                                                                         | *required* |
| `name`      | `str` | The resource's name, which for a member of a family is its bracketed name such as desk[3]. | *required* |
| `breakdown` | `Any` | The breakdown, with time_to_failure and repair.                                            | *required* |

Source code in `src/desflow/core/registry.py`

```python
def register_breakdown(self, sim_id: str, name: str, breakdown: Any):
    """
    Registers a resource's time to failure and repair time.

    Args:
        sim_id (str): The simulation ID.
        name (str): The resource's name, which for a member of a family is its
            bracketed name such as `desk[3]`.
        breakdown (Any): The breakdown, with `time_to_failure` and `repair`.
    """
    for part in ("time_to_failure", "repair"):
        path = f"{sim_id}.breakdown.{name}.{part}"
        dist_config = getattr(breakdown, part)
        self._configs[path] = dist_config
        self._register_dist(path, dist_config, "breakdown", sim_id)
```

##### register_container

```python
register_container(sim_id, name, cap_config)
```

Registers a container's capacity paths and its `.level` path.

A `current_cap` left as None is the `max_cap` if that is given and no limit (infinity) if not, and a `max_cap` left as None is the `current_cap`. The config is updated to the values in effect.

Parameters:

| Name         | Type             | Description                      | Default    |
| ------------ | ---------------- | -------------------------------- | ---------- |
| `sim_id`     | `str`            | The simulation ID.               | *required* |
| `name`       | `str`            | The container's name.            | *required* |
| `cap_config` | `CapacityConfig` | Its capacity and starting level. | *required* |

Source code in `src/desflow/core/registry.py`

```python
def register_container(self, sim_id: str, name: str, cap_config: CapacityConfig):
    """
    Registers a container's capacity paths and its `.level` path.

    A `current_cap` left as None is the `max_cap` if that is given and no limit
    (infinity) if not, and a `max_cap` left as None is the `current_cap`. The
    config is updated to the values in effect.

    Args:
        sim_id (str): The simulation ID.
        name (str): The container's name.
        cap_config (CapacityConfig): Its capacity and starting level.
    """
    self._fill_unbounded(cap_config)
    path = f"{sim_id}.containers.{name}"
    self._configs[path] = cap_config
    self._register_cap(path, cap_config, "containers")
    level = getattr(cap_config, "level", 0)
    self._values[f"{path}.level"] = DynamicValue(self.env, f"{path}.level", level)
    self._kinds[f"{path}.level"] = _PathKind("containers", path, "level")
```

##### register_faults

```python
register_faults(sim_id, sink, rates)
```

Registers the rate of each delivery fault of a sink.

Parameters:

| Name     | Type                  | Description                                  | Default    |
| -------- | --------------------- | -------------------------------------------- | ---------- |
| `sim_id` | `str`                 | The simulation ID.                           | *required* |
| `sink`   | `str`                 | The sink's name.                             | *required* |
| `rates`  | `Mapping[str, float]` | The rate of each fault, by the fault's name. | *required* |

Source code in `src/desflow/core/registry.py`

```python
def register_faults(self, sim_id: str, sink: str, rates: Mapping[str, float]):
    """
    Registers the rate of each delivery fault of a sink.

    Args:
        sim_id (str): The simulation ID.
        sink (str): The sink's name.
        rates (Mapping[str, float]): The rate of each fault, by the fault's name.
    """
    for fault, rate in rates.items():
        config = f"{sim_id}.faults.{sink}.{fault}"
        path = f"{config}.rate"
        self._values[path] = DynamicValue(self.env, path, float(rate))
        self._kinds[path] = _PathKind("faults", config, "rate")
```

##### register_incident

```python
register_incident(sim_id, name, incident)
```

Registers an incident's two times and whether it is active.

Parameters:

| Name       | Type  | Description                                 | Default    |
| ---------- | ----- | ------------------------------------------- | ---------- |
| `sim_id`   | `str` | The simulation ID.                          | *required* |
| `name`     | `str` | The incident's name.                        | *required* |
| `incident` | `Any` | The incident, with every, lasts and active. | *required* |

Source code in `src/desflow/core/registry.py`

```python
def register_incident(self, sim_id: str, name: str, incident: Any):
    """
    Registers an incident's two times and whether it is active.

    Args:
        sim_id (str): The simulation ID.
        name (str): The incident's name.
        incident (Any): The incident, with `every`, `lasts` and `active`.
    """
    config = f"{sim_id}.incidents.{name}"
    self._configs[config] = incident
    for part in ("every", "lasts"):
        path = f"{config}.{part}"
        self._configs[path] = getattr(incident, part)
        self._register_dist(path, getattr(incident, part), "incidents", sim_id)
    path = f"{config}.active"
    self._values[path] = DynamicValue(self.env, path, incident.active)
    self._kinds[path] = _PathKind("incidents", config, "active")
```

##### register_resource

```python
register_resource(sim_id, name, cap_config)
```

Registers a resource's capacity paths, filling in what the config leaves out.

A `current_cap` left as None is 1, and a `max_cap` left as None is the `current_cap`. The config is updated to the values in effect.

Parameters:

| Name         | Type             | Description                                   | Default    |
| ------------ | ---------------- | --------------------------------------------- | ---------- |
| `sim_id`     | `str`            | The simulation ID.                            | *required* |
| `name`       | `str`            | The resource's name.                          | *required* |
| `cap_config` | `CapacityConfig` | Its capacity, which may leave values as None. | *required* |

Raises:

| Type         | Description                                                          |
| ------------ | -------------------------------------------------------------------- |
| `ValueError` | If only max_cap is given and it is below 1, the default current_cap. |

Source code in `src/desflow/core/registry.py`

```python
def register_resource(self, sim_id: str, name: str, cap_config: CapacityConfig):
    """
    Registers a resource's capacity paths, filling in what the config leaves out.

    A `current_cap` left as None is 1, and a `max_cap` left as None is the
    `current_cap`. The config is updated to the values in effect.

    Args:
        sim_id (str): The simulation ID.
        name (str): The resource's name.
        cap_config (CapacityConfig): Its capacity, which may leave values as None.

    Raises:
        ValueError: If only `max_cap` is given and it is below 1, the default
            `current_cap`.
    """
    units = getattr(cap_config, "units", None)
    if units:
        cap_config.current_cap = cap_config.max_cap = len(units)
    if cap_config.current_cap is None:
        if cap_config.max_cap is not None and cap_config.max_cap < 1:
            raise ValueError(
                f"resource '{name}' has max_cap {cap_config.max_cap} and no "
                f"current_cap, whose default is 1; set current_cap to "
                f"{cap_config.max_cap} or less"
            )
        cap_config.current_cap = 1
    if cap_config.max_cap is None:
        cap_config.max_cap = cap_config.current_cap
    path = f"{sim_id}.resources.{name}"
    self._configs[path] = cap_config
    self._register_cap(path, cap_config, "resources")
    for unit, settings in (units or {}).items():
        of_unit = f"{path}.units.{unit}"
        self._configs[of_unit] = settings
        for attr in ("speed", "on_duty"):
            self._values[f"{of_unit}.{attr}"] = DynamicValue(
                self.env, f"{of_unit}.{attr}", getattr(settings, attr)
            )
            self._kinds[f"{of_unit}.{attr}"] = _PathKind("units", of_unit, attr)
    if getattr(cap_config, "limit_path", True):
        limit = getattr(cap_config, "queue_limit", None)
        self._values[f"{path}.queue_limit"] = DynamicValue(
            self.env, f"{path}.queue_limit", limit
        )
        self._kinds[f"{path}.queue_limit"] = _PathKind(
            "resources", path, "queue_limit"
        )
```

##### register_sim_parameter

```python
register_sim_parameter(param)
```

Takes a `SimParameter` instance and flattens it into the registry.

Parameters:

| Name    | Type           | Description                           | Default    |
| ------- | -------------- | ------------------------------------- | ---------- |
| `param` | `SimParameter` | The initial state schema to register. | *required* |

Source code in `src/desflow/core/registry.py`

```python
def register_sim_parameter(self, param: SimParameter):
    """
    Takes a `SimParameter` instance and flattens it into the registry.

    Args:
        param (SimParameter): The initial state schema to register.
    """
    prefix = param.sim_id

    # Register Arrivals
    for name, dist_config in param.arrival.items():
        path = f"{prefix}.arrival.{name}"
        self._configs[path] = dist_config
        self._register_dist(path, dist_config, "arrival", prefix)

    # Register Service Steps
    for name, dist_config in param.service.items():
        path = f"{prefix}.service.{name}"
        self._configs[path] = dist_config
        self._register_dist(path, dist_config, "service", prefix)

    # Register Resources, Containers and Stores
    for name, cap_config in param.resources.items():
        self.register_resource(prefix, name, cap_config)
    for name, cap_config in param.containers.items():
        self.register_container(prefix, name, cap_config)
    for name, cap_config in param.stores.items():
        self.register_store(prefix, name, cap_config)

    # Register Breakdowns: each resource's time to failure and repair time
    for name, breakdown in param.breakdowns.items():
        self.register_breakdown(prefix, name, breakdown)

    # Register Custom Variables
    self._configs[f"{prefix}.variables"] = param.variables
    for name, value in param.variables.items():
        path = f"{prefix}.variables.{name}"
        self._values[path] = DynamicValue(self.env, path, value)
        self._kinds[path] = _PathKind("variables", f"{prefix}.variables", name)

    for sink, rates in param.faults.items():
        self.register_faults(prefix, sink, rates)

    for name, incident in param.incidents.items():
        self.register_incident(prefix, name, incident)
```

##### register_store

```python
register_store(sim_id, name, cap_config)
```

Registers a store's capacity paths, filling in what the config leaves out.

A `current_cap` left as None is the `max_cap` if that is given and no limit (infinity) if not, and a `max_cap` left as None is the `current_cap`. The config is updated to the values in effect.

Parameters:

| Name         | Type             | Description                                   | Default    |
| ------------ | ---------------- | --------------------------------------------- | ---------- |
| `sim_id`     | `str`            | The simulation ID.                            | *required* |
| `name`       | `str`            | The store's name.                             | *required* |
| `cap_config` | `CapacityConfig` | Its capacity, which may leave values as None. | *required* |

Source code in `src/desflow/core/registry.py`

```python
def register_store(self, sim_id: str, name: str, cap_config: CapacityConfig):
    """
    Registers a store's capacity paths, filling in what the config leaves out.

    A `current_cap` left as None is the `max_cap` if that is given and no limit
    (infinity) if not, and a `max_cap` left as None is the `current_cap`. The
    config is updated to the values in effect.

    Args:
        sim_id (str): The simulation ID.
        name (str): The store's name.
        cap_config (CapacityConfig): Its capacity, which may leave values as None.
    """
    self._fill_unbounded(cap_config)
    path = f"{sim_id}.stores.{name}"
    self._configs[path] = cap_config
    self._register_cap(path, cap_config, "stores")
```

##### set_exactly

```python
set_exactly(
    path, value, *, source=None, actor=None, reason=None
)
```

Sets a path to exactly `value`, raising where `update` would log and go on.

Replications and experiments set their variants' values this way before the clock starts, so a misspelt path or a refused value stops the experiment rather than leaving the model's own value in place.

Parameters:

| Name     | Type            | Description                             | Default    |
| -------- | --------------- | --------------------------------------- | ---------- |
| `path`   | `str`           | The dot-notation path.                  | *required* |
| `value`  | `Any`           | The value it must hold.                 | *required* |
| `source` | `Optional[str]` | Where the change came from; see change. | `None`     |
| `actor`  | `Optional[str]` | Who made the change.                    | `None`     |
| `reason` | `Optional[str]` | Why the change was made.                | `None`     |

Raises:

| Type            | Description                                                                                                                                                                                      |
| --------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `ParamRejected` | A ValueError that carries the refused path, if the path does not exist, or the registry refuses, casts to another value or clamps the value, or a max_cap would clamp the current_cap beside it. |

Source code in `src/desflow/core/registry.py`

```python
def set_exactly(
    self,
    path: str,
    value: Any,
    *,
    source: Optional[str] = None,
    actor: Optional[str] = None,
    reason: Optional[str] = None,
) -> None:
    """
    Sets a path to exactly `value`, raising where `update` would log and go on.

    Replications and experiments set their variants' values this way before the
    clock starts, so a misspelt path or a refused value stops the experiment rather
    than leaving the model's own value in place.

    Args:
        path (str): The dot-notation path.
        value (Any): The value it must hold.
        source (Optional[str]): Where the change came from; see `change`.
        actor (Optional[str]): Who made the change.
        reason (Optional[str]): Why the change was made.

    Raises:
        ParamRejected: A `ValueError` that carries the refused `path`, if the path
            does not exist, or the registry refuses, casts to another value or
            clamps the value, or a `max_cap` would clamp the `current_cap` beside
            it.
    """
    if path not in self._values:
        raise ParamRejected(
            path,
            value,
            f"'{path}' is not a registry path"
            + (mean_note(path, self._values) or suggestion(path, self._values)),
        )
    registered = self._kinds[path]
    sibling = f"{registered.config}.current_cap"
    if _is_capacity(registered) and registered.attr == "max_cap":
        current = self._values[sibling].value
        wanted = None if value is None else _capacity_value(path, registered, value)
        if wanted is not None and current is not None and current > wanted:
            # update would lower current_cap to it without a word
            raise ParamRejected(
                path,
                value,
                f"'{path}' cannot be set to {value!r}: '{sibling}' is "
                f"{current!r}; set current_cap first, to {value!r} or less",
            )
    if isinstance(value, float) and math.isnan(value):
        raise ParamRejected(
            path,
            value,
            f"'{path}' cannot be set to nan, which is not equal to itself, so "
            f"the registry could not show it was stored",
        )
    stored = self.check_value(path, value)
    if stored != value:
        raise ParamRejected(
            path,
            value,
            f"'{path}' would store {stored!r} for {value!r}; write {stored!r}",
        )
    outside = self._outside_range(path, stored)
    if outside is not None:
        raise ParamRejected(
            path,
            value,
            f"'{path}' cannot be set to {value!r}: it must be within {outside}",
        )
    self.update(path, value, source=source, actor=actor, reason=reason)
    kept = self._values[path].value
    if kept != value:
        raise ParamRejected(
            path,
            value,
            f"'{path}' cannot be set to {value!r}; the registry kept {kept!r}",
        )
```

##### update

```python
update(
    path,
    new_value,
    *,
    source=None,
    actor=None,
    reason=None,
    key=None,
)
```

Update a value safely and synchronize its parent configuration object.

Includes dynamic type casting to protect the simulation from crashing if external systems send improperly typed data (e.g., sending the string "5" instead of the integer 5). A number written over a number is stored as given on a distribution parameter, a container value and a variable, so 0.5 over 2 stays 0.5 and 9.5 over a variable of 10 stays 9.5.

A capacity path (`current_cap` or `max_cap`) takes `inf` and the text `"inf"` as no limit, whatever type it held.

A distribution parameter outside its range (for example a negative std) is refused with an error log line, as a value of the wrong type is, and the old value is kept. A `current_cap` outside `[0, max_cap]` is clamped to that range with a warning log line, also when a lower `max_cap` arrives, and so is a container `level` outside `[0, current_cap]`. A path the model does not have, such as a parameter the distribution's family does not take, is refused with a warning log line. `update` never raises for a refused value; `change` does, and returns what was applied.

Parameters:

| Name        | Type            | Description                                                                    | Default    |
| ----------- | --------------- | ------------------------------------------------------------------------------ | ---------- |
| `path`      | `str`           | The dot-notation path to update.                                               | *required* |
| `new_value` | `Any`           | The new value to apply.                                                        | *required* |
| `source`    | `Optional[str]` | Where the change came from, such as "ingress".                                 | `None`     |
| `actor`     | `Optional[str]` | Who made the change.                                                           | `None`     |
| `reason`    | `Optional[str]` | Why the change was made.                                                       | `None`     |
| `key`       | `Optional[str]` | The one key of a mapping variable to set, or to remove when new_value is None. | `None`     |

Source code in `src/desflow/core/registry.py`

```python
def update(
    self,
    path: str,
    new_value: Any,
    *,
    source: Optional[str] = None,
    actor: Optional[str] = None,
    reason: Optional[str] = None,
    key: Optional[str] = None,
) -> None:
    """
    Update a value safely and synchronize its parent configuration object.

    Includes dynamic type casting to protect the simulation from crashing if
    external systems send improperly typed data (e.g., sending the string "5"
    instead of the integer 5). A number written over a number is stored as given
    on a distribution parameter, a container value and a variable, so 0.5 over 2
    stays 0.5 and 9.5 over a variable of 10 stays 9.5.

    A capacity path (`current_cap` or `max_cap`) takes `inf` and the text `"inf"`
    as no limit, whatever type it held.

    A distribution parameter outside its range (for example a negative std) is
    refused with an error log line, as a value of the wrong type is, and the old
    value is kept. A `current_cap` outside `[0, max_cap]` is clamped to that range
    with a warning log line, also when a lower `max_cap` arrives, and so is a
    container `level` outside `[0, current_cap]`. A path the model does not have,
    such as a parameter the distribution's family does not take, is refused with a
    warning log line. `update` never raises for a refused value; `change` does, and
    returns what was applied.

    Args:
        path (str): The dot-notation path to update.
        new_value (Any): The new value to apply.
        source (Optional[str]): Where the change came from, such as `"ingress"`.
        actor (Optional[str]): Who made the change.
        reason (Optional[str]): Why the change was made.
        key (Optional[str]): The one key of a mapping variable to set, or to remove
            when `new_value` is None.
    """
    try:
        self._apply(path, new_value, source, actor, reason, key)
    except ParamRejected as exc:
        logger.log(exc._level, exc._log)
```

### desflow.DynamicValue

```python
DynamicValue(env, name, initial_value)
```

One value of the registry, with a SimPy event that triggers whenever the value changes.

This class is used internally by the `SimulationRegistry` to wrap configuration values so that SimPy processes can yield and wait for them to change.

Attributes:

| Name   | Type          | Description                                                                            |
| ------ | ------------- | -------------------------------------------------------------------------------------- |
| `env`  | `Environment` | The active SimPy environment.                                                          |
| `name` | `str`         | The dot-notation path/name of this value (e.g., 'Shop.resources.packers.current_cap'). |

Source code in `src/desflow/core/registry.py`

```python
def __init__(self, env: Environment, name: str, initial_value: Any):
    self.env = env
    self.name = name
    self._value = initial_value
    # Use a Store to signal changes (prevents missed events)
    self._signal = InternalStore(env, capacity=1)
```

#### Attributes

##### value

```python
value
```

The current underlying value.

#### Methods:

##### track

```python
track(new_value)
```

Records a value the model changed itself, without signalling a change.

A container's level changes whenever a task puts or takes an amount. The registry keeps that level so a reader sees it, but the container that made the change must not be told to apply it again.

Parameters:

| Name        | Type  | Description              | Default    |
| ----------- | ----- | ------------------------ | ---------- |
| `new_value` | `Any` | The value now in effect. | *required* |

Source code in `src/desflow/core/registry.py`

```python
def track(self, new_value: Any):
    """
    Records a value the model changed itself, without signalling a change.

    A container's level changes whenever a task puts or takes an amount. The
    registry keeps that level so a reader sees it, but the container that made
    the change must not be told to apply it again.

    Args:
        new_value (Any): The value now in effect.
    """
    self._value = new_value
```

##### update

```python
update(new_value)
```

Updates the value and signals any waiting SimPy processes.

Parameters:

| Name        | Type  | Description             | Default    |
| ----------- | ----- | ----------------------- | ---------- |
| `new_value` | `Any` | The new value to store. | *required* |

Source code in `src/desflow/core/registry.py`

```python
def update(self, new_value: Any):
    """
    Updates the value and signals any waiting SimPy processes.

    Args:
        new_value (Any): The new value to store.
    """
    if self._value != new_value:
        self._value = new_value
        # Signal a change if not already signaled
        if len(self._signal.items) == 0:
            self._signal.put(True)
```

##### wait_for_change

```python
wait_for_change()
```

Returns a SimPy event that will be triggered when the value updates.

Returns:

| Type       | Description                                                   |
| ---------- | ------------------------------------------------------------- |
| `StoreGet` | simpy.events.StoreGet: A get-request for the internal signal. |

Source code in `src/desflow/core/registry.py`

```python
def wait_for_change(self) -> StoreGet:
    """
    Returns a SimPy event that will be triggered when the value updates.

    Returns:
        simpy.events.StoreGet: A get-request for the internal signal.
    """
    return self._signal.get()
```

### desflow.ParamChange

```python
ParamChange(
    *,
    path,
    old,
    new,
    requested,
    at,
    source=None,
    actor=None,
    reason=None,
    key=None,
)
```

One accepted change to a registry path.

`SimulationRegistry.change` returns it, and each `on_change` callback receives it. It is frozen, so a callback cannot alter what the next callback receives.

Attributes:

| Name        | Type            | Description                                                                                            |
| ----------- | --------------- | ------------------------------------------------------------------------------------------------------ |
| `path`      | `str`           | The dot-notation path that changed, such as Shop.resources.packers.current_cap.                        |
| `old`       | `Any`           | The value before the change; with a key, the whole mapping.                                            |
| `new`       | `Any`           | The value stored, after any cast or clamp; with a key, the whole mapping.                              |
| `requested` | `Any`           | The value the caller asked for; with a key, that of the key.                                           |
| `at`        | `float`         | The simulation time at which the change was applied.                                                   |
| `source`    | `Optional[str]` | Where the change came from, such as "ingress" or "scenario". None for a change the model makes itself. |
| `actor`     | `Optional[str]` | Who made the change, such as the ingress connector's class name.                                       |
| `reason`    | `Optional[str]` | Why the caller made the change.                                                                        |
| `key`       | `Optional[str]` | The one key of a mapping variable that changed, or None when the whole value did.                      |

#### Attributes

##### changed

```python
changed
```

Whether the stored value differs from the value before the change.

### desflow.ParamRejected

```python
ParamRejected(path, value, reason)
```

Bases: `ValueError`

Raised by `SimulationRegistry.change` when the registry refuses a value.

It is a `ValueError`, so a caller that catches `ValueError` also catches it. `str(exc)` is the reason.

Attributes:

| Name     | Type  | Description                          |
| -------- | ----- | ------------------------------------ |
| `path`   | `str` | The path the caller asked to change. |
| `value`  | `Any` | The value the registry refused.      |
| `reason` | `str` | Why the registry refused it.         |

Source code in `src/desflow/core/registry.py`

```python
def __init__(self, path: str, value: Any, reason: str):
    # `args` holds all three, because SimPy rebuilds an exception that ends a
    # process as `type(exc)(*exc.args)`, and unpickling rebuilds it the same way.
    super().__init__(path, value, reason)
    self.path = path
    self.value = value
    self.reason = reason
    # The log level and line `update` writes for this refusal
    self._level = logging.ERROR
    self._log = reason
```

### desflow.SimParameter

```python
SimParameter(
    sim_id,
    arrival=dict(),
    service=dict(),
    resources=dict(),
    containers=dict(),
    stores=dict(),
    breakdowns=dict(),
    variables=dict(),
    faults=dict(),
    incidents=dict(),
)
```

The parameters of one simulation, for a low-level model to register.

This object is registered with the `SimulationRegistry`, which flattens the nested dictionaries into dot-notation paths (e.g., 'Shop.arrival.orders.rate').

Attributes:

| Name         | Type                            | Description                                                                                                                                            |
| ------------ | ------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `sim_id`     | `str`                           | The unique prefix for this group of parameters (e.g., 'Shop').                                                                                         |
| `arrival`    | `Dict[str, DistributionConfig]` | Configurations for arrival generation rates.                                                                                                           |
| `service`    | `Dict[str, DistributionConfig]` | Configurations for process task durations.                                                                                                             |
| `resources`  | `Dict[str, CapacityConfig]`     | Configurations for standard SimPy Resources.                                                                                                           |
| `containers` | `Dict[str, CapacityConfig]`     | Configurations for continuous SimPy Containers. A ContainerConfig also sets the level the container starts at; a plain CapacityConfig starts it empty. |
| `stores`     | `Dict[str, CapacityConfig]`     | Configurations for discrete SimPy Stores.                                                                                                              |
| `breakdowns` | `Dict[str, BreakdownConfig]`    | How each named resource breaks down, registered at \<sim_id>.breakdown.<resource>.time_to_failure and .repair.                                         |
| `variables`  | `Dict[str, Any]`                | Values of your own (numbers, text, lists or mappings) that can be changed during the run.                                                              |
| `faults`     | `Dict[str, Dict[str, float]]`   | The rate of each delivery fault, by the sink's name, registered at \<sim_id>.faults.<sink>.<fault>.rate.                                               |
| `incidents`  | `Dict[str, IncidentConfig]`     | The incidents, registered at \<sim_id>.incidents.<name>.every, .lasts and .active.                                                                     |

### desflow.CapacityConfig

```python
CapacityConfig(current_cap=None, max_cap=None)
```

Configuration for the capacity of a simulated resource, container, or store.

A value left as None is filled in when the holder registers. A resource's `current_cap` is 1, and `max_cap` is `current_cap`. A store's or container's `current_cap` is `max_cap` when that is given and no limit if not, and its `max_cap` is `current_cap`. `float("inf")` also means no limit.

Attributes:

| Name          | Type                          | Description                             |
| ------------- | ----------------------------- | --------------------------------------- |
| `current_cap` | `Optional[Union[int, float]]` | The currently active capacity.          |
| `max_cap`     | `Optional[Union[int, float]]` | The absolute physical maximum capacity. |

### desflow.Unit

```python
Unit(speed=1.0, on_duty=True, skills=None)
```

One named unit of a resource, such as a worker of a team.

Both values are registry paths, `<sim_id>.resources.<name>.units.<unit>.speed` and `.on_duty`, so a scenario step or an ingress message can change them during a run.

Attributes:

| Name      | Type                      | Description                                                                                                                                 |
| --------- | ------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------- |
| `speed`   | `float`                   | How fast it works: a service time is divided by it. Above 0; 1 is the time as the task gives it.                                            |
| `on_duty` | `bool`                    | Whether it takes work. A unit that goes off duty while it works finishes that work first.                                                   |
| `skills`  | `Optional[Sequence[str]]` | What it can do: a request with a skill is served only by a unit that has it. None, the default, does everything. It is not a registry path. |

### desflow.DistributionConfig

```python
DistributionConfig(
    dist,
    rate=None,
    mean=None,
    std=None,
    low=None,
    value=None,
    high=None,
    mode=None,
    shape=None,
    scale=None,
    values=None,
    weights=None,
    edges=None,
    counts=None,
    p=None,
)
```

Configuration for a statistical distribution used in the simulation.

Its parameters can change during the run. For example, a Kafka message can set the `rate` of an 'exponential' distribution, and the next draw uses the new rate. The family (`dist`) is fixed at load, and only its parameters change live.

Numbers are stored as given: an integer stays an integer, as in SimPy, and a live update to 0.5 is not cast to an integer. A parameter that is a time also takes a duration, such as `"5 min"`. The family and its parameters are checked when the config is built, against the registry of distributions in `desflow.models.distributions`.

Attributes:

| Name      | Type                    | Description                                                                                                                                                                                 |
| --------- | ----------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `dist`    | `str`                   | The family: exponential, normal, lognormal, truncated_normal, poisson, geometric, constant, uniform, triangular, gamma, weibull or empirical.                                               |
| `rate`    | `Optional[float]`       | Events per second, for exponential. Greater than 0. An exponential takes mean, the average gap in seconds, in its place: rate is set to 1 / mean and mean is left as None.                  |
| `mean`    | `Optional[float]`       | The mean, for normal, lognormal, truncated_normal and poisson. Greater than 0 for lognormal; 0 or more for poisson.                                                                         |
| `p`       | `Optional[float]`       | The chance of success on each try, for geometric. Above 0 and at most 1.                                                                                                                    |
| `std`     | `Optional[float]`       | The standard deviation, 0 or more; 0 (or no value) gives the mean every time.                                                                                                               |
| `low`     | `Optional[float]`       | The lowest value: of a truncated normal (0 by default, and a draw below it is drawn again), a uniform or a triangular.                                                                      |
| `value`   | `Optional[float]`       | The time a constant distribution always gives. 0 or more.                                                                                                                                   |
| `high`    | `Optional[float]`       | The highest value of a uniform or a triangular.                                                                                                                                             |
| `mode`    | `Optional[float]`       | The most likely value of a triangular.                                                                                                                                                      |
| `shape`   | `Optional[float]`       | The shape of a gamma or a weibull. Greater than 0.                                                                                                                                          |
| `scale`   | `Optional[float]`       | The scale of a gamma or a weibull. Greater than 0.                                                                                                                                          |
| `values`  | `Optional[List[float]]` | The values an empirical draws from.                                                                                                                                                         |
| `weights` | `Optional[List[float]]` | One weight per empirical value.                                                                                                                                                             |
| `edges`   | `Optional[List[float]]` | The bin edges of an empirical histogram.                                                                                                                                                    |
| `counts`  | `Optional[List[float]]` | One count per empirical histogram bin.                                                                                                                                                      |
| `stream`  | `Optional[str]`         | The name of the random sequence it draws from: its registry path without the sim id, such as arrival.orders. Set by the registry when the config is registered; not a constructor argument. |
| `factor`  | `float`                 | What each draw is multiplied by: 1, or the factor of an incident while it lasts. Not a constructor argument and not a registry path.                                                        |

Raises:

| Type         | Description                                                                                                          |
| ------------ | -------------------------------------------------------------------------------------------------------------------- |
| `ValueError` | If the family is unknown, a parameter it does not take is given, or a parameter it takes is missing or out of range. |

Source code in `src/desflow/models/params.py`

```python
def __init__(
    self,
    dist: str,
    rate: Optional[float] = None,
    mean: Union[float, str, None] = None,
    std: Union[float, str, None] = None,
    low: Union[float, str, None] = None,
    value: Union[float, str, None] = None,
    high: Union[float, str, None] = None,
    mode: Union[float, str, None] = None,
    shape: Optional[float] = None,
    scale: Union[float, str, None] = None,
    values: Optional[Sequence[Union[float, str]]] = None,
    weights: Optional[Sequence[float]] = None,
    edges: Optional[Sequence[Union[float, str]]] = None,
    counts: Optional[Sequence[float]] = None,
    p: Optional[float] = None,
) -> None: ...
```

### desflow.ContainerConfig

```python
ContainerConfig(current_cap=None, max_cap=None, level=0)
```

Bases: `CapacityConfig`

Configuration for a container: its capacity and the level it starts at.

`current_cap` is the container's capacity, its largest level, as it is a resource's capacity. The level has a registry path of its own, `.level`, so a scenario or an ingress message can set it during a run, such as a restock.

Attributes:

| Name          | Type                | Description                                                                                              |
| ------------- | ------------------- | -------------------------------------------------------------------------------------------------------- |
| `current_cap` | `Union[int, float]` | The capacity: the largest level.                                                                         |
| `max_cap`     | `Union[int, float]` | The largest capacity a live update can set.                                                              |
| `level`       | `Union[int, float]` | The amount held when the run starts, kept as the type given, as simpy.Container keeps it. Defaults to 0. |

### desflow.BreakdownConfig

```python
BreakdownConfig(
    time_to_failure,
    repair,
    work="interrupt",
    clock="calendar",
)
```

How a resource breaks down: the time to each failure, the repair time, and what happens to the work in progress.

The next failure is drawn when a repair ends, or at the start. With the `calendar` clock it counts that time busy or idle, and with the `busy` clock only while the resource holds a unit. While down, the resource's capacity is 0; its `current_cap` keeps the planned value, which a change during the repair sets for its return.

Attributes:

| Name              | Type                 | Description                                                                                                                                                        |
| ----------------- | -------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `time_to_failure` | `DistributionConfig` | The time from a repair, or the start, to the next failure.                                                                                                         |
| `repair`          | `DistributionConfig` | How long a repair takes.                                                                                                                                           |
| `work`            | `str`                | interrupt (the default) interrupts the tasks being served, which follow their on_interrupt; finish lets them finish, and no new task starts until the repair ends. |
| `clock`           | `str`                | calendar (the default) or busy, the time the time to failure counts.                                                                                               |

### desflow.IncidentConfig

```python
IncidentConfig(
    targets,
    every,
    lasts,
    factor=None,
    value=NotGiven.VALUE,
    hits=None,
    record=None,
    active=True,
)
```

A fault that comes at random, lasts for a drawn time, and ends.

It either multiplies the times of whole distributions, with `factor`, or sets registry paths, with `value`.

Attributes:

| Name      | Type                       | Description                                                                                                                                                          |
| --------- | -------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `targets` | `List[str]`                | What it changes: with factor, services and arrivals by their path, such as Shop.service.pay; with value, registry paths, such as Shop.resources.packers.current_cap. |
| `every`   | `DistributionConfig`       | The time from the end of one, or the start of the run, to the start of the next.                                                                                     |
| `lasts`   | `DistributionConfig`       | How long one goes on.                                                                                                                                                |
| `factor`  | `Optional[float]`          | What each time drawn from a target is multiplied by. Above 0. A service then takes longer with 5, and an arrival comes more often with 0.2.                          |
| `value`   | `Any`                      | What each target is set to. At the end it gets back the value it had, unless something else changed it meanwhile. None is the value "no limit" of a capacity.        |
| `hits`    | `Optional[int]`            | How many of the targets one incident takes, drawn at each start; None for all of them.                                                                               |
| `record`  | `Optional[Dict[str, Any]]` | What its ground-truth records hold beside incident and phase.                                                                                                        |
| `active`  | `bool`                     | Whether it can start when the run begins. The registry path \<sim_id>.incidents.<name>.active turns it on and off.                                                   |

## Data Payloads

### desflow.TelemetryPayload

Bases: `BaseStreamPayload`

Schema for low-volume, single-metric telemetry updates.

This payload is used for publishing continuous system state variables, such as resource utilization, queue lengths, or system lag, typically used for real-time dashboards.

Attributes:

| Name          | Type                   | Description                                                             |
| ------------- | ---------------------- | ----------------------------------------------------------------------- |
| `stream_type` | `Literal['telemetry']` | Hardcoded to "telemetry" for downstream routing.                        |
| `path_id`     | `str`                  | The dot-notation path of the metric (e.g., 'Shop.packers.utilization'). |
| `value`       | `Any`                  | The scalar value of the metric at the given simulation time.            |

### desflow.EventPayload

Bases: `BaseStreamPayload`

Schema for high-volume discrete simulation events.

This payload tracks state transitions of specific entities (like tasks or orders) throughout the simulation lifecycle. The `key` attribute allows message brokers like Kafka to maintain strict chronological ordering for specific tasks.

Attributes:

| Name          | Type                       | Description                                                                               |
| ------------- | -------------------------- | ----------------------------------------------------------------------------------------- |
| `stream_type` | `Literal['event']`         | Hardcoded to "event" for downstream routing.                                              |
| `key`         | `str`                      | The entity key, the record and partition key (e.g., 'orders-1').                          |
| `task`        | `Optional[str]`            | The name of the task the event belongs to, or None for an event published outside a task. |
| `instance`    | `Optional[Any]`            | The task's instance id, or None.                                                          |
| `value`       | `Optional[Dict[str, Any]]` | The event's payload, a mapping, or None when the payload is null.                         |

### desflow.LabelPayload

Bases: `BaseStreamPayload`

Schema for ground-truth records: what a scenario step changed, and why.

They are sent only to sinks with `when: labels`, which receive nothing else, so data and labels always reach separate sinks.

Attributes:

| Name          | Type               | Description                                                                |
| ------------- | ------------------ | -------------------------------------------------------------------------- |
| `stream_type` | `Literal['label']` | Hardcoded to "label" for downstream routing.                               |
| `path`        | `Optional[str]`    | The registry path the step changed, or None for a step with only a record. |
| `old`         | `Any`              | The value before the step, or None.                                        |
| `new`         | `Any`              | The value after the step, or None.                                         |
| `label`       | `Dict[str, Any]`   | The step's record mapping.                                                 |

### desflow.models.BaseStreamPayload

Bases: `BaseModel`

Base schema for all egress data emitted by the simulation engine.

This schema guarantees that all outgoing data streams share a common temporal context, allowing downstream systems to read each record at its place on the simulated calendar.

Attributes:

| Name          | Type                                     | Description                                                                         |
| ------------- | ---------------------------------------- | ----------------------------------------------------------------------------------- |
| `stream_type` | `Literal['telemetry', 'event', 'label']` | An identifier indicating the nature of the payload.                                 |
| `sim_ts`      | `float`                                  | The simulation clock time (in seconds) when the payload was generated.              |
| `timestamp`   | `str`                                    | The ISO 8601 logical time of the payload: the run's logical start time plus sim_ts. |

## Breakdowns, Schedules and Replay

The builder and YAML start these SimPy processes and readers for you. Low-level code starts them itself.

### desflow.run_breakdowns

```python
run_breakdowns(
    env,
    resource,
    sampler,
    work="interrupt",
    clock="calendar",
)
```

Breaks a resource down and repairs it, for as long as the run lasts.

The time to failure and the repair time are read from the registry, at `<sim_id>.breakdown.<resource>.time_to_failure` and `.repair`, which a `SimParameter`'s `breakdowns` registers, so they can change during the run. Each failure publishes an event with the resource's name as its key and `{"status": "down", "reason": "failure"}`, and each repair one with `{"status": "repaired", "reason": "failure"}`; neither has a task.

Parameters:

| Name       | Type           | Description                                                                                                                                                                                                                                                                                                                 | Default       |
| ---------- | -------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------- |
| `env`      | `Any`          | The environment.                                                                                                                                                                                                                                                                                                            | *required*    |
| `resource` | `ResourceBase` | The resource that breaks down.                                                                                                                                                                                                                                                                                              | *required*    |
| `sampler`  | `Sampler`      | The sampler the times are drawn with.                                                                                                                                                                                                                                                                                       | *required*    |
| `work`     | `str`          | interrupt interrupts the tasks being served, which follow their on_interrupt; finish lets them finish.                                                                                                                                                                                                                      | `'interrupt'` |
| `clock`    | `str`          | calendar counts the time to failure from the start or the last repair, busy or idle. busy counts it only while the resource holds at least one unit, so an idle resource does not wear out. The time to failure is drawn once for each cycle in both. On busy, a time to failure of 0 fails at the grant of the first unit. | `'calendar'`  |

Raises:

| Type         | Description                                                                                                                                                                                                                                                                 |
| ------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ValueError` | If work is neither interrupt nor finish, or clock is neither calendar nor busy, or, at the start of a cycle, the time to failure and the repair both always give 0, or the resource has failed and been repaired 10,000 times at one instant, as draws that are all 0 give. |

Source code in `src/desflow/builder/breakdowns.py`

```python
def run_breakdowns(
    env: Any,
    resource: ResourceBase,
    sampler: Sampler,
    work: str = "interrupt",
    clock: str = "calendar",
):
    """
    Breaks a resource down and repairs it, for as long as the run lasts.

    The time to failure and the repair time are read from the registry, at
    `<sim_id>.breakdown.<resource>.time_to_failure` and `.repair`, which a
    `SimParameter`'s `breakdowns` registers, so they can change during the run. Each
    failure publishes an event with the resource's name as its key and
    `{"status": "down", "reason": "failure"}`, and each repair one with
    `{"status": "repaired", "reason": "failure"}`; neither has a task.

    Args:
        env: The environment.
        resource: The resource that breaks down.
        sampler: The sampler the times are drawn with.
        work: `interrupt` interrupts the tasks being served, which follow their
            `on_interrupt`; `finish` lets them finish.
        clock: `calendar` counts the time to failure from the start or the last
            repair, busy or idle. `busy` counts it only while the resource holds at
            least one unit, so an idle resource does not wear out. The time to
            failure is drawn once for each cycle in both. On `busy`, a time to failure
            of 0 fails at the grant of the first unit.

    Raises:
        ValueError: If `work` is neither `interrupt` nor `finish`, or `clock` is
            neither `calendar` nor `busy`, or, at the start of a cycle, the time to
            failure and the repair both always give 0, or the resource has failed
            and been repaired 10,000 times at one instant, as draws that are all 0
            give.
    """
    if work not in BREAKDOWN_WORK:
        raise ValueError(f"work must be interrupt or finish, got '{work}'")
    if clock not in BREAKDOWN_CLOCKS:
        raise ValueError(f"clock must be calendar or busy, got '{clock}'")
    path = f"{resource.sim_id}.breakdown.{resource.obj_id}"
    resource.has_breakdowns = True
    cycles_now = 0
    while True:
        cycle_began = env.now
        failure = env.registry.get_config(f"{path}.time_to_failure")
        # The values can change during the run, so each cycle checks that it moves
        # the clock
        check_breakdown_advances(
            failure,
            env.registry.get_config(f"{path}.repair"),
            f"resource '{resource.obj_id}' breakdown",
        )
        if clock == "busy":
            yield from _busy_time(env, resource, sampler.sample(failure))
        else:
            yield env.timeout(sampler.sample(failure))
        resource.fail(interrupt_work=work == "interrupt")
        _publish(env, resource, "down")
        repair = env.registry.get_config(f"{path}.repair")
        yield env.timeout(sampler.sample(repair))
        resource.repair()
        _publish(env, resource, "repaired")
        # A time to failure and a repair that both draw 0 never move the clock
        cycles_now = cycles_now + 1 if env.now == cycle_began else 1
        if cycles_now >= MAX_CYCLES_AT_ONE_INSTANT:
            raise ValueError(
                f"resource '{resource.obj_id}' breakdown: it failed and was "
                f"repaired {MAX_CYCLES_AT_ONE_INSTANT} times at time {env.now:g}, "
                f"so the clock does not move; give time_to_failure or repair a "
                f"time above 0"
            )
```

### desflow.run_incident

```python
run_incident(
    env, sim_id, name, incident, sampler, evaluate=None
)
```

Starts and ends one incident again and again, for as long as the run lasts.

The two times are read from the registry, at `<sim_id>.incidents.<name>.every` and `.lasts`, which a `SimParameter`'s `incidents` registers, so they can change during the run; a change applies from the next draw. `<sim_id>.incidents.<name>.active` turns the incident off and on: off ends one that is going on, and on draws a new time to the next start.

Each start and each end publishes a ground-truth record for every target it takes, `{"incident": name, "phase": "start"}` or `"end"` with the incident's `record`. The changes of a `value` have the source `"scenario"`. A path that something else changes while the incident lasts keeps that change at the end.

Start it with `env.start_internal(...)`: the wait for the next start then does not keep a run going in which nothing else is left to happen.

Parameters:

| Name       | Type                             | Description                                                                                            | Default    |
| ---------- | -------------------------------- | ------------------------------------------------------------------------------------------------------ | ---------- |
| `env`      | `Any`                            | The environment.                                                                                       | *required* |
| `sim_id`   | `str`                            | The first part of the registry paths.                                                                  | *required* |
| `name`     | `str`                            | The incident's name.                                                                                   | *required* |
| `incident` | `IncidentConfig`                 | What the incident does and to which targets.                                                           | *required* |
| `sampler`  | `Sampler`                        | The sampler the times are drawn with.                                                                  | *required* |
| `evaluate` | `Optional[Callable[[Any], Any]]` | Evaluates a value or record that holds a generator; the builder and YAML pass the run's value runtime. | `None`     |

Raises:

| Type            | Description                                                                                                 |
| --------------- | ----------------------------------------------------------------------------------------------------------- |
| `ValueError`    | At a start, if every and lasts both always give 0, or the incident has started 10,000 times at one instant. |
| `ParamRejected` | At a start, if a target refuses the value.                                                                  |

Source code in `src/desflow/builder/incidents.py`

```python
def run_incident(
    env: Any,
    sim_id: str,
    name: str,
    incident: IncidentConfig,
    sampler: Sampler,
    evaluate: Optional[Callable[[Any], Any]] = None,
) -> Generator[Any, Any, None]:
    """
    Starts and ends one incident again and again, for as long as the run lasts.

    The two times are read from the registry, at `<sim_id>.incidents.<name>.every` and
    `.lasts`, which a `SimParameter`'s `incidents` registers, so they can change during
    the run; a change applies from the next draw. `<sim_id>.incidents.<name>.active`
    turns the incident off and on: off ends one that is going on, and on draws a new
    time to the next start.

    Each start and each end publishes a ground-truth record for every target it takes,
    `{"incident": name, "phase": "start"}` or `"end"` with the incident's `record`. The
    changes of a `value` have the source `"scenario"`. A path that something else
    changes while the incident lasts keeps that change at the end.

    Start it with `env.start_internal(...)`: the wait for the next start then does not
    keep a run going in which nothing else is left to happen.

    Args:
        env: The environment.
        sim_id: The first part of the registry paths.
        name: The incident's name.
        incident: What the incident does and to which targets.
        sampler: The sampler the times are drawn with.
        evaluate: Evaluates a `value` or `record` that holds a generator; the builder
            and YAML pass the run's value runtime.

    Raises:
        ValueError: At a start, if `every` and `lasts` both always give 0, or the
            incident has started 10,000 times at one instant.
        ParamRejected: At a start, if a target refuses the value.
    """
    yield from _Incident(env, sim_id, name, incident, sampler, evaluate).run()
```

### desflow.run_scenario

```python
run_scenario(
    env,
    steps,
    until=None,
    interrupt=None,
    evaluate=None,
    switch=None,
    drains=False,
)
```

Applies each step at its time, in time order and, at equal times, in the order given. A step's `at` counts from when this process starts, the start of the run when it is started with the model, so it does not depend on `initial_time`. A step with `daily` applies each day, or on its `days`, when the clocks of the environment's `timezone` show that time, counted from its `logical_start_time`. On a day whose clocks skip the time it applies at the first moment after the gap, and when they show it twice, at the first.

A step with a `path` and `value` changes the registry, and each `on_change` callback receives the change with the source `"scenario"`; one with a `record` publishes a ground-truth record of the change (`env.publish_label`); one with an `interrupt`, `{task, where, cause}`, calls `interrupt(task, where=..., cause=...)`, which the builder and YAML pass as `context.interrupt`; one with an `activate` or `deactivate` calls `switch(names, on)`, which turns the arrivals on or off as a task's `activate` and `deactivate` do.

Parameters:

| Name        | Type                                          | Description                                                                                                                                                                                                                | Default    |
| ----------- | --------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `env`       | `Any`                                         | The environment.                                                                                                                                                                                                           | *required* |
| `steps`     | `Iterable[Union[Step, Mapping[str, Any]]]`    | The steps, each a Step or a mapping with the names of its fields.                                                                                                                                                          | *required* |
| `until`     | `Optional[float]`                             | The run's end, a reading of the clock; steps due at or after it are dropped, as an event due at exactly until does not run.                                                                                                | `None`     |
| `interrupt` | `Optional[Callable[..., Any]]`                | What an interrupt step calls; such steps need it.                                                                                                                                                                          | `None`     |
| `evaluate`  | `Optional[Callable[[Any], Any]]`              | Evaluates a value that holds a generator when its step is due; the builder and YAML pass the run's value runtime. A value is evaluated before the change, a record after it, so a param in the record reads the new value. | `None`     |
| `switch`    | `Optional[Callable[[List[str], bool], None]]` | What an activate or deactivate step calls, with the arrival names and True to turn them on or False to turn them off; such steps need it.                                                                                  | `None`     |
| `drains`    | `bool`                                        | Whether the run drains after until: the daily steps then go on after it.                                                                                                                                                   | `False`    |

Raises:

| Type            | Description                                                                                                                                                                                                                                                                                                                                                                       |
| --------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ValueError`    | If a step is malformed, or has daily and the environment has no logical_start_time.                                                                                                                                                                                                                                                                                               |
| `ParamRejected` | When the run reaches a step whose value the registry refuses, such as an exponential rate of 0. It stops the run, as any exception in a process does. The builder and a blueprint check the values with the run's overrides before the clock starts, so their runs reach it only when an ingress message, an on: action or a process has changed a related value before the step. |

Source code in `src/desflow/builder/scenario.py`

```python
def run_scenario(
    env: Any,
    steps: Iterable[Union[Step, Mapping[str, Any]]],
    until: Optional[float] = None,
    interrupt: Optional[Callable[..., Any]] = None,
    evaluate: Optional[Callable[[Any], Any]] = None,
    switch: Optional[Callable[[List[str], bool], None]] = None,
    drains: bool = False,
):
    """
    Applies each step at its time, in time order and, at equal times, in the order
    given. A step's `at` counts from when this process starts, the start of the run
    when it is started with the model, so it does not depend on `initial_time`. A
    step with `daily` applies each day, or on its `days`, when the clocks of the
    environment's `timezone` show that time, counted from its `logical_start_time`.
    On a day whose clocks skip the time it applies at the first moment after the gap,
    and when they show it twice, at the first.

    A step with a `path` and `value` changes the registry, and each `on_change`
    callback receives the change with the source `"scenario"`; one with a `record`
    publishes a ground-truth record of the change (`env.publish_label`); one with an
    `interrupt`, `{task, where, cause}`, calls `interrupt(task, where=..., cause=...)`,
    which the builder and YAML pass as `context.interrupt`; one with an `activate`
    or `deactivate` calls `switch(names, on)`, which turns the arrivals on or off as
    a task's `activate` and `deactivate` do.

    Args:
        env: The environment.
        steps: The steps, each a `Step` or a mapping with the names of its fields.
        until: The run's end, a reading of the clock; steps due at or after it are
            dropped, as an event due at exactly `until` does not run.
        interrupt: What an `interrupt` step calls; such steps need it.
        evaluate: Evaluates a value that holds a generator when its step is due;
            the builder and YAML pass the run's value runtime. A `value` is
            evaluated before the change, a `record` after it, so a `param` in the
            record reads the new value.
        switch: What an `activate` or `deactivate` step calls, with the arrival
            names and True to turn them on or False to turn them off; such steps
            need it.
        drains: Whether the run drains after `until`: the daily steps then go on after
            it.

    Raises:
        ValueError: If a step is malformed, or has `daily` and the environment has no
            `logical_start_time`.
        ParamRejected: When the run reaches a step whose value the registry refuses,
            such as an exponential rate of 0. It stops the run, as any exception in
            a process does. The builder and a blueprint check the values with the
            run's overrides before the clock starts, so their runs reach it only
            when an ingress message, an `on:` action or a process has changed a
            related value before the step.
    """
    checked = [check_step(step) for step in steps]
    daily_steps = has_daily(checked)
    start = env.start_datetime if daily_steps and env.start_is_given else None
    zone = env.zone if daily_steps else None
    # `at` counts from the start of the run, the moment this process starts, so a
    # run with an initial_time of 8 h applies a step at 30 min at 8.5 h
    for at, _index, step in due_steps(checked, env.now, start, zone):
        after = until is not None and at >= until
        if after and (not drains or step.get("daily") is None):
            if drains and daily_steps:
                continue  # a daily step may still come
            return
        if at > env.now:
            if after:
                # An event of desflow's own, so the drain sees when no entity can move
                yield schedule_urgent(env, env.internal_event(), at - env.now)
            else:
                yield _urgent_timeout(env, at - env.now)
        apply_step(
            env,
            step.get("path"),
            step.get("value"),
            record=step.get("record"),
            interrupt=interrupt,
            action=step.get("interrupt"),
            source="scenario",
            refuse=True,
            evaluate=evaluate,
            key=step.get("key"),
        )
        for key, on in (("activate", True), ("deactivate", False)):
            names = _switched_arrivals(step, key)
            if names:
                if switch is None:
                    raise ValueError(f"an {key} step needs a switch function")
                switch(names, on)
```

### desflow.read_trace

```python
read_trace(
    source=None,
    time="time",
    unit="s",
    fields="all",
    on_invalid="error",
    start=None,
    initial_time=0.0,
    *,
    filesystem=None,
    query=None,
    dsn=None,
)
```

Reads and checks the rows of a trace, in their order.

Parameters:

| Name           | Type                                                  | Description                                                                                                                                                                                                     | Default   |
| -------------- | ----------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------- |
| `source`       | `Union[str, Path, Iterable[Mapping[str, Any]], None]` | A CSV file, a Parquet file (which needs the parquet extra), or an iterable of mappings, such as a list of dicts. None with query.                                                                               | `None`    |
| `time`         | `str`                                                 | The column that holds each row's time.                                                                                                                                                                          | `'time'`  |
| `unit`         | `str`                                                 | ms, s, min or h for a number of that unit from the start of the run, or timestamp for a date and time, read against start so that a row arrives at the time its records are stamped with.                       | `'s'`     |
| `fields`       | `Union[str, Sequence[str]]`                           | The columns each arrival carries as attributes, or all.                                                                                                                                                         | `'all'`   |
| `on_invalid`   | `str`                                                 | error refuses a row whose time is missing or not a time; skip leaves it out, with a warning naming it.                                                                                                          | `'error'` |
| `start`        | `Optional[datetime]`                                  | The date and time of simulation time 0, as for every record's timestamp, needed with unit="timestamp", such as env.start_datetime. When it has a time zone, a timestamp without an offset is read in that zone. | `None`    |
| `initial_time` | `float`                                               | The simulation clock's start.                                                                                                                                                                                   | `0.0`     |
| `filesystem`   | `Any`                                                 | Where the file is when it is not on the local disk: a PyArrow FileSystem, or a mapping with a type (s3, gcs or azure), as the storage sinks take it. It needs the parquet extra.                                | `None`    |
| `query`        | `Optional[str]`                                       | A PostgreSQL query that gives the rows, in place of source. It needs the postgres extra and an ORDER BY on the time column.                                                                                     | `None`    |
| `dsn`          | `Optional[str]`                                       | The connection string of the query's database.                                                                                                                                                                  | `None`    |

Returns:

| Type        | Description                                           |
| ----------- | ----------------------------------------------------- |
| `List[Row]` | List\[Row\]: The rows, each with its simulation time. |

Raises:

| Type          | Description                                                                                                                                                                                                                                                                                                                                                                                                             |
| ------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ValueError`  | If the unit or on_invalid is unknown; fields is a string other than all; a CSV header names a column twice, or a CSV row has more or fewer values than the header; a row is out of time order, naming the first one; a row's time is before the start; a field is missing; a row's time is invalid and on_invalid is error; there is not exactly one source; or the query or the file on object storage cannot be read. |
| `ImportError` | If a Parquet file or a file on object storage is read without pyarrow, or a query without asyncpg.                                                                                                                                                                                                                                                                                                                      |

Source code in `src/desflow/core/replay.py`

```python
def read_trace(
    source: Union[str, Path, Iterable[Mapping[str, Any]], None] = None,
    time: str = "time",
    unit: str = "s",
    fields: Union[str, Sequence[str]] = "all",
    on_invalid: str = "error",
    start: Optional[datetime] = None,
    initial_time: float = 0.0,
    *,
    filesystem: Any = None,
    query: Optional[str] = None,
    dsn: Optional[str] = None,
) -> List[Row]:
    """
    Reads and checks the rows of a trace, in their order.

    Args:
        source: A CSV file, a Parquet file (which needs the `parquet` extra), or an
            iterable of mappings, such as a list of dicts. None with `query`.
        time: The column that holds each row's time.
        unit: `ms`, `s`, `min` or `h` for a number of that unit from the start of
            the run, or `timestamp` for a date and time, read against `start` so
            that a row arrives at the time its records are stamped with.
        fields: The columns each arrival carries as attributes, or `all`.
        on_invalid: `error` refuses a row whose time is missing or not a time;
            `skip` leaves it out, with a warning naming it.
        start: The date and time of simulation time 0, as for every record's
            `timestamp`, needed with `unit="timestamp"`, such as
            `env.start_datetime`. When it has a time zone, a timestamp without an
            offset is read in that zone.
        initial_time: The simulation clock's start.
        filesystem: Where the file is when it is not on the local disk: a PyArrow
            `FileSystem`, or a mapping with a `type` (`s3`, `gcs` or `azure`), as the
            storage sinks take it. It needs the `parquet` extra.
        query: A PostgreSQL query that gives the rows, in place of `source`. It needs
            the `postgres` extra and an `ORDER BY` on the time column.
        dsn: The connection string of the query's database.

    Returns:
        List[Row]: The rows, each with its simulation time.

    Raises:
        ValueError: If the unit or `on_invalid` is unknown; `fields` is a string
            other than `all`; a CSV header names a column twice, or a CSV row has more
            or fewer values than the header; a row is out of time order, naming the
            first one; a row's time is before the start; a field is missing; a
            row's time is invalid and `on_invalid` is `error`; there is not exactly
            one source; or the query or the file on object storage cannot be read.
        ImportError: If a Parquet file or a file on object storage is read without
            pyarrow, or a query without asyncpg.
    """
    if unit not in UNITS and unit != TIMESTAMP:
        raise ValueError(
            f"unit must be one of {', '.join([*UNITS, TIMESTAMP])}, got '{unit}'"
        )
    if on_invalid not in ("error", "skip"):
        raise ValueError(f"on_invalid must be error or skip, got '{on_invalid}'")
    if unit == TIMESTAMP and start is None:
        raise ValueError("a timestamp column needs the run's logical_start_time")
    check_fields(fields)
    check_source(source, filesystem, query, dsn)
    # A database says which values are text, so `00123` of a text column stays text
    read = plain_value if query is None else lambda value: value
    rows: List[Row] = []
    last: Optional[float] = None
    for number, record in enumerate(
        read_records(source, filesystem, query, dsn), start=1
    ):
        when = simulation_time(record.get(time), unit, start, initial_time)
        if when is None:
            shown = _shown(record.get(time))
            message = f"row {number} has no valid {time}: {shown}"
            if on_invalid == "error":
                raise ValueError(message)
            logger.warning(f"Skipped row {number}, which has no valid {time}: {shown}")
            continue
        if when < initial_time:
            raise ValueError(
                f"row {number} is at {when:g} s, before the start of the run at "
                f"{initial_time:g} s; remove the row, or start the run earlier"
            )
        if last is not None and when < last:
            raise ValueError(
                f"row {number} is at {when:g} s, before the row above it at {last:g} s; "
                f"the rows must be in time order"
            )
        last = when
        if fields == "all":
            kept = {key: read(value) for key, value in record.items()}
        else:
            missing = [name for name in fields if name not in record]
            if missing:
                raise ValueError(
                    f"row {number} has no field {', '.join(missing)}; add it to the "
                    f"row, or leave it out of fields"
                )
            kept = {name: read(record[name]) for name in fields}
        rows.append(Row(when, number, kept))
    return rows
```

### desflow.replay_rows

```python
replay_rows(
    rows, *, fraction=1.0, generator=None, loop=False
)
```

Gives the rows of a trace in turn, with a share of them left out, or all of them repeated without an end.

Parameters:

| Name        | Type                  | Description                                                                                                                                                                                            | Default    |
| ----------- | --------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ---------- |
| `rows`      | `Sequence[Row]`       | The rows, as read_trace returns them.                                                                                                                                                                  | *required* |
| `fraction`  | `float`               | The probability with which each row is kept, above 0 and at most 1.                                                                                                                                    | `1.0`      |
| `generator` | `Optional[Generator]` | The random numbers that decide it, needed with a fraction below 1, such as sampler.generator("orders.fraction").                                                                                       | `None`     |
| `loop`      | `bool`                | Whether the rows start again after the last one. Each pass is later than the one before it by the time from the first row to the last plus the mean gap between two rows, and fraction is drawn again. | `False`    |

Yields:

| Name  | Type  | Description   |
| ----- | ----- | ------------- |
| `Row` | `Row` | The next row. |

Raises:

| Type         | Description                                                                                                                     |
| ------------ | ------------------------------------------------------------------------------------------------------------------------------- |
| `ValueError` | If fraction is out of range or has no generator, or loop is given with fewer than two rows or with rows that all have one time. |

Source code in `src/desflow/core/replay.py`

```python
def replay_rows(
    rows: Sequence[Row],
    *,
    fraction: float = 1.0,
    generator: Optional["np.random.Generator"] = None,
    loop: bool = False,
) -> Iterator[Row]:
    """
    Gives the rows of a trace in turn, with a share of them left out, or all of them
    repeated without an end.

    Args:
        rows: The rows, as `read_trace` returns them.
        fraction: The probability with which each row is kept, above 0 and at most 1.
        generator: The random numbers that decide it, needed with a `fraction` below
            1, such as `sampler.generator("orders.fraction")`.
        loop: Whether the rows start again after the last one. Each pass is later than
            the one before it by the time from the first row to the last plus the mean
            gap between two rows, and `fraction` is drawn again.

    Yields:
        Row: The next row.

    Raises:
        ValueError: If `fraction` is out of range or has no `generator`, or `loop` is
            given with fewer than two rows or with rows that all have one time.
    """
    check_replay_end(fraction, "stop")
    if fraction < 1 and generator is None:
        raise ValueError("a fraction below 1 needs a generator to draw from")
    period = 0.0
    if loop:
        span = rows[-1].time - rows[0].time if rows else 0.0
        if span <= 0:
            raise ValueError(
                "a loop needs two rows or more at different times, because the time "
                "between them sets when the rows start again"
            )
        period = span + span / (len(rows) - 1)
    return _passes(rows, fraction, generator, period)
```

### desflow.Row

```python
Row(time, number, fields)
```

One arrival of a trace, as `read_trace` gives it (the `row` generator is `desflow.values.Row`).

Attributes:

| Name     | Type             | Description                                                  |
| -------- | ---------------- | ------------------------------------------------------------ |
| `time`   | `float`          | Its simulation time.                                         |
| `number` | `int`            | Its row number in the source, counting the first row as 1.   |
| `fields` | `Dict[str, Any]` | The fields it carries, which become the entity's attributes. |

## Utilities

### desflow.Sampler

```python
Sampler(rng=None, *, seed=None)
```

Generates random numbers based on live `DistributionConfig` objects.

The Sampler evaluates the configuration *at the exact moment* it is called. This allows the simulation to dynamically respond to external parameter changes.

Each distribution draws from a random sequence of its own, made from the run's seed and the distribution's registry path without the sim id (`arrival.orders`, `service.packing`): `SeedSequence(seed, spawn_key=stream_key(path))`. Adding an arrival therefore leaves every other distribution's draws unchanged, so two versions of a model run with one seed draw the same numbers for every distribution they share (common random numbers).

Attributes:

| Name   | Type                  | Description                                                                                                                                                                      |
| ------ | --------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `rng`  | `Optional[Generator]` | The run's main generator, for draws in your own code. Distributions do not draw from it, so adding one does not change these draws either. None when nothing is drawn at random. |
| `seed` | `Optional[int]`       | The seed the sequences come from, or None.                                                                                                                                       |

Initializes the Sampler.

With neither `rng` nor `seed`, nothing is drawn at random: each sample is the distribution's mean (for `truncated_normal`, its mean or `low`, whichever is higher).

Parameters:

| Name   | Type                  | Description                                                                                                                                                                                                                                                 | Default |
| ------ | --------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------- |
| `rng`  | `Optional[Generator]` | A seeded NumPy generator, such as np.random.default_rng(42). Its seed gives each distribution its sequence, so Sampler(rng= np.random.default_rng(42)) draws the same numbers as Sampler(seed=42), and the generator itself stays the run's main generator. | `None`  |
| `seed` | `Optional[int]`       | The run's seed, instead of rng.                                                                                                                                                                                                                             | `None`  |

Raises:

| Type         | Description                     |
| ------------ | ------------------------------- |
| `ValueError` | If both rng and seed are given. |

Source code in `src/desflow/core/sampler.py`

```python
def __init__(
    self, rng: Optional[np.random.Generator] = None, *, seed: Optional[int] = None
):
    """
    Initializes the Sampler.

    With neither `rng` nor `seed`, nothing is drawn at random: each sample is
    the distribution's mean (for `truncated_normal`, its mean or `low`, whichever
    is higher).

    Args:
        rng: A seeded NumPy generator, such as `np.random.default_rng(42)`. Its
            seed gives each distribution its sequence, so `Sampler(rng=
            np.random.default_rng(42))` draws the same numbers as
            `Sampler(seed=42)`, and the generator itself stays the run's main
            generator.
        seed: The run's seed, instead of `rng`.

    Raises:
        ValueError: If both `rng` and `seed` are given.
    """
    if rng is not None and seed is not None:
        raise ValueError("give rng or seed, not both")
    if seed is not None:
        rng = np.random.default_rng(seed)
    self.rng = rng
    self._seed_sequence: Optional[np.random.SeedSequence] = None
    if rng is not None:
        sequence = rng.bit_generator.seed_seq
        if isinstance(sequence, np.random.SeedSequence):
            self._seed_sequence = sequence
    self.seed: Optional[int] = (
        None if self._seed_sequence is None else self._seed_sequence.entropy  # type: ignore[assignment]
    )
    self._generators: Dict[str, np.random.Generator] = {}
```

#### Methods:

##### sample

```python
sample(config, min_delay=MIN_DELAY)
```

Draws a random sample using the current parameters in the provided config.

A config the registry has registered draws from its own sequence; one built by hand and never registered draws from `rng`.

Parameters:

| Name        | Type                 | Description                                                | Default     |
| ----------- | -------------------- | ---------------------------------------------------------- | ----------- |
| `config`    | `DistributionConfig` | The live configuration object retrieved from the Registry. | *required*  |
| `min_delay` | `float`              | The smallest value returned.                               | `MIN_DELAY` |

Returns:

| Type                | Description                                                                                                                                                                                                                                                                                                                                                                                    |
| ------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `Union[int, float]` | Union\[int, float\]: A sampled time duration (e.g., arrival gap or service time), an integer when the config holds integers and its draw is one. Returns min_delay if the sample is smaller than min_delay. A std of 0 gives the mean every time. While an incident multiplies the times of this distribution, the sample is the draw times its factor, so the draws themselves stay the same. |

Raises:

| Type         | Description                               |
| ------------ | ----------------------------------------- |
| `ValueError` | If the dist type string is not supported. |

Source code in `src/desflow/core/sampler.py`

```python
def sample(
    self, config: DistributionConfig, min_delay: float = MIN_DELAY
) -> Union[int, float]:
    """
    Draws a random sample using the current parameters in the provided config.

    A config the registry has registered draws from its own sequence; one built
    by hand and never registered draws from `rng`.

    Args:
        config (DistributionConfig): The live configuration object retrieved from the Registry.
        min_delay (float): The smallest value returned.

    Returns:
        Union[int, float]: A sampled time duration (e.g., arrival gap or service time),
               an integer when the config holds integers and its draw is one.
               Returns `min_delay` if the sample is smaller than `min_delay`.
               A std of 0 gives the mean every time. While an incident
               multiplies the times of this distribution, the sample is the draw
               times its factor, so the draws themselves stay the same.

    Raises:
        ValueError: If the `dist` type string is not supported.
    """
    if config.dist == "exponential" and config.factor == 1:
        # The usual gap between arrivals, drawn for every entity. The same draw as
        # below, without the calls around it
        known = self._generators.get(config.stream)  # type: ignore[arg-type]
        if known is not None:
            gap = known.exponential(1.0 / config.rate)  # type: ignore[operator]
            return gap if gap > min_delay else min_delay
    # The parameters were checked by DistributionConfig and by the registry on
    # every live update, so the ones each family uses are set and in range.
    family = DISTRIBUTIONS.get(config.dist) or get_distribution(config.dist)  # type: ignore[arg-type]
    rng = self.rng
    if rng is None:
        drawn = family.fixed(config)
    elif not family.random:
        drawn = family.draw(config, rng)
    else:
        stream = config.stream
        if stream is not None:
            rng = self._generators.get(stream) or self.generator(stream)
        drawn = family.draw(config, rng)  # type: ignore[arg-type]
    factor = config.factor
    if factor != 1:
        drawn = max(min_delay, drawn) * factor
    return drawn if drawn > min_delay else min_delay
```

### desflow.time_to_seconds

```python
time_to_seconds(time_str)
```

Converts a human-readable duration into seconds.

Examples:

"1 week" -> 604800.0 "2.5 hours" -> 9000.0 "30 mins" -> 1800.0

Parameters:

| Name       | Type  | Description                                             | Default    |
| ---------- | ----- | ------------------------------------------------------- | ---------- |
| `time_str` | `str` | A number and a unit, such as 10 min, 2.5 hours or 90 s. | *required* |

Returns:

| Name    | Type    | Description  |
| ------- | ------- | ------------ |
| `float` | `float` | The seconds. |

Raises:

| Type         | Description                                   |
| ------------ | --------------------------------------------- |
| `ValueError` | If the text is not a number and a known unit. |

Source code in `src/desflow/utils.py`

```python
def time_to_seconds(time_str: str) -> float:
    """Converts a human-readable duration into seconds.

    Examples:
        "1 week"     -> 604800.0
        "2.5 hours"  -> 9000.0
        "30 mins"    -> 1800.0

    Args:
        time_str: A number and a unit, such as `10 min`, `2.5 hours` or `90 s`.

    Returns:
        float: The seconds.

    Raises:
        ValueError: If the text is not a number and a known unit.
    """
    match = _PATTERN.fullmatch(time_str)
    if not match:
        raise ValueError(f"Invalid time format: {time_str!r}")

    value = float(match.group(1))
    unit = match.group(2).lower()

    try:
        return value * MULTIPLIERS[unit]
    except KeyError:
        raise ValueError(f"Unknown time unit: {unit!r}") from None
```
