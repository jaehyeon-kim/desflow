# Model Classes

Build a model in Python, load one from a file, and control the flow of a task. [Python API](https://jaehyeon.me/desflow/latest/reference/api/index.md) lists every name.

## Simulation Context

### desflow.SimulationContext

```python
SimulationContext(
    sim_id,
    factor=1.0,
    random_seed=None,
    logical_start_time=None,
    go_live_at=None,
    warmup=None,
    initial_time=0.0,
    lag_interval=None,
    timezone=None,
    strict=None,
    environment=None,
)
```

A model of the builder API: declare its parts, then run it.

Each `add_` method declares one part, such as an arrival, a resource or a sink, and returns the context, so calls can follow one another. `task` turns a function into a step of the model.

Its public methods fall into four groups:

- **Declaring parts:** `from_yaml`, `add_resource`, `add_container`, `add_store`, `add_breakdown`, `add_variable`, `add_service`, `add_arrival`, `add_initial_arrival`, `add_arrival_replay`, `add_arrival_stream`, `add_signal`, `add_scenario`, `add_incident`, `add_step`, `add_readings`, `add_process`, `add_ingress`, `add_egress`, `with_stats`, `with_batching`, `task`, `note_values`, `arrival_loop` and `telemetry_loop`.
- **Checks made before a run:** `family_read_problem`, `compile_parameters`, `registry_paths` and `analyze`, which read the declarations; `analyze(verify=True)` also builds the model again and runs it. `start()` and `analyze()` check the declarations before they build anything, and raise `ValueError` for the first that is wrong; `run()` checks them through `start()`.
- **Running:** `run`, `start`, `step`, `peek`, `advance`, `finish`, `close` and the `env` property.
- **Calls a task makes during a run:** `publish`, `spawn`, `subscribe`, `call`, `signal`, `interrupt`, `get_resource`, `get_store`, `get_container`, `next_instance`, `wait_for_arrival` and `stop_arrivals`.

What holds for every model:

- **Nothing starts early:** the environment, its clock and the threads of the sinks are made by `run()` or `start()`, not while the parts are declared.
- **One registry:** every rate, time and capacity is a path of the `SimulationRegistry`, so a message, a scenario step or your own code can change it during the run.
- **Repeatable:** the `Sampler` gives each distribution a random sequence of its own, made from `random_seed`, so a seeded run repeats exactly, and adding a distribution leaves the others' draws unchanged. A run without `random_seed` draws a seed and logs it, so it can be repeated.

Attributes:

| Name          | Type                                  | Description                                                                                                                                                                                                                                                                                                                 |
| ------------- | ------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `sim_id`      | `str`                                 | The simulation's name, the first part of every path (e.g., 'Shop').                                                                                                                                                                                                                                                         |
| `factor`      | `float`                               | Real seconds for one simulated second. 1.0 keeps pace with the clock on the wall, and 0.0 runs as fast as the computer can.                                                                                                                                                                                                 |
| `go_live_at`  | `Optional[datetime]`                  | Logical instant at which factor is replaced by real-time pacing, so one run can backfill history and then tail live.                                                                                                                                                                                                        |
| `warmup`      | `Optional[float]`                     | The end of the warm-up, in simulation seconds.                                                                                                                                                                                                                                                                              |
| `random_seed` | `Optional[int]`                       | The run's seed. When None, run() draws one, logs it and uses it; read it afterwards from sampler.seed.                                                                                                                                                                                                                      |
| `sampler`     | `Optional[Sampler]`                   | What draws the run's random numbers. None until the run starts.                                                                                                                                                                                                                                                             |
| `on_change`   | `List[Callable[[ParamChange], None]]` | Callbacks that receive a ParamChange for every accepted registry change. Each start() copies the list into the registry of the run it builds, so a callback added after start() reaches the next run; for the current run, add it to env.registry.on_change. A YAML model takes callbacks on the context from_yaml returns. |

Makes a model with no parts.

Parameters:

| Name                 | Type                                         | Description                                                                                                                                                                                                                                                                                                                                                                                                | Default    |
| -------------------- | -------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `sim_id`             | `str`                                        | The simulation's name, the first part of every registry path and every telemetry name.                                                                                                                                                                                                                                                                                                                     | *required* |
| `factor`             | `float`                                      | Real seconds for one simulated second. Defaults to 1.0.                                                                                                                                                                                                                                                                                                                                                    | `1.0`      |
| `random_seed`        | `Optional[int]`                              | The seed of the random draws. A run with the same seed gives the same records.                                                                                                                                                                                                                                                                                                                             | `None`     |
| `logical_start_time` | `Optional[datetime]`                         | The date and time that simulation time 0 stands for, such as a day last week for a history. By default the time at which the run starts.                                                                                                                                                                                                                                                                   | `None`     |
| `go_live_at`         | `Optional[datetime]`                         | The date and time at which the run stops using factor and goes on in real time. With factor=0.0 and a backdated logical_start_time, the history up to this instant is generated as fast as the machine allows and the rest arrives in real time, so a backfill and a live tail take one run.                                                                                                               | `None`     |
| `warmup`             | `Union[float, str, None]`                    | The end of the warm-up, in simulation seconds or as a duration such as "10 min". No sink receives a record stamped before it, and the built-in statistics are reset at that time, so they measure the steady state only.                                                                                                                                                                                   | `None`     |
| `initial_time`       | `Union[float, str]`                          | The simulation clock's starting value, in seconds or as a duration such as "8 h", so event times, sim_ts and until are readings of a clock that starts there. Defaults to 0.                                                                                                                                                                                                                               | `0.0`      |
| `lag_interval`       | `Union[float, str, None]`                    | Simulation seconds, or a duration such as "10 s", between system.simulation.lag_seconds records, which measure how far the run is behind the wall clock. By default it is off at factor 0, where lag means nothing, and every simulation second otherwise; a run that goes live starts it then. 0 turns it off.                                                                                            | `None`     |
| `timezone`           | `Optional[str]`                              | An IANA time zone name, such as "Australia/Sydney", that record timestamps are written in, with their offset. By default the zone of logical_start_time, or UTC. A logical_start_time or go_live_at without an offset is read in it.                                                                                                                                                                       | `None`     |
| `strict`             | `Optional[bool]`                             | When True a step raises RuntimeError if the run is more than factor real seconds behind the wall clock, as SimPy's RealtimeEnvironment does; at factor 0 that is any step once the wall clock has moved. By default (None) it is True for a paced run or one with go_live_at, and False at factor 0 with no go_live_at. Pass False for a live run whose sink blocks and should go on when it falls behind. | `None`     |
| `environment`        | `Optional[Type[DynamicRealtimeEnvironment]]` | A subclass of DynamicRealtimeEnvironment that the run is built on, for a model that overrides step, schedule or __init__. A subclass that overrides __init__ takes \*\*kwargs and passes them on. One that overrides step or schedule calls super(). By default DynamicRealtimeEnvironment.                                                                                                                | `None`     |

Raises:

| Type         | Description                                                                                                                                                                                      |
| ------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `ValueError` | If sim_id is not text or is empty, warmup or lag_interval is negative or not a duration, timezone is not an IANA time zone name, or environment is not a subclass of DynamicRealtimeEnvironment. |

Source code in `src/desflow/builder/context.py`

```python
def __init__(
    self,
    sim_id: str,
    factor: float = 1.0,
    random_seed: Optional[int] = None,
    logical_start_time: Optional[datetime] = None,
    go_live_at: Optional[datetime] = None,
    warmup: Union[float, str, None] = None,
    initial_time: Union[float, str] = 0.0,
    lag_interval: Union[float, str, None] = None,
    timezone: Optional[str] = None,
    strict: Optional[bool] = None,
    environment: Optional[Type[DynamicRealtimeEnvironment]] = None,
):
    """
    Makes a model with no parts.

    Args:
        sim_id: The simulation's name, the first part of every registry path and
            every telemetry name.
        factor: Real seconds for one simulated second. Defaults to 1.0.
        random_seed: The seed of the random draws. A run with the same seed gives
            the same records.
        logical_start_time: The date and time that simulation time 0 stands for,
            such as a day last week for a history. By default the time at which
            the run starts.
        go_live_at: The date and time at which the run stops using `factor`
            and goes on in real time.
            With `factor=0.0` and a backdated `logical_start_time`, the history up
            to this instant is generated as fast as the machine allows and the rest
            arrives in real time, so a backfill and a live tail take one run.
        warmup: The end of the warm-up, in simulation seconds or as a duration
            such as `"10 min"`. No sink receives a record stamped before it, and
            the built-in statistics are reset at that time, so they measure the
            steady state only.
        initial_time: The simulation clock's starting value, in seconds or as a
            duration such as `"8 h"`, so event times, `sim_ts` and `until` are
            readings of a clock that starts there. Defaults to 0.
        lag_interval: Simulation seconds, or a duration such as `"10 s"`, between
            `system.simulation.lag_seconds` records, which measure how far the
            run is behind the wall clock. By default it is off at `factor` 0,
            where lag means nothing, and every simulation second otherwise; a
            run that goes live starts it then. 0 turns it off.
        timezone: An IANA time zone name, such as `"Australia/Sydney"`, that
            record timestamps are written in, with their offset. By default the
            zone of `logical_start_time`, or UTC. A `logical_start_time` or
            `go_live_at` without an offset is read in it.
        strict: When True a step raises `RuntimeError` if the run is more than
            `factor` real seconds behind the wall clock, as SimPy's
            `RealtimeEnvironment` does; at `factor` 0 that is any step once the
            wall clock has moved. By default (None) it is True for a paced run or
            one with `go_live_at`, and False at `factor` 0 with no `go_live_at`.
            Pass False for a live run whose sink blocks and should go on when it
            falls behind.
        environment: A subclass of `DynamicRealtimeEnvironment` that the run is
            built on, for a model that overrides `step`, `schedule` or `__init__`.
            A subclass that overrides `__init__` takes `**kwargs` and passes
            them on. One that overrides `step` or `schedule` calls `super()`.
            By default `DynamicRealtimeEnvironment`.

    Raises:
        ValueError: If `sim_id` is not text or is empty, `warmup` or
            `lag_interval` is negative or not a duration, `timezone` is not an
            IANA time zone name, or `environment` is not a subclass of
            `DynamicRealtimeEnvironment`.
    """
    if environment is not None and not (
        isinstance(environment, type)
        and issubclass(environment, DynamicRealtimeEnvironment)
    ):
        raise ValueError(
            "environment must be a subclass of DynamicRealtimeEnvironment, "
            f"got {environment!r}"
        )
    if not isinstance(sim_id, str) or not sim_id:
        raise ValueError(f"sim_id is text that is not empty, got {sim_id!r}")
    self.sim_id = sim_id
    self.factor = checked_factor(factor)
    self.strict = strict
    self.environment: Type[DynamicRealtimeEnvironment] = (
        environment or DynamicRealtimeEnvironment
    )
    self.random_seed = (
        None
        if random_seed is None
        else checked_whole(random_seed, "random_seed", 0)
    )
    self.logical_start_time = checked_datetime(
        logical_start_time, "logical_start_time"
    )
    self.go_live_at = checked_datetime(go_live_at, "go_live_at")
    self.initial_time = checked_seconds(
        initial_time, "initial_time", ends=True, below_zero=True
    )
    self.warmup = None if warmup is None else checked_seconds(warmup, "warmup")
    resolve_zone(timezone)  # an unknown name is refused here, not at run()
    self.timezone = timezone
    self.lag_interval = (
        None
        if lag_interval is None
        else checked_seconds(lag_interval, "lag_interval")
    )

    # The sinks piece: the egress and ingress providers, batching and statistics
    self._sinks = Sinks()
    # The holders piece: the resources, stores, containers and breakdowns
    self._holders = Holders()
    # The readings of `add_readings`, one mapping of name to expression for each call
    self._readings: List[Dict[str, Expression]] = []
    # The scenario's steps, which `_check_tasks`, the build and `explain` read
    self._scenario_steps: List[Dict[str, Any]] = []
    self._incidents: Dict[str, IncidentConfig] = {}
    self._start_state: List[OpenEntity] = []
    # Whether the process that applies the steps was added, once for all calls
    self._scenario_added = False
    # The startup loop each arrival with a spawn has, so a second call replaces it
    self._arrival_loops: Dict[str, Tuple[Callable, Optional[str]]] = {}
    # The services' distributions: a declaration that no piece owns, read only by
    # `compile_parameters` and the checks
    self._services_config: Dict[str, DistributionConfig] = {}
    # The loops and processes the run starts, in the order they were added
    self._startup_loops: List[Tuple[Callable, Optional[str]]] = []
    # The arrivals piece
    self._arrivals = Arrivals()
    # The variables: a declaration that no piece owns, read only by
    # `compile_parameters` and the checks
    self._variables_config: Dict[str, Any] = {}
    # The tasks: their specs and what the values of the tasks read from other
    # records; and the function `task` returns for each, by name
    self._tasks = Tasks()
    self._task_functions: Dict[str, Callable] = {}
    # The signals piece
    self._signals = Signals()
    # The declared families, by name, whose entries in the sections above are the
    # template each member is made from
    self._families = Families()
    # The checks of the declarations above, made before each run
    self._checks = ModelChecks(
        self._tasks,
        self._families,
        self._holders,
        self._signals,
        self._arrivals,
        self._readings,
        self._scenario_steps,
        self._incidents,
        self._services_config,
    )
    # Which tasks' instances need an end event, set by _check_tasks
    self._ends = EndSets()
    # The acquisition-order warnings logged, so each is logged once
    self._order_warned: set = set()
    # The state of the current run, which each start() makes new; this one is
    # read before the first run
    self._run = RunState()
    # The instance a task function's generator runs, until `spawn` starts it.
    # It is kept across runs, so `spawn` still finds a generator that a task
    # function made before the current run started
    self._runs_of: "weakref.WeakKeyDictionary[Any, TaskRun]" = (
        weakref.WeakKeyDictionary()
    )
    # The environment of the current run, None before the first start()
    self._env: Optional[DynamicRealtimeEnvironment] = None
    # Called with a `ParamChange` for every accepted registry change of a run;
    # start() copies them into that run's registry
    self.on_change: List[Callable[[ParamChange], None]] = []
    # True once start() has built and started everything, so a caller can tell
    # a value refused before the run from an error inside it
    self.started = False
    # True once start() has built the run, and it stays True after close(); False
    # when the build failed, so peek() can tell a failed start from a closed run
    self._built = False
    # The random draws of the current run, made by each start()
    self.sampler: Optional[Sampler] = None
    # The generators' state for the run, made when the run is built; nothing
    # generates a value before that
    self.values: ValueRuntime = None  # type: ignore[assignment]
    # The functions add_process started, which explain shows as opaque nodes
    self._processes: List[Callable] = []
    # The function of a low-level model, and what puts its parameters back
    # after a run
    self._low_level: Optional[LowLevelFunction] = None
    self._restore: Callable[[], None] = lambda: None
    # What a run takes when its caller does not say, and what builds the model
    # again; from_yaml and load_context set it
    self._defaults = RunDefaults()
    # What every scope of the run reads, and the parts the run's tasks are given,
    # made by each run's build
    self._scope: Optional[LiveScope] = None
    self._parts: Optional[Parts] = None
    # Whether the current run is closed. start() reads it before it replaces the
    # run state, to close an open run first
    self._closed = True
```

#### Attributes

##### env

```python
env
```

Read-only handle to the active `DynamicRealtimeEnvironment`.

Grants raw generators access to environment primitives such as `publish_event`, `timeout`, `now`, and `start_datetime` without reaching into private builder state.

Raises:

| Type           | Description                                           |
| -------------- | ----------------------------------------------------- |
| `RuntimeError` | If accessed during the Builder Phase (before .run()). |

#### Methods:

##### add_arrival

```python
add_arrival(
    name,
    dist=None,
    *,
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
    gap=None,
    attributes=None,
    key=None,
    spawn=None,
    first_at=None,
    group=1,
    active=True,
    off_mode="drop",
    initial=0,
    max_events=None,
    vars=None,
)
```

Registers a statistical distribution defining the inter-arrival times of entities.

Each arrival starts a new entity, which `wait_for_arrival` returns. Its key, the record key of every event it causes, is the arrival name and a counter (`orders-1`, `orders-2`) unless `key` gives another.

Parameters:

| Name         | Type                                    | Description                                                                                                                                                                                                                                                                                                                                                                  | Default    |
| ------------ | --------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `name`       | `str`                                   | The internal identifier (e.g., 'orders').                                                                                                                                                                                                                                                                                                                                    | *required* |
| `dist`       | `Union[str, DistributionConfig, None]`  | The family, as for add_service, with the same parameters and the same durations. Give gap instead of it for a gap that is not a distribution.                                                                                                                                                                                                                                | `None`     |
| `rate`       | `Optional[float]`                       | Events per second, for exponential.                                                                                                                                                                                                                                                                                                                                          | `None`     |
| `mean`       | `Optional[Union[float, str]]`           | The mean, for normal, lognormal, truncated_normal and poisson, or an exponential's average gap in place of rate.                                                                                                                                                                                                                                                             | `None`     |
| `std`        | `Optional[Union[float, str]]`           | The standard deviation, for the first three (0 when not given).                                                                                                                                                                                                                                                                                                              | `None`     |
| `low`        | `Optional[Union[float, str]]`           | The lowest value, for truncated_normal, uniform and triangular.                                                                                                                                                                                                                                                                                                              | `None`     |
| `value`      | `Optional[Union[float, str]]`           | The time a constant distribution always gives.                                                                                                                                                                                                                                                                                                                               | `None`     |
| `high`       | `Optional[Union[float, str]]`           | The highest value, for uniform and triangular.                                                                                                                                                                                                                                                                                                                               | `None`     |
| `mode`       | `Optional[Union[float, str]]`           | The most likely value, for triangular.                                                                                                                                                                                                                                                                                                                                       | `None`     |
| `shape`      | `Optional[float]`                       | The shape, for gamma and weibull.                                                                                                                                                                                                                                                                                                                                            | `None`     |
| `scale`      | `Optional[Union[float, str]]`           | The scale, for gamma and weibull.                                                                                                                                                                                                                                                                                                                                            | `None`     |
| `values`     | `Optional[Sequence[Union[float, str]]]` | The values an empirical draws from, taken at load.                                                                                                                                                                                                                                                                                                                           | `None`     |
| `weights`    | `Optional[List[float]]`                 | One weight per empirical value.                                                                                                                                                                                                                                                                                                                                              | `None`     |
| `edges`      | `Optional[Sequence[Union[float, str]]]` | The bin edges of an empirical histogram.                                                                                                                                                                                                                                                                                                                                     | `None`     |
| `counts`     | `Optional[List[float]]`                 | One count per empirical histogram bin.                                                                                                                                                                                                                                                                                                                                       | `None`     |
| `p`          | `Optional[float]`                       | The chance of success on each try, for geometric.                                                                                                                                                                                                                                                                                                                            | `None`     |
| `gap`        | `Any`                                   | The time to the next arrival in place of dist, as a blueprint's gap: a number of seconds, a duration such as "5 min", an expression such as "1 + t / 4" or a generator, read at the start of each gap.                                                                                                                                                                       | `None`     |
| `attributes` | `Optional[Mapping[str, Any]]`           | The attributes each entity starts with, read in conditions as attr.<name>. Each entity gets its own copy.                                                                                                                                                                                                                                                                    | `None`     |
| `key`        | `Any`                                   | The entity's key. A function of the entity's counter, from 1, returning its key; or a value as a blueprint's key reads it: text or a number is the key itself, and a generator is read once for each entity, after vars and the attributes. An expression key is generator({"gen": "expr", "expr": "..."}). wait_for_arrival reads it too, so it needs no spawn.             | `None`     |
| `spawn`      | `Optional[str]`                         | The task each arrival starts, with the arrival's entity and the task's next instance id, as YAML's spawn key does. None leaves the arrival to an arrival_loop written by hand.                                                                                                                                                                                               | `None`     |
| `first_at`   | `Union[float, str, None]`               | The simulation time of the first arrival, in seconds or as a duration such as "5 s", which the first wait_for_arrival waits for in place of a gap. The gaps after it come from the distribution. A time already past arrives at once.                                                                                                                                        | `None`     |
| `group`      | `Any`                                   | How many entities one arrival starts, with spawn: a whole number, an expression such as "int(t / 5)" or a generator, read at each arrival after the gap. 0 or less starts nobody and takes no key number.                                                                                                                                                                    | `1`        |
| `active`     | `bool`                                  | False starts the source off, with spawn. A task's activate turns it on.                                                                                                                                                                                                                                                                                                      | `True`     |
| `off_mode`   | `str`                                   | With spawn, "drop" (the default): an arrival that falls while the source is off starts nobody. "restart": turning the source off drops the pending arrival, and turning it on starts a whole new gap.                                                                                                                                                                        | `'drop'`   |
| `initial`    | `int`                                   | With spawn, how many entities exist, in creation order, when the run starts, before any gap passes.                                                                                                                                                                                                                                                                          | `0`        |
| `max_events` | `Any`                                   | With spawn, how many times the arrival starts its task, in all, as a blueprint's max_events: a whole number of 0 or more, an expression such as "int(t / 5)" or a generator, read when the source starts. The arrival stops after the last, and its last start draws no further gap.                                                                                         | `None`     |
| `vars`       | `Optional[Mapping[str, Any]]`           | Named values read once for each entity, before its attributes and key, as a blueprint's arrival vars. Each is a constant or a generator such as generator({"gen": "boolean", "p": 0.1}); a plain mapping with gen is refused. A name is one an expression can read and does not already use. An attribute and the key read them with generator({"gen": "var", "name": ...}). | `None`     |

Returns:

| Name                | Type                | Description                               |
| ------------------- | ------------------- | ----------------------------------------- |
| `SimulationContext` | `SimulationContext` | The current instance for method chaining. |

Raises:

| Type         | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| ------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ValueError` | If the family is unknown, or a parameter is missing, out of range or not one the family takes, or both or neither of dist and gap are given, or gap is a negative number or neither a number, an expression nor a generator, or first_at is below 0 or is neither seconds nor a duration, or off_mode, active, group, initial, max_events or vars is malformed, or group, active, off_mode, initial or max_events is given with no spawn, or gap, group or max_events is an expression that reads the entity, or a vars name is not one an expression can read. A spawn naming no task is refused when the run starts. |

Source code in `src/desflow/builder/context.py`

```python
def add_arrival(
    self,
    name: str,
    dist: Union[str, DistributionConfig, None] = None,
    *,
    rate: Optional[float] = None,
    mean: Optional[Union[float, str]] = None,
    std: Optional[Union[float, str]] = None,
    low: Optional[Union[float, str]] = None,
    value: Optional[Union[float, str]] = None,
    high: Optional[Union[float, str]] = None,
    mode: Optional[Union[float, str]] = None,
    shape: Optional[float] = None,
    scale: Optional[Union[float, str]] = None,
    values: Optional[Sequence[Union[float, str]]] = None,
    weights: Optional[List[float]] = None,
    edges: Optional[Sequence[Union[float, str]]] = None,
    counts: Optional[List[float]] = None,
    p: Optional[float] = None,
    gap: Any = None,
    attributes: Optional[Mapping[str, Any]] = None,
    key: Any = None,
    spawn: Optional[str] = None,
    first_at: Union[float, str, None] = None,
    group: Any = 1,
    active: bool = True,
    off_mode: str = "drop",
    initial: int = 0,
    max_events: Any = None,
    vars: Optional[Mapping[str, Any]] = None,
) -> "SimulationContext":
    """
    Registers a statistical distribution defining the inter-arrival times of entities.

    Each arrival starts a new entity, which `wait_for_arrival` returns. Its key,
    the record key of every event it causes, is the arrival name and a counter
    (`orders-1`, `orders-2`) unless `key` gives another.

    Args:
        name: The internal identifier (e.g., 'orders').
        dist: The family, as for `add_service`, with the same parameters and the
            same durations. Give `gap` instead of it for a gap that is not a
            distribution.
        rate: Events per second, for exponential.
        mean: The mean, for normal, lognormal, truncated_normal and poisson,
            or an exponential's average gap in place of `rate`.
        std: The standard deviation, for the first three (0 when not given).
        low: The lowest value, for truncated_normal, uniform and triangular.
        value: The time a constant distribution always gives.
        high: The highest value, for uniform and triangular.
        mode: The most likely value, for triangular.
        shape: The shape, for gamma and weibull.
        scale: The scale, for gamma and weibull.
        values: The values an empirical draws from, taken at load.
        weights: One weight per empirical value.
        edges: The bin edges of an empirical histogram.
        counts: One count per empirical histogram bin.
        p: The chance of success on each try, for geometric.
        gap: The time to the next arrival in place of `dist`, as a blueprint's
            `gap`: a number of seconds, a duration such as `"5 min"`, an
            expression such as `"1 + t / 4"` or a generator, read at the start
            of each gap.
        attributes: The attributes each entity starts with, read in conditions
            as `attr.<name>`. Each entity gets its own copy.
        key: The entity's key. A function of the entity's counter, from 1, returning
            its key; or a value as a blueprint's `key` reads it: text or a number
            is the key itself, and a generator is read once for each entity, after
            `vars` and the attributes. An expression key is
            `generator({"gen": "expr", "expr": "..."})`. `wait_for_arrival` reads
            it too, so it needs no `spawn`.
        spawn: The task each arrival starts, with the arrival's entity and the
            task's next instance id, as YAML's `spawn` key does. None leaves
            the arrival to an `arrival_loop` written by hand.
        first_at: The simulation time of the first arrival, in seconds or as a
            duration such as `"5 s"`, which the first
            `wait_for_arrival` waits for in place of a gap. The gaps after it
            come from the distribution. A time already past arrives at once.
        group: How many entities one arrival starts, with `spawn`: a whole number,
            an expression such as `"int(t / 5)"` or a generator, read at each
            arrival after the gap. 0 or less starts nobody and takes no key
            number.
        active: False starts the source off, with `spawn`. A task's `activate`
            turns it on.
        off_mode: With `spawn`, `"drop"` (the default): an arrival that falls
            while the source is off starts nobody. `"restart"`: turning the
            source off drops the pending arrival, and turning it on starts a
            whole new gap.
        initial: With `spawn`, how many entities exist, in creation order, when
            the run starts, before any gap passes.
        max_events: With `spawn`, how many times the arrival starts its task, in
            all, as a blueprint's `max_events`: a whole number of 0 or more, an
            expression such as `"int(t / 5)"` or a generator, read when the
            source starts. The arrival stops after the last, and its last start
            draws no further gap.
        vars: Named values read once for each entity, before its attributes and
            key, as a blueprint's arrival `vars`. Each is a constant or a
            generator such as `generator({"gen": "boolean", "p": 0.1})`; a plain
            mapping with `gen` is refused. A name is one an expression can read
            and does not already use. An attribute and the `key` read them with
            `generator({"gen": "var", "name": ...})`.

    Returns:
        SimulationContext: The current instance for method chaining.

    Raises:
        ValueError: If the family is unknown, or a parameter is missing, out of
            range or not one the family takes, or both or neither of `dist` and
            `gap` are given, or `gap` is a negative number or neither a number,
            an expression nor a generator, or `first_at` is below 0 or is neither
            seconds nor a duration, or `off_mode`, `active`, `group`, `initial`, `max_events` or
            `vars` is malformed, or `group`, `active`, `off_mode`, `initial` or
            `max_events` is given with no `spawn`, or `gap`, `group` or
            `max_events` is an expression that reads the entity, or a `vars`
            name is not one an expression can read. A `spawn` naming no task is
            refused when the run starts.
    """
    self._arrivals.add_arrival(
        self._bind_values,
        name,
        dist,
        rate=rate,
        mean=mean,
        std=std,
        low=low,
        value=value,
        high=high,
        mode=mode,
        shape=shape,
        scale=scale,
        values=values,
        weights=weights,
        edges=edges,
        counts=counts,
        p=p,
        gap=gap,
        attributes=attributes,
        key=key,
        spawn=spawn,
        first_at=first_at,
        group=group,
        active=active,
        off_mode=off_mode,
        initial=initial,
        max_events=max_events,
        vars=vars,
    )
    self._add_arrival_loop(name, spawn)
    return self
```

##### add_arrival_replay

```python
add_arrival_replay(
    name,
    source=None,
    *,
    time="time",
    unit="s",
    fields="all",
    on_invalid="error",
    filesystem=None,
    query=None,
    dsn=None,
    fraction=1.0,
    on_end="stop",
    dist=None,
    stream=None,
    attributes=None,
    key=None,
    spawn=None,
    active=True,
    off_mode="drop",
    vars=None,
)
```

Registers an arrival taken from recorded rows instead of a distribution.

Each row becomes one arrival at its recorded time, in the order given, and its fields become the entity's attributes. `wait_for_arrival(name)` returns the wait for the next row, so an arrival loop is written as for any other arrival. Rows at equal times arrive at that time in their order; rows at or after `until` never arrive; after the last row the arrival stops, with one INFO line, unless `on_end` says otherwise. The rows are read and checked when the run starts. The replications of one study read a query and a file on object storage once, so they replay the same rows.

Parameters:

| Name         | Type                                                  | Description                                                                                                                                                                                                                          | Default    |
| ------------ | ----------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ---------- |
| `name`       | `str`                                                 | The arrival's name.                                                                                                                                                                                                                  | *required* |
| `source`     | `Union[str, Path, Iterable[Mapping[str, Any]], None]` | A CSV or Parquet file (Parquet needs the parquet extra), or an iterable of mappings. An iterator is read into a list when it is added, so every run replays its rows. None with query.                                               | `None`     |
| `time`       | `str`                                                 | The column of each row's time.                                                                                                                                                                                                       | `'time'`   |
| `unit`       | `str`                                                 | ms, s, min or h from the start of the run, or timestamp for a date and time, which arrives when the run's records carry that time: logical_start_time is simulation time 0, whatever the initial_time.                               | `'s'`      |
| `fields`     | `Union[str, List[str]]`                               | The columns each entity carries, or all.                                                                                                                                                                                             | `'all'`    |
| `on_invalid` | `str`                                                 | error refuses a row with no valid time; skip leaves it out with a warning.                                                                                                                                                           | `'error'`  |
| `filesystem` | `Any`                                                 | Where the file is when it is not on the local disk: a PyArrow FileSystem or a mapping with a type, as ParquetStorageEgress takes it. It needs the parquet extra.                                                                     | `None`     |
| `query`      | `Optional[str]`                                       | A PostgreSQL query that gives the rows, in place of source. It needs the postgres extra and an ORDER BY on the time column.                                                                                                          | `None`     |
| `dsn`        | `Optional[str]`                                       | The connection string of the query's database.                                                                                                                                                                                       | `None`     |
| `fraction`   | `float`                                               | The probability with which each row is kept, above 0 and at most 1. It draws from a random sequence of its own.                                                                                                                      | `1.0`      |
| `on_end`     | `str`                                                 | What follows the last row. stop ends the arrival. loop starts the rows again, later by the time from the first row to the last plus the mean gap between two rows. switch goes on from the time of the last row with dist or stream. | `'stop'`   |
| `dist`       | `Union[str, Mapping[str, Any], None]`                 | The distribution of the gaps after a switch: a family with no parameters to give, or a mapping such as {"dist": "exponential", "rate": 2}.                                                                                           | `None`     |
| `stream`     | `Optional[Mapping[str, Any]]`                         | The stream that follows a switch: a mapping of the fields, time, max_lateness and on_late of add_arrival_stream, which may be empty. A message that comes before the last row waits.                                                 | `None`     |
| `attributes` | `Optional[Mapping[str, Any]]`                         | Attributes every entity starts with; a row's fields of the same name replace them.                                                                                                                                                   | `None`     |
| `key`        | `Any`                                                 | The entity's key, in every form add_arrival takes: a function of the entity's counter, from 1, or a value as a blueprint's key reads it.                                                                                             | `None`     |
| `spawn`      | `Optional[str]`                                       | The task each row starts, as for add_arrival.                                                                                                                                                                                        | `None`     |
| `active`     | `bool`                                                | False starts the source off, as for add_arrival.                                                                                                                                                                                     | `True`     |
| `off_mode`   | `str`                                                 | "drop" or "restart", as for add_arrival.                                                                                                                                                                                             | `'drop'`   |
| `vars`       | `Optional[Mapping[str, Any]]`                         | Named values read once for each entity, before its attributes and key, as for add_arrival.                                                                                                                                           | `None`     |

Returns:

| Name                | Type                | Description                               |
| ------------------- | ------------------- | ----------------------------------------- |
| `SimulationContext` | `SimulationContext` | The current instance for method chaining. |

Raises:

| Type         | Description                                                                                                                                                                                                                                                         |
| ------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ValueError` | If unit, on_invalid or on_end is unknown, fields is a string other than all, fraction is out of range, there is not exactly one source, switch has no dist or stream, or vars is refused as for add_arrival. A spawn naming no task is refused when the run starts. |

Source code in `src/desflow/builder/context.py`

```python
def add_arrival_replay(
    self,
    name: str,
    source: Union[str, Path, Iterable[Mapping[str, Any]], None] = None,
    *,
    time: str = "time",
    unit: str = "s",
    fields: Union[str, List[str]] = "all",
    on_invalid: str = "error",
    filesystem: Any = None,
    query: Optional[str] = None,
    dsn: Optional[str] = None,
    fraction: float = 1.0,
    on_end: str = "stop",
    dist: Union[str, Mapping[str, Any], None] = None,
    stream: Optional[Mapping[str, Any]] = None,
    attributes: Optional[Mapping[str, Any]] = None,
    key: Any = None,
    spawn: Optional[str] = None,
    active: bool = True,
    off_mode: str = "drop",
    vars: Optional[Mapping[str, Any]] = None,
) -> "SimulationContext":
    """
    Registers an arrival taken from recorded rows instead of a distribution.

    Each row becomes one arrival at its recorded time, in the order given, and
    its fields become the entity's attributes. `wait_for_arrival(name)` returns
    the wait for the next row, so an arrival loop is written as for any other
    arrival. Rows at equal times arrive at that time in their order; rows at or
    after `until` never arrive; after the last row the arrival stops, with one
    INFO line, unless `on_end` says otherwise. The rows are read and checked when
    the run starts. The replications of one study read a query and a file on
    object storage once, so they replay the same rows.

    Args:
        name: The arrival's name.
        source: A CSV or Parquet file (Parquet needs the `parquet` extra), or
            an iterable of mappings. An iterator is read into a list when it is
            added, so every run replays its rows. None with `query`.
        time: The column of each row's time.
        unit: `ms`, `s`, `min` or `h` from the start of the run, or `timestamp`
            for a date and time, which arrives when the run's records carry
            that time: `logical_start_time` is simulation time 0, whatever
            the `initial_time`.
        fields: The columns each entity carries, or `all`.
        on_invalid: `error` refuses a row with no valid time; `skip` leaves it
            out with a warning.
        filesystem: Where the file is when it is not on the local disk: a PyArrow
            `FileSystem` or a mapping with a `type`, as `ParquetStorageEgress`
            takes it. It needs the `parquet` extra.
        query: A PostgreSQL query that gives the rows, in place of `source`. It
            needs the `postgres` extra and an `ORDER BY` on the time column.
        dsn: The connection string of the query's database.
        fraction: The probability with which each row is kept, above 0 and at
            most 1. It draws from a random sequence of its own.
        on_end: What follows the last row. `stop` ends the arrival. `loop` starts
            the rows again, later by the time from the first row to the last plus
            the mean gap between two rows. `switch` goes on from the time of the
            last row with `dist` or `stream`.
        dist: The distribution of the gaps after a `switch`: a family with no
            parameters to give, or a mapping such as
            `{"dist": "exponential", "rate": 2}`.
        stream: The stream that follows a `switch`: a mapping of the `fields`,
            `time`, `max_lateness` and `on_late` of `add_arrival_stream`, which may
            be empty. A message that comes before the last row waits.
        attributes: Attributes every entity starts with; a row's fields of the
            same name replace them.
        key: The entity's key, in every form `add_arrival` takes: a function of
            the entity's counter, from 1, or a value as a blueprint's `key`
            reads it.
        spawn: The task each row starts, as for `add_arrival`.
        active: False starts the source off, as for `add_arrival`.
        off_mode: `"drop"` or `"restart"`, as for `add_arrival`.
        vars: Named values read once for each entity, before its attributes and
            key, as for `add_arrival`.

    Returns:
        SimulationContext: The current instance for method chaining.

    Raises:
        ValueError: If `unit`, `on_invalid` or `on_end` is unknown, `fields` is a
            string other than `all`, `fraction` is out of range, there is not
            exactly one source, `switch` has no `dist` or `stream`, or `vars` is
            refused as for `add_arrival`. A `spawn` naming no task is refused when
            the run starts.
    """
    self._arrivals.add_arrival_replay(
        self._bind_values,
        name,
        source,
        time=time,
        unit=unit,
        fields=fields,
        on_invalid=on_invalid,
        filesystem=filesystem,
        query=query,
        dsn=dsn,
        fraction=fraction,
        on_end=on_end,
        dist=dist,
        stream=stream,
        attributes=attributes,
        key=key,
        spawn=spawn,
        active=active,
        off_mode=off_mode,
        vars=vars,
    )
    self._add_arrival_loop(name, spawn)
    return self
```

##### add_arrival_stream

```python
add_arrival_stream(
    name,
    *,
    fields="all",
    time=None,
    max_lateness=0,
    on_late="keep",
    attributes=None,
    key=None,
    spawn=None,
    active=True,
    off_mode="drop",
    vars=None,
)
```

Registers an arrival whose entities the messages of an ingress connector start.

Add the connector with `add_ingress` and give it `arrival=name`, such as `KafkaIngress(topic, servers, arrival="orders")`. Each message then starts one entity at the simulation time at which it is read, at most 0.1 simulation seconds after it came, and its fields become the entity's attributes. The run needs a `factor` above 0 or a `go_live_at`; before `go_live_at` the messages wait. A run with no `until` goes on until it is stopped.

A run without its ingress, such as a replication or `desflow run --sample`, starts none of these entities and logs one warning.

Parameters:

| Name           | Type                          | Description                                                                                                                     | Default    |
| -------------- | ----------------------------- | ------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `name`         | `str`                         | The arrival's name.                                                                                                             | *required* |
| `fields`       | `Union[str, List[str]]`       | The fields each entity carries, or all. A message that lacks one is skipped with a warning.                                     | `'all'`    |
| `time`         | `Optional[str]`               | The field with the message's date and time. A message with none, or one that is not a date and time, is skipped with a warning. | `None`     |
| `max_lateness` | `Union[float, str]`           | How many seconds a message may be older than the simulation clock before it is late; needs time.                                | `0`        |
| `on_late`      | `str`                         | keep starts an entity for a late message too, and drop leaves it out and counts it; needs time.                                 | `'keep'`   |
| `attributes`   | `Optional[Mapping[str, Any]]` | Attributes every entity starts with; a message's fields of the same name replace them.                                          | `None`     |
| `key`          | `Any`                         | The entity's key, in every form add_arrival takes. A message whose key an entity that is still in the model has starts nobody.  | `None`     |
| `spawn`        | `Optional[str]`               | The task each message starts, as for add_arrival.                                                                               | `None`     |
| `active`       | `bool`                        | False starts the source off, as for add_arrival. A message that comes while it is off starts nobody.                            | `True`     |
| `off_mode`     | `str`                         | "drop" or "restart", as for add_arrival.                                                                                        | `'drop'`   |
| `vars`         | `Optional[Mapping[str, Any]]` | Named values read once for each entity, before its attributes and key, as for add_arrival.                                      | `None`     |

Returns:

| Name                | Type                | Description                               |
| ------------------- | ------------------- | ----------------------------------------- |
| `SimulationContext` | `SimulationContext` | The current instance for method chaining. |

Raises:

| Type         | Description                                                                                                                                                                                                                                               |
| ------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ValueError` | If fields is a string other than all, on_late is unknown, max_lateness or on_late is given with no time, or vars is refused as for add_arrival. A stream with no connector, and a connector whose arrival has no stream, are refused when the run starts. |

Source code in `src/desflow/builder/context.py`

```python
def add_arrival_stream(
    self,
    name: str,
    *,
    fields: Union[str, List[str]] = "all",
    time: Optional[str] = None,
    max_lateness: Union[float, str] = 0,
    on_late: str = "keep",
    attributes: Optional[Mapping[str, Any]] = None,
    key: Any = None,
    spawn: Optional[str] = None,
    active: bool = True,
    off_mode: str = "drop",
    vars: Optional[Mapping[str, Any]] = None,
) -> "SimulationContext":
    """
    Registers an arrival whose entities the messages of an ingress connector start.

    Add the connector with `add_ingress` and give it `arrival=name`, such as
    `KafkaIngress(topic, servers, arrival="orders")`. Each message then starts one
    entity at the simulation time at which it is read, at most 0.1 simulation
    seconds after it came, and its fields become the entity's attributes. The run
    needs a `factor` above 0 or a `go_live_at`; before `go_live_at` the messages
    wait. A run with no `until` goes on until it is stopped.

    A run without its ingress, such as a replication or `desflow run --sample`,
    starts none of these entities and logs one warning.

    Args:
        name: The arrival's name.
        fields: The fields each entity carries, or `all`. A message that lacks one
            is skipped with a warning.
        time: The field with the message's date and time. A message with none, or
            one that is not a date and time, is skipped with a warning.
        max_lateness: How many seconds a message may be older than the simulation
            clock before it is late; needs `time`.
        on_late: `keep` starts an entity for a late message too, and `drop` leaves
            it out and counts it; needs `time`.
        attributes: Attributes every entity starts with; a message's fields of the
            same name replace them.
        key: The entity's key, in every form `add_arrival` takes. A message whose
            key an entity that is still in the model has starts nobody.
        spawn: The task each message starts, as for `add_arrival`.
        active: False starts the source off, as for `add_arrival`. A message that
            comes while it is off starts nobody.
        off_mode: `"drop"` or `"restart"`, as for `add_arrival`.
        vars: Named values read once for each entity, before its attributes and
            key, as for `add_arrival`.

    Returns:
        SimulationContext: The current instance for method chaining.

    Raises:
        ValueError: If `fields` is a string other than `all`, `on_late` is
            unknown, `max_lateness` or `on_late` is given with no `time`, or `vars`
            is refused as for `add_arrival`. A stream with no connector, and a
            connector whose `arrival` has no stream, are refused when the run
            starts.
    """
    self._arrivals.add_arrival_stream(
        self._bind_values,
        name,
        fields=fields,
        time=time,
        max_lateness=max_lateness,
        on_late=on_late,
        attributes=attributes,
        key=key,
        spawn=spawn,
        active=active,
        off_mode=off_mode,
        vars=vars,
    )
    self._add_arrival_loop(name, spawn)
    return self
```

##### add_breakdown

```python
add_breakdown(
    resource,
    time_to_failure,
    repair,
    work="interrupt",
    clock="calendar",
)
```

Makes a resource break down at random and be repaired.

After each repair, or the start, the time to the next failure is drawn. The `calendar` clock counts it from then, busy or idle. The `busy` clock counts it only while the resource holds a unit, so an idle resource does not wear out. While the resource is down its capacity is 0, its `current_cap` keeps the planned value, and a change to it during the repair sets the capacity the resource returns to. Each failure and repair publishes an event keyed by the resource's name, `{"status": "down", "reason": "failure"}` and `{"status": "repaired", ...}`. The two distributions are registry paths, `<sim_id>.breakdown.<resource>.time_to_failure` and `.repair`.

Parameters:

| Name              | Type                                           | Description                                                                                                                                                                                        | Default       |
| ----------------- | ---------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------- |
| `resource`        | `str`                                          | The resource's name.                                                                                                                                                                               | *required*    |
| `time_to_failure` | `Union[DistributionConfig, Mapping[str, Any]]` | A DistributionConfig, such as DistributionConfig("weibull", shape=1.5, scale="1 hour"), or a mapping of its settings, whose time-valued parameters take seconds or a duration, as for add_service. | *required*    |
| `repair`          | `Union[DistributionConfig, Mapping[str, Any]]` | Another, such as DistributionConfig("exponential", rate=0.01), with the same durations.                                                                                                            | *required*    |
| `work`            | `str`                                          | interrupt (the default) interrupts the tasks being served, which follow their on_interrupt; finish lets them finish.                                                                               | `'interrupt'` |
| `clock`           | `str`                                          | calendar (the default) or busy, the time the time to failure counts.                                                                                                                               | `'calendar'`  |

Returns:

| Name                | Type                | Description                               |
| ------------------- | ------------------- | ----------------------------------------- |
| `SimulationContext` | `SimulationContext` | The current instance for method chaining. |

Raises:

| Type         | Description                                                                                            |
| ------------ | ------------------------------------------------------------------------------------------------------ |
| `ValueError` | If a distribution, work or clock is invalid, or the time to failure and the repair both always give 0. |

Source code in `src/desflow/builder/context.py`

```python
def add_breakdown(
    self,
    resource: str,
    time_to_failure: Union[DistributionConfig, Mapping[str, Any]],
    repair: Union[DistributionConfig, Mapping[str, Any]],
    work: str = "interrupt",
    clock: str = "calendar",
) -> "SimulationContext":
    """
    Makes a resource break down at random and be repaired.

    After each repair, or the start, the time to the next failure is drawn. The
    `calendar` clock counts it from then, busy or idle. The `busy` clock counts
    it only while the resource holds a unit, so an idle resource does not wear out.
    While the resource is down its capacity is 0, its `current_cap` keeps the
    planned value, and a change to it during the repair sets the capacity the
    resource returns to.
    Each failure and repair publishes an event keyed by the resource's name,
    `{"status": "down", "reason": "failure"}` and `{"status": "repaired", ...}`.
    The two distributions are registry paths,
    `<sim_id>.breakdown.<resource>.time_to_failure` and `.repair`.

    Args:
        resource: The resource's name.
        time_to_failure: A `DistributionConfig`, such as
            `DistributionConfig("weibull", shape=1.5, scale="1 hour")`, or a mapping
            of its settings, whose
            time-valued parameters take seconds or a duration, as for
            `add_service`.
        repair: Another, such as `DistributionConfig("exponential", rate=0.01)`,
            with the same durations.
        work: `interrupt` (the default) interrupts the tasks being served, which
            follow their `on_interrupt`; `finish` lets them finish.
        clock: `calendar` (the default) or `busy`, the time the time to failure
            counts.

    Returns:
        SimulationContext: The current instance for method chaining.

    Raises:
        ValueError: If a distribution, `work` or `clock` is invalid, or the time
            to failure and the repair both always give 0.
    """
    config = BreakdownConfig(
        time_to_failure=distribution_of(time_to_failure),
        repair=distribution_of(repair),
        work=work,
        clock=clock,
    )
    check_breakdown_advances(
        config.time_to_failure, config.repair, f"resource '{resource}' breakdown"
    )
    self._holders.breakdowns_config[resource] = config
    return self
```

##### add_container

```python
add_container(
    name,
    current_cap=None,
    max_cap=None,
    level=0.0,
    type=None,
    get_queue=None,
    put_queue=None,
    family=False,
    members=None,
)
```

Registers a container: an amount that tasks take from and add to, such as stock.

`current_cap` is the capacity, the largest level, as for a resource. The level starts at `level` and has a live registry path of its own, `<sim_id>.containers.<name>.level`, so a scenario or an ingress message can set it during the run, such as a restock. Models that used `current_cap` as a level, such as wear, use `level` instead.

A container with no `current_cap` has no limit, and `max_cap` defaults to `current_cap`. Use `math.inf` or `float("inf")` for no limit.

Parameters:

| Name          | Type                                         | Description                                                                                                                                                                                                                                                                                                                                                        | Default    |
| ------------- | -------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ---------- |
| `name`        | `str`                                        | The internal identifier (e.g., 'stock').                                                                                                                                                                                                                                                                                                                           | *required* |
| `current_cap` | `Union[float, str, None]`                    | The capacity at simulation start. None, the default, is no limit, or max_cap when that is given.                                                                                                                                                                                                                                                                   | `None`     |
| `max_cap`     | `Union[float, str, None]`                    | The largest capacity a live update can set. None, the default, is current_cap.                                                                                                                                                                                                                                                                                     | `None`     |
| `level`       | `Union[float, str]`                          | The amount held at simulation start. Defaults to 0.                                                                                                                                                                                                                                                                                                                | `0.0`      |
| `type`        | `Optional[Type[ContainerBase]]`              | A subclass of ContainerBase to build the container from, such as one that overrides \_do_get. Defaults to ContainerBase.                                                                                                                                                                                                                                           | `None`     |
| `get_queue`   | `Union[QueueOrder, Mapping[str, Any], None]` | A QueueOrder(rank="<expression>", ties="fifo" or "lifo") that ranks the waiting gets, lowest first, in place of first in, first out. The expression is read once as each get is made, in the scope of the task that makes it, and ties orders equal ranks. A get at the head that cannot be met holds back the gets behind it, as in SimPy. Not allowed with type. | `None`     |
| `put_queue`   | `Union[QueueOrder, Mapping[str, Any], None]` | As get_queue, for the waiting puts.                                                                                                                                                                                                                                                                                                                                | `None`     |
| `family`      | `bool`                                       | When True, the entry is a family of containers, as for add_resource. current_cap, max_cap and level may then be text, read once when the member is made.                                                                                                                                                                                                           | `False`    |
| `members`     | `Any`                                        | With family, how many members exist when the run starts, as for add_resource.                                                                                                                                                                                                                                                                                      | `None`     |

Returns:

| Name                | Type                | Description                               |
| ------------------- | ------------------- | ----------------------------------------- |
| `SimulationContext` | `SimulationContext` | The current instance for method chaining. |

Raises:

| Type         | Description                                                                                                                                                                                            |
| ------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `ValueError` | If family is not set and members is given, a store already has this name, type is not a subclass of ContainerBase, or get_queue or put_queue is malformed, reads what it cannot or is given with type. |

Source code in `src/desflow/builder/context.py`

```python
def add_container(
    self,
    name: str,
    current_cap: Union[float, str, None] = None,
    max_cap: Union[float, str, None] = None,
    level: Union[float, str] = 0.0,
    type: Optional[Type[ContainerBase]] = None,
    get_queue: Union[kinds.QueueOrder, Mapping[str, Any], None] = None,
    put_queue: Union[kinds.QueueOrder, Mapping[str, Any], None] = None,
    family: bool = False,
    members: Any = None,
) -> "SimulationContext":
    """
    Registers a container: an amount that tasks take from and add to, such as stock.

    `current_cap` is the capacity, the largest level, as for a resource. The
    level starts at `level` and has a live registry path of its own,
    `<sim_id>.containers.<name>.level`, so a scenario or an ingress message can
    set it during the run, such as a restock. Models that used `current_cap` as a
    level, such as wear, use `level` instead.

    A container with no `current_cap` has no limit, and `max_cap` defaults to
    `current_cap`. Use `math.inf` or `float("inf")` for no limit.

    Args:
        name: The internal identifier (e.g., 'stock').
        current_cap: The capacity at simulation start. None, the default, is no
            limit, or `max_cap` when that is given.
        max_cap: The largest capacity a live update can set. None, the default,
            is `current_cap`.
        level: The amount held at simulation start. Defaults to 0.
        type: A subclass of `ContainerBase` to build the container from, such as
            one that overrides `_do_get`. Defaults to `ContainerBase`.
        get_queue: A `QueueOrder(rank="<expression>", ties="fifo" or "lifo")`
            that ranks the waiting gets, lowest first, in place of first in, first
            out. The expression is read once as each get is made, in the scope of
            the task that makes it, and `ties` orders equal ranks. A get at the
            head that cannot be met holds back the gets behind it, as in SimPy.
            Not allowed with `type`.
        put_queue: As `get_queue`, for the waiting puts.
        family: When True, the entry is a family of containers, as for
            `add_resource`. `current_cap`, `max_cap` and `level` may then be text,
            read once when the member is made.
        members: With `family`, how many members exist when the run starts, as
            for `add_resource`.

    Returns:
        SimulationContext: The current instance for method chaining.

    Raises:
        ValueError: If `family` is not set and `members` is given, a store already has this name, `type` is not a
            subclass of `ContainerBase`, or `get_queue` or `put_queue` is
            malformed, reads what it cannot or is given with `type`.
    """
    self._families.check_name("container", name)
    if name in self._holders.stores_config:
        raise ValueError(f"'{name}' is already a store")
    (cap, top, start), texts = _family_fields(
        "container",
        name,
        family,
        members,
        current_cap=current_cap,
        max_cap=max_cap,
        level=level,
    )
    check_container_type(type)
    for field, value in (("current_cap", cap), ("max_cap", top)):
        check_capacity("container", name, field, value, whole=False)
    check_level(name, start, cap if cap is not None else top)
    config = ContainerConfig(
        current_cap=_within_max("container", name, cap, top),
        max_cap=top,
        level=start,
    )
    self._set_holder_ranks("container", name, get_queue, put_queue, type)
    self._holders.declare_container(name, config, type)
    self._families.declare("container", name, family, members, texts, start=start)
    return self
```

##### add_decision

```python
add_decision(name, source)
```

Adds what answers the decisions of the tasks with `decide=Decide(from_=name, ...)`.

Parameters:

| Name     | Type  | Description                                                                                                                                                                               | Default    |
| -------- | ----- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `name`   | `str` | The name tasks use in from.                                                                                                                                                               | *required* |
| `source` | `Any` | A KafkaDecisions, which asks a program over two topics, a PythonDecisions, which calls a function, a DecisionLog, which repeats an earlier run, or an object of a BaseDecisions subclass. | *required* |

Returns:

| Name                | Type                | Description                               |
| ------------------- | ------------------- | ----------------------------------------- |
| `SimulationContext` | `SimulationContext` | The current instance for method chaining. |

Raises:

| Type         | Description                                       |
| ------------ | ------------------------------------------------- |
| `ValueError` | If the name is taken, or source is none of these. |

Source code in `src/desflow/builder/context.py`

```python
def add_decision(self, name: str, source: Any) -> "SimulationContext":
    """
    Adds what answers the decisions of the tasks with `decide=Decide(from_=name, ...)`.

    Args:
        name: The name tasks use in `from`.
        source: A `KafkaDecisions`, which asks a program over two topics, a
            `PythonDecisions`, which calls a function, a `DecisionLog`, which
            repeats an earlier run, or an object of a `BaseDecisions` subclass.

    Returns:
        SimulationContext: The current instance for method chaining.

    Raises:
        ValueError: If the name is taken, or `source` is none of these.
    """
    if name in self._sinks.decisions:
        raise ValueError(f"decisions called '{name}' already exist")
    if not isinstance(source, (BaseDecisions, DecisionLog)):
        raise ValueError(
            "a source of decisions is a KafkaDecisions, a PythonDecisions, a "
            f"DecisionLog or a BaseDecisions subclass, got {source!r}"
        )
    self._sinks.decisions[name] = source
    return self
```

##### add_egress

```python
add_egress(
    provider,
    when=None,
    batch_size=None,
    flush_interval=None,
    envelope=True,
    faults=None,
    name=None,
)
```

Adds a sink, which receives the records of the run.

Every registered provider receives every record, so attaching a stream sink and a lake sink writes the same dataset to both in one pass. Pass `when` to send only some records to a provider, which reads the same way as the `path_router` that `ParquetStorageEgress` already accepts.

Parameters:

| Name             | Type                                       | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  | Default    |
| ---------------- | ------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ---------- |
| `provider`       | `Any`                                      | An initialized connector subclassing BaseEgress (e.g., KafkaEgress or ParquetStorageEgress).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 | *required* |
| `when`           | `Union[Callable[[dict], bool], str, None]` | Optional predicate taking one record and returning True to send it to this provider. None sends every record, which is the usual case. "events" sends the events and "telemetry" the telemetry. "labels" makes it a labels sink: it receives the ground-truth records (env.publish_label) and nothing else, and no other sink receives them. "trace" makes it a trace sink: it receives the event trace that with_stats(trace=True) switches on, and nothing else, and no other sink receives it. A run with a trace sink and no with_stats(trace=True) is refused, as YAML refuses it at load.                                                                                                              | `None`     |
| `batch_size`     | `Optional[int]`                            | Records this provider buffers before flushing. None uses the context default from with_batching. A stream sink wants a small value to keep latency down; a file or lake sink wants a large one, because the batch is the file and, for Iceberg, the commit.                                                                                                                                                                                                                                                                                                                                                                                                                                                  | `None`     |
| `flush_interval` | `Optional[float]`                          | Simulation seconds this provider waits before forcing a flush. None uses the context default. Ignored when factor is 0, because simulation time is then detached from the wall clock.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        | `None`     |
| `envelope`       | `bool`                                     | False makes this a plain-output provider. It receives no telemetry record and no queued or started record, and it writes each event's value without the record around it. A Kafka sink sends a null value as a tombstone, a message with the record's key and a null value, and sends any other value that is not a mapping as JSON. A Redis sink sends a value that is not a mapping as JSON, null included. A storage, Iceberg or PostgreSQL sink skips it, with one warning. Ground-truth records are not affected. Defaults to True. With the envelope on, a null value stays in the record, and a Kafka serializer whose schema has no null for value refuses it: the record is skipped with a warning. | `True`     |
| `faults`         | `Union[Faults, Mapping[str, Any], None]`   | The delivery faults of this provider, as a mapping or a Faults: drop, repeat, delay, null_field, shift_time and change_value, each with its rate from 0 to 1, and where, streams and report_interval. The other providers receive the records as they are. Each rate is the registry path \<sim_id>.faults.<name>.<fault>.rate, so it can change during a run, and each change is a ground-truth record.                                                                                                                                                                                                                                                                                                     | `None`     |
| `name`           | `Optional[str]`                            | The provider's name in the paths of its faults. None uses its position among the providers, from 0.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          | `None`     |

Returns:

| Name                | Type                | Description                               |
| ------------------- | ------------------- | ----------------------------------------- |
| `SimulationContext` | `SimulationContext` | The current instance for method chaining. |

Raises:

| Type         | Description                                                                                                                                 |
| ------------ | ------------------------------------------------------------------------------------------------------------------------------------------- |
| `ValueError` | If when is a string other than "events", "telemetry", "labels" or "trace", a fault's setting is wrong, or two providers have the same name. |

Each provider has its own buffer and its own queue of batches. A record that several providers take is stored once, and stays in memory until the last provider that holds it has written it.

Example

```python
# Same dataset to both sinks, in one run
app.add_egress(kafka).add_egress(parquet)

# Or split it: hot tail to Kafka, cold history to Parquet
app.add_egress(kafka, when=lambda r: r["timestamp"] >= hot_from)
app.add_egress(parquet, when=lambda r: r["timestamp"] < hot_from)

# Different cadences: Kafka for latency, Parquet for file size
app.add_egress(kafka, batch_size=500, flush_interval=1.0)
app.add_egress(parquet, batch_size=200_000, flush_interval=300)
```

Source code in `src/desflow/builder/context.py`

````python
def add_egress(
    self,
    provider: Any,
    when: Union[Callable[[dict], bool], str, None] = None,
    batch_size: Optional[int] = None,
    flush_interval: Optional[float] = None,
    envelope: bool = True,
    faults: Union[Faults, Mapping[str, Any], None] = None,
    name: Optional[str] = None,
) -> "SimulationContext":
    """
    Adds a sink, which receives the records of the run.

    Every registered provider receives every record, so attaching a stream sink and
    a lake sink writes the same dataset to both in one pass. Pass `when` to send
    only some records to a provider, which reads the same way as the `path_router`
    that `ParquetStorageEgress` already accepts.

    Args:
        provider: An initialized connector subclassing `BaseEgress`
            (e.g., `KafkaEgress` or `ParquetStorageEgress`).
        when: Optional predicate taking one record and returning True to send it to
            this provider. None sends every record, which is the usual case.
            `"events"` sends the events and `"telemetry"` the telemetry.
            `"labels"` makes it a labels sink: it receives the ground-truth
            records (`env.publish_label`) and nothing else, and no other sink
            receives them. `"trace"` makes it a trace sink: it receives the
            event trace that `with_stats(trace=True)` switches on, and nothing
            else, and no other sink receives it. A run with a trace sink and no
            `with_stats(trace=True)` is refused, as YAML refuses it at load.
        batch_size: Records this provider buffers before flushing. None uses the
            context default from `with_batching`. A stream sink wants a small
            value to keep latency down; a file or lake sink wants a large one,
            because the batch is the file and, for Iceberg, the commit.
        flush_interval: Simulation seconds this provider waits before forcing a
            flush. None uses the context default. Ignored when `factor` is 0,
            because simulation time is then detached from the wall clock.
        envelope: False makes this a plain-output provider. It receives no
            telemetry record and no `queued` or `started` record, and it writes
            each event's `value` without the record around it. A Kafka sink
            sends a null value as a tombstone, a message with the record's key
            and a null value, and sends any other value that is not a mapping
            as JSON. A Redis sink sends a value that is not a mapping as JSON,
            null included. A storage, Iceberg or PostgreSQL sink skips it, with
            one warning. Ground-truth records are not affected. Defaults to
            True. With the envelope on, a null value stays in the record, and a
            Kafka serializer whose schema has no null for `value` refuses it:
            the record is skipped with a warning.
        faults: The delivery faults of this provider, as a mapping or a
            `Faults`: `drop`, `repeat`, `delay`, `null_field`, `shift_time` and
            `change_value`, each with its `rate` from 0 to 1, and `where`,
            `streams` and `report_interval`. The other providers receive the
            records as they are. Each rate is the registry path
            `<sim_id>.faults.<name>.<fault>.rate`, so it can change during a
            run, and each change is a ground-truth record.
        name: The provider's name in the paths of its faults. None uses its
            position among the providers, from 0.

    Returns:
        SimulationContext: The current instance for method chaining.

    Raises:
        ValueError: If `when` is a string other than `"events"`, `"telemetry"`,
            `"labels"` or `"trace"`, a fault's setting is wrong, or two providers
            have the same name.

    Each provider has its own buffer and its own queue of batches. A record that
    several providers take is stored once, and stays in memory until the last
    provider that holds it has written it.

    Example:
        ```python
        # Same dataset to both sinks, in one run
        app.add_egress(kafka).add_egress(parquet)

        # Or split it: hot tail to Kafka, cold history to Parquet
        app.add_egress(kafka, when=lambda r: r["timestamp"] >= hot_from)
        app.add_egress(parquet, when=lambda r: r["timestamp"] < hot_from)

        # Different cadences: Kafka for latency, Parquet for file size
        app.add_egress(kafka, batch_size=500, flush_interval=1.0)
        app.add_egress(parquet, batch_size=200_000, flush_interval=300)
        ```
    """
    if isinstance(when, str):
        when = BY_STREAM.get(when, when)
    if isinstance(when, str) and when not in (LABELS, TRACE):
        raise ValueError(
            f"when takes a function, 'events', 'telemetry', '{LABELS}' or "
            f"'{TRACE}', got '{when}'"
        )
    if isinstance(when, str) and getattr(provider, "takes_visits", False):
        raise ValueError(
            f"{type(provider).__name__} sends tasks and telemetry, so it cannot be "
            f"a sink of '{when}'"
        )
    if batch_size is not None:
        batch_size = checked_count(batch_size, "egress batch_size")
    if flush_interval is not None:
        flush_interval = checked_interval(flush_interval, "egress flush_interval")
    name = self._sinks.checked_name(name)
    checked: Optional[Faults] = None
    if faults is not None:
        if isinstance(when, str) or getattr(provider, "takes_visits", False):
            raise ValueError(
                "faults act on event records, which this provider does not receive"
            )
        checked = Faults.model_validate(faults)
        for fault, settings in checked.given():
            # The place a blueprint gives a generator, so both draw the same
            place = ("egress", len(self._sinks.egress), "faults", fault)
            for key in ("seconds", "fields"):
                given = getattr(settings, key, None)
                self._bind_values(given, (*place, key), overwrite=False)
        self._sinks.faults[name] = checked
    self._sinks.names.append(name)
    self._sinks.egress.append(
        Sink(
            provider,
            predicate=None if isinstance(when, str) else when,
            batch_size=batch_size,
            flush_interval=flush_interval,
            label=when == LABELS,
            trace=when == TRACE,
            envelope=envelope,
            faults=None if checked is None else SinkFaults(name, checked),
        )
    )
    return self
````

##### add_incident

```python
add_incident(
    name,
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

Adds a fault that comes at random, lasts for a drawn time, and ends, again and again.

With a `factor` it multiplies each time drawn from its targets, which are services or arrivals. With a `value` it sets its targets, which are registry paths, and at the end each gets back the value it had. A target that a step, a message or a person changes meanwhile keeps that change. Each start and each end publishes a ground-truth record for every target, with `incident`, `phase` (`start` or `end`) and what `record` holds, to the sinks with `when="labels"`. The paths `<sim_id>.incidents.<name>.every` and `.lasts` hold the two distributions, and `.active` turns the incident off and on; off also ends one that is going on.

Parameters:

| Name      | Type                                           | Description                                                                                                                                                                                 | Default    |
| --------- | ---------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `name`    | `str`                                          | The incident's name.                                                                                                                                                                        | *required* |
| `targets` | `List[str]`                                    | What it changes, such as ["Shop.service.pay"] with a factor, or ["Shop.resources.packers.current_cap"] with a value.                                                                        | *required* |
| `every`   | `Union[DistributionConfig, Mapping[str, Any]]` | The time from the end of one, or the start of the run, to the start of the next: a DistributionConfig, such as DistributionConfig("exponential", mean="6 h"), or a mapping of its settings. | *required* |
| `lasts`   | `Union[DistributionConfig, Mapping[str, Any]]` | How long one goes on, a distribution too.                                                                                                                                                   | *required* |
| `factor`  | `Optional[float]`                              | What each time is multiplied by, above 0.                                                                                                                                                   | `None`     |
| `value`   | `Any`                                          | What each target is set to: a constant or a generator.                                                                                                                                      | `VALUE`    |
| `hits`    | `Optional[int]`                                | How many of the targets each incident takes, drawn when it starts. All of them by default.                                                                                                  | `None`     |
| `record`  | `Optional[Mapping[str, Any]]`                  | What the ground-truth records hold beside incident and phase.                                                                                                                               | `None`     |
| `active`  | `bool`                                         | False for an incident that is off until its path turns it on.                                                                                                                               | `True`     |

Returns:

| Name                | Type                | Description                               |
| ------------------- | ------------------- | ----------------------------------------- |
| `SimulationContext` | `SimulationContext` | The current instance for method chaining. |

Raises:

| Type         | Description                                                                                                                                                                                                                                       |
| ------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ValueError` | If a distribution or a setting is invalid, neither or both of factor and value are given, or both times always give 0. A target that the model does not have, that refuses the value, or that two incidents share is refused when the run starts. |

Source code in `src/desflow/builder/context.py`

```python
def add_incident(
    self,
    name: str,
    targets: List[str],
    every: Union[DistributionConfig, Mapping[str, Any]],
    lasts: Union[DistributionConfig, Mapping[str, Any]],
    factor: Optional[float] = None,
    value: Any = NotGiven.VALUE,
    hits: Optional[int] = None,
    record: Optional[Mapping[str, Any]] = None,
    active: bool = True,
) -> "SimulationContext":
    """
    Adds a fault that comes at random, lasts for a drawn time, and ends, again and
    again.

    With a `factor` it multiplies each time drawn from its targets, which are
    services or arrivals. With a `value` it sets its targets, which are registry
    paths, and at the end each gets back the value it had. A target that a step, a
    message or a person changes meanwhile keeps that change.
    Each start and each end publishes a ground-truth record for every target, with
    `incident`, `phase` (`start` or `end`) and what `record` holds, to the sinks
    with `when="labels"`. The paths `<sim_id>.incidents.<name>.every` and `.lasts`
    hold the two distributions, and `.active` turns the incident off and on; off
    also ends one that is going on.

    Args:
        name: The incident's name.
        targets: What it changes, such as `["Shop.service.pay"]` with a `factor`, or
            `["Shop.resources.packers.current_cap"]` with a `value`.
        every: The time from the end of one, or the start of the run, to the start
            of the next: a `DistributionConfig`, such as
            `DistributionConfig("exponential", mean="6 h")`, or a mapping of its
            settings.
        lasts: How long one goes on, a distribution too.
        factor: What each time is multiplied by, above 0.
        value: What each target is set to: a constant or a generator.
        hits: How many of the targets each incident takes, drawn when it starts.
            All of them by default.
        record: What the ground-truth records hold beside `incident` and `phase`.
        active: False for an incident that is off until its path turns it on.

    Returns:
        SimulationContext: The current instance for method chaining.

    Raises:
        ValueError: If a distribution or a setting is invalid, neither or both of
            `factor` and `value` are given, or both times always give 0. A target
            that the model does not have, that refuses the value, or that two
            incidents share is refused when the run starts.
    """
    place = ("incidents", name)
    for key, given in (("value", value), ("record", record)):
        self._bind_values(given, (*place, key), overwrite=False)
    self._incidents[name] = IncidentConfig(
        targets=targets,
        every=distribution_of(every),
        lasts=distribution_of(lasts),
        factor=factor,
        value=value,
        hits=hits,
        record=record,  # type: ignore[arg-type]
        active=active,
    )
    return self
```

##### add_ingress

```python
add_ingress(provider)
```

Registers an asynchronous ingress provider to listen for external mutations.

Parameters:

| Name       | Type  | Description                                                                                                                                                    | Default    |
| ---------- | ----- | -------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `provider` | `Any` | An initialized connector subclassing BaseIngress (e.g., KafkaIngress). One with an arrival starts the entities of that arrival, which add_arrival_stream adds. | *required* |

Returns:

| Name                | Type                | Description                               |
| ------------------- | ------------------- | ----------------------------------------- |
| `SimulationContext` | `SimulationContext` | The current instance for method chaining. |

Source code in `src/desflow/builder/context.py`

```python
def add_ingress(self, provider: Any) -> "SimulationContext":
    """
    Registers an asynchronous ingress provider to listen for external mutations.

    Args:
        provider: An initialized connector subclassing `BaseIngress`
            (e.g., `KafkaIngress`). One with an `arrival` starts the entities of
            that arrival, which `add_arrival_stream` adds.

    Returns:
        SimulationContext: The current instance for method chaining.
    """
    self._sinks.ingress.append(provider)
    return self
```

##### add_initial_arrival

```python
add_initial_arrival(
    name,
    initial,
    *,
    spawn,
    attributes=None,
    key=None,
    gap=None,
    vars=None,
)
```

Registers an arrival that has only `initial` entities and no source: `initial` entities exist when the run starts, in creation order, before any step runs, each keyed `<name>-n` unless `key` gives another, and each starts `spawn`. A blueprint's arrival with `initial` alone.

Parameters:

| Name         | Type                          | Description                                                                                                                                                               | Default    |
| ------------ | ----------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `name`       | `str`                         | The arrival's name.                                                                                                                                                       | *required* |
| `initial`    | `int`                         | How many entities, 1 or more.                                                                                                                                             | *required* |
| `spawn`      | `str`                         | The task each entity starts.                                                                                                                                              | *required* |
| `attributes` | `Optional[Mapping[str, Any]]` | The attributes each entity starts with.                                                                                                                                   | `None`     |
| `key`        | `Any`                         | The entity's key, in every form add_arrival takes: a function of the entity's counter, from 1, or a value as a blueprint's key reads it.                                  | `None`     |
| `gap`        | `Any`                         | With a gap the arrival is not sourceless: it also starts an entity after each gap once the first initial exist, as add_arrival(name, gap=gap, initial=initial, ...) does. | `None`     |
| `vars`       | `Optional[Mapping[str, Any]]` | Named values read once for each entity, before its attributes and key, as for add_arrival.                                                                                | `None`     |

Returns:

| Name                | Type                | Description                               |
| ------------------- | ------------------- | ----------------------------------------- |
| `SimulationContext` | `SimulationContext` | The current instance for method chaining. |

Raises:

| Type         | Description                                                                                            |
| ------------ | ------------------------------------------------------------------------------------------------------ |
| `ValueError` | If name is empty, initial is not a whole number above 0, or gap or vars is refused as for add_arrival. |

Source code in `src/desflow/builder/context.py`

```python
def add_initial_arrival(
    self,
    name: str,
    initial: int,
    *,
    spawn: str,
    attributes: Optional[Mapping[str, Any]] = None,
    key: Any = None,
    gap: Any = None,
    vars: Optional[Mapping[str, Any]] = None,
) -> "SimulationContext":
    """
    Registers an arrival that has only `initial` entities and no source: `initial`
    entities exist when the run starts, in creation order, before any step runs,
    each keyed `<name>-n` unless `key` gives another, and each starts `spawn`. A
    blueprint's arrival with `initial` alone.

    Args:
        name: The arrival's name.
        initial: How many entities, 1 or more.
        spawn: The task each entity starts.
        attributes: The attributes each entity starts with.
        key: The entity's key, in every form `add_arrival` takes: a function of
            the entity's counter, from 1, or a value as a blueprint's `key`
            reads it.
        gap: With a gap the arrival is not sourceless: it also starts an entity
            after each gap once the first `initial` exist, as
            `add_arrival(name, gap=gap, initial=initial, ...)` does.
        vars: Named values read once for each entity, before its attributes and
            key, as for `add_arrival`.

    Returns:
        SimulationContext: The current instance for method chaining.

    Raises:
        ValueError: If `name` is empty, `initial` is not a whole number above 0, or
            `gap` or `vars` is refused as for `add_arrival`.
    """
    self._arrivals.add_initial_arrival(
        self._bind_values,
        name,
        initial,
        spawn=spawn,
        attributes=attributes,
        key=key,
        gap=gap,
        vars=vars,
    )
    self._add_arrival_loop(name, spawn)
    return self
```

##### add_low_level

```python
add_low_level(function)
```

Runs a model written with the low-level API as the model of this context.

The context then gives it a seed, a pace, dates and connectors, and every `desflow` command and the server can run it from its file. A model that needs none of these is a `LowLevelModel` in its file.

Parameters:

| Name       | Type               | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                               | Default    |
| ---------- | ------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `function` | `LowLevelFunction` | Called as function(env, sampler) once per run, before the clock starts. It registers its parameters under the sim_id of the context, makes its resources and starts its processes. To be drained, it returns the processes that start its arrivals, and reports its entities with env.stats.flow_started and flow_finished. A run changes the parameter objects it registers and puts them back at its end, so two runs open at once in one process need a function that creates its own. | *required* |

Returns:

| Name                | Type                | Description                               |
| ------------------- | ------------------- | ----------------------------------------- |
| `SimulationContext` | `SimulationContext` | The current instance for method chaining. |

Raises:

| Type         | Description                                   |
| ------------ | --------------------------------------------- |
| `ValueError` | If the context has a low-level model already. |

Example

```python
def model(env, sampler):
    env.registry.register_sim_parameter(PARAMS)
    env.process(orders(env, sampler))

app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_low_level(model)
```

Source code in `src/desflow/builder/context.py`

````python
def add_low_level(self, function: LowLevelFunction) -> "SimulationContext":
    """
    Runs a model written with the low-level API as the model of this context.

    The context then gives it a seed, a pace, dates and connectors, and every
    `desflow` command and the server can run it from its file. A model that needs
    none of these is a `LowLevelModel` in its file.

    Args:
        function: Called as `function(env, sampler)` once per run, before the clock
            starts. It registers its parameters under the `sim_id` of the context,
            makes its resources and starts its processes. To be drained, it returns
            the processes that start its arrivals, and reports its entities with
            `env.stats.flow_started` and `flow_finished`. A run changes the
            parameter objects it registers and puts them back at its end, so two
            runs open at once in one process need a function that creates its own.

    Returns:
        SimulationContext: The current instance for method chaining.

    Raises:
        ValueError: If the context has a low-level model already.

    Example:
        ```python
        def model(env, sampler):
            env.registry.register_sim_parameter(PARAMS)
            env.process(orders(env, sampler))

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model)
        ```
    """
    if self._low_level is not None:
        raise ValueError(
            "add_low_level was called twice; call both functions from one"
        )
    self._low_level = function
    return self
````

##### add_process

```python
add_process(func, **kwargs)
```

Registers a generator function to start when the run starts.

This is the builder form of `spawn`, for a process that is not an arrival or telemetry loop, such as a drift engine or a scripted scenario. It is how a YAML blueprint starts the processes it references with `!python`.

Parameters:

| Name       | Type       | Description                                                      | Default    |
| ---------- | ---------- | ---------------------------------------------------------------- | ---------- |
| `func`     | `Callable` | A generator function. It is called as func(context, \*\*kwargs). | *required* |
| `**kwargs` | `Any`      | Extra keyword arguments passed to func.                          | `{}`       |

Returns:

| Name                | Type                | Description                               |
| ------------------- | ------------------- | ----------------------------------------- |
| `SimulationContext` | `SimulationContext` | The current instance for method chaining. |

Example

```python
def drift(context, step):
    while True:
        yield context.env.timeout(1.0)
        ...

app.add_process(drift, step=0.5)
```

Source code in `src/desflow/builder/context.py`

````python
def add_process(self, func: Callable, **kwargs: Any) -> "SimulationContext":
    """
    Registers a generator function to start when the run starts.

    This is the builder form of `spawn`, for a process that is not an arrival or
    telemetry loop, such as a drift engine or a scripted scenario. It is how a
    YAML blueprint starts the processes it references with `!python`.

    Args:
        func: A generator function. It is called as `func(context, **kwargs)`.
        **kwargs: Extra keyword arguments passed to `func`.

    Returns:
        SimulationContext: The current instance for method chaining.

    Example:
        ```python
        def drift(context, step):
            while True:
                yield context.env.timeout(1.0)
                ...

        app.add_process(drift, step=0.5)
        ```
    """
    self._startup_loops.append((functools.partial(func, self, **kwargs), None))
    self._processes.append(func)
    return self
````

##### add_readings

```python
add_readings(interval, readings)
```

Publishes expressions of the run as telemetry every `interval` seconds.

It is the builder form of a YAML `telemetry` entry with `readings`, and `telemetry_loop` with a function that publishes values, written as expressions. Each reading is evaluated over the run (`level.`, `users.`, `queue.`, `signal.`, `registry[...]`, `t` and the functions of the expression language, and no name of an entity or a task), at the start and then every `interval`. Each interval publishes one telemetry record for each reading, in the order given, named `<sim_id>.<reading>` as `publish` names one. The readings of one interval are all evaluated before the first is published.

Parameters:

| Name       | Type                | Description                                                                                  | Default    |
| ---------- | ------------------- | -------------------------------------------------------------------------------------------- | ---------- |
| `interval` | `Union[float, str]` | Simulation seconds, or a duration such as "10 s", between two publications.                  | *required* |
| `readings` | `Mapping[str, str]` | A reading name mapped to an expression, such as {"waiting_per_packer": "queue.packers / 2"}. | *required* |

Returns:

| Name                | Type                | Description                               |
| ------------------- | ------------------- | ----------------------------------------- |
| `SimulationContext` | `SimulationContext` | The current instance for method chaining. |

Raises:

| Type         | Description                                                                                                                                                                                                                                                     |
| ------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ValueError` | If interval is not positive, readings is empty or not a mapping of text to text, or an expression is invalid or reads an entity. A name that is not in the model, or an expression that cannot be evaluated, is refused when the run is built or stops the run. |

Source code in `src/desflow/builder/context.py`

```python
def add_readings(
    self, interval: Union[float, str], readings: Mapping[str, str]
) -> "SimulationContext":
    """
    Publishes expressions of the run as telemetry every `interval` seconds.

    It is the builder form of a YAML `telemetry` entry with `readings`, and
    `telemetry_loop` with a function that publishes values, written as
    expressions. Each reading is evaluated over the run (`level.`, `users.`,
    `queue.`, `signal.`, `registry[...]`, `t` and the functions of the expression
    language, and no name of an entity or a task), at the start and then every
    `interval`. Each interval publishes one telemetry record for each reading, in
    the order given, named `<sim_id>.<reading>` as `publish` names one. The
    readings of one interval are all evaluated before the first is published.

    Args:
        interval: Simulation seconds, or a duration such as `"10 s"`, between
            two publications.
        readings: A reading name mapped to an expression, such as
            `{"waiting_per_packer": "queue.packers / 2"}`.

    Returns:
        SimulationContext: The current instance for method chaining.

    Raises:
        ValueError: If `interval` is not positive, `readings` is empty or not a
            mapping of text to text, or an expression is invalid or reads an
            entity. A name that is not in the model, or an expression that cannot
            be evaluated, is refused when the run is built or stops the run.
    """
    seconds = checked_seconds(interval, "the interval of readings")
    if seconds <= 0:
        raise ValueError(
            f"the interval of readings must be above 0, got {interval}"
        )
    if not isinstance(readings, Mapping) or not readings:
        raise ValueError("readings is a mapping of a reading name to an expression")
    parsed: Dict[str, Expression] = {}
    for name, text in readings.items():
        if not isinstance(name, str) or not name or not isinstance(text, str):
            raise ValueError(
                f"a reading is a name and the text of an expression, got "
                f"{name!r}: {text!r}"
            )
        problem = reading_problem(name, self._readings)
        if problem is not None:
            raise ValueError(problem)
        try:
            expression = Expression(text, names=ANY_NAME)
        except ValueError as error:
            raise ValueError(f"reading '{name}': {error}") from None
        outside = expression.outside_run()
        if outside:
            raise ValueError(
                f"reading '{name}' '{text}' reads {outside}, but a reading reads "
                f"the run (level, users, queue, signal, registry and t), not an "
                f"entity or a task"
            )
        parsed[name] = expression
    self._readings.append(parsed)

    def report(context: "SimulationContext") -> None:
        scope = context.values.scope_of()
        values: Dict[str, Any] = {}
        for name, expression in parsed.items():
            try:
                values[name] = expression.evaluate(scope)
            except ValueError as error:
                raise ValueError(f"telemetry reading '{name}': {error}") from None
        for name, value in values.items():
            context.publish(name, value)

    self.telemetry_loop(seconds)(report)
    return self
```

##### add_resource

```python
add_resource(
    name,
    current_cap=None,
    max_cap=None,
    queue=DEFAULT_QUEUE_ORDER,
    preempt=False,
    queue_limit=None,
    type=None,
    family=False,
    members=None,
    units=None,
    choose=None,
)
```

Adds a resource: a number of equal units, such as packers, that tasks hold while they work.

A task that finds every unit busy waits in the resource's queue.

Parameters:

| Name          | Type                                                     | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      | Default               |
| ------------- | -------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------- |
| `name`        | `str`                                                    | The resource's name (e.g., 'packers').                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           | *required*            |
| `current_cap` | `Optional[Union[int, float]]`                            | How many units there are when the run starts, a whole number or float("inf") for a resource with no limit. Defaults to 1.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        | `None`                |
| `max_cap`     | `Optional[Union[int, float]]`                            | The most units that a change during the run can set. Defaults to current_cap.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | `None`                |
| `queue`       | `Union[str, QueueOrder, Mapping[str, Any]]`              | The order waiting tasks are served in: fifo (the default), lifo or priority, which serves the lowest task priority first and the oldest first among equal priorities. A QueueOrder(rank="<expression>", ties="fifo" or "lifo") serves the lowest value of the expression first, read once as each request is made, in the scope of the task that makes it. ties orders requests of one rank, the oldest first (the default) or the latest first, and does not change who preempts. A task, a seize or a request of such a resource gives no priority, because the rank is the request's priority.                                                                                                                | `DEFAULT_QUEUE_ORDER` |
| `preempt`     | `Union[bool, PreemptRule, Mapping[str, Any]]`            | When True, a task of a lower priority value takes a unit from a task of a higher one when every unit is busy, as SimPy's PreemptiveResource does; the task that loses it follows its on_interrupt. Needs queue="priority" or a queue rank. A mapping PreemptRule(when="<expression>", victim="<expression>") changes the rule: victim gives each holder a value and the highest is the one when is tested on (the first granted among equals), and when says whether the request takes its unit. Both read request.rank, request.time, request.preempt, request.key, holder.rank, holder.time, holder.preempt, holder.key, holder.since and holder.attr.<name>, and t, users., queue., level. and registry[...]. | `False`               |
| `queue_limit` | `Optional[int]`                                          | The most requests that may wait, or None for no limit. A task that finds that many waiting balks; a request made in the low-level API raises RuntimeError, as SimPy's SortedQueue does. 0 refuses every request. Not allowed with a type whose PutQueue is not the default. The limit is also the registry path \<sim_id>.resources.<name>.queue_limit: a change applies from the next request and removes nobody who waits.                                                                                                                                                                                                                                                                                     | `None`                |
| `type`        | `Optional[Type[ResourceBase]]`                           | A subclass of ResourceBase to build the resource from, such as one that overrides \_do_put. Defaults to DynamicResource.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         | `None`                |
| `family`      | `bool`                                                   | When True, the entry is a family: a set of resources, one for each key, made from this entry. A task names a member with a Member where it names a resource, and a member is made at its first use. current_cap and max_cap may then be text, read once when the member is made.                                                                                                                                                                                                                                                                                                                                                                                                                                 | `False`               |
| `members`     | `Any`                                                    | With family, how many members exist when the run starts, with the keys 0 to n - 1: a whole number, an expression text, or a generator, read once when the run is built. None starts the family empty.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            | `None`                |
| `units`       | `Optional[Mapping[str, Union[Unit, Mapping[str, Any]]]]` | A Unit for each name, or a mapping of its settings, for a resource whose units are not alike, such as the workers of a team. The capacity is then the number of units on duty, so it is given without current_cap, max_cap, type and family. A service time is divided by the speed of the unit that serves the task, and expressions read that unit as unit.name and unit.speed. Each unit's speed and on_duty is a registry path, \<sim_id>.resources.<name>.units.<unit>.speed. A unit with skills serves only the tasks whose skill is one of them, and tasks with no skill.                                                                                                                                 | `None`                |
| `choose`      | `Optional[str]`                                          | Which free unit takes the next request, with units: longest_idle (the default), in_order, the first as written, fastest, least_busy, the smallest share of its time on duty at work, or fewest_skills, which keeps the units that can do most free. Equal units go by the longest idle.                                                                                                                                                                                                                                                                                                                                                                                                                          | `None`                |

Returns:

| Name                | Type                | Description                               |
| ------------------- | ------------------- | ----------------------------------------- |
| `SimulationContext` | `SimulationContext` | The current instance for method chaining. |

Raises:

| Type         | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| ------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ValueError` | If family is not set and members is given, units is given with a setting it does not go with, queue is not one of the three orders or a rank mapping, preempt is set without queue="priority" or a rank, a rank or a preempt rule is malformed or reads what it cannot, current_cap or max_cap is not a whole number or infinity, only max_cap is given and is below 1, type is not a subclass of ResourceBase, or queue_limit is negative or is set on a type with its own PutQueue. |

Source code in `src/desflow/builder/context.py`

```python
def add_resource(
    self,
    name: str,
    current_cap: Optional[Union[int, float]] = None,
    max_cap: Optional[Union[int, float]] = None,
    queue: Union[str, kinds.QueueOrder, Mapping[str, Any]] = DEFAULT_QUEUE_ORDER,
    preempt: Union[bool, kinds.PreemptRule, Mapping[str, Any]] = False,
    queue_limit: Optional[int] = None,
    type: Optional[Type[ResourceBase]] = None,
    family: bool = False,
    members: Any = None,
    units: Optional[Mapping[str, Union[Unit, Mapping[str, Any]]]] = None,
    choose: Optional[str] = None,
) -> "SimulationContext":
    """
    Adds a resource: a number of equal units, such as packers, that tasks hold
    while they work.

    A task that finds every unit busy waits in the resource's queue.

    Args:
        name: The resource's name (e.g., 'packers').
        current_cap: How many units there are when the run starts, a
            whole number or `float("inf")` for a resource with no limit. Defaults
            to 1.
        max_cap: The most units that a change during the run can set. Defaults
            to `current_cap`.
        queue: The order waiting tasks are served in: `fifo` (the default),
            `lifo` or `priority`, which serves the lowest task priority first and
            the oldest first among equal priorities. A `QueueOrder(rank="<expression>", ties="fifo" or "lifo")` serves the lowest value of
            the expression first, read once as each request is made, in the scope
            of the task that makes it. `ties` orders requests of one rank, the
            oldest first (the default) or the latest first, and does not change who
            preempts. A task, a `seize` or a `request` of such a resource gives no
            `priority`, because the rank is the request's priority.
        preempt: When True, a task of a lower priority value takes a unit from
            a task of a higher one when every unit is busy, as SimPy's
            `PreemptiveResource` does; the task that loses it follows its
            `on_interrupt`. Needs `queue="priority"` or a `queue` rank. A mapping
            `PreemptRule(when="<expression>", victim="<expression>")` changes the
            rule: `victim` gives each holder a value and the highest is the one
            `when` is tested on (the first granted among equals), and `when` says
            whether the request takes its unit. Both read `request.rank`,
            `request.time`, `request.preempt`, `request.key`, `holder.rank`,
            `holder.time`, `holder.preempt`, `holder.key`, `holder.since` and
            `holder.attr.<name>`, and `t`, `users.`, `queue.`, `level.` and
            `registry[...]`.
        queue_limit: The most requests that may wait, or None for no limit. A
            task that finds that many waiting balks; a request made in the
            low-level API raises `RuntimeError`, as SimPy's `SortedQueue` does.
            0 refuses every request. Not allowed with a `type` whose `PutQueue`
            is not the default. The limit is also the registry path
            `<sim_id>.resources.<name>.queue_limit`: a change applies from the
            next request and removes nobody who waits.
        type: A subclass of `ResourceBase` to build the resource from, such as
            one that overrides `_do_put`. Defaults to `DynamicResource`.
        family: When True, the entry is a family: a set of resources, one for each
            key, made from this entry. A task names a member with a `Member` where it names a resource, and a member is made
            at its first use. `current_cap` and `max_cap` may then be text, read
            once when the member is made.
        members: With `family`, how many members exist when the run starts, with
            the keys 0 to n - 1: a whole number, an expression text, or a
            generator, read once when the run is built. None starts the family
            empty.
        units: A `Unit` for each name, or a mapping of its settings, for a resource
            whose units are not alike, such as the workers of a team. The capacity
            is then the number of units on duty, so it is given without
            `current_cap`, `max_cap`, `type` and `family`. A service time is
            divided by the speed of the unit that serves the task, and
            expressions read that unit as `unit.name` and `unit.speed`. Each
            unit's `speed` and `on_duty` is a registry path,
            `<sim_id>.resources.<name>.units.<unit>.speed`. A unit with `skills`
            serves only the tasks whose `skill` is one of them, and tasks with no
            `skill`.
        choose: Which free unit takes the next request, with `units`:
            `longest_idle` (the default), `in_order`, the first as written,
            `fastest`, `least_busy`, the smallest share of its time on duty at
            work, or `fewest_skills`, which keeps the units that can do most free.
            Equal units go by the longest idle.

    Returns:
        SimulationContext: The current instance for method chaining.

    Raises:
        ValueError: If `family` is not set and `members` is given, `units` is given
            with a setting it does not go with, `queue` is not one of the three orders or a rank mapping,
            `preempt` is set without `queue="priority"` or a rank, a rank or
            a preempt rule is malformed or reads what it cannot, `current_cap` or
            `max_cap` is not a whole number or infinity, only `max_cap` is given
            and is below 1, `type` is not a subclass of `ResourceBase`, or
            `queue_limit` is negative or is set on a `type` with its own
            `PutQueue`.
    """
    self._families.check_name("resource", name)
    (current_cap, max_cap), texts = _family_fields(
        "resource", name, family, members, current_cap=current_cap, max_cap=max_cap
    )
    queue, preempt = kinds.plain(queue), kinds.plain(preempt)
    rank = None
    if isinstance(queue, Mapping):
        rank = _queue_rule(queue, f"resource '{name}' queue")
        queue = "priority"
    rule = None
    if isinstance(preempt, Mapping):
        rule = _preempt_rule(preempt, f"resource '{name}' preempt")
        preempt = True
    check_resource_queue(queue, preempt)
    check_resource_type(type, queue_limit)
    try:
        refuse_beside_units(
            choose,
            units,
            {
                "current_cap": current_cap,
                "max_cap": max_cap,
                "type": type,
                "family": family,
            },
        )
    except ValueError as error:
        raise ValueError(f"resource '{name}': {error}") from None
    named = None
    if units is not None:
        choose = choose or "longest_idle"
        named = check_units(units, choose, f"resource '{name}': ")
    for field, value in (("current_cap", current_cap), ("max_cap", max_cap)):
        check_capacity("resource", name, field, value)
    check_queue_limit("resource", name, queue_limit)
    if current_cap is None and max_cap is not None and 0 <= max_cap < 1:
        raise ValueError(
            f"resource '{name}' has max_cap {max_cap} and no current_cap, whose "
            f"default is 1; set current_cap to {max_cap} or less"
        )
    self._holders.declare_resource(
        name,
        current_cap,
        max_cap,
        queue,
        preempt,
        queue_limit,
        rank,
        rule,
        type,
        named,
        choose,
    )
    self._families.declare("resource", name, family, members, texts)
    return self
```

##### add_scenario

```python
add_scenario(steps)
```

Adds scenario steps: changes and records at set simulation times.

Each is a `Step`, or a mapping with the names of its fields: `at`, seconds or a duration from the start of the run, or `daily`, a time such as `"08:00"` on the clocks of the model's `timezone`, with `days` such as `"mon-fri"`; and a `path` and `value` to set in the registry (with a `key`, one key of a mapping variable, which a `value` of None removes), a `record` to publish as a ground-truth label, an `interrupt` (an `Interrupt`), an `activate` or `deactivate` (an arrival name or a list of them, turned on or off as a task's `activate` and `deactivate` do, in place of a `path`), or more than one. A step applies before every other event at its time, so an arrival gap drawn at that moment uses a new rate; a step at or after `until` never applies, except a daily one while the run drains. Steps at equal times apply in the order given. A model with a daily step needs a `logical_start_time`, and its run an `until`.

Parameters:

| Name    | Type                                       | Description | Default    |
| ------- | ------------------------------------------ | ----------- | ---------- |
| `steps` | `Sequence[Union[Step, Mapping[str, Any]]]` | The steps.  | *required* |

Returns:

| Name                | Type                | Description                               |
| ------------------- | ------------------- | ----------------------------------------- |
| `SimulationContext` | `SimulationContext` | The current instance for method chaining. |

Raises:

| Type         | Description                                                                                                                                                                                                                                                                          |
| ------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `ValueError` | If a step is malformed. A path the model does not have is refused when the run starts, a path on a member of a family too when the family can never have it: no task names the family with a key, and the key is not one of 0 to members - 1 (none, when the family has no members). |

Source code in `src/desflow/builder/context.py`

```python
def add_scenario(
    self, steps: Sequence[Union[Step, Mapping[str, Any]]]
) -> "SimulationContext":
    """
    Adds scenario steps: changes and records at set simulation times.

    Each is a `Step`, or a mapping with the names of its fields: `at`, seconds or
    a duration from the start of the run, or `daily`, a time such as `"08:00"` on the clocks of the model's
    `timezone`, with `days` such as `"mon-fri"`; and a `path` and `value` to set
    in the registry (with a `key`, one key of
    a mapping variable, which a `value` of None removes), a `record` to publish
    as a ground-truth label, an `interrupt` (an `Interrupt`), an `activate` or `deactivate` (an arrival name or a list of
    them, turned on or off as a task's `activate` and `deactivate` do, in place of
    a `path`), or more than one. A step applies before every other event
    at its time, so an arrival gap drawn at that moment uses a new rate; a step
    at or after `until` never applies, except a daily one while the run drains.
    Steps at equal times apply in the order given. A model with a daily step needs
    a `logical_start_time`, and its run an `until`.

    Args:
        steps: The steps.

    Returns:
        SimulationContext: The current instance for method chaining.

    Raises:
        ValueError: If a step is malformed. A path the model does not have is
            refused when the run starts, a path on a member of a family too when
            the family can never have it: no task names the family with a `key`,
            and the key is not one of 0 to `members` - 1 (none, when the family
            has no `members`).
    """
    checked = [check_step(step) for step in steps]
    for index, step in enumerate(checked, len(self._scenario_steps)):
        self._bind_values(step, ("scenario", index), overwrite=False)
    if not self._scenario_added:
        self._scenario_added = True
        self.add_process(self._run_scenario)
        # It starts before every other startup process, so a step at time 0 applies
        # before an arrival draws its first gap, whatever the order of declaration
        self._startup_loops.insert(0, self._startup_loops.pop())
    self._scenario_steps.extend(checked)
    return self
```

##### add_service

```python
add_service(
    name,
    dist,
    *,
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

Registers a statistical distribution defining a process service duration.

The parameters are keyword-only, so their order never changes the meaning. Give only those `dist` takes; `desflow.models.distributions.DISTRIBUTIONS` lists each family's parameters and rules. A time-valued parameter (`mean`, `std`, `low`, `mode`, `high`, `scale`, `value`, and the `values` and `edges` of an empirical) takes seconds or a duration such as `"4 min"`, as a blueprint's does.

Parameters:

| Name      | Type                                    | Description                                                                                                                                                                               | Default    |
| --------- | --------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `name`    | `str`                                   | The internal identifier (e.g., 'packing').                                                                                                                                                | *required* |
| `dist`    | `Union[str, DistributionConfig]`        | The family: exponential, normal, lognormal, truncated_normal, poisson, geometric, constant, uniform, triangular, gamma, weibull or empirical. Or a whole DistributionConfig, given alone. | *required* |
| `rate`    | `Optional[float]`                       | Events per second, for exponential.                                                                                                                                                       | `None`     |
| `mean`    | `Optional[Union[float, str]]`           | The mean, for normal, lognormal, truncated_normal and poisson, or an exponential's average gap in place of rate.                                                                          | `None`     |
| `std`     | `Optional[Union[float, str]]`           | The standard deviation, for the first three (0 when not given).                                                                                                                           | `None`     |
| `low`     | `Optional[Union[float, str]]`           | The lowest value, for truncated_normal (0 when not given), uniform and triangular.                                                                                                        | `None`     |
| `value`   | `Optional[Union[float, str]]`           | The time a constant distribution always gives.                                                                                                                                            | `None`     |
| `high`    | `Optional[Union[float, str]]`           | The highest value, for uniform and triangular.                                                                                                                                            | `None`     |
| `mode`    | `Optional[Union[float, str]]`           | The most likely value, for triangular.                                                                                                                                                    | `None`     |
| `shape`   | `Optional[float]`                       | The shape, for gamma and weibull.                                                                                                                                                         | `None`     |
| `scale`   | `Optional[Union[float, str]]`           | The scale, for gamma and weibull.                                                                                                                                                         | `None`     |
| `values`  | `Optional[Sequence[Union[float, str]]]` | The values an empirical draws from, taken at load.                                                                                                                                        | `None`     |
| `weights` | `Optional[List[float]]`                 | One weight per empirical value.                                                                                                                                                           | `None`     |
| `edges`   | `Optional[Sequence[Union[float, str]]]` | The bin edges of an empirical histogram.                                                                                                                                                  | `None`     |
| `counts`  | `Optional[List[float]]`                 | One count per empirical histogram bin.                                                                                                                                                    | `None`     |
| `p`       | `Optional[float]`                       | The chance of success on each try, for geometric.                                                                                                                                         | `None`     |

Returns:

| Name                | Type                | Description                               |
| ------------------- | ------------------- | ----------------------------------------- |
| `SimulationContext` | `SimulationContext` | The current instance for method chaining. |

Raises:

| Type         | Description                                                                                    |
| ------------ | ---------------------------------------------------------------------------------------------- |
| `ValueError` | If the family is unknown, or a parameter is missing, out of range or not one the family takes. |

Source code in `src/desflow/builder/context.py`

```python
def add_service(
    self,
    name: str,
    dist: Union[str, DistributionConfig],
    *,
    rate: Optional[float] = None,
    mean: Optional[Union[float, str]] = None,
    std: Optional[Union[float, str]] = None,
    low: Optional[Union[float, str]] = None,
    value: Optional[Union[float, str]] = None,
    high: Optional[Union[float, str]] = None,
    mode: Optional[Union[float, str]] = None,
    shape: Optional[float] = None,
    scale: Optional[Union[float, str]] = None,
    values: Optional[Sequence[Union[float, str]]] = None,
    weights: Optional[List[float]] = None,
    edges: Optional[Sequence[Union[float, str]]] = None,
    counts: Optional[List[float]] = None,
    p: Optional[float] = None,
) -> "SimulationContext":
    """
    Registers a statistical distribution defining a process service duration.

    The parameters are keyword-only, so their order never changes the meaning.
    Give only those `dist` takes; `desflow.models.distributions.DISTRIBUTIONS`
    lists each family's parameters and rules. A time-valued parameter (`mean`,
    `std`, `low`, `mode`, `high`, `scale`, `value`, and the `values` and `edges`
    of an empirical) takes seconds or a duration such as `"4 min"`, as a
    blueprint's does.

    Args:
        name: The internal identifier (e.g., 'packing').
        dist: The family: exponential, normal, lognormal, truncated_normal,
            poisson, geometric, constant, uniform, triangular, gamma, weibull or
            empirical. Or a whole `DistributionConfig`, given alone.
        rate: Events per second, for exponential.
        mean: The mean, for normal, lognormal, truncated_normal and poisson,
            or an exponential's average gap in place of `rate`.
        std: The standard deviation, for the first three (0 when not given).
        low: The lowest value, for truncated_normal (0 when not given), uniform
            and triangular.
        value: The time a constant distribution always gives.
        high: The highest value, for uniform and triangular.
        mode: The most likely value, for triangular.
        shape: The shape, for gamma and weibull.
        scale: The scale, for gamma and weibull.
        values: The values an empirical draws from, taken at load.
        weights: One weight per empirical value.
        edges: The bin edges of an empirical histogram.
        counts: One count per empirical histogram bin.
        p: The chance of success on each try, for geometric.

    Returns:
        SimulationContext: The current instance for method chaining.

    Raises:
        ValueError: If the family is unknown, or a parameter is missing, out of
            range or not one the family takes.
    """
    self._services_config[name] = distribution(dist, locals())
    return self
```

##### add_signal

```python
add_signal(
    name,
    once=True,
    on=None,
    family=False,
    members=None,
    defused=False,
)
```

Declares a signal that tasks fire and wait for.

A task fires it with `signal=name` when it finishes, and fails it when the task fails; a task waits for it with `wait=Wait(signal=name)`; a process reaches it with `context.signal(name)`.

Parameters:

| Name      | Type                                           | Description                                                                                                                                                                                                                                                           | Default    |
| --------- | ---------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `name`    | `str`                                          | The signal's name.                                                                                                                                                                                                                                                    | *required* |
| `once`    | `bool`                                         | When True, the default, the signal fires once, as SimPy's Event does: it does not re-arm, a wait after the firing resumes at once, and a second firing is an error under stop. When False it re-arms after each firing, and a wait after a firing waits for the next. | `True`     |
| `on`      | `Optional[List[Union[On, Mapping[str, Any]]]]` | Actions run when the signal fires, each an On with one of fire, spawn, interrupt or path, as a task's on takes them.                                                                                                                                                  | `None`     |
| `family`  | `bool`                                         | When True, the entry is a family of signals, one for each key, made from this entry. A task names a member with a Member where it names a signal, and a member is made at its first use.                                                                              | `False`    |
| `members` | `Any`                                          | With family, how many members exist when the run starts, with the keys 0 to n - 1: a whole number, an expression text, or a generator, read once when the run is built. None starts the family empty.                                                                 | `None`     |
| `defused` | `bool`                                         | When True, a failure of the signal that no waiter handles does not stop the run, as a callback's event.defused = True does. Without it, a one-shot signal's failure with no waiter stops the run under on_unhandled_failure: stop.                                    | `False`    |

Returns:

| Name                | Type                | Description                               |
| ------------------- | ------------------- | ----------------------------------------- |
| `SimulationContext` | `SimulationContext` | The current instance for method chaining. |

Raises:

| Type         | Description                                                          |
| ------------ | -------------------------------------------------------------------- |
| `ValueError` | If members is given without family, or defused is not True or False. |

Source code in `src/desflow/builder/context.py`

```python
def add_signal(
    self,
    name: str,
    once: bool = True,
    on: Optional[List[Union[kinds.On, Mapping[str, Any]]]] = None,
    family: bool = False,
    members: Any = None,
    defused: bool = False,
) -> "SimulationContext":
    """
    Declares a signal that tasks fire and wait for.

    A task fires it with `signal=name` when it finishes, and fails it when the
    task fails; a task waits for it with `wait=Wait(signal=name)`; a process
    reaches it with `context.signal(name)`.

    Args:
        name: The signal's name.
        once: When True, the default, the signal fires once, as SimPy's `Event`
            does: it does not re-arm, a wait after the firing resumes at once,
            and a second firing is an error under `stop`. When False it re-arms
            after each firing, and a wait after a firing waits for the next.
        on: Actions run when the signal fires, each an `On` with one of `fire`,
            `spawn`, `interrupt` or `path`, as a task's `on` takes them.
        family: When True, the entry is a family of signals, one for each key,
            made from this entry. A task names a member with a `Member` where it names a signal, and a member is made at its
            first use.
        members: With `family`, how many members exist when the run starts, with
            the keys 0 to n - 1: a whole number, an expression text, or a
            generator, read once when the run is built. None starts the family
            empty.
        defused: When True, a failure of the signal that no waiter handles does
            not stop the run, as a callback's `event.defused = True` does.
            Without it, a one-shot signal's failure with no waiter stops the run
            under `on_unhandled_failure: stop`.

    Returns:
        SimulationContext: The current instance for method chaining.

    Raises:
        ValueError: If `members` is given without `family`, or `defused` is not
            True or False.
    """
    self._families.check_name("signal", name)
    _family_fields("signal", name, family, members)
    for flag, value in (("once", once), ("defused", defused)):
        if not isinstance(value, bool):
            raise ValueError(
                f"signal '{name}': {flag} is true or false, got {value!r}"
            )
    self._families.declare("signal", name, family, members, {})
    self._signals.declare(
        name,
        once,
        defused,
        (_parse_on_action(entry) for entry in kinds.plain(on) or []),
    )
    self._bind_values(
        self._signals.on[name], ("signals", name, "on"), overwrite=False
    )
    return self
```

##### add_start_state

```python
add_start_state(entities)
```

Adds entities that are in the model already when a run starts.

Each is a `StartEntity`, or a mapping of the same names, with a `key` and the `task` it is at. One with `waiting`, in seconds or as a duration, has waited there for so long and joins the queue by its length. One with `in_service` has been served for so long: it holds a unit when the run starts, `unit` when that is given, and the rest of its service is drawn from the service times that are longer. One with neither begins the task. `branches` gives the place of each child flow that the task waits for, `"done"` or a `StartPlace`, and a list of them for a branch with `each`. `attributes` are what it carries, `args` the names its flow reads, and `arrival` the arrival it came from, which a model with one arrival can leave out.

Parameters:

| Name       | Type                                              | Description   | Default    |
| ---------- | ------------------------------------------------- | ------------- | ---------- |
| `entities` | `Sequence[Union[StartEntity, Mapping[str, Any]]]` | The entities. | *required* |

Returns:

| Name                | Type                | Description                               |
| ------------------- | ------------------- | ----------------------------------------- |
| `SimulationContext` | `SimulationContext` | The current instance for method chaining. |

Raises:

| Type         | Description                                                                                                          |
| ------------ | -------------------------------------------------------------------------------------------------------------------- |
| `ValueError` | If an entity is malformed or its key is there twice. One that does not fit the model is refused when the run starts. |

Source code in `src/desflow/builder/context.py`

```python
def add_start_state(
    self, entities: Sequence[Union[kinds.StartEntity, Mapping[str, Any]]]
) -> "SimulationContext":
    """
    Adds entities that are in the model already when a run starts.

    Each is a `StartEntity`, or a mapping of the same names, with a `key` and the
    `task` it is at. One with `waiting`, in
    seconds or as a duration, has waited there for so long and joins the queue by
    its length. One with `in_service` has been served for so long: it holds a unit
    when the run starts, `unit` when that is given, and the rest of its service is
    drawn from the service times that are longer. One with neither begins the task.
    `branches` gives the place of each child flow that the task waits for, `"done"`
    or a `StartPlace`, and a list of them for a branch with `each`.
    `attributes` are what it carries, `args` the names its flow reads, and `arrival`
    the arrival it came from, which a model with one arrival can leave out.

    Args:
        entities: The entities.

    Returns:
        SimulationContext: The current instance for method chaining.

    Raises:
        ValueError: If an entity is malformed or its key is there twice. One that
            does not fit the model is refused when the run starts.
    """
    found = parse_entities(kinds.plain(entities))
    known = {each.key for each in self._start_state}
    for each in found:
        if each.key in known:
            raise ValueError(
                f"entity '{each.key}' of the start state is given twice"
            )
    self._start_state.extend(found)
    return self
```

##### add_step

```python
add_step(
    at=None,
    path=None,
    value=None,
    record=None,
    interrupt=None,
    activate=None,
    deactivate=None,
    key=None,
    daily=None,
    days=None,
)
```

Adds one scenario step; `add_scenario` describes the steps.

Parameters:

| Name         | Type                                        | Description                                                                                                          | Default |
| ------------ | ------------------------------------------- | -------------------------------------------------------------------------------------------------------------------- | ------- |
| `at`         | `Optional[Union[float, str]]`               | Seconds, or a duration such as "10 min", from the start of the run. A step has either this or daily.                 | `None`  |
| `path`       | `Optional[str]`                             | A registry path to set, with value.                                                                                  | `None`  |
| `value`      | `Any`                                       | The value to set.                                                                                                    | `None`  |
| `record`     | `Optional[Mapping[str, Any]]`               | A ground-truth record to publish.                                                                                    | `None`  |
| `interrupt`  | `Union[Interrupt, Mapping[str, Any], None]` | An Interrupt of the running instances of a task.                                                                     | `None`  |
| `activate`   | `Optional[Union[str, List[str]]]`           | An arrival, or a list of them, to turn on.                                                                           | `None`  |
| `deactivate` | `Optional[Union[str, List[str]]]`           | An arrival, or a list of them, to turn off.                                                                          | `None`  |
| `key`        | `Optional[str]`                             | The one key of the mapping variable at path to set, or to remove when value is None.                                 | `None`  |
| `daily`      | `Optional[str]`                             | A time of day such as "17:00", at which the step applies each day.                                                   | `None`  |
| `days`       | `Optional[Union[str, List[str]]]`           | The days of a daily step: a day from mon to sun, a range such as "mon-fri", or a list of them. Every day by default. | `None`  |

Returns:

| Name                | Type                | Description                               |
| ------------------- | ------------------- | ----------------------------------------- |
| `SimulationContext` | `SimulationContext` | The current instance for method chaining. |

Source code in `src/desflow/builder/context.py`

```python
def add_step(
    self,
    at: Optional[Union[float, str]] = None,
    path: Optional[str] = None,
    value: Any = None,
    record: Optional[Mapping[str, Any]] = None,
    interrupt: Union[kinds.Interrupt, Mapping[str, Any], None] = None,
    activate: Optional[Union[str, List[str]]] = None,
    deactivate: Optional[Union[str, List[str]]] = None,
    key: Optional[str] = None,
    daily: Optional[str] = None,
    days: Optional[Union[str, List[str]]] = None,
) -> "SimulationContext":
    """
    Adds one scenario step; `add_scenario` describes the steps.

    Args:
        at: Seconds, or a duration such as `"10 min"`, from the start of the run.
            A step has either this or `daily`.
        path: A registry path to set, with `value`.
        value: The value to set.
        record: A ground-truth record to publish.
        interrupt: An `Interrupt` of the running instances of a task.
        activate: An arrival, or a list of them, to turn on.
        deactivate: An arrival, or a list of them, to turn off.
        key: The one key of the mapping variable at `path` to set, or to remove
            when `value` is None.
        daily: A time of day such as `"17:00"`, at which the step applies each day.
        days: The days of a `daily` step: a day from `mon` to `sun`, a range such
            as `"mon-fri"`, or a list of them. Every day by default.

    Returns:
        SimulationContext: The current instance for method chaining.
    """
    step: Dict[str, Any] = {}
    for name, given in (("at", at), ("daily", daily), ("days", days)):
        if given is not None:
            step[name] = given
    if key is not None:
        step["key"] = key
    if path is not None:
        step.update(path=path, value=value)
    if record is not None:
        step["record"] = record
    if interrupt is not None:
        step["interrupt"] = interrupt
    if activate is not None:
        step["activate"] = activate
    if deactivate is not None:
        step["deactivate"] = deactivate
    return self.add_scenario([step])
```

##### add_store

```python
add_store(
    name,
    current_cap=None,
    max_cap=None,
    priority=False,
    items=None,
    type=None,
    get_queue=None,
    put_queue=None,
    family=False,
    members=None,
)
```

Registers a store: a place that holds items, which tasks put and get.

A task puts its finished payload as an item and gets the next item, waiting when the store is full or empty. A `fifo` store, the default, returns the oldest item; a priority store returns the item whose task gave the lowest `put` priority first, and the oldest among equal priorities.

Parameters:

| Name          | Type                                         | Description                                                                                                                                                                                                                                                                                                                                       | Default    |
| ------------- | -------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `name`        | `str`                                        | The internal identifier (e.g., 'parcels').                                                                                                                                                                                                                                                                                                        | *required* |
| `current_cap` | `Optional[float]`                            | The number of items it can hold at simulation start, a whole number or infinity. None, the default, is no limit, or max_cap when that is given.                                                                                                                                                                                                   | `None`     |
| `max_cap`     | `Optional[float]`                            | The largest capacity a live update can set. None, the default, is current_cap.                                                                                                                                                                                                                                                                    | `None`     |
| `priority`    | `bool`                                       | When True, items are returned by the priority each task's put gives, lowest first, instead of first in, first out.                                                                                                                                                                                                                                | `False`    |
| `items`       | `Optional[List[Any]]`                        | The items it holds when the run starts, in the order a get returns them. A priority store takes (priority, item) pairs.                                                                                                                                                                                                                           | `None`     |
| `type`        | `Optional[Type[StoreBase]]`                  | A subclass of StoreBase to build the store from, such as one that overrides \_do_get. Defaults to a simpy.FilterStore. It cannot be combined with priority.                                                                                                                                                                                       | `None`     |
| `get_queue`   | `Union[QueueOrder, Mapping[str, Any], None]` | A QueueOrder(rank="<expression>", ties="fifo" or "lifo") that ranks the waiting gets, lowest first, in place of first in, first out. The expression is read once as each get is made, in the scope of the task that makes it, and ties orders equal ranks. It ranks waiters and not items: priority still ranks the items. Not allowed with type. | `None`     |
| `put_queue`   | `Union[QueueOrder, Mapping[str, Any], None]` | As get_queue, for the waiting puts.                                                                                                                                                                                                                                                                                                               | `None`     |
| `family`      | `bool`                                       | When True, the entry is a family of stores, as for add_resource, each member made with the items given. current_cap and max_cap may then be text, read once when the member is made.                                                                                                                                                              | `False`    |
| `members`     | `Any`                                        | With family, how many members exist when the run starts, as for add_resource.                                                                                                                                                                                                                                                                     | `None`     |

Returns:

| Name                | Type                | Description                               |
| ------------------- | ------------------- | ----------------------------------------- |
| `SimulationContext` | `SimulationContext` | The current instance for method chaining. |

Raises:

| Type         | Description                                                                                                                                                                                                                                                                                                                                                  |
| ------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `ValueError` | If family is not set and members is given, a container already has this name, a capacity is not a whole number or infinity, there are more items than current_cap, a priority store's item is not a pair, type is not a subclass of StoreBase or is given with priority, or get_queue or put_queue is malformed, reads what it cannot or is given with type. |

Source code in `src/desflow/builder/context.py`

```python
def add_store(
    self,
    name: str,
    current_cap: Optional[float] = None,
    max_cap: Optional[float] = None,
    priority: bool = False,
    items: Optional[List[Any]] = None,
    type: Optional[Type[StoreBase]] = None,
    get_queue: Union[kinds.QueueOrder, Mapping[str, Any], None] = None,
    put_queue: Union[kinds.QueueOrder, Mapping[str, Any], None] = None,
    family: bool = False,
    members: Any = None,
) -> "SimulationContext":
    """
    Registers a store: a place that holds items, which tasks put and get.

    A task puts its finished payload as an item and gets the next item,
    waiting when the store is full or empty. A `fifo` store, the default,
    returns the oldest item; a priority store returns the item whose task
    gave the lowest `put` priority first, and the oldest among equal
    priorities.

    Args:
        name: The internal identifier (e.g., 'parcels').
        current_cap: The number of items it can hold at simulation start, a
            whole number or infinity. None, the default, is no limit, or
            `max_cap` when that is given.
        max_cap: The largest capacity a live update can set. None, the default,
            is `current_cap`.
        priority: When True, items are returned by the `priority` each task's
            `put` gives, lowest first, instead of first in, first out.
        items: The items it holds when the run starts, in the order a get
            returns them. A priority store takes `(priority, item)` pairs.
        type: A subclass of `StoreBase` to build the store from, such as one
            that overrides `_do_get`. Defaults to a `simpy.FilterStore`. It
            cannot be combined with `priority`.
        get_queue: A `QueueOrder(rank="<expression>", ties="fifo" or "lifo")`
            that ranks the waiting gets, lowest first, in place of first in, first
            out. The expression is read once as each get is made, in the scope of
            the task that makes it, and `ties` orders equal ranks. It ranks
            waiters and not items: `priority` still ranks the items. Not allowed
            with `type`.
        put_queue: As `get_queue`, for the waiting puts.
        family: When True, the entry is a family of stores, as for
            `add_resource`, each member made with the `items` given. `current_cap`
            and `max_cap` may then be text, read once when the member is made.
        members: With `family`, how many members exist when the run starts, as
            for `add_resource`.

    Returns:
        SimulationContext: The current instance for method chaining.

    Raises:
        ValueError: If `family` is not set and `members` is given, a container already has this name, a capacity is not a
            whole number or infinity, there are more items than `current_cap`,
            a priority store's item is not a pair, `type` is not a subclass
            of `StoreBase` or is given with `priority`, or `get_queue` or
            `put_queue` is malformed, reads what it cannot or is given with
            `type`.
    """
    self._families.check_name("store", name)
    if not isinstance(priority, bool):
        raise ValueError(
            f"store '{name}': priority is true or false, got {priority!r}"
        )
    if name in self._holders.containers_config:
        raise ValueError(f"'{name}' is already a container")
    (current_cap, max_cap), texts = _family_fields(
        "store", name, family, members, current_cap=current_cap, max_cap=max_cap
    )
    check_store_type(type, priority)
    for field, value in (("current_cap", current_cap), ("max_cap", max_cap)):
        check_capacity("store", name, field, value)
    start = list(items or [])
    room = [cap for cap in (current_cap, max_cap) if cap is not None]
    if room and len(start) > min(room):
        raise ValueError(
            f"store '{name}' holds {min(room)} items, so it "
            f"cannot start with {len(start)}; raise current_cap and max_cap, or "
            f"give fewer items"
        )
    if priority and not all(
        (isinstance(item, (tuple, list)) and len(item) == 2)
        or isinstance(item, Gen)
        for item in start
    ):
        raise ValueError(
            f"priority store '{name}' starts with (priority, item) pairs; give "
            f"each item as a pair, such as (1, item)"
        )
    if priority:
        for item in start:
            if not isinstance(item, Gen):
                checked_priority(item[0], f"store '{name}' starting item priority")
    self._bind_values(start, ("stores", name, "items"), overwrite=False)
    config = CapacityConfig(
        current_cap=_within_max("store", name, current_cap, max_cap),
        max_cap=max_cap,
    )
    self._set_holder_ranks("store", name, get_queue, put_queue, type)
    self._holders.declare_store(name, config, start, priority, type)
    self._families.declare("store", name, family, members, texts)
    return self
```

##### add_variable

```python
add_variable(name, value)
```

Adds a variable: a value of your own that can be changed during the run.

Its registry path is `<sim_id>.variables.<name>`. A message or a scenario step can set it, and an expression, a generator or your own code can read it.

Parameters:

| Name    | Type  | Description                                                  | Default    |
| ------- | ----- | ------------------------------------------------------------ | ---------- |
| `name`  | `str` | The variable's name (e.g., 'discount').                      | *required* |
| `value` | `Any` | The value at the start: a number, text, a list or a mapping. | *required* |

Returns:

| Name                | Type                | Description                               |
| ------------------- | ------------------- | ----------------------------------------- |
| `SimulationContext` | `SimulationContext` | The current instance for method chaining. |

Source code in `src/desflow/builder/context.py`

```python
def add_variable(self, name: str, value: Any) -> "SimulationContext":
    """
    Adds a variable: a value of your own that can be changed during the run.

    Its registry path is `<sim_id>.variables.<name>`. A message or a scenario step
    can set it, and an expression, a generator or your own code can read it.

    Args:
        name: The variable's name (e.g., 'discount').
        value: The value at the start: a number, text, a list or a mapping.

    Returns:
        SimulationContext: The current instance for method chaining.
    """
    self._variables_config[name] = value
    return self
```

##### advance

```python
advance(until)
```

Runs a started run up to `until`, then returns with the run still open.

Call it again to run the next segment, or `finish()` to run to the end. Segments give the same records as one run, because nothing is flushed at a segment boundary. Between segments the model can be read, changed with `context.env`, and stepped with `step()`. `advance()` never moves the wall-clock anchor, so a paced run that waits between segments is behind when it goes on; call `context.env.resume_pacing()` first to pace again from `now`.

The run stops at the earlier of `until` and its own end: `start()`'s `until`, the `stop` or the end of the `drain`. An `until` that is an event, such as `context.signal("gate").wait()`, runs to that event and returns its value; one that has been processed already returns at once.

Parameters:

| Name    | Type                       | Description                                                                                  | Default    |
| ------- | -------------------------- | -------------------------------------------------------------------------------------------- | ---------- |
| `until` | `Union[float, str, Event]` | A time in simulation seconds or as a duration such as "10 min", after now; or a SimPy event. | *required* |

Returns:

| Name  | Type  | Description                                                                                                                      |
| ----- | ----- | -------------------------------------------------------------------------------------------------------------------------------- |
| `Any` | `Any` | None when the run stops at a time, the event's value for an event, and the value run() returns when the run reaches its own end. |

Raises:

| Type           | Description                                                                                  |
| -------------- | -------------------------------------------------------------------------------------------- |
| `RuntimeError` | If the run has not started or is closed, or it has ended (close() it, or start() a new run). |
| `ValueError`   | If until is not after now, as SimPy refuses it.                                              |
| `SignalFailed` | If the signal that stop names fails, as for run().                                           |

Source code in `src/desflow/builder/context.py`

```python
def advance(self, until: Union[float, str, simpy.Event]) -> Any:
    """
    Runs a started run up to `until`, then returns with the run still open.

    Call it again to run the next segment, or `finish()` to run to the end.
    Segments give the same records as one run, because nothing is flushed at a
    segment boundary. Between segments the model can be read, changed with
    `context.env`, and stepped with `step()`. `advance()` never moves the
    wall-clock anchor, so a paced run that waits between segments is behind
    when it goes on; call `context.env.resume_pacing()` first to pace again from
    `now`.

    The run stops at the earlier of `until` and its own end: `start()`'s `until`,
    the `stop` or the end of the `drain`. An `until` that is an event, such as
    `context.signal("gate").wait()`, runs to that event and returns its value;
    one that has been processed already returns at once.

    Args:
        until: A time in simulation seconds or as a duration such as `"10 min"`,
            after `now`; or a SimPy event.

    Returns:
        Any: None when the run stops at a time, the event's value for an event,
            and the value `run()` returns when the run reaches its own end.

    Raises:
        RuntimeError: If the run has not started or is closed, or it has ended
            (`close()` it, or `start()` a new run).
        ValueError: If `until` is not after `now`, as SimPy refuses it.
        SignalFailed: If the signal that `stop` names fails, as for `run()`.
    """
    if self._env is None or not self.started:
        raise RuntimeError("advance() needs a run that start() has started")
    self._run.moved = True
    env = self._env
    if self._run_ended():
        raise RuntimeError(
            f"the run ended at {env.now:g}; close() it, or start() a new run"
        )
    if not isinstance(until, simpy.Event):
        until = checked_seconds(until, "until", below_zero=True)
    if isinstance(until, simpy.Event):
        if until.callbacks is None:
            return until.value
        return self._advance_to(until)
    # SimPy's own text and number format, as `env.run(until=...)` raises it
    at = until if isinstance(until, int) else float(until)
    if at <= env.now:
        raise ValueError(
            f"until ({at}) must be greater than the current simulation time"
        )
    if self._run.end is None:
        try:
            return env.run(
                until=until
                if self._run.until is None
                else min(until, self._run.until)
            )
        except RunStopped:
            return None  # a `row` with on_end: stop ended the run
    segment = schedule_urgent(env, simpy.Event(env), until - env.now)
    return self._advance_to(segment)
```

##### analyze

```python
analyze(
    verify=False,
    *,
    until=None,
    seed=None,
    replications=None,
    target=0.85,
)
```

Explains the model: its graph, and the queueing estimates that apply to it.

The graph and the analysis come from what the builder declared, before `start()`, and leave the context as it was: it is not started, and a run after it gives the same records as a run without it. `desflow explain` prints the same `Explanation`.

Parameters:

| Name           | Type                      | Description                                                                                                                                                                    | Default |
| -------------- | ------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------- |
| `verify`       | `bool`                    | Also run the model unpaced and compare its statistics with the analysis. The run uses a new copy of the model, built again from the blueprint or the Python file it came from. | `False` |
| `until`        | `Union[float, str, None]` | The end of the verifying run, and of the last interval between scenario steps, in seconds or as a duration; the blueprint's run.until when not given.                          | `None`  |
| `seed`         | `Optional[int]`           | The verifying run's seed; the model's random_seed, or one drawn, when not given.                                                                                               | `None`  |
| `replications` | `Optional[int]`           | Verify with this many runs, 2 or more, and an interval for each measure, instead of one run.                                                                                   | `None`  |
| `target`       | `float`                   | The utilisation the tuning hints aim for, above 0 and at most 10; at 1 or above the hints are for deliberate overload.                                                         | `0.85`  |

Returns:

| Name          | Type          | Description                                                                                                                                                                                    |
| ------------- | ------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `Explanation` | `Explanation` | The graph, the estimates per arrival, task, resource, store and container, the bottleneck, the hints, with scenario steps the work and the units between them, and with verify the comparison. |

Raises:

| Type         | Description                                                                                                                                                                                                                          |
| ------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `ValueError` | If the model is a low-level one; if it names a task or another part that is not added, as run() does; if target is out of range; or if verify is asked of a context built in code, which cannot be built again, or with no end time. |

Source code in `src/desflow/builder/context.py`

```python
def analyze(
    self,
    verify: bool = False,
    *,
    until: Union[float, str, None] = None,
    seed: Optional[int] = None,
    replications: Optional[int] = None,
    target: float = 0.85,
) -> "Explanation":
    """
    Explains the model: its graph, and the queueing estimates that apply to it.

    The graph and the analysis come from what the builder declared, before
    `start()`, and leave the context as it was: it is not started, and a run
    after it gives the same records as a run without it. `desflow explain`
    prints the same `Explanation`.

    Args:
        verify: Also run the model unpaced and compare its statistics with the
            analysis. The run uses a new copy of the model, built again from
            the blueprint or the Python file it came from.
        until: The end of the verifying run, and of the last interval between
            scenario steps, in seconds or as a duration; the blueprint's
            `run.until` when not given.
        seed: The verifying run's seed; the model's `random_seed`, or one
            drawn, when not given.
        replications: Verify with this many runs, 2 or more, and an interval
            for each measure, instead of one run.
        target: The utilisation the tuning hints aim for, above 0 and at most
            10; at 1 or above the hints are for deliberate overload.

    Returns:
        Explanation: The graph, the estimates per arrival, task, resource, store
            and container, the bottleneck, the hints, with scenario steps the
            work and the units between them, and with `verify` the
            comparison.

    Raises:
        ValueError: If the model is a low-level one; if it names a task or
            another part that is not added, as `run()` does; if `target` is out of range; or if
            `verify` is asked of a context built in code, which cannot be
            built again, or with no end time.
    """
    from desflow.explain.analysis import analyze
    from desflow.explain.graph import build_graph
    from desflow.explain.periods import periods
    from desflow.explain.verify import verify as run_verify

    if self._low_level is not None:
        raise ValueError(
            "explain needs a YAML or a builder model. A low-level model does not "
            "declare which task follows which, or which resource a task uses: its "
            "code decides both during the run. Measure it with desflow run "
            "--replications"
        )
    self._check_tasks()
    graph = build_graph(self)
    explanation = analyze(
        graph,
        target,
        periods(self, graph, until),
        stopped=self._defaults.stop is not None,
    )
    if not verify:
        return explanation
    if self._defaults.source is None:
        raise ValueError(
            "verify needs a model it can build again; use desflow explain "
            "--verify FILE"
        )
    return run_verify(self._defaults.source, explanation, until, seed, replications)
```

##### arrival_loop

```python
arrival_loop(arrival_id)
```

Starts a generator function of your own when the run starts, as an arrival loop.

The function receives the `SimulationContext`, whose `wait_for_arrival()` waits for the next arrival.

Parameters:

| Name         | Type  | Description                                       | Default    |
| ------------ | ----- | ------------------------------------------------- | ---------- |
| `arrival_id` | `str` | The name of the arrival, as given to add_arrival. | *required* |

Source code in `src/desflow/builder/context.py`

```python
def arrival_loop(self, arrival_id: str) -> Callable:
    """
    Starts a generator function of your own when the run starts, as an arrival loop.

    The function receives the `SimulationContext`, whose `wait_for_arrival()` waits
    for the next arrival.

    Args:
        arrival_id: The name of the arrival, as given to `add_arrival`.
    """

    def decorator(user_func):
        self._startup_loops.append((user_func, arrival_id))
        return user_func

    return decorator
```

##### call

```python
call(task, *args, entity=None, upstream=None, **kwargs)
```

Starts a task as a child flow and returns its process.

The task runs with its own instance id, and so do the tasks its `next` leads to. The process ends when that flow ends: its value is the last task's finished payload, and it fails with `TaskFailed` when a task of the flow fails and no `on_fail` handles it. A flow started this way is not counted as the entity's flow finishing.

Parameters:

| Name       | Type                 | Description                                                | Default    |
| ---------- | -------------------- | ---------------------------------------------------------- | ---------- |
| `task`     | `str`                | The task's name.                                           | *required* |
| `*args`    | `Any`                | Positional arguments its function takes after the task id. | `()`       |
| `entity`   | `Optional[Entity]`   | The entity, such as the caller's own; a new one when None. | `None`     |
| `upstream` | `Optional[Upstream]` | What the task receives as upstream.                        | `None`     |
| `**kwargs` | `Any`                | Keyword arguments its function takes.                      | `{}`       |

Returns:

| Type      | Description                                                                      |
| --------- | -------------------------------------------------------------------------------- |
| `Process` | simpy.Process: The child flow. A failure nobody waits for does not stop the run. |

Raises:

| Type           | Description                      |
| -------------- | -------------------------------- |
| `RuntimeError` | If called before the run starts. |
| `ValueError`   | If no task has that name.        |

Source code in `src/desflow/builder/context.py`

```python
def call(
    self,
    task: str,
    *args: Any,
    entity: Optional[Entity] = None,
    upstream: Optional[Upstream] = None,
    **kwargs: Any,
) -> simpy.Process:
    """
    Starts a task as a child flow and returns its process.

    The task runs with its own instance id, and so do the tasks its `next`
    leads to. The process ends when that flow ends: its value is the last
    task's finished payload, and it fails with `TaskFailed` when a task of the
    flow fails and no `on_fail` handles it. A flow started this way is not
    counted as the entity's flow finishing.

    Args:
        task: The task's name.
        *args: Positional arguments its function takes after the task id.
        entity: The entity, such as the caller's own; a new one when None.
        upstream: What the task receives as `upstream`.
        **kwargs: Keyword arguments its function takes.

    Returns:
        simpy.Process: The child flow. A failure nobody waits for does not stop
            the run.

    Raises:
        RuntimeError: If called before the run starts.
        ValueError: If no task has that name.
    """
    if not self._env:
        raise RuntimeError(
            "Cannot call tasks before context is run; call them from a task or "
            "a process"
        )
    if task not in self._tasks.specs:
        raise ValueError(
            f"no task is called '{task}'"
            + (suggestion(task, self._tasks.specs) or "; add it with @app.task()")
        )
    if entity is None:
        entity = self._run.arrivals.new_entity(task, None)
    assert self._parts is not None  # the run is built
    return self._tasks.start(
        self,
        self._parts,
        task,
        entity,
        upstream,
        child=True,
        args=args or None,
        kwargs=kwargs,
    )
```

##### close

```python
close()
```

Ends a started run: publishes the last statistics, flushes and stops the egress connectors, then stops the ingress connectors. Closing twice does nothing.

Source code in `src/desflow/builder/context.py`

```python
def close(self) -> None:
    """
    Ends a started run: publishes the last statistics, flushes and stops the
    egress connectors, then stops the ingress connectors. Closing twice does
    nothing.
    """
    if self._env is not None and not self._closed:
        self._closed = True
        self.started = False
        if self.values is not None:
            self.values.report_refused()
        if self._run.arrival_run is not None:
            self._run.arrival_run.report_streams()
        try:
            self._env.teardown()
        finally:
            self._restore()
```

##### compile_parameters

```python
compile_parameters()
```

Compiles the builder state into the `SimParameter` that `run()` registers.

Useful before the run, to see which registry paths a configuration creates or to compare two configurations.

Returns:

| Name           | Type           | Description                                                                                    |
| -------------- | -------------- | ---------------------------------------------------------------------------------------------- |
| `SimParameter` | `SimParameter` | The parameters, sharing their config objects with the builder; run() registers a copy of them. |

Source code in `src/desflow/builder/context.py`

```python
def compile_parameters(self) -> SimParameter:
    """
    Compiles the builder state into the `SimParameter` that `run()` registers.

    Useful before the run, to see which registry paths a configuration creates
    or to compare two configurations.

    Returns:
        SimParameter: The parameters, sharing their config objects with the
            builder; `run()` registers a copy of them.
    """
    return SimParameter(
        sim_id=self.sim_id,
        resources=self._families.without(self._holders.resources_config),
        containers=self._families.without(self._holders.containers_config),
        stores=self._families.without(self._holders.stores_config),
        breakdowns=self._families.without(self._holders.breakdowns_config),
        service=self._services_config,
        arrival=self._arrivals.configs,
        variables=self._variables_config,
        faults=self._sinks.fault_rates(),
        incidents=self._incidents,
    )
```

##### family_read_problem

```python
family_read_problem(expression)
```

What is wrong with the way an expression reads families, or None: a family read without an index, or an index on a name that is no family.

Parameters:

| Name         | Type         | Description            | Default    |
| ------------ | ------------ | ---------------------- | ---------- |
| `expression` | `Expression` | The parsed expression. | *required* |

Returns:

| Type            | Description                                   |
| --------------- | --------------------------------------------- |
| `Optional[str]` | Optional\[str\]: The reason, naming the read. |

Source code in `src/desflow/builder/context.py`

```python
def family_read_problem(self, expression: Expression) -> Optional[str]:
    """What is wrong with the way an expression reads families, or None: a family
    read without an index, or an index on a name that is no family.

    Args:
        expression: The parsed expression.

    Returns:
        Optional[str]: The reason, naming the read.
    """
    return family_read_problem(expression, self._families.by_name)
```

##### finish

```python
finish()
```

Runs a started run to its end, then closes it, as the rest of `run()` does.

The end is `until`, the `stop` or the end of the drain that `start()` set up. After one or more `advance()` or `step()` calls it runs on from where they stopped. When `advance()` already reached the end, it returns at once with the end's value: `None` for `until` or a drain, the stop's value for a stop, and a failed stop's exception raised again. When `advance()` or `step()` has brought the clock to `until` or past it and there is no `stop` or `drain`, it returns `None` at once, as a run that ended at `until` does. When `step()` brought the clock to exactly `until`, the records hold one run's records (which end with the final statistics) plus those of the events at `until` that `step()` processed, as in SimPy; a statistics reading due at `until` is not published again, and the close adds only the values that changed after it. After steps past `until`, the run closes where the steps stopped, with the final statistics at that time. `close()` runs even when the run stops with an error or Ctrl+C.

Returns:

| Name  | Type  | Description                                                |
| ----- | ----- | ---------------------------------------------------------- |
| `Any` | `Any` | The value of the event that stopped the run, as for run(). |

Raises:

| Type           | Description                                        |
| -------------- | -------------------------------------------------- |
| `RuntimeError` | If the run has not started.                        |
| `SignalFailed` | If the signal that stop names fails, as for run(). |

Source code in `src/desflow/builder/context.py`

```python
def finish(self) -> Any:
    """
    Runs a started run to its end, then closes it, as the rest of `run()` does.

    The end is `until`, the `stop` or the end of the drain that `start()` set
    up. After one or more `advance()` or `step()` calls it runs on from where
    they stopped. When `advance()` already reached the end, it returns at once
    with the end's value: `None` for `until` or a drain, the stop's value for a
    stop, and a failed stop's exception raised again. When `advance()` or `step()`
    has brought the clock to `until` or past it and there is no `stop` or `drain`,
    it returns `None` at once, as a run that ended at `until` does. When `step()`
    brought the clock to exactly `until`, the records hold one run's records
    (which end with the final statistics) plus those of the events at `until`
    that `step()` processed, as in SimPy; a statistics reading due at `until`
    is not published again, and the close adds only the values that changed
    after it. After steps past `until`, the run closes where the steps stopped,
    with the final statistics at that time.
    `close()` runs even when the run stops with an error or Ctrl+C.

    Returns:
        Any: The value of the event that stopped the run, as for `run()`.

    Raises:
        RuntimeError: If the run has not started.
        SignalFailed: If the signal that `stop` names fails, as for `run()`.
    """
    if self._env is None or not self.started:
        raise RuntimeError("finish() needs a run that start() has started")
    try:
        if not self._run.moved:
            self._run_plan()
        if self._run.stopped:
            return None
        if self._run.end is not None:
            if self._run.end.callbacks is None and not self._run.end.ok:
                # `env.run(until=...)` returns the value of a processed event,
                # so a failed stop that advance() reached is raised here
                raise self._run.end.value
            return self._run_env(self._run.end)
        if self._run_ended():
            # advance() or step() already reached until, where a run ends
            return None
        return self._run_env(self._run.until)
    finally:
        self.close()
```

##### flush

```python
flush()
```

Sends the records a started run has published so far, and waits until each sink has written the ones routed to it.

The sinks write from another thread, so after `advance()` returns a sink can still be writing records of the segment. Call `flush()` when something outside the run must see all of them before the run goes on, such as another process that writes to the same Kafka topic and must not get ahead of this one. The run stays open and its sinks keep running; the records are the same as without the call. A Kafka sink has written a record when the broker has confirmed it. A failed write is handled as during the run, and a sink counts as done with a batch when it asks its queue for the next one.

Raises:

| Type           | Description                                                                                                                                           |
| -------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------- |
| `RuntimeError` | If the run has not started or is closed, a sink has ended with an error, or a sink writes nothing for 30 seconds while it still has records to write. |

Source code in `src/desflow/builder/context.py`

```python
def flush(self) -> None:
    """
    Sends the records a started run has published so far, and waits until each
    sink has written the ones routed to it.

    The sinks write from another thread, so after `advance()` returns a sink can
    still be writing records of the segment. Call `flush()` when something outside
    the run must see all of them before the run goes on, such as another process
    that writes to the same Kafka topic and must not get ahead of this one. The run
    stays open and its sinks keep running; the records are the same as without the
    call. A Kafka sink has written a record when the broker has confirmed it. A
    failed write is handled as during the run, and a sink counts as done with a
    batch when it asks its queue for the next one.

    Raises:
        RuntimeError: If the run has not started or is closed, a sink has ended
            with an error, or a sink writes nothing for 30 seconds while it still
            has records to write.
    """
    self._started_env("flush()").flush_egress()
```

##### from_yaml

```python
from_yaml(path, preview=None, variables=None, now=None)
```

Builds a context from a YAML blueprint file.

The blueprint is validated before anything is built, and every error names the file and line. The context is built through the same builder methods a Python script calls, so the result is the same simulation.

Parameters:

| Name        | Type                          | Description                                                                                                                                                                                                                                                                                                                                      | Default    |
| ----------- | ----------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ---------- |
| `path`      | `Union[str, Path]`            | The blueprint file.                                                                                                                                                                                                                                                                                                                              | *required* |
| `preview`   | `Optional[Preview]`           | The preview desflow run --sample and --stdout make. Every egress entry is replaced by a JSON console on stdout and run.before is not called, because it prepares sinks the preview does not use. A sample also leaves out the ingress, and runs unpaced from logical_start_time, with go_live_at cleared, until it has printed that many events. | `None`     |
| `variables` | `Optional[Mapping[str, str]]` | Values for ${NAME} in the file and the files it includes, used before the environment, as desflow run --var NAME=VALUE gives them.                                                                                                                                                                                                               | `None`     |
| `now`       | `Optional[datetime]`          | The moment that now and relative times such as -1d in the file count from, with a time zone. The moment the file is read, when not given.                                                                                                                                                                                                        | `None`     |

Returns:

| Name                | Type                | Description                                                                                                                                                                        |
| ------------------- | ------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `SimulationContext` | `SimulationContext` | The built context. Its run() calls the blueprint's run.before functions first, and uses run.until, run.stop and run.drain for whichever of until, stop and drain it is not passed. |

Raises:

| Type             | Description                  |
| ---------------- | ---------------------------- |
| `BlueprintError` | If the blueprint is invalid. |

Example

```python
app = SimulationContext.from_yaml("examples/yaml/local.yaml")
app.run()
```

Source code in `src/desflow/builder/context.py`

````python
@classmethod
def from_yaml(
    cls,
    path: Union[str, Path],
    preview: Optional["Preview"] = None,
    variables: Optional[Mapping[str, str]] = None,
    now: Optional[datetime] = None,
) -> "SimulationContext":
    """
    Builds a context from a YAML blueprint file.

    The blueprint is validated before anything is built, and every error names
    the file and line. The context is built through the same builder methods a
    Python script calls, so the result is the same simulation.

    Args:
        path: The blueprint file.
        preview: The preview `desflow run --sample` and `--stdout` make. Every
            egress entry is replaced by a JSON console on stdout and
            `run.before` is not called, because it prepares sinks the preview
            does not use. A sample also leaves out the ingress, and runs
            unpaced from `logical_start_time`, with `go_live_at` cleared, until
            it has printed that many events.
        variables: Values for `${NAME}` in the file and the files it includes,
            used before the environment, as `desflow run --var NAME=VALUE` gives
            them.
        now: The moment that `now` and relative times such as `-1d` in the file
            count from, with a time zone. The moment the file is read, when not
            given.

    Returns:
        SimulationContext: The built context. Its `run()` calls the blueprint's
            `run.before` functions first, and uses `run.until`, `run.stop` and
            `run.drain` for whichever of `until`, `stop` and `drain` it is not
            passed.

    Raises:
        BlueprintError: If the blueprint is invalid.

    Example:
        ```python
        app = SimulationContext.from_yaml("examples/yaml/local.yaml")
        app.run()
        ```
    """
    from desflow.blueprint.build import build, run_as_sample

    context, run = build(path, preview, variables, now)
    context._defaults.until = run.until
    context._defaults.stop = run.stop
    context._defaults.drain = run.drain_setting()
    context._defaults.unhandled = run.on_unhandled_failure
    context._defaults.segments = _segment_plan(run)
    context._defaults.steps = run.steps
    context._defaults.sync = run.sync
    if preview is None:
        context._defaults.before_run = list(run.before)
    elif run.before:
        logger.warning("run.before skipped: preview runs use no real sinks")
    if preview is not None:
        run_as_sample(context, preview)
    # Quoted as the shell reads it; the seed is filled in later, so braces in
    # the path are doubled
    shown = shlex.quote(str(path)).replace("{", "{{").replace("}", "}}")
    context._defaults.repeat_hint = (
        f"Repeat it with: desflow run {shown} --seed {{seed}}"
    )
    # A copy that `analyze(verify=True)` builds reads the same variables
    context._defaults.source = (
        functools.partial(cls.from_yaml, path, variables=dict(variables))
        if variables
        else Path(path)
    )
    return context
````

##### get_container

```python
get_container(container_id)
```

Retrieves an active `DynamicContainer`.

Parameters:

| Name           | Type  | Description           | Default    |
| -------------- | ----- | --------------------- | ---------- |
| `container_id` | `str` | The container's name. | *required* |

Returns:

| Name               | Type               | Description    |
| ------------------ | ------------------ | -------------- |
| `DynamicContainer` | `DynamicContainer` | The container. |

Raises:

| Type           | Description                                                                                 |
| -------------- | ------------------------------------------------------------------------------------------- |
| `RuntimeError` | If called during the Builder Phase.                                                         |
| `KeyError`     | If the model has no such holder, or the last start failed before it made the run's holders. |

Source code in `src/desflow/builder/context.py`

```python
def get_container(self, container_id: str) -> DynamicContainer:
    """
    Retrieves an active `DynamicContainer`.

    Args:
        container_id: The container's name.

    Returns:
        DynamicContainer: The container.

    Raises:
        RuntimeError: If called during the Builder Phase.
        KeyError: If the model has no such holder, or the last start failed
            before it made the run's holders.
    """
    if not self._env:
        raise RuntimeError("Containers are not instantiated until context is run.")
    holders = self._run.holder_run
    if holders is None:
        # The last start failed before it made the run's holders
        raise KeyError(container_id)
    return holders.containers[container_id]
```

##### get_resource

```python
get_resource(resource_id)
```

Returns the resource a running model built: a `DynamicResource`, or the `ResourceBase` subclass its `type` names.

Parameters:

| Name          | Type  | Description                                    | Default    |
| ------------- | ----- | ---------------------------------------------- | ---------- |
| `resource_id` | `str` | The resource's name, as given to add_resource. | *required* |

Returns:

| Name           | Type           | Description                                  |
| -------------- | -------------- | -------------------------------------------- |
| `ResourceBase` | `ResourceBase` | The resource, for raw requests and readings. |

Raises:

| Type           | Description                                                                                 |
| -------------- | ------------------------------------------------------------------------------------------- |
| `RuntimeError` | If called before the run has started.                                                       |
| `KeyError`     | If the model has no such holder, or the last start failed before it made the run's holders. |

Source code in `src/desflow/builder/context.py`

```python
def get_resource(self, resource_id: str) -> ResourceBase:
    """Returns the resource a running model built: a `DynamicResource`, or the
    `ResourceBase` subclass its `type` names.

    Args:
        resource_id: The resource's name, as given to `add_resource`.

    Returns:
        ResourceBase: The resource, for raw requests and readings.

    Raises:
        RuntimeError: If called before the run has started.
        KeyError: If the model has no such holder, or the last start failed
            before it made the run's holders.
    """
    if not self._env:
        raise RuntimeError("Resources are not instantiated until context is run.")
    holders = self._run.holder_run
    if holders is None:
        # The last start failed before it made the run's holders
        raise KeyError(resource_id)
    return holders.resources[resource_id]
```

##### get_store

```python
get_store(store_id)
```

Retrieves an active `DynamicStore`.

Parameters:

| Name       | Type  | Description       | Default    |
| ---------- | ----- | ----------------- | ---------- |
| `store_id` | `str` | The store's name. | *required* |

Returns:

| Name           | Type           | Description |
| -------------- | -------------- | ----------- |
| `DynamicStore` | `DynamicStore` | The store.  |

Raises:

| Type           | Description                                                                                 |
| -------------- | ------------------------------------------------------------------------------------------- |
| `RuntimeError` | If called during the Builder Phase.                                                         |
| `KeyError`     | If the model has no such holder, or the last start failed before it made the run's holders. |

Source code in `src/desflow/builder/context.py`

```python
def get_store(self, store_id: str) -> DynamicStore:
    """
    Retrieves an active `DynamicStore`.

    Args:
        store_id: The store's name.

    Returns:
        DynamicStore: The store.

    Raises:
        RuntimeError: If called during the Builder Phase.
        KeyError: If the model has no such holder, or the last start failed
            before it made the run's holders.
    """
    if not self._env:
        raise RuntimeError("Stores are not instantiated until context is run.")
    holders = self._run.holder_run
    if holders is None:
        # The last start failed before it made the run's holders
        raise KeyError(store_id)
    return holders.stores[store_id]
```

##### interrupt

```python
interrupt(task, where=None, cause=None)
```

Interrupts every running instance of a task whose condition holds.

Each instance receives SimPy's `Interrupt` with `cause`, publishes `interrupted` and follows its task's `on_interrupt`. The caller's own instance is never interrupted, and an instance that has finished is not running.

Parameters:

| Name    | Type                           | Description                                                                                                                                                                               | Default    |
| ------- | ------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `task`  | `str`                          | The task's name.                                                                                                                                                                          | *required* |
| `where` | `Union[str, Expression, None]` | A condition read for each instance, such as "attr.order == 3", in that instance's scope; a branch of its wait reads as not done until the wait has ended. None interrupts every instance. | `None`     |
| `cause` | `Any`                          | What the instances receive as the interrupt's cause, published as the record's cause.                                                                                                     | `None`     |

Returns:

| Name  | Type  | Description                          |
| ----- | ----- | ------------------------------------ |
| `int` | `int` | How many instances were interrupted. |

Raises:

| Type           | Description                      |
| -------------- | -------------------------------- |
| `RuntimeError` | If called before the run starts. |
| `ValueError`   | If no task has that name.        |

Source code in `src/desflow/builder/context.py`

```python
def interrupt(
    self,
    task: str,
    where: Union[str, Expression, None] = None,
    cause: Any = None,
) -> int:
    """
    Interrupts every running instance of a task whose condition holds.

    Each instance receives SimPy's `Interrupt` with `cause`, publishes
    `interrupted` and follows its task's `on_interrupt`. The caller's own
    instance is never interrupted, and an instance that has finished is not
    running.

    Args:
        task: The task's name.
        where: A condition read for each instance, such as `"attr.order == 3"`,
            in that instance's scope; a branch of its wait reads as not done
            until the wait has ended. None interrupts every instance.
        cause: What the instances receive as the interrupt's cause, published
            as the record's `cause`.

    Returns:
        int: How many instances were interrupted.

    Raises:
        RuntimeError: If called before the run starts.
        ValueError: If no task has that name.
    """
    if not self._env:
        raise RuntimeError(
            "Cannot interrupt tasks before context is run; interrupt them from a "
            "task, a process or a scenario step"
        )
    if task not in self._tasks.specs:
        raise ValueError(
            f"no task is called '{task}'"
            + (suggestion(task, self._tasks.specs) or "; add it with @app.task()")
        )
    condition = parse_once(where) if isinstance(where, str) else where
    active = self._env.active_process
    count = 0
    for run in list(self._run.running.get(task, [])):
        process = run.flow.process
        if process is None or process is active or not process.is_alive:
            continue
        if condition is not None and not condition.evaluate(_wait_so_far(run)):
            continue
        process.interrupt(cause)
        count += 1
    return count
```

##### next_instance

```python
next_instance(task)
```

Returns the next instance id of a task, counting from 0.

Each task has one counter, which `next` uses when it starts the task. An arrival loop that spawns a task by hand takes the id from here too, so a task started both by an arrival and by `next` never repeats an id.

Parameters:

| Name   | Type  | Description      | Default    |
| ------ | ----- | ---------------- | ---------- |
| `task` | `str` | The task's name. | *required* |

Returns:

| Name  | Type  | Description                  |
| ----- | ----- | ---------------------------- |
| `int` | `int` | The task's next instance id. |

Source code in `src/desflow/builder/context.py`

```python
def next_instance(self, task: str) -> int:
    """
    Returns the next instance id of a task, counting from 0.

    Each task has one counter, which `next` uses when it starts the task. An
    arrival loop that spawns a task by hand takes the id from here too, so a
    task started both by an arrival and by `next` never repeats an id.

    Args:
        task: The task's name.

    Returns:
        int: The task's next instance id.
    """
    return self._run.next_instance(task)
```

##### note_values

```python
note_values(task, *places)
```

Notes what the values of a place read from other records, so the run keeps what they need: the rows of the tasks a `lookup` or `aggregate` names, and the last payload of a task whose values hold a `previous`. A task with a `lookup` does not start before each task it names has a row.

A blueprint calls this for the places that `task()` cannot see, such as a payload and an arrival's `attributes`. A builder script needs it only to search a place of its own.

Parameters:

| Name     | Type            | Description                                                                                                     | Default    |
| -------- | --------------- | --------------------------------------------------------------------------------------------------------------- | ---------- |
| `task`   | `Optional[str]` | The task whose values the places are, or None for a place that belongs to no task.                              | *required* |
| `places` | `Any`           | Values: generators, mappings, lists or constants, or a Template (its payload, vars and vars_once are searched). | `()`       |

Raises:

| Type        | Description                                                 |
| ----------- | ----------------------------------------------------------- |
| `TypeError` | If a place is a set or an iterator, which are not searched. |

Source code in `src/desflow/builder/context.py`

```python
def note_values(self, task: Optional[str], *places: Any) -> None:
    """Notes what the values of a place read from other records, so the run keeps
    what they need: the rows of the tasks a `lookup` or `aggregate` names, and the
    last payload of a task whose values hold a `previous`. A task with a `lookup`
    does not start before each task it names has a row.

    A blueprint calls this for the places that `task()` cannot see, such as a
    payload and an arrival's `attributes`. A builder script needs it only to
    search a place of its own.

    Args:
        task: The task whose values the places are, or None for a place that
            belongs to no task.
        places: Values: generators, mappings, lists or constants, or a `Template`
            (its `payload`, `vars` and `vars_once` are searched).

    Raises:
        TypeError: If a place is a set or an iterator, which are not searched.
    """
    gates, rows, previous = looked_up(*places)
    self._tasks.row_targets |= rows
    if task is not None:
        if gates:
            self._tasks.gates.setdefault(task, set()).update(gates)
        if previous:
            self._tasks.previous_users.add(task)
```

##### peek

```python
peek()
```

Returns the time of the next model event of a started run, or infinity if none.

The events of desflow's own, such as a statistics reading or a flush timer, are not counted. It is infinity once a `row` with `on_end: stop` or the last entry of `run.segments` has ended the run, because `step()` runs no more. After `close()` it still gives the time of the next event, which `step()` no longer runs.

Raises:

| Type           | Description                 |
| -------------- | --------------------------- |
| `RuntimeError` | If the run has not started. |

Source code in `src/desflow/builder/context.py`

```python
def peek(self) -> float:
    """
    Returns the time of the next model event of a started run, or infinity if none.

    The events of desflow's own, such as a statistics reading or a flush timer,
    are not counted. It is infinity once a `row` with `on_end: stop` or the last
    entry of `run.segments` has ended the run, because `step()` runs no more. After
    `close()` it still gives the time of the next event, which `step()` no longer
    runs.

    Raises:
        RuntimeError: If the run has not started.
    """
    env = self.env
    if not self._built:
        raise RuntimeError("peek() needs a run that start() has started")
    return math.inf if self._run.stopped else env.peek()
```

##### publish

```python
publish(metric_name, value)
```

Publishes a telemetry value, named `<sim_id>.<metric_name>`, to the sinks.

Parameters:

| Name          | Type  | Description                                               | Default    |
| ------------- | ----- | --------------------------------------------------------- | ---------- |
| `metric_name` | `str` | The value's name, after the sim id, such as packers_free. | *required* |
| `value`       | `Any` | The value, which must be a JSON value.                    | *required* |

Raises:

| Type           | Description                           |
| -------------- | ------------------------------------- |
| `RuntimeError` | If called before the run has started. |

Source code in `src/desflow/builder/context.py`

```python
def publish(self, metric_name: str, value: Any) -> None:
    """Publishes a telemetry value, named `<sim_id>.<metric_name>`, to the sinks.

    Args:
        metric_name: The value's name, after the sim id, such as `packers_free`.
        value: The value, which must be a JSON value.

    Raises:
        RuntimeError: If called before the run has started.
    """
    if not self._env:
        raise RuntimeError("Cannot publish telemetry before context is run.")
    self._env.publish_telemetry(f"{self.sim_id}.{metric_name}", value)
```

##### registry_paths

```python
registry_paths()
```

Returns the registry paths a run will have, with their starting values.

It builds the registry the way a run does, runs no model code but the function of `add_low_level`, and starts no connector or thread. A server's inspector uses it to list the paths a live change can set.

A capacity with no limit has the value `math.inf`, which JSON cannot hold, so a caller that writes JSON converts it.

Returns:

| Type             | Description                                                                                                                          |
| ---------------- | ------------------------------------------------------------------------------------------------------------------------------------ |
| `Dict[str, Any]` | Dict\[str, Any\]: Each path, such as Shop.resources.packers.current_cap, with its starting value, in the order a run registers them. |

Raises:

| Type         | Description                                                                  |
| ------------ | ---------------------------------------------------------------------------- |
| `ValueError` | If the registry refuses the model's parameters, as a run would at its start. |

Source code in `src/desflow/builder/context.py`

```python
def registry_paths(self) -> Dict[str, Any]:
    """
    Returns the registry paths a run will have, with their starting values.

    It builds the registry the way a run does, runs no model code but the
    function of `add_low_level`, and starts no connector or thread. A server's inspector uses it to list the paths a live
    change can set.

    A capacity with no limit has the value `math.inf`, which JSON cannot hold,
    so a caller that writes JSON converts it.

    Returns:
        Dict[str, Any]: Each path, such as `Shop.resources.packers.current_cap`,
            with its starting value, in the order a run registers them.

    Raises:
        ValueError: If the registry refuses the model's parameters, as a run
            would at its start.
    """
    registry = scratch_registry(self)
    return {path: registry.get(path).value for path in registry.paths()}
```

##### run

```python
run(
    until=None,
    stop=None,
    drain=None,
    on_unhandled_failure=None,
    segments=None,
    steps=None,
    sync=None,
)
```

Runs the model to its end.

`run()` is `start()`, then SimPy's `env.run` until the end, then `close()`, which runs even when the run stops with an error or Ctrl+C.

Parameters:

| Name                   | Type             | Description                                                                                                                                                                                                                                                                                                                                                                             | Default |
| ---------------------- | ---------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------- |
| `until`                | `Any`            | The simulation time at which the run ends, in seconds or as a duration such as "1 week" or "8 hours". If None, a context built by from_yaml uses the blueprint's run.until, and otherwise the run goes on until nothing is left to happen. An event due at exactly until does not run, as in SimPy.                                                                                     | `None`  |
| `stop`                 | `Any`            | Ends the run before until when it happens: Stop(signal=name), or the signal's name, for the next firing of a signal; Stop(condition="...") for the first moment a condition holds; or a function of the context, called once the run is built, that returns a SimPy event, such as lambda c: c.signal("closing").wait(). When it happens at the same time as until, until ends the run. | `None`  |
| `drain`                | `Any`            | At until, stop the arrivals and keep running until no entity is in the model: True, or Drain(limit=duration) to stop at the latest that long after until. Needs until.                                                                                                                                                                                                                  | `None`  |
| `on_unhandled_failure` | `Optional[str]`  | "stop" or "continue", as run.on_unhandled_failure.                                                                                                                                                                                                                                                                                                                                      | `None`  |
| `segments`             | `Any`            | Runs the model in parts and publishes system.simulation.segment after each, as run.segments does: a list of Segment, or {"every": seconds} for equal parts up to until. A context built by from_yaml uses the blueprint's run.segments when this is None.                                                                                                                               | `None`  |
| `steps`                | `Optional[bool]` | True publishes system.simulation.step after each model event, as run.steps does. Not with segments, stop or drain.                                                                                                                                                                                                                                                                      | `None`  |
| `sync`                 | `Optional[bool]` | True calls env.sync() as the run starts, as run.sync does.                                                                                                                                                                                                                                                                                                                              | `None`  |

Returns:

| Name  | Type  | Description                                                                                                                                                                                                                                                    |
| ----- | ----- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `Any` | `Any` | The value of the event that stopped the run, as SimPy's env.run returns it: a signal's value for a stop on a signal, True for a condition, and a stop function's event value. None when until or a drain ends the run, or when until and stop happen together. |

Raises:

| Type           | Description                                                                                                                                                |
| -------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ValueError`   | If a task's next, priority, get or put names something the context does not define, or stop or drain is malformed.                                         |
| `SignalFailed` | If the signal that stop names fails. Any exception of a failed stop event is raised the same way. The run closes first, and the sinks receive the records. |

Source code in `src/desflow/builder/context.py`

```python
def run(
    self,
    until: Any = None,
    stop: Any = None,
    drain: Any = None,
    on_unhandled_failure: Optional[str] = None,
    segments: Any = None,
    steps: Optional[bool] = None,
    sync: Optional[bool] = None,
) -> Any:
    """
    Runs the model to its end.

    `run()` is `start()`, then SimPy's `env.run` until the end, then `close()`,
    which runs even when the run stops with an error or Ctrl+C.

    Args:
        until: The simulation time at which the run ends, in seconds or as a
            duration such as "1 week" or "8 hours". If None, a context
            built by `from_yaml` uses the blueprint's `run.until`, and otherwise
            the run goes on until nothing is left to happen. An event due at
            exactly `until` does not run, as in SimPy.
        stop: Ends the run before `until` when it happens: `Stop(signal=name)`,
            or the signal's name, for the next firing of a signal;
            `Stop(condition="...")` for the first moment a condition holds; or
            a function of the context, called once the run is built, that
            returns a SimPy event, such as `lambda c: c.signal("closing").wait()`.
            When it happens at the same time as `until`, `until` ends the run.
        drain: At `until`, stop the arrivals and keep running until no entity
            is in the model: True, or `Drain(limit=duration)` to stop at the
            latest that long after `until`. Needs `until`.
        on_unhandled_failure: `"stop"` or `"continue"`, as `run.on_unhandled_failure`.
        segments: Runs the model in parts and publishes `system.simulation.segment`
            after each, as `run.segments` does: a list of `Segment`, or
            `{"every": seconds}` for equal parts up to `until`. A context built
            by `from_yaml` uses the blueprint's `run.segments` when this is None.
        steps: True publishes `system.simulation.step` after each model event,
            as `run.steps` does. Not with `segments`, `stop` or `drain`.
        sync: True calls `env.sync()` as the run starts, as `run.sync` does.

    Returns:
        Any: The value of the event that stopped the run, as SimPy's `env.run`
            returns it: a signal's value for a `stop` on a signal, True for a
            condition, and a stop function's event value. None when `until` or
            a drain ends the run, or when `until` and `stop` happen together.

    Raises:
        ValueError: If a task's `next`, `priority`, `get` or `put` names something
            the context does not define, or `stop` or `drain` is malformed.
        SignalFailed: If the signal that `stop` names fails. Any exception of a
            failed stop event is raised the same way. The run closes first, and
            the sinks receive the records.
    """
    self.start(
        until,
        stop,
        drain,
        on_unhandled_failure=on_unhandled_failure,
        segments=segments,
        steps=steps,
        sync=sync,
    )
    return self.finish()
```

##### signal

```python
signal(name)
```

Returns a declared signal, to fire, fail or wait for from a process.

Parameters:

| Name   | Type  | Description                 | Default    |
| ------ | ----- | --------------------------- | ---------- |
| `name` | `str` | A name add_signal declared. | *required* |

Returns:

| Name     | Type     | Description                                                                 |
| -------- | -------- | --------------------------------------------------------------------------- |
| `Signal` | `Signal` | The signal: fire(value), fail(reason), wait(), and its count, ok and value. |

Raises:

| Type           | Description                      |
| -------------- | -------------------------------- |
| `RuntimeError` | If called before the run starts. |

Source code in `src/desflow/builder/context.py`

```python
def signal(self, name: str) -> Signal:
    """
    Returns a declared signal, to fire, fail or wait for from a process.

    Args:
        name: A name `add_signal` declared.

    Returns:
        Signal: The signal: `fire(value)`, `fail(reason)`, `wait()`, and its
            `count`, `ok` and `value`.

    Raises:
        RuntimeError: If called before the run starts.
    """
    if not self._env:
        raise RuntimeError(
            "Signals are not created until context is run; read them from a "
            "task or a process"
        )
    return self._run.signals.made[name]
```

##### spawn

```python
spawn(process, delay=None)
```

Starts a generator as a SimPy process, such as a task instance.

Use it for logic that a task cannot express, written as in SimPy.

Parameters:

| Name      | Type              | Description                                                                                                        | Default    |
| --------- | ----------------- | ------------------------------------------------------------------------------------------------------------------ | ---------- |
| `process` | `Any`             | A generator, such as pack_order(task_id, entity=entity).                                                           | *required* |
| `delay`   | `Optional[float]` | Seconds to wait before starting it, as SimPy's start_delayed. None starts it now; a value of 0 or less is refused. | `None`     |

Returns:

| Type      | Description                                                                                                                                                                                                                                           |
| --------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `Process` | simpy.Process: The process. Yield it to wait until it ends; its value is what the generator returns, and is_alive, triggered, ok and value inspect it, as in SimPy. With delay the returned process is the helper whose value is the started process. |

Raises:

| Type         | Description                                           |
| ------------ | ----------------------------------------------------- |
| `ValueError` | If delay is 0 or less, as SimPy's start_delayed does. |

Source code in `src/desflow/builder/context.py`

```python
def spawn(self, process: Any, delay: Optional[float] = None) -> simpy.Process:
    """
    Starts a generator as a SimPy process, such as a task instance.

    Use it for logic that a task cannot express, written as in SimPy.

    Args:
        process: A generator, such as `pack_order(task_id, entity=entity)`.
        delay: Seconds to wait before starting it, as SimPy's `start_delayed`.
            None starts it now; a value of 0 or less is refused.

    Returns:
        simpy.Process: The process. Yield it to wait until it ends; its value is
            what the generator returns, and `is_alive`, `triggered`, `ok` and
            `value` inspect it, as in SimPy. With `delay` the returned process is
            the helper whose value is the started process.

    Raises:
        ValueError: If `delay` is 0 or less, as SimPy's `start_delayed` does.
    """
    if not self._env:
        raise RuntimeError("Cannot spawn processes before context is run.")
    if delay is None:
        started = self._env.process(process)
        run = self._runs_of.pop(process, None)
        if run is not None:
            # A task instance is reachable by `interrupt` from the step it starts in
            run.reach(started)
        return started
    import simpy.util

    return simpy.util.start_delayed(self._env, process, delay)
```

##### start

```python
start(
    until=None,
    stop=None,
    drain=None,
    *,
    seed=None,
    overrides=None,
    stats=None,
    egress=True,
    ingress=True,
    run_settings=True,
    on_unhandled_failure=None,
    source=None,
    actor=None,
    reason=None,
    segments=None,
    steps=None,
    sync=None,
)
```

Builds and starts everything `run()` does before the clock moves.

It checks the tasks, calls the blueprint's `run.before` functions, builds the environment, the sampler, the statistics, the parameters, the connectors, the resources, stores and containers, and starts every loop and process. Then `step()` processes one event at a time and `peek()` reads the time of the next, as SimPy's `env.step()` and `env.peek()` do; `close()` ends the run. A context built by `from_yaml` takes its `run` section's values.

Replications and experiments start each run here too, with the arguments after `drain`, and finish it with `finish()`, so a replication builds and ends exactly as `run()` does, `run.stop` and `run.drain` included.

Parameters:

| Name           | Type                          | Description                                                                                                                                                           | Default |
| -------------- | ----------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------- |
| `until`        | `Any`                         | As for run(). With step() it is not enforced: peek() tells you when to stop.                                                                                          | `None`  |
| `stop`         | `Any`                         | As for run().                                                                                                                                                         | `None`  |
| `drain`        | `Any`                         | As for run().                                                                                                                                                         | `None`  |
| `seed`         | `Optional[int]`               | The run's seed, in place of random_seed.                                                                                                                              | `None`  |
| `overrides`    | `Optional[Mapping[str, Any]]` | Registry paths and the values they take before the clock starts, applied as a live update is, except that a value the registry would refuse or clamp raises.          | `None`  |
| `stats`        | `Optional[str]`               | The lowest statistics level the run keeps; a higher level set with with_stats stays.                                                                                  | `None`  |
| `egress`       | `bool`                        | False builds the run without its sinks and without the statistics timer, as a replication runs: nothing receives its records, and its statistics are read at the end. | `True`  |
| `ingress`      | `bool`                        | False builds the run without its ingress, so no connector listens for parameter changes.                                                                              | `True`  |
| `run_settings` | `bool`                        | False leaves out a blueprint's run.until, run.stop and run.drain, for a run whose clock never moves, such as the one that sends replications' summary to the sinks.   | `True`  |
| `source`       | `Optional[str]`               | How the ParamChange of each override describes it: where it came from, such as "user".                                                                                | `None`  |
| `actor`        | `Optional[str]`               | How the ParamChange of each override describes it: who made it.                                                                                                       | `None`  |
| `reason`       | `Optional[str]`               | How the ParamChange of each override describes it: why.                                                                                                               | `None`  |
| `segments`     | `Any`                         | As for run(). The segments and the steps run in finish(), and only when advance and step have not moved the run.                                                      | `None`  |
| `steps`        | `Optional[bool]`              | As for run().                                                                                                                                                         | `None`  |
| `sync`         | `Optional[bool]`              | As for run().                                                                                                                                                         | `None`  |

Returns:

| Name                         | Type                         | Description                        |
| ---------------------------- | ---------------------------- | ---------------------------------- |
| `DynamicRealtimeEnvironment` | `DynamicRealtimeEnvironment` | The environment, also context.env. |

Raises:

| Type         | Description                                                                                                                                                                                                                                                                                                                      |
| ------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ValueError` | As for run(); or segments is malformed, a segment's look names a task that does not exist, or {"every": ...} has no until; or steps is used with segments, or steps or sync is not a bool; or stats is not a level, or an override's path does not exist or its value is refused, or a trace sink has no with_stats(trace=True). |

Source code in `src/desflow/builder/context.py`

```python
def start(
    self,
    until: Any = None,
    stop: Any = None,
    drain: Any = None,
    *,
    seed: Optional[int] = None,
    overrides: Optional[Mapping[str, Any]] = None,
    stats: Optional[str] = None,
    egress: bool = True,
    ingress: bool = True,
    run_settings: bool = True,
    on_unhandled_failure: Optional[str] = None,
    source: Optional[str] = None,
    actor: Optional[str] = None,
    reason: Optional[str] = None,
    segments: Any = None,
    steps: Optional[bool] = None,
    sync: Optional[bool] = None,
) -> DynamicRealtimeEnvironment:
    """
    Builds and starts everything `run()` does before the clock moves.

    It checks the tasks, calls the blueprint's `run.before` functions, builds the
    environment, the sampler, the statistics, the parameters, the connectors,
    the resources, stores and containers, and starts every loop and process.
    Then `step()` processes one event at a time and `peek()` reads the time of
    the next, as SimPy's `env.step()` and `env.peek()` do; `close()` ends the
    run. A context built by `from_yaml` takes its `run` section's values.

    Replications and experiments start each run here too, with the arguments after
    `drain`, and finish it with `finish()`, so a replication builds and ends
    exactly as `run()` does, `run.stop` and `run.drain` included.

    Args:
        until: As for `run()`. With `step()` it is not enforced: `peek()` tells
            you when to stop.
        stop: As for `run()`.
        drain: As for `run()`.
        seed: The run's seed, in place of `random_seed`.
        overrides: Registry paths and the values they take before the clock
            starts, applied as a live update is, except that a value the
            registry would refuse or clamp raises.
        stats: The lowest statistics level the run keeps; a higher level set
            with `with_stats` stays.
        egress: False builds the run without its sinks and without the
            statistics timer, as a replication runs: nothing receives its
            records, and its statistics are read at the end.
        ingress: False builds the run without its ingress, so no connector
            listens for parameter changes.
        run_settings: False leaves out a blueprint's `run.until`, `run.stop`
            and `run.drain`, for a run whose clock never moves, such as the
            one that sends replications' summary to the sinks.
        source: How the `ParamChange` of each override describes it: where it
            came from, such as `"user"`.
        actor: How the `ParamChange` of each override describes it: who made it.
        reason: How the `ParamChange` of each override describes it: why.
        segments: As for `run()`. The segments and the steps run in `finish()`,
            and only when `advance` and `step` have not moved the run.
        steps: As for `run()`.
        sync: As for `run()`.

    Returns:
        DynamicRealtimeEnvironment: The environment, also `context.env`.

    Raises:
        ValueError: As for `run()`; or `segments` is malformed, a segment's
            `look` names a task that does not exist, or `{"every": ...}` has no
            `until`; or `steps` is used with `segments`, or `steps` or `sync` is
            not a bool; or `stats` is not a level, or an override's path does not
            exist or its value is refused, or a trace sink has no
            `with_stats(trace=True)`.
    """
    stop, drain, segments = (
        kinds.plain(stop),
        kinds.plain(drain),
        kinds.plain(segments),
    )
    if until is None and run_settings:
        until = self._defaults.until
    if stop is None and run_settings:
        stop = self._defaults.stop
    if drain is None and run_settings:
        drain = self._defaults.drain
    if on_unhandled_failure is None:
        on_unhandled_failure = (
            self._defaults.unhandled if run_settings else "continue"
        )
    # Held in locals and written to the run state after every check passes, so a
    # refused start leaves the run that is open as it was
    if segments is not None:
        run_segments = _segments_arg(segments)
    elif run_settings:
        run_segments = self._defaults.segments
    else:
        run_segments = None
    run_steps = _flag_arg(
        "steps", steps, self._defaults.steps if run_settings else False
    )
    run_sync = _flag_arg(
        "sync", sync, self._defaults.sync if run_settings else False
    )
    # Read before any connector starts its thread, so a bad value stops the run
    # with nothing to tear down
    if until is not None:
        until = checked_seconds(until, "until", below_zero=True)
    if until is not None and until <= self.initial_time:
        # SimPy's run(until=) refuses it; with stop or drain the end is an
        # event desflow schedules itself, which would be in the past
        raise ValueError(
            f"until ({until:g}) must be greater than the initial time "
            f"({self.initial_time:g}); set until later, or initial_time earlier"
        )
    if (stop or drain) and run_segments is not None:
        raise ValueError(
            "run.segments cannot be used with run.stop or run.drain: a segment "
            "ends at its own until or stop"
        )
    if (stop or drain) and run_steps:
        raise ValueError(
            "run.steps cannot be used with run.stop or run.drain: steps already "
            "reads the run after each event"
        )
    if run_steps and run_segments is not None:
        raise ValueError(
            "run.steps cannot be used with run.segments: steps already reads "
            "the run after each event"
        )
    if isinstance(run_segments, Mapping) and until is None:
        raise ValueError("segments {'every': ...} needs an until to divide")
    if isinstance(run_segments, Mapping) and math.isinf(until):
        raise ValueError(
            "segments {'every': ...} needs a finite until to divide, "
            f"and until gave {until:g}"
        )
    previous = self.initial_time
    for entry in run_segments if isinstance(run_segments, list) else ():
        if entry.get("until") is not None:
            problem = segment_until_problem(entry["until"], previous)
            if problem is not None:
                raise ValueError(problem)
            previous = entry["until"]
        if entry.get("stop") is not None:
            _check_end(
                None,
                entry["stop"],
                None,
                self._signals.entries,
                self._families.by_name,
            )
        look = entry.get("look")
        if look is not None and look not in self._tasks.specs:
            raise ValueError(
                f"a segment's look names task '{look}', "
                + not_added(look, self._tasks.specs, f"@app.task(name='{look}')")
            )
    if isinstance(drain, Mapping) and drain.get("limit") is not None:
        if checked_seconds(drain["limit"], "drain limit") <= 0:
            raise ValueError(
                f"drain limit gave {drain['limit']!r}, and it must be above 0"
            )
    if stats is not None and stats not in STATS_LEVELS:
        raise ValueError(
            f"stats must be one of {', '.join(STATS_LEVELS)}, got {stats!r}"
        )
    _check_end(until, stop, drain, self._signals.entries, self._families.by_name)
    if has_daily(self._scenario_steps):
        if self.logical_start_time is None:
            raise ValueError(
                "a scenario step with daily needs logical_start_time, which says "
                "what time of day the run starts at"
            )
        # An entry with neither an until nor a stop runs to the end of the run
        ends = isinstance(run_segments, list) and (
            run_segments
            and all(
                each.get("until") is not None or each.get("stop") is not None
                for each in run_segments
            )
        )
        if until is None and not ends:
            raise ValueError(
                "a scenario step with daily needs an until, because its days "
                "never end"
            )
    self._check_tasks(overrides)
    if self._sinks.traces and not self._sinks.stats_trace:
        raise ValueError(
            "when='trace' receives the records of stats.trace, so the context needs "
            "with_stats(trace=True)"
        )
    # Checked here, with the other settings, and not by _build(), which comes
    # after the run that is open has been closed
    if on_unhandled_failure not in UNHANDLED_FAILURE_POLICIES:
        raise ValueError(
            "on_unhandled_failure must be one of "
            + ", ".join(UNHANDLED_FAILURE_POLICIES)
            + f", got {on_unhandled_failure!r}"
        )
    self._checked_seed(seed)
    # A sample contacts no service, whatever the call says
    ingress = ingress and self._defaults.sample_limit is None
    self._check_streams(ingress, run_steps)
    for setup in self._defaults.before_run:
        setup()
    # A run started and not closed is closed first, so its connectors stop
    if self._env is not None and not self._closed:
        self.close()
    # A second run of the same context starts with no entity and no task, and
    # numbers its entities and instances from the start again, so it repeats.
    # The settings above were set on the state of the run before, as they are
    # read from the new run's state from here on
    self._run = RunState(
        held=self._ends.held,
        segments=run_segments,
        steps=run_steps,
        sync=run_sync,
        on_unhandled_failure=on_unhandled_failure,
    )
    self._env = None
    self._restore = lambda: None
    self.started = False
    self._built = False

    logger.info(f"Building SimulationContext for '{self.sim_id}'...")
    try:
        return self._build(
            _RunSettings(
                until=until,
                stop=stop,
                drain=drain,
                seed=seed,
                overrides=overrides,
                stats=stats,
                egress=egress,
                ingress=ingress,
                source=source,
                actor=actor,
                reason=reason,
            )
        )
    except BaseException:
        # The connectors may have started their threads; stop them, as run()
        # would, so a failed start leaves no thread behind
        try:
            if self._env is not None:
                self._env.teardown()
        finally:
            self._restore()
        raise
```

##### step

```python
step()
```

Processes the next model event of a started run, as SimPy's `env.step()` does.

The events of desflow's own that are due before it, such as a statistics reading or a flush timer, run in the same call and are not counted.

Raises:

| Type            | Description                                                                                                                                                                       |
| --------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `RuntimeError`  | If the run has not started or is closed, or it was ended by a row with on_end: stop or by the last entry of run.segments, as advance() raises (close() it, or start() a new run). |
| `EmptySchedule` | If no model event is left.                                                                                                                                                        |

Source code in `src/desflow/builder/context.py`

```python
def step(self) -> None:
    """
    Processes the next model event of a started run, as SimPy's `env.step()` does.

    The events of desflow's own that are due before it, such as a statistics
    reading or a flush timer, run in the same call and are not counted.

    Raises:
        RuntimeError: If the run has not started or is closed, or it was ended by a
            `row` with `on_end: stop` or by the last entry of `run.segments`, as
            `advance()` raises (`close()` it, or `start()` a new run).
        simpy.core.EmptySchedule: If no model event is left.
    """
    env = self._started_env("step()")
    if self._run.stopped:
        raise RuntimeError(
            f"the run ended at {env.now:g}; close() it, or start() a new run"
        )
    try:
        env.step()
    except (StopSimulation, RunStopped):
        pass  # _stop_run() ended the run
    self._run.moved = True
```

##### stop_arrivals

```python
stop_arrivals()
```

Stops every arrival loop, so no new entity arrives; the entities already in the model carry on. A drain calls it at `until`.

Source code in `src/desflow/builder/context.py`

```python
def stop_arrivals(self) -> None:
    """
    Stops every arrival loop, so no new entity arrives; the entities already in
    the model carry on. A drain calls it at `until`.
    """
    if self._run.arrival_run is not None:
        self._run.arrival_run.stop()
```

##### subscribe

```python
subscribe(event)
```

Asks to be interrupted when `event` happens, as SimPy's `subscribe_at`.

The calling process keeps running; when `event` fires it is interrupted one urgent step later with the cause `{"event": name, "value": value}`, where `name` is the process's name for a process and None for any other event.

Parameters:

| Name    | Type  | Description                          | Default    |
| ------- | ----- | ------------------------------------ | ---------- |
| `event` | `Any` | Any SimPy event, a process included. | *required* |

Raises:

| Type           | Description                                                                                                    |
| -------------- | -------------------------------------------------------------------------------------------------------------- |
| `RuntimeError` | If called outside a process, or event has already happened, as SimPy's subscribe_at refuses a processed event. |

Source code in `src/desflow/builder/context.py`

```python
def subscribe(self, event: Any) -> None:
    """
    Asks to be interrupted when `event` happens, as SimPy's `subscribe_at`.

    The calling process keeps running; when `event` fires it is interrupted one
    urgent step later with the cause `{"event": name, "value": value}`, where
    `name` is the process's name for a process and None for any other event.

    Args:
        event: Any SimPy event, a process included.

    Raises:
        RuntimeError: If called outside a process, or `event` has already
            happened, as SimPy's `subscribe_at` refuses a processed event.
    """
    if not self._env:
        raise RuntimeError("Cannot subscribe before context is run.")
    subscriber = self._env.active_process
    if subscriber is None:
        raise RuntimeError("subscribe must be called from inside a process")
    if event.processed:
        raise RuntimeError("subscribe cannot be used for a processed event")
    name = getattr(event, "name", None)

    def signaller(signal: Any, receiver: Any):
        try:
            result = yield signal
        except Exception as error:  # the event failed
            # Under `continue` the subscriber is told; under `stop` the failure
            # is left undefused, so it stops the run as SimPy's does.
            if getattr(self.env, "on_unhandled_failure", "stop") == "stop":
                raise
            result = getattr(error, "reason", str(error))
        finally:
            # A process that subscribes again and again would keep each event
            if receiver.callbacks is not None and leave in receiver.callbacks:
                receiver.callbacks.remove(leave)
        if receiver.is_alive:
            receiver.interrupt({"event": name, "value": result})

    waiting = self._env.process(signaller(event, subscriber))

    def leave(_: Any) -> None:
        # An event that happens late, or never, would keep every subscriber
        resume = waiting._resume
        if event.callbacks is not None and resume in event.callbacks:
            event.callbacks.remove(resume)

    if subscriber.callbacks is not None:
        subscriber.callbacks.append(leave)
```

##### task

```python
task(
    service_id=None,
    resource_id=None,
    *,
    name=None,
    priority=None,
    skill=None,
    get=None,
    put=None,
    next=None,
    set=None,
    patience=None,
    balk=None,
    wait=None,
    open=None,
    listen=None,
    cancel=None,
    seize=None,
    release=None,
    signal=None,
    fail=None,
    fail_reason=None,
    on_fail=None,
    on_renege=None,
    on_balk=None,
    service_time=None,
    key_field=None,
    key=None,
    keep=None,
    preempt=True,
    on_interrupt="resume",
    on_interrupt_next=None,
    on_interrupt_run=None,
    interrupt=None,
    resume=None,
    batch=None,
    spawn=None,
    subscribe=None,
    on=None,
    vars=None,
    vars_once=None,
    on_start=None,
    finish_vars=None,
    set_args=None,
    activate=None,
    deactivate=None,
    history=None,
    decide=None,
)
```

Makes a step of the model from a function that returns the step's payload.

desflow does the waiting, holds the resource, serves for the service time and publishes the records. Each instance of the task does this, in order:

1. Checks `balk`; when it holds, emits `balked` and stops.
1. Emits a `queued` event, when the task waits for anything: its `wait`, a resource or a `get`.
1. Waits for its `wait`, then for a unit of each resource in `resource_id`, in the order listed and each in its queue order, then for its `get`; `patience` counts the time spent waiting for all three, and pauses while the task is served.
1. Emits a `started` event.
1. Executes the wrapped user function to extract custom payload data.
1. Samples the live `service_id` distribution, or reads `service_time`, and yields the timeout.
1. Adds its `put`, waiting for room, and checks `fail`.
1. Emits its finished event with the user's payload, or `failed`.
1. Fires its `signal` (or fails it), sends its `interrupt` action, applies `set` to the entity's attributes and starts the `next` task, or `on_fail`.

Every event carries the entity's key as its record key, and the task's name and instance id as the record's `task` and `instance` fields.

A task with a service and no resource is a timed step: no `queued` event, so its wait is 0. A task with no service, resource or get takes no time: when spawned it emits the payload at once (after its `put`, if it has one), with no `queued` or `started` event.

Call the task as `task(task_id, ...)`. Pass `entity=` with the entity `wait_for_arrival` returned; without one the task starts an entity of its own, keyed by its name and a counter. The function receives `entity`, `upstream` (what the previous task handed on, or None) and `item` (what a store `get` took) by keyword, each only when it declares that parameter, so existing functions keep working. A task started by `next` is called with its own instance id and the same other arguments as the task before it. A function that declares `wait` receives the wait's branches, each a mapping of `done`, `ok` and `value`.

Parameters:

| Name                | Type                                                              | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       | Default    |
| ------------------- | ----------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `service_id`        | `Optional[str]`                                                   | The ID of the configured distribution dictating the execution time.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               | `None`     |
| `service_time`      | `Union[float, str, Callable[[Entity], float], Any]`               | The execution time of this task, in place of service_id: seconds, a duration such as "30 s", an expression such as "attr.fuel / 2" read when the service starts, or a function of the entity, such as lambda entity: entity.attributes["fuel"] / 2, or a typed generator from desflow.values.generator, drawn when the service starts. A text or a generator may read the task's vars, which then get their value at that moment. A result below 0 fails the run. A task takes service_id or service_time, not both, and records no path_id. An interrupt under restart reads it again.                                                                                                                                                                                                                                                                                                                                                                           | `None`     |
| `resource_id`       | `Union[str, Member, Mapping[str, Any], List[Any], None]`          | The resource the task holds while it works, or a list of them, acquired in the order listed while the earlier ones are held. A Member names one of a family. Each class named below can also be a mapping of its names.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           | `None`     |
| `name`              | `Optional[str]`                                                   | The task's name in records, statistics and next rules. Defaults to the function's name.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           | `None`     |
| `priority`          | `Union[float, str, Callable[[Any, Dict[str, Any]], float], None]` | For a resource whose queue order is priority, lowest first: a number, an expression such as "attr.priority", or a function of the task id and the entity's attributes. It is read when the task joins the queue, before its payload exists. A task with no priority ranks 0, as a SimPy PriorityRequest does.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     | `None`     |
| `skill`             | `Optional[str]`                                                   | What the unit that serves the task must be able to do, for one resource with named units that have skills: an expression such as "attr.device", or "'phone'" for one that is always the same. It is read once, when the task first asks for its unit.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             | `None`     |
| `get`               | `Union[Transfer, Mapping[str, Any], None]`                        | What the task takes before it starts: Transfer(container=name, amount=...) or Transfer(store=name). The amount is a number, an expression such as "payload.quantity", or a function of the task id and the upstream payload. Defaults to an amount of 1.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          | `None`     |
| `put`               | `Union[Transfer, Mapping[str, Any], None]`                        | What the task adds when it finishes, in the same form; a store receives the finished payload.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     | `None`     |
| `next`              | `NextSpec`                                                        | The task that follows: a task name, Next(when=[Rule(condition=..., task=...)], default=...), Next(weights={name: weight}), or a function of the Upstream returning a name or None.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                | `None`     |
| `set`               | `Optional[Mapping[str, Any]]`                                     | Attribute values applied to the entity when the task finishes.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | `None`     |
| `patience`          | `Union[float, str, Callable[[Any, Dict[str, Any]], float], Any]`  | How long the task may wait, for its wait, its resources and its get together, before it leaves the queue and publishes reneged. It pauses while the task is served, so a preempted task that queues again goes on with the time it has left. Seconds, a duration such as "30 s", an expression such as "attr.patience", a function of the task id and the entity's attributes, or a typed generator from desflow.values.generator.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                | `None`     |
| `balk`              | `Optional[str]`                                                   | A condition, such as "t >= 3300", checked before the task joins the queue; when it holds, the task publishes balked and never requests the resource.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | `None`     |
| `wait`              | `Union[Wait, Mapping[str, Any], None]`                            | What the task waits for before it queues for its resource: a Wait, such as Wait(signal=name), Wait(task=name), Wait(timeout=seconds) or Wait(condition="..."), or Wait(any={...}) or Wait(all={...}) of named waits. After it, wait.<branch>.done, .ok and .value are read in next, fail and amounts. A branch Wait(handle=name) waits for an event open made.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | `None`     |
| `open`              | `Optional[Mapping[str, Any]]`                                     | Events the task makes at its step, before its wait, and does not wait for: a mapping of names to one Wait each (timeout, request, get, put, task or signal), or any or all of named timeout, task, signal and handle branches. A task branch may carry args. A name is read as handle.<name>.triggered, .processed, .ok, .value and .alive, and by its name as the handle in a wait, cancel, release and interrupt, in this task, the tasks after it in the flow and the child flows it starts. A request keeps its place in the line and publishes queued when it is made and started when it is granted. Opening a name again replaces it.                                                                                                                                                                                                                                                                                                                      | `None`     |
| `listen`            | `Union[Listen, Mapping[str, Any], None]`                          | Callbacks added to an event when the task starts, after its open and before its wait: Listen(signal=name, on=[...]), or Listen(handle=name, on=[...]) for an opened event, with index to pick one element of an opened each group. The on entries are those of a task's on. They run once, on the next firing of the event, after the callbacks and waiters added before. Listening to a signal whose firing was processed already, or to an event that was processed, fails the task, as event.callbacks.append raises.                                                                                                                                                                                                                                                                                                                                                                                                                                          | `None`     |
| `cancel`            | `Union[str, Cancel, Mapping[str, Any], None]`                     | The name of an opened request, get or put, taken out of its line ("slot" or Cancel(handle="slot")). A granted one is left as it is. A second cancel of one that left the line fails the run.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      | `None`     |
| `seize`             | `Union[str, Request, Mapping[str, Any], None]`                    | A unit of a resource the flow keeps across later tasks until a release: a resource name, or a Request with a priority, a preempt and a patience. The task asks at its step and goes on once the unit is granted. priority and preempt default to the task's; priority is a number, an expression or a function of the task id and the entity's attributes, and preempt is a bool or an expression. A preemption takes the unit, and the task asks again under the same name.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      | `None`     |
| `release`           | `Union[str, Release, Mapping[str, Any], None]`                    | Gives back units when the task finishes: a resource name (the oldest unit of it the flow holds, and nothing if it holds none), Release(handle=name) (the unit of that opened request), or Release(resource=..., task=..., where=...) (the units of that resource that instances of that task hold, whichever flow they are in).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   | `None`     |
| `signal`            | `Union[str, Member, Mapping[str, Any], None]`                     | A signal, added with add_signal, that the task fires with its finished payload, or fails with its reason when it fails. A Member names one of a family.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           | `None`     |
| `fail`              | `Union[str, Callable[[Any, Any], bool], None]`                    | A condition checked after the service, such as "payload.defect == 1", where payload is the task's own payload, or a function of the task id and the payload. When it holds, the task publishes failed instead of its payload.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     | `None`     |
| `fail_reason`       | `Any`                                                             | The reason a failure publishes: text, or a generator from desflow.values.generator read in the step the failure happens (it may read payload.). Defaults to the fail condition's text. A reason that is None is the condition's text.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             | `None`     |
| `on_fail`           | `Optional[str]`                                                   | The task a failed instance goes to. Without it, a failure ends the entity's flow. A function that raises fails the task the same way, with the error as the reason, and goes to on_fail; so on_fail needs no fail condition.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      | `None`     |
| `on_renege`         | `Optional[str]`                                                   | The task an instance goes to after it reneges, in place of the end of its flow. It still publishes reneged and counts as reneged. Needs a patience.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               | `None`     |
| `on_balk`           | `Optional[str]`                                                   | The task an instance goes to after it balks, in place of the end of its flow, whether its balk condition holds or the waiting line of its resource is full. It still publishes balked and counts as balked. Needs a balk or a resource.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           | `None`     |
| `key_field`         | `Optional[str]`                                                   | A field of the task's payload whose value becomes the key of the finished event, and so the Kafka message key, in place of the entity's key. The queued and started records keep the entity's key. A payload without the field fails the run.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     | `None`     |
| `key`               | `Any`                                                             | One record key for every record of an instance, in place of the entity's key: a constant, or a typed generator from desflow.values.generator, drawn at the instance's first record. It gives an integer or text, and records carry its text. It cannot be given with key_field.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   | `None`     |
| `keep`              | `Optional[List[str]]`                                             | Resources in resource_id whose units the task hands to the next task of the flow instead of releasing them; that task releases them once it publishes started.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | `None`     |
| `preempt`           | `Union[bool, str]`                                                | On a resource added with preempt=True, whether the task's requests may take a unit from a task of a higher priority value. It is a bool, a boolean word of a blueprint ("t", "off") or an expression read for each request, such as "attr.urgent".                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                | `True`     |
| `on_interrupt`      | `str`                                                             | What an interrupt or a preemption does: resume (the default) goes on with the units it still holds, asks again for the one it lost or waited for, and serves the remaining time; restart does the same with a new service time; abandon gives back every unit and ends the flow, or goes to on_interrupt_next. A plain interrupt leaves a granted unit with the task; a preemption or a breakdown takes it.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       | `'resume'` |
| `on_interrupt_next` | `Optional[str]`                                                   | The task an abandoned instance goes to.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           | `None`     |
| `on_interrupt_run`  | `Optional[str]`                                                   | The task that runs as a child flow of the same entity after each interrupt or preemption, under resume or restart, before the task goes on with the time left (a new time under restart). The child reads cause.<name>. Not with abandon, a resource or a request in the wait, because it is for work that holds no unit of its own. The child runs in the task's process, so an interrupt that arrives while it runs reaches the child at its next wait and follows the child's own on_interrupt.                                                                                                                                                                                                                                                                                                                                                                                                                                                                | `None`     |
| `resume`            | `Union[Resume, Mapping[str, Any], None]`                          | An action applied when the task finishes: Resume(task=name, where=condition, value=value, limit=n) wakes the instances of that task suspended in wait=Wait(suspend=True), in the order they suspended, up to limit (all when it is None), whose where holds. Each reads value as wait.suspend.value.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | `None`     |
| `batch`             | `Union[Batch, Mapping[str, Any], None]`                           | Members that wait together: Batch(size=n, timeout=seconds, close_when=condition, name=text). The batch closes when size members have joined (a number, or an expression read when the first member joins), timeout after its first member, or when close_when holds as a member joins; it reads batch.size and batch.age. The resource and service run once for the batch, and each member then publishes its own payload and follows its own next. name defaults to the task's name, and tasks with the same name share one open batch, so they must have the same size, timeout, close_when, started, resource and service; a run with different ones is refused. started is close, which publishes started for the members as the batch closes (the default), or service, which publishes it once the batch holds its resource, so the service time in the records does not include the wait for the resource. It takes no get, seize, open, cancel or decide. | `None`     |
| `interrupt`         | `Union[Interrupt, Mapping[str, Any], None]`                       | An action applied when the task finishes: Interrupt(task=name, where=condition, cause=value) interrupts every running instance of that task whose condition holds, and Interrupt(handle=name, cause=value) interrupts the child flow that name was opened as; that is a run failure if the flow has ended.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        | `None`     |
| `vars`              | `Optional[Mapping[str, Any]]`                                     | Named values, each a generator mapping such as {"gen": "uniform", "low": 2, "high": 200} or a constant, evaluated in order after the service, before the payload. A later var and the payload read an earlier one with {"gen": "var", "name": ...}, and an expression after the service (put, fail, next) reads it as a bare name. With on_start they are evaluated when the task starts.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         | `None`     |
| `vars_once`         | `Optional[Mapping[str, Any]]`                                     | Named values made once for each entity, at its first event, and the same in every later instance of this task for the entity. A wait timeout value can read them.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 | `None`     |
| `on_start`          | `Optional[Mapping[str, Any]]`                                     | A mapping of values published as a record when the task starts, after started.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | `None`     |
| `finish_vars`       | `Optional[Mapping[str, Any]]`                                     | Named values evaluated after vars and before the payload, which can read the vars.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                | `None`     |
| `activate`          | `Union[str, List[str], None]`                                     | The arrival, or arrivals, whose source the task turns on when it finishes, after set_args.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        | `None`     |
| `deactivate`        | `Union[str, List[str], None]`                                     | The same, turning the source off. A source already in that state is left as it is.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                | `None`     |
| `set_args`          | `Optional[Mapping[str, Any]]`                                     | Names written in this process's own locals after set, read in expressions as arg.<name>. A child flow has its own names, and the next chain of a flow shares them.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                | `None`     |
| `history`           | `Optional[int]`                                                   | How many finished payloads the task keeps for lookup and aggregate (a whole number of 1 or more). A task keeps none unless this is given, or a generator in a vars, vars_once, on_start, finish_vars, set or set_args value of a task, or in a blueprint, names it. A Template payload is not searched, so a builder task that a Template looks up asks for its rows here.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        | `None`     |
| `decide`            | `Union[Decide, Mapping[str, Any], None]`                          | A decision the task asks a source for once it has its resource and before its service: Decide(from\_=name, send={...}, into=attribute, timeout=seconds, default=value). from\_ is a source added with add_decision, send holds the values it decides on, and the answer is stored in the entity attribute into, which the function, the service and next read. default is the answer after timeout simulation seconds, or when the source gives none.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             | `None`     |

Raises:

| Type         | Description                                                                                                                                                     |
| ------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ValueError` | If a resource is given without a service, a priority without a resource, the name is taken, key and key_field are both given, or get, put or next is malformed. |

Returns:

| Name       | Type       | Description                                                        |
| ---------- | ---------- | ------------------------------------------------------------------ |
| `Callable` | `Callable` | A decorator that wraps the target function into a SimPy generator. |

Example

```python
@app.task(service_id="packing", resource_id="packers", next="ship")
def pack_order(task_id: int, context):
    return {"status": "packed"}
```

Source code in `src/desflow/builder/context.py`

````python
def task(
    self,
    service_id: Optional[str] = None,
    resource_id: Union[
        str, kinds.Member, Mapping[str, Any], List[Any], None
    ] = None,
    *,
    name: Optional[str] = None,
    priority: Union[
        float, str, Callable[[Any, Dict[str, Any]], float], None
    ] = None,
    skill: Optional[str] = None,
    get: Union[Transfer, Mapping[str, Any], None] = None,
    put: Union[Transfer, Mapping[str, Any], None] = None,
    next: NextSpec = None,
    set: Optional[Mapping[str, Any]] = None,
    patience: Union[float, str, Callable[[Any, Dict[str, Any]], float], Any] = None,
    balk: Optional[str] = None,
    wait: Union[kinds.Wait, Mapping[str, Any], None] = None,
    open: Optional[Mapping[str, Any]] = None,
    listen: Union[kinds.Listen, Mapping[str, Any], None] = None,
    cancel: Union[str, kinds.Cancel, Mapping[str, Any], None] = None,
    seize: Union[str, kinds.Request, Mapping[str, Any], None] = None,
    release: Union[str, kinds.Release, Mapping[str, Any], None] = None,
    signal: Union[str, kinds.Member, Mapping[str, Any], None] = None,
    fail: Union[str, Callable[[Any, Any], bool], None] = None,
    fail_reason: Any = None,
    on_fail: Optional[str] = None,
    on_renege: Optional[str] = None,
    on_balk: Optional[str] = None,
    service_time: Union[float, str, Callable[[Entity], float], Any] = None,
    key_field: Optional[str] = None,
    key: Any = None,
    keep: Optional[List[str]] = None,
    preempt: Union[bool, str] = True,
    on_interrupt: str = "resume",
    on_interrupt_next: Optional[str] = None,
    on_interrupt_run: Optional[str] = None,
    interrupt: Union[kinds.Interrupt, Mapping[str, Any], None] = None,
    resume: Union[kinds.Resume, Mapping[str, Any], None] = None,
    batch: Union[kinds.Batch, Mapping[str, Any], None] = None,
    spawn: Union[kinds.Spawn, Mapping[str, Any], None] = None,
    subscribe: Union[kinds.Wait, Mapping[str, Any], None] = None,
    on: Optional[List[Union[kinds.On, Mapping[str, Any]]]] = None,
    vars: Optional[Mapping[str, Any]] = None,
    vars_once: Optional[Mapping[str, Any]] = None,
    on_start: Optional[Mapping[str, Any]] = None,
    finish_vars: Optional[Mapping[str, Any]] = None,
    set_args: Optional[Mapping[str, Any]] = None,
    activate: Union[str, List[str], None] = None,
    deactivate: Union[str, List[str], None] = None,
    history: Optional[int] = None,
    decide: Union[kinds.Decide, Mapping[str, Any], None] = None,
) -> Callable:
    """
    Makes a step of the model from a function that returns the step's payload.

    desflow does the waiting, holds the resource, serves for the service time and
    publishes the records. Each instance of the task does this, in order:

    1. Checks `balk`; when it holds, emits `balked` and stops.
    2. Emits a `queued` event, when the task waits for anything: its `wait`, a
       resource or a `get`.
    3. Waits for its `wait`, then for a unit of each resource in `resource_id`,
       in the order listed and each in its queue order, then for its `get`;
       `patience` counts the time spent waiting for all three, and pauses
       while the task is served.
    4. Emits a `started` event.
    5. Executes the wrapped user function to extract custom payload data.
    6. Samples the live `service_id` distribution, or reads `service_time`, and
       yields the timeout.
    7. Adds its `put`, waiting for room, and checks `fail`.
    8. Emits its finished event with the user's payload, or `failed`.
    9. Fires its `signal` (or fails it), sends its `interrupt` action, applies
       `set` to the entity's attributes and starts the `next` task, or
       `on_fail`.

    Every event carries the entity's key as its record key, and the task's name
    and instance id as the record's `task` and `instance` fields.

    A task with a service and no resource is a timed step: no `queued` event, so
    its wait is 0. A task with no service, resource or get takes no time: when
    spawned it emits the payload at once (after its `put`, if it has one), with
    no `queued` or `started` event.

    Call the task as `task(task_id, ...)`. Pass `entity=` with the entity
    `wait_for_arrival` returned; without one the task starts an entity of its
    own, keyed by its name and a counter. The function receives `entity`,
    `upstream` (what the previous task handed on, or None) and `item` (what a
    store `get` took) by keyword, each only when it declares that parameter, so
    existing functions keep working. A task started by `next` is called with its
    own instance id and the same other arguments as the task before it. A
    function that declares `wait` receives the wait's branches, each a mapping
    of `done`, `ok` and `value`.

    Args:
        service_id: The ID of the configured distribution dictating the execution time.
        service_time: The execution time of this task, in place of `service_id`:
            seconds, a duration such as `"30 s"`, an expression such as
            `"attr.fuel / 2"` read when the service starts, or a function of the
            entity, such as `lambda entity: entity.attributes["fuel"] / 2`, or a
            typed generator from `desflow.values.generator`, drawn when the
            service starts. A text or a generator may read the task's vars,
            which then get their value at that moment. A result below 0 fails
            the run. A task takes `service_id` or `service_time`, not both, and
            records no `path_id`. An interrupt under `restart` reads it again.
        resource_id: The resource the task holds while it works, or a list of
            them, acquired in the order listed while the earlier ones are held.
            A `Member` names one of a family.
            Each class named below can also be a mapping of its names.
        name: The task's name in records, statistics and `next` rules. Defaults
            to the function's name.
        priority: For a resource whose queue order is `priority`, lowest first: a
            number, an expression such as `"attr.priority"`, or a function of the
            task id and the entity's attributes. It is read when the task joins
            the queue, before its payload exists. A task with no priority ranks 0, as a
            SimPy `PriorityRequest` does.
        skill: What the unit that serves the task must be able to do, for one
            resource with named `units` that have `skills`: an expression such as
            `"attr.device"`, or `"'phone'"` for one that is always the same. It is
            read once, when the task first asks for its unit.
        get: What the task takes before it starts: `Transfer(container=name,
            amount=...)` or `Transfer(store=name)`. The amount is a number, an
            expression such as `"payload.quantity"`, or a function of the task id
            and the upstream payload. Defaults to an amount of 1.
        put: What the task adds when it finishes, in the same form; a store
            receives the finished payload.
        next: The task that follows: a task name, `Next(when=[Rule(condition=...,
            task=...)], default=...)`, `Next(weights={name: weight})`, or a
            function of the `Upstream` returning a name or None.
        set: Attribute values applied to the entity when the task finishes.
        patience: How long the task may wait, for its `wait`, its resources and
            its `get` together, before it leaves the queue and publishes
            `reneged`. It pauses while the task is served, so a preempted task
            that queues again goes on with the time it has left. Seconds, a
            duration such as `"30 s"`,
            an expression such as `"attr.patience"`, a function of the task id
            and the entity's attributes, or a typed generator from
            `desflow.values.generator`.
        balk: A condition, such as `"t >= 3300"`, checked before the task joins
            the queue; when it holds, the task publishes `balked` and never
            requests the resource.
        wait: What the task waits for before it queues for its resource: a `Wait`, such
            as `Wait(signal=name)`, `Wait(task=name)`, `Wait(timeout=seconds)` or
            `Wait(condition="...")`, or `Wait(any={...})` or `Wait(all={...})` of
            named waits. After it, `wait.<branch>.done`, `.ok` and
            `.value` are read in `next`, `fail` and amounts. A branch
            `Wait(handle=name)` waits for an event `open` made.
        open: Events the task makes at its step, before its `wait`, and does not
            wait for: a mapping of names to one `Wait` each (`timeout`,
            `request`, `get`, `put`, `task` or `signal`), or `any` or `all` of
            named `timeout`, `task`, `signal` and `handle` branches. A `task`
            branch may carry `args`. A name is read as `handle.<name>.triggered`,
            `.processed`, `.ok`, `.value` and `.alive`, and by its name as the `handle`
            in a `wait`, `cancel`, `release` and `interrupt`, in this task, the
            tasks after it in the flow and the child flows it starts. A request
            keeps its place in the line and publishes `queued` when it is made and
            `started` when it is granted. Opening a name again replaces it.
        listen: Callbacks added to an event when the task starts, after its
            `open` and before its `wait`: `Listen(signal=name, on=[...])`, or
            `Listen(handle=name, on=[...])` for an opened event, with `index` to
            pick one element of an opened `each` group. The `on` entries are those
            of a task's `on`. They run once, on the next firing of the event, after
            the callbacks and waiters added before. Listening to a signal whose
            firing was processed already, or to an event that was processed, fails
            the task, as `event.callbacks.append` raises.
        cancel: The name of an opened request, get or put, taken out of its line
            (`"slot"` or `Cancel(handle="slot")`). A granted one is left as it is.
            A second cancel of one that left the line fails the run.
        seize: A unit of a resource the flow keeps across later tasks until a
            `release`: a resource name, or a `Request` with a `priority`, a
            `preempt` and a `patience`. The task asks at its step and goes
            on once the unit is granted. `priority` and `preempt` default to the
            task's; `priority` is a number, an expression or a function of the
            task id and the entity's attributes, and `preempt` is a bool or an
            expression. A preemption takes the unit, and the task asks again under
            the same name.
        release: Gives back units when the task finishes: a resource name (the
            oldest unit of it the flow holds, and nothing if it holds none),
            `Release(handle=name)` (the unit of that opened request), or
            `Release(resource=..., task=..., where=...)` (the units of that
            resource that instances of that task hold, whichever flow they are in).
        signal: A signal, added with `add_signal`, that the task fires with its
            finished payload, or fails with its reason when it fails. A
            `Member` names one of a family.
        fail: A condition checked after the service, such as
            `"payload.defect == 1"`, where `payload` is the task's own payload,
            or a function of the task id and the payload. When it holds, the
            task publishes `failed` instead of its payload.
        fail_reason: The `reason` a failure publishes: text, or a generator
            from `desflow.values.generator` read in the step the failure happens
            (it may read `payload.`). Defaults to the `fail` condition's text.
            A reason that is None is the condition's text.
        on_fail: The task a failed instance goes to. Without it, a failure ends
            the entity's flow. A function that raises fails the task the same
            way, with the error as the reason, and goes to `on_fail`; so
            `on_fail` needs no `fail` condition.
        on_renege: The task an instance goes to after it reneges, in place of the
            end of its flow. It still publishes `reneged` and counts as
            reneged. Needs a `patience`.
        on_balk: The task an instance goes to after it balks, in place of the end
            of its flow, whether its `balk` condition holds or the waiting line
            of its resource is full. It still publishes `balked` and counts as
            balked. Needs a `balk` or a resource.
        key_field: A field of the task's payload whose value becomes the key of
            the finished event, and so the Kafka message key, in place of the
            entity's key. The `queued` and `started` records keep the entity's
            key. A payload without the field fails the run.
        key: One record key for every record of an instance, in place of the
            entity's key: a constant, or a typed generator from
            `desflow.values.generator`, drawn at the instance's first record. It
            gives an integer or text, and records carry its text. It cannot be
            given with `key_field`.
        keep: Resources in `resource_id` whose units the task hands to the next
            task of the flow instead of releasing them; that task releases them
            once it publishes `started`.
        preempt: On a resource added with `preempt=True`, whether the task's
            requests may take a unit from a task of a higher priority value. It is
            a bool, a boolean word of a blueprint (`"t"`, `"off"`) or an expression
            read for each request, such as `"attr.urgent"`.
        on_interrupt: What an interrupt or a preemption does: `resume` (the
            default) goes on with the units it still holds, asks again for the
            one it lost or waited for, and serves the remaining time; `restart`
            does the same with a new service time; `abandon` gives back every
            unit and ends the flow, or goes to `on_interrupt_next`. A plain
            interrupt leaves a granted unit with the task; a preemption or a
            breakdown takes it.
        on_interrupt_next: The task an abandoned instance goes to.
        on_interrupt_run: The task that runs as a child flow of the same entity
            after each interrupt or preemption, under `resume` or `restart`, before
            the task goes on with the time left (a new time under `restart`). The
            child reads `cause.<name>`. Not with `abandon`, a `resource` or a
            request in the `wait`, because it is for work that holds no unit of
            its own. The child runs in the task's process, so an interrupt that
            arrives while it runs reaches the child at its next wait and follows
            the child's own `on_interrupt`.
        resume: An action applied when the task finishes:
            `Resume(task=name, where=condition, value=value, limit=n)` wakes
            the instances of that task suspended in `wait=Wait(suspend=True)`, in the
            order they suspended, up to `limit` (all when it is None), whose
            `where` holds. Each reads `value` as `wait.suspend.value`.
        batch: Members that wait together: `Batch(size=n, timeout=seconds,
            close_when=condition, name=text)`. The batch closes when `size`
            members have joined (a number, or an expression read when the first
            member joins), `timeout` after its first member, or when `close_when`
            holds as a member joins; it reads `batch.size` and `batch.age`. The
            `resource` and service run once for the batch, and each member then
            publishes its own payload and follows its own `next`. `name` defaults
            to the task's name, and tasks with the same name share one open batch,
            so they must have the same `size`, `timeout`, `close_when`, `started`,
            `resource` and service; a run with different ones is refused.
            `started` is `close`, which publishes `started` for the members as
            the batch closes (the default), or `service`, which publishes it once
            the batch holds its resource, so the service time in the records
            does not include the wait for the resource.
            It takes no `get`, `seize`, `open`, `cancel` or `decide`.
        interrupt: An action applied when the task finishes:
            `Interrupt(task=name, where=condition, cause=value)` interrupts every
            running instance of that task whose condition holds, and
            `Interrupt(handle=name, cause=value)` interrupts the child flow that
            name was opened as; that is a run failure if the flow has ended.
        vars: Named values, each a generator mapping such as
            `{"gen": "uniform", "low": 2, "high": 200}` or a constant, evaluated in
            order after the service, before the payload. A later var and the
            payload read an earlier one with `{"gen": "var", "name": ...}`, and an
            expression after the service (`put`, `fail`, `next`) reads it as a
            bare name. With `on_start` they are evaluated when the task starts.
        vars_once: Named values made once for each entity, at its first event,
            and the same in every later instance of this task for the entity. A wait
            timeout value can read them.
        on_start: A mapping of values published as a record when the task starts,
            after `started`.
        finish_vars: Named values evaluated after `vars` and before the payload,
            which can read the vars.
        activate: The arrival, or arrivals, whose source the task turns on when it
            finishes, after `set_args`.
        deactivate: The same, turning the source off. A source already in that
            state is left as it is.
        set_args: Names written in this process's own locals after `set`, read in
            expressions as `arg.<name>`. A child flow has its own names, and the
            `next` chain of a flow shares them.
        history: How many finished payloads the task keeps for `lookup` and
            `aggregate` (a whole number of 1 or more). A task
            keeps none unless this is given, or a generator in a `vars`,
            `vars_once`, `on_start`, `finish_vars`, `set` or `set_args` value of a
            task, or in a blueprint, names it. A `Template` payload is not
            searched, so a builder task that a `Template` looks up asks for its
            rows here.
        decide: A decision the task asks a source for once it has its resource and
            before its service: `Decide(from_=name, send={...}, into=attribute,
            timeout=seconds, default=value)`. `from_` is a source added with
            `add_decision`, `send` holds the values it decides on, and the answer
            is stored in the entity attribute `into`, which the function, the
            service and `next` read. `default` is the answer after `timeout`
            simulation seconds, or when the source gives none.

    Raises:
        ValueError: If a resource is given without a service, a priority without
            a resource, the name is taken, `key` and `key_field` are both given,
            or `get`, `put` or `next` is malformed.

    Returns:
        Callable: A decorator that wraps the target function into a SimPy generator.

    Example:
        ```python
        @app.task(service_id="packing", resource_id="packers", next="ship")
        def pack_order(task_id: int, context):
            return {"status": "packed"}
        ```
    """
    wait, open = kinds.plain(wait), kinds.plain(open)
    spec_kwargs, generated, router, take, give, resource_id = _task_fields(
        service_id,
        resource_id,
        name=name,
        priority=priority,
        skill=skill,
        get=get,
        put=put,
        next=next,
        set=set,
        patience=patience,
        balk=balk,
        wait=wait,
        open=open,
        listen=listen,
        cancel=cancel,
        seize=seize,
        release=release,
        signal=signal,
        fail=fail,
        fail_reason=fail_reason,
        on_fail=on_fail,
        on_renege=on_renege,
        on_balk=on_balk,
        service_time=service_time,
        key_field=key_field,
        key=key,
        keep=keep,
        preempt=preempt,
        on_interrupt=on_interrupt,
        on_interrupt_next=on_interrupt_next,
        on_interrupt_run=on_interrupt_run,
        interrupt=interrupt,
        resume=resume,
        batch=batch,
        spawn=spawn,
        subscribe=subscribe,
        on=on,
        vars=vars,
        vars_once=vars_once,
        on_start=on_start,
        finish_vars=finish_vars,
        set_args=set_args,
        activate=activate,
        deactivate=deactivate,
        history=history,
        decide=decide,
    )

    def decorator(user_func):
        task_name = name or user_func.__name__
        if task_name in self._tasks.specs:
            raise ValueError(f"a task called '{task_name}' already exists")
        spec = TaskSpec(
            task_name,
            service_id,
            resource_id,
            priority,
            take,
            give,
            router,
            **spec_kwargs,
        )
        spec.user_func = user_func
        if not self._tasks.rows_deferred:
            self._bind_values(
                spec.spawn, ("tasks", task_name, "spawn"), overwrite=False
            )
        for field in (*generated, "attribute_changes", "on", "interrupt"):
            self._bind_values(
                getattr(spec, field),
                (
                    "tasks",
                    task_name,
                    "set" if field == "attribute_changes" else field,
                ),
                overwrite=False,
            )
        for field in ("service_time", "patience", "key"):
            self._bind_values(
                getattr(spec, field), ("tasks", task_name, field), overwrite=False
            )
        if spec.decide is not None:
            self._bind_values(
                spec.decide.send,
                ("tasks", task_name, "decide", "send"),
                overwrite=False,
            )
        for key, given in (("wait", wait), ("open", open)):
            # Each generator of a wait or an open at the place a blueprint gives
            # it, such as `wait.all.<name>.each`, as the YAML binds them
            self._bind_values(given, ("tasks", task_name, key), overwrite=False)
        spec.declared = inspect.signature(user_func).parameters
        if "item" in spec.declared and take is not None and not take.wait:
            raise ValueError(
                f"task '{task_name}' declares item, but its get has wait=False, "
                "which takes the item later and discards it"
            )

        def wrapper(
            task_id: Any,
            *args: Any,
            entity: Optional[Entity] = None,
            upstream: Optional[Upstream] = None,
            **kwargs: Any,
        ):
            if not self._env or not self.sampler:
                raise RuntimeError("Simulation has not been built yet.")
            if entity is None:
                entity = self._run.arrivals.new_entity(task_name, None)
            assert self._parts is not None  # the run is built
            run = self._tasks.new_run(
                self,
                self._parts,
                task_name,
                entity,
                upstream,
                args=args,
                kwargs=kwargs,
                task_id=task_id,
            )
            generator = task_generator(run)
            self._runs_of[generator] = run
            return generator

        spec.router.where = f"task '{task_name}' next.weights"
        # A failure when an expression is read names the task and the place; a
        # blueprint replaces the name with the file and the line
        for found in spec.expressions:
            if found.place is not None and not found.expression.where:
                found.expression.where = f"task '{task_name}' " + ".".join(
                    map(str, found.place)
                )
        # Noted after every check, so a refused task leaves no row target behind
        self.note_values(
            task_name,
            *(getattr(spec, field) for field in generated),
            spec.attribute_changes,
            spec.on,
            spec.interrupt,
            spec.spawn,
            spec.service_time,
            spec.patience,
            spec.key,
            None if spec.decide is None else spec.decide.send,
        )
        twice = resource_held_twice_warning(task_name, spec)
        if twice is not None:
            logger.warning(twice)
        self._task_functions[task_name] = wrapper
        self._tasks.specs[task_name] = spec
        return wrapper

    return decorator
````

##### telemetry_loop

```python
telemetry_loop(interval)
```

Calls a function again and again during the run, to publish readings of your own.

The function receives the `SimulationContext`, whose `publish()` writes a value, such as the level of a container.

Parameters:

| Name       | Type                | Description                                                                   | Default    |
| ---------- | ------------------- | ----------------------------------------------------------------------------- | ---------- |
| `interval` | `Union[float, str]` | Simulation seconds, or a duration such as "10 s", to wait between iterations. | *required* |

Raises:

| Type         | Description                 |
| ------------ | --------------------------- |
| `ValueError` | If interval is not above 0. |

Source code in `src/desflow/builder/context.py`

```python
def telemetry_loop(self, interval: Union[float, str]) -> Callable:
    """
    Calls a function again and again during the run, to publish readings of your own.

    The function receives the `SimulationContext`, whose `publish()` writes a value,
    such as the level of a container.

    Args:
        interval: Simulation seconds, or a duration such as `"10 s"`, to wait
            between iterations.

    Raises:
        ValueError: If `interval` is not above 0.
    """
    seconds = checked_seconds(interval, "telemetry_loop interval")
    if seconds <= 0:
        raise ValueError(f"telemetry_loop interval must be above 0, got {interval}")

    def decorator(user_func):
        def wrapper():
            if not self._env:
                raise RuntimeError("Simulation has not been built yet.")
            while True:
                user_func(self)
                yield self._env.timeout(seconds)

        self._startup_loops.append((wrapper, None))
        return user_func

    return decorator
```

##### wait_for_arrival

```python
wait_for_arrival(arrival_id)
```

Returns the wait for the next arrival: a timeout from the live distribution, or for a replayed arrival the wait for its next row.

The timeout's value is the new `Entity`, so an arrival loop writes `entity = yield context.wait_for_arrival("orders")` and passes `entity=entity` to the task it spawns.

Parameters:

| Name         | Type  | Description         | Default    |
| ------------ | ----- | ------------------- | ---------- |
| `arrival_id` | `str` | The arrival's name. | *required* |

Returns:

| Type    | Description                                                                                                                                                                       |
| ------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `Event` | simpy.Event: A timeout for the gap to the next arrival, or the wait for the next replayed row, which succeeds with the new Entity; after a replay's last row the wait never ends. |

Raises:

| Type           | Description                                         |
| -------------- | --------------------------------------------------- |
| `RuntimeError` | If called during the Builder Phase (before .run()). |

Source code in `src/desflow/builder/context.py`

```python
def wait_for_arrival(self, arrival_id: str) -> simpy.Event:
    """
    Returns the wait for the next arrival: a timeout from the live distribution,
    or for a replayed arrival the wait for its next row.

    The timeout's value is the new `Entity`, so an arrival loop writes
    `entity = yield context.wait_for_arrival("orders")` and passes
    `entity=entity` to the task it spawns.

    Args:
        arrival_id: The arrival's name.

    Returns:
        simpy.Event: A timeout for the gap to the next arrival, or the wait for
            the next replayed row, which succeeds with the new `Entity`; after a
            replay's last row the wait never ends.

    Raises:
        RuntimeError: If called during the Builder Phase (before `.run()`).
    """
    if not self._env or not self.sampler:
        raise RuntimeError("Cannot sample arrival before context is run.")
    return self._run.arrivals.wait_for_arrival(arrival_id)
```

##### with_batching

```python
with_batching(
    batch_size,
    flush_interval,
    max_queued_batches=2000,
    drain_stall_seconds=30.0,
)
```

Sets how many records the sinks receive at a time, and how often.

`batch_size` and `flush_interval` are defaults. A provider that names either on `add_egress` uses its own instead, which is how a stream sink and a lake sink share one run.

Parameters:

| Name                  | Type    | Description                                                                                                                                                                                                         | Default    |
| --------------------- | ------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `batch_size`          | `int`   | The number of records at which a batch is sent.                                                                                                                                                                     | *required* |
| `flush_interval`      | `float` | Simulation seconds after which a batch is sent, however many records it has.                                                                                                                                        | *required* |
| `max_queued_batches`  | `int`   | Upper bound on batches waiting for the egress threads. A full queue blocks the producer, so a sink that cannot keep up slows the simulation instead of building a backlog that teardown would then have to discard. | `2000`     |
| `drain_stall_seconds` | `float` | How long teardown keeps waiting once the queue has stopped shrinking. While it keeps draining the wait is unbounded, so a slow sink finishes rather than losing its tail.                                           | `30.0`     |

Returns:

| Name                | Type                | Description                               |
| ------------------- | ------------------- | ----------------------------------------- |
| `SimulationContext` | `SimulationContext` | The current instance for method chaining. |

Source code in `src/desflow/builder/context.py`

```python
def with_batching(
    self,
    batch_size: int,
    flush_interval: float,
    max_queued_batches: int = 2000,
    drain_stall_seconds: float = 30.0,
) -> "SimulationContext":
    """
    Sets how many records the sinks receive at a time, and how often.

    `batch_size` and `flush_interval` are defaults. A provider that names either
    on `add_egress` uses its own instead, which is how a stream sink and a lake
    sink share one run.

    Args:
        batch_size: The number of records at which a batch is sent.
        flush_interval: Simulation seconds after which a batch is sent, however
            many records it has.
        max_queued_batches: Upper bound on batches waiting for the egress
            threads. A full queue blocks the producer, so a sink that cannot keep
            up slows the simulation instead of building a backlog that teardown
            would then have to discard.
        drain_stall_seconds: How long teardown keeps waiting once the queue has
            stopped shrinking. While it keeps draining the wait is unbounded, so a
            slow sink finishes rather than losing its tail.

    Returns:
        SimulationContext: The current instance for method chaining.
    """
    self._sinks.batch_size = checked_count(batch_size, "batching batch_size")
    self._sinks.flush_interval = checked_interval(
        flush_interval, "batching flush_interval"
    )
    self._sinks.max_queued_batches = checked_count(
        max_queued_batches, "batching max_queued_batches"
    )
    self._sinks.drain_stall_seconds = checked_interval(
        drain_stall_seconds, "batching drain_stall_seconds"
    )
    return self
```

##### with_stats

```python
with_stats(
    level="basic",
    interval=DEFAULT_STATS_INTERVAL,
    on_change=False,
    trace=False,
)
```

Switches on the built-in statistics, published as telemetry.

Each level publishes what the levels before it publish, and more: `minimal` the readings of every resource, store and container right now; `basic` finished counts and time-weighted averages; `typical` the mean and maximum wait and service time of each task; `all` their 50th, 95th and 99th percentiles. Names look like `<sim_id>.stats.tasks.<task>.wait_mean`.

Parameters:

| Name        | Type                | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                                | Default                  |
| ----------- | ------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------ |
| `level`     | `str`               | none, minimal, basic, typical or all.                                                                                                                                                                                                                                                                                                                                                                                                                                                      | `'basic'`                |
| `interval`  | `Union[float, str]` | Simulation seconds, or a duration such as "10 s", between publications; they are also published once at the end of the run, except the values unchanged since a reading at that same time. Defaults to 10.                                                                                                                                                                                                                                                                                 | `DEFAULT_STATS_INTERVAL` |
| `on_change` | `bool`              | True also publishes a resource's readings, the names it publishes at each interval, right after each request and each release call on it, as a patched request and release would record them. A grant that a release event makes later, and a cancel, publish none of their own. Needs a level above none.                                                                                                                                                                                 | `False`                  |
| `trace`     | `bool`              | True publishes one record of the kind trace for each model event the environment processes, before its callbacks run, with the value {"priority", "event_id", "event"}: the event's priority, its event_id (SimPy's sequence number of the event, which desflow's own events also advance) and its name, one of Initialize, Process, Timeout, Condition, Interruption, Request, Release, Get, Put, Suspension or Event. It reaches only the sinks added with when="trace". Needs no level. | `False`                  |

Returns:

| Name                | Type                | Description                               |
| ------------------- | ------------------- | ----------------------------------------- |
| `SimulationContext` | `SimulationContext` | The current instance for method chaining. |

Raises:

| Type         | Description                                                                                     |
| ------------ | ----------------------------------------------------------------------------------------------- |
| `ValueError` | If the level is unknown, the interval is not positive, or on_change is set with the level none. |

Source code in `src/desflow/builder/context.py`

```python
def with_stats(
    self,
    level: str = "basic",
    interval: Union[float, str] = DEFAULT_STATS_INTERVAL,
    on_change: bool = False,
    trace: bool = False,
) -> "SimulationContext":
    """
    Switches on the built-in statistics, published as telemetry.

    Each level publishes what the levels before it publish, and more: `minimal`
    the readings of every resource, store and container right now; `basic`
    finished counts and time-weighted averages; `typical` the mean and maximum
    wait and service time of each task; `all` their 50th, 95th and 99th
    percentiles. Names look like `<sim_id>.stats.tasks.<task>.wait_mean`.

    Args:
        level: `none`, `minimal`, `basic`, `typical` or `all`.
        interval: Simulation seconds, or a duration such as `"10 s"`, between
            publications; they are also
            published once at the end of the run, except the values unchanged
            since a reading at that same time. Defaults to 10.
        on_change: True also publishes a resource's readings, the names it
            publishes at each interval, right after each `request` and each
            `release` call on it, as a patched `request` and `release` would
            record them. A grant that a release event makes later, and a cancel,
            publish none of their own. Needs a level above `none`.
        trace: True publishes one record of the kind `trace` for each model event
            the environment processes, before its callbacks run, with the value
            `{"priority", "event_id", "event"}`: the event's priority, its
            `event_id` (SimPy's sequence number of the event, which desflow's own
            events also advance) and its name, one of `Initialize`, `Process`,
            `Timeout`, `Condition`, `Interruption`, `Request`, `Release`, `Get`,
            `Put`, `Suspension` or `Event`. It reaches only the sinks added with
            `when="trace"`.
            Needs no level.

    Returns:
        SimulationContext: The current instance for method chaining.

    Raises:
        ValueError: If the level is unknown, the interval is not positive, or
            `on_change` is set with the level `none`.
    """
    if level not in STATS_LEVELS:
        raise ValueError(
            f"stats level must be one of {', '.join(STATS_LEVELS)}, got '{level}'"
        )
    seconds = checked_seconds(interval, "stats interval")
    if seconds <= 0:
        raise ValueError(f"stats interval must be greater than 0, got {interval}")
    if on_change and level == "none":
        raise ValueError(
            "on_change publishes the statistics at each request and release, so "
            "it needs a level above none"
        )
    self._sinks.stats_level = level
    self._sinks.stats_interval = seconds
    self._sinks.stats_on_change = bool(on_change)
    self._sinks.stats_trace = bool(trace)
    return self
```

## Task Flow

A task's flow is built from the classes below. The signals and failures here are shared between tasks.

### desflow.Signal

```python
Signal(env, name='signal', once=True, defused=False)
```

A named event that fires once, or many times with `once=False`, each firing waking every waiter.

Attributes:

| Name      | Type             | Description                                                                                |
| --------- | ---------------- | ------------------------------------------------------------------------------------------ |
| `env`     |                  | The environment.                                                                           |
| `name`    | `str`            | The signal's name.                                                                         |
| `count`   | `int`            | How many times it has fired or failed.                                                     |
| `ok`      | `Optional[bool]` | Whether the last firing succeeded; None before the first.                                  |
| `value`   | `Any`            | The value of the last firing, or the failure reason.                                       |
| `defused` | `bool`           | Whether every failure of the signal is defused, as a callback's event.defused = True does. |

Creates a signal that has not fired yet.

Parameters:

| Name      | Type          | Description                                                                                                                                                                                                                                               | Default    |
| --------- | ------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `env`     | `Environment` | The environment.                                                                                                                                                                                                                                          | *required* |
| `name`    | `str`         | Its name, as a blueprint's signals and signal.<name> use it.                                                                                                                                                                                              | `'signal'` |
| `once`    | `bool`        | When True, the default, the signal fires once, as SimPy's Event does: it does not re-arm, so a wait after the firing resumes at once, and a second firing is refused. When False it is replaced by a fresh event after each firing, so it can fire again. | `True`     |
| `defused` | `bool`        | When True, a failure with no waiter does not stop the run, as a callback that sets event.defused = True does for each failure.                                                                                                                            | `False`    |

Source code in `src/desflow/builder/signals.py`

```python
def __init__(
    self,
    env: Environment,
    name: str = "signal",
    once: bool = True,
    defused: bool = False,
):
    """
    Creates a signal that has not fired yet.

    Args:
        env: The environment.
        name: Its name, as a blueprint's `signals` and `signal.<name>` use it.
        once: When True, the default, the signal fires once, as SimPy's `Event`
            does: it does not re-arm, so a wait after the firing resumes at once,
            and a second firing is refused. When False it is replaced by a fresh
            event after each firing, so it can fire again.
        defused: When True, a failure with no waiter does not stop the run, as
            a callback that sets `event.defused = True` does for each failure.
    """
    self.env = env
    self.name = name
    self.once = once
    self.defused = defused
    self.count = 0
    self.ok: Optional[bool] = None
    self.value: Any = None
    # Callbacks run when the signal fires, copied onto each new pending event
    self.callbacks: List[Callable[[Any], None]] = []
    self._event = env.event()
    # The event of the latest firing, for `processed`
    self._fired: Optional[Event] = None
```

#### Attributes

##### processed

```python
processed
```

bool: Whether the latest firing's event has been processed, as SimPy's `event.processed`; False before any firing. It is `signal.<name>.processed` in an expression.

#### Methods:

##### attach

```python
attach(callbacks)
```

Keeps `callbacks` as the signal's `on:` callbacks and adds them to the current pending event, so they run when the signal next fires, before any waiter, as SimPy runs a callback added before the waiters.

Parameters:

| Name        | Type                          | Description                                                                                            | Default    |
| ----------- | ----------------------------- | ------------------------------------------------------------------------------------------------------ | ---------- |
| `callbacks` | `List[Callable[[Any], None]]` | Functions called with the fired event, copied onto each new pending event so they run on every firing. | *required* |

Source code in `src/desflow/builder/signals.py`

```python
def attach(self, callbacks: List[Callable[[Any], None]]) -> None:
    """Keeps `callbacks` as the signal's `on:` callbacks and adds them to the
    current pending event, so they run when the signal next fires, before any
    waiter, as SimPy runs a callback added before the waiters.

    Args:
        callbacks: Functions called with the fired event, copied onto each new
            pending event so they run on every firing.
    """
    self.callbacks = list(callbacks)
    for callback in self.callbacks:
        self._event.callbacks.append(callback)
```

##### fail

```python
fail(
    reason,
    urgent=False,
    after=0.0,
    priority=None,
    defused=False,
)
```

Fails the signal: every waiter receives `SignalFailed` with the reason.

A failure of a signal that re-arms is always defused, and a failure that nobody waits for does not stop the run then. A one-shot signal's failure with no waiter is left to stop the run under `on_unhandled_failure: stop`, as SimPy's failed event does, unless `defused` is given or the signal is defused.

Parameters:

| Name       | Type            | Description                                                                                         | Default    |
| ---------- | --------------- | --------------------------------------------------------------------------------------------------- | ---------- |
| `reason`   | `Any`           | Why it failed, such as a task's failure reason.                                                     | *required* |
| `urgent`   | `bool`          | As for fire().                                                                                      | `False`    |
| `after`    | `float`         | As for fire().                                                                                      | `0.0`      |
| `priority` | `Optional[int]` | As for fire().                                                                                      | `None`     |
| `defused`  | `bool`          | When True, this failure does not stop the run if nobody waits for it, as event.defused = True does. | `False`    |

Raises:

| Type         | Description    |
| ------------ | -------------- |
| `ValueError` | As for fire(). |
| `TypeError`  | As for fire(). |

Source code in `src/desflow/builder/signals.py`

```python
def fail(
    self,
    reason: Any,
    urgent: bool = False,
    after: float = 0.0,
    priority: Optional[int] = None,
    defused: bool = False,
) -> None:
    """
    Fails the signal: every waiter receives `SignalFailed` with the reason.

    A failure of a signal that re-arms is always defused, and a failure that nobody
    waits for does not stop the run then. A one-shot signal's failure with no waiter
    is left to stop the run under `on_unhandled_failure: stop`, as SimPy's failed
    event does, unless `defused` is given or the signal is defused.

    Args:
        reason: Why it failed, such as a task's failure reason.
        urgent: As for `fire()`.
        after: As for `fire()`.
        priority: As for `fire()`.
        defused: When True, this failure does not stop the run if nobody waits for
            it, as `event.defused = True` does.

    Raises:
        ValueError: As for `fire()`.
        TypeError: As for `fire()`.
    """
    priority = event_priority(priority, urgent)
    self._check_timing(urgent, after, priority)
    if self.once and self.count >= 1:
        if getattr(self.env, "on_unhandled_failure", "stop") == "stop":
            raise RuntimeError(f"signal '{self.name}' is one-shot and has fired")
        logger.warning(
            "signal '%s' is one-shot and has already fired; the second failure "
            "is dropped",
            self.name,
        )
        return
    self.count += 1
    self.ok, self.value = False, reason
    if self.once:
        event = self._event
    else:
        event, self._event = self._event, self.env.event()
        for callback in self.callbacks:
            self._event.callbacks.append(callback)
    self._fired = event
    # A re-arming signal's failure is always defused, so a firing nobody waits
    # for is not an error. A one-shot signal's failure is defused only under
    # `continue`; under `stop` it is left to stop the run, as SimPy's event does.
    if (
        not self.once
        or defused
        or self.defused
        or getattr(self.env, "on_unhandled_failure", "stop") == "continue"
    ):
        event.defused = True
    if urgent or after or priority not in (None, NORMAL):
        self._schedule(
            False, SignalFailed(self.name, reason), urgent, after, priority
        )
    else:
        event.fail(SignalFailed(self.name, reason))
    self._notify()
```

##### fire

```python
fire(value=None, urgent=False, after=0.0, priority=None)
```

Fires the signal: every waiter resumes with `value`.

Parameters:

| Name       | Type            | Description                                                                                                                                                                                                                                                                                             | Default |
| ---------- | --------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------- |
| `value`    | `Any`           | What the waiters receive, such as a task's finished payload.                                                                                                                                                                                                                                            | `None`  |
| `urgent`   | `bool`          | When True the waiters resume before the other events at their time, as SimPy's URGENT priority orders them. Needs a one-shot signal.                                                                                                                                                                    | `False` |
| `after`    | `float`         | Simulation seconds from now at which the waiters resume. The signal counts as fired now, so a second firing is refused. Needs a one-shot signal.                                                                                                                                                        | `0.0`   |
| `priority` | `Optional[int]` | A whole number, 1 when left out, the priority the firing is scheduled with: an event at one time runs by priority, lowest first, and then in the order it was scheduled, as env.schedule(event, priority=...) orders it. 0 is what urgent gives. Needs a one-shot signal, and is not given with urgent. | `None`  |

Raises:

| Type         | Description                                                                                                                              |
| ------------ | ---------------------------------------------------------------------------------------------------------------------------------------- |
| `ValueError` | If urgent, after or a priority other than 1 is given to a signal that re-arms, after is negative, or urgent and priority are both given. |
| `TypeError`  | If priority is not a whole number.                                                                                                       |

Source code in `src/desflow/builder/signals.py`

```python
def fire(
    self,
    value: Any = None,
    urgent: bool = False,
    after: float = 0.0,
    priority: Optional[int] = None,
) -> None:
    """
    Fires the signal: every waiter resumes with `value`.

    Args:
        value: What the waiters receive, such as a task's finished payload.
        urgent: When True the waiters resume before the other events at their
            time, as SimPy's `URGENT` priority orders them. Needs a one-shot
            signal.
        after: Simulation seconds from now at which the waiters resume. The
            signal counts as fired now, so a second firing is refused. Needs a
            one-shot signal.
        priority: A whole number, 1 when left out, the priority the firing is
            scheduled with: an event at one time runs by priority, lowest first,
            and then in the order it was scheduled, as
            `env.schedule(event, priority=...)` orders it. 0 is what `urgent`
            gives. Needs a one-shot signal, and is not given with `urgent`.

    Raises:
        ValueError: If `urgent`, `after` or a `priority` other than 1 is given to a
            signal that re-arms, `after` is negative, or `urgent` and `priority` are
            both given.
        TypeError: If `priority` is not a whole number.
    """
    priority = event_priority(priority, urgent)
    self._check_timing(urgent, after, priority)
    if self.once and self.count >= 1:
        # A one-shot signal fires once. A second firing is SimPy's RuntimeError
        # under `stop`; under `continue` it is dropped with a log line.
        if getattr(self.env, "on_unhandled_failure", "stop") == "stop":
            raise RuntimeError(f"signal '{self.name}' is one-shot and has fired")
        logger.warning(
            "signal '%s' is one-shot and has already fired; the second firing "
            "is dropped",
            self.name,
        )
        return
    self.count += 1
    self.ok, self.value = True, value
    if self.once:
        self._fired = self._event
        # Keep the triggered event, so a later wait resumes at once.
        if urgent or after or priority not in (None, NORMAL):
            self._schedule(True, value, urgent, after, priority)
        else:
            self._event.succeed(value)
    else:
        event, self._event = self._event, self.env.event()
        self._fired = event
        for callback in self.callbacks:
            self._event.callbacks.append(callback)
        event.succeed(value)
    self._notify()
```

##### wait

```python
wait()
```

Returns the event of the next firing, for a process to yield.

Returns:

| Type    | Description                                                                                            |
| ------- | ------------------------------------------------------------------------------------------------------ |
| `Event` | simpy.Event: Succeeds with the firing's value, or fails with SignalFailed, when the signal next fires. |

Source code in `src/desflow/builder/signals.py`

```python
def wait(self) -> Event:
    """
    Returns the event of the next firing, for a process to yield.

    Returns:
        simpy.Event: Succeeds with the firing's value, or fails with
            `SignalFailed`, when the signal next fires.
    """
    return self._event
```

### desflow.SignalFailed

```python
SignalFailed(signal, reason)
```

Bases: `Exception`

The exception a waiter of a failed signal receives.

Attributes:

| Name     | Type  | Description                                                  |
| -------- | ----- | ------------------------------------------------------------ |
| `signal` | `str` | The signal's name.                                           |
| `reason` | `Any` | What Signal.fail was given, such as a task's failure reason. |

Source code in `src/desflow/builder/signals.py`

```python
def __init__(self, signal: str, reason: Any):
    # SimPy copies a failure as type(error)(*error.args), so args are the
    # constructor's arguments
    super().__init__(signal, reason)
    self.signal = signal
    self.reason = reason
```

### desflow.TaskFailed

```python
TaskFailed(task, reason)
```

Bases: `Exception`

A task instance failed, and no `on_fail` handled it.

A child flow, started by a `wait` branch or `context.call`, fails with it, so the task waiting for the flow fails too.

Attributes:

| Name     | Type  | Description                                                                 |
| -------- | ----- | --------------------------------------------------------------------------- |
| `task`   | `str` | The task that failed.                                                       |
| `reason` | `Any` | Why: its fail condition, its fail_reason, or the error its function raised. |

Source code in `src/desflow/builder/task.py`

```python
def __init__(self, task: str, reason: Any):
    # SimPy copies a failure as type(error)(*error.args), so args are the
    # constructor's arguments
    super().__init__(task, reason)
    self.task = task
    self.reason = reason
```

### desflow.NO_RECORD

```python
NO_RECORD = _NoRecord()
```

What a task function returns to finish with no record: the Builder form of a blueprint's `payload: null`.

Return `desflow.NO_RECORD` from the function a task wraps. The task still runs its service, `set`, signal and `next`, and publishes no finished event.

Example

```python
from desflow import NO_RECORD


@app.task(name="quiet", service_time=1)
def quiet(task_id):
    return NO_RECORD
```

### desflow.Entity

```python
Entity(
    key,
    arrival,
    attributes=dict(),
    held=dict(),
    entered=False,
    instances=None,
    spawned_by=None,
    ends_pending=0,
    ending=False,
    last_ended=None,
    loop=None,
    visit=0,
)
```

One thing moving through the model, such as an order or a customer.

Each arrival starts a new entity. Its key is the record key of every event it causes, in every task it passes through.

Attributes:

| Name         | Type             | Description                                                                                                                                                                                                        |
| ------------ | ---------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `key`        | `str`            | The record key: the arrival name and a counter, such as orders-1, unless the arrival has a key function.                                                                                                           |
| `arrival`    | `str`            | The arrival that started it, which names its flow in the statistics.                                                                                                                                               |
| `attributes` | `Dict[str, Any]` | State kept across tasks: set by the arrival's attributes and by each task's set, and read in conditions as attr.<name>. A payload includes them only when it asks for them.                                        |
| `held`       | `Dict[str, Any]` | Resource units a task kept for the next task with keep, by resource name; the next task gives them back once it starts, or the flow does when it ends without one, as after a renege or a failure with no on_fail. |

#### Attributes

##### left

```python
left
```

True once `RunState.entity_left` has run: the flow has ended and nothing is pending.

#### Methods:

##### arrived

```python
arrived(key, arrival, attributes)
```

`Entity(key, arrival, attributes)` in less time, for the arrivals of a run: a field with a plain default is read from the class until it is first set.

Parameters:

| Name         | Type             | Description                 | Default    |
| ------------ | ---------------- | --------------------------- | ---------- |
| `key`        | `str`            | The record key.             | *required* |
| `arrival`    | `str`            | The arrival that starts it. | *required* |
| `attributes` | `Dict[str, Any]` | Its attributes.             | *required* |

Source code in `src/desflow/models/flow.py`

```python
@classmethod
def arrived(cls, key: str, arrival: str, attributes: Dict[str, Any]) -> "Entity":
    """`Entity(key, arrival, attributes)` in less time, for the arrivals of a run: a
    field with a plain default is read from the class until it is first set.

    Args:
        key: The record key.
        arrival: The arrival that starts it.
        attributes: Its attributes.
    """
    entity = object.__new__(cls)
    entity.key = key
    entity.arrival = arrival
    entity.attributes = attributes
    entity.held = {}
    return entity
```

### desflow.Upstream

```python
Upstream(task_id, key, attributes, payload=None)
```

What a finished task hands the task routed after it.

Attributes:

| Name         | Type             | Description                                                         |
| ------------ | ---------------- | ------------------------------------------------------------------- |
| `task_id`    | `Any`            | The instance id of the finished task.                               |
| `key`        | `str`            | The entity's key.                                                   |
| `attributes` | `Dict[str, Any]` | The entity's attributes, after the finished task's set.             |
| `payload`    | `Any`            | The finished task's payload, read in conditions as payload.<field>. |

#### Attributes

##### fields

```python
fields
```

The payload when it is a mapping, and an empty mapping otherwise.

### desflow.Router

```python
Router(rules, rng=None)
```

Chooses the task that follows a finished one.

The rules take one of these forms, in every API:

- a task name: always that task;
- `Next(when=[Rule(condition="...", task="..."), ...], default="...")`: the first rule whose condition holds wins, and `default`, if given, catches the rest; with no default and no rule holding, the flow ends;
- `Next(weights={"ship": 9, "rework": 1})`: a task drawn with these weights from the routing task's own random sequence, so seeded runs repeat;
- a function taking the `Upstream` and returning a task name or None;
- None: the flow ends.

A mapping with the names of a `Next` works too.

A route back to an earlier task (rework) is allowed.

Attributes:

| Name    | Type                  | Description                                                                                                                                         |
| ------- | --------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------- |
| `tasks` | `Optional[Set[str]]`  | Every task the rules can name, so a loader can check they exist; None for a function.                                                               |
| `rng`   | `Optional[Generator]` | The generator choose draws weights from. A run of a SimulationContext draws from a generator of its own for each task and leaves this one as it is. |

Checks the rules and parses their conditions.

Parameters:

| Name    | Type                  | Description                                                                                          | Default    |
| ------- | --------------------- | ---------------------------------------------------------------------------------------------------- | ---------- |
| `rules` | `NextSpec`            | The rules, in one of the forms above.                                                                | *required* |
| `rng`   | `Optional[Generator]` | The generator weights draw from, such as sampler.generator("route.<task>"). Needed only for weights. | `None`     |

Raises:

| Type         | Description                                           |
| ------------ | ----------------------------------------------------- |
| `ValueError` | If the rules are malformed or a condition is refused. |

Source code in `src/desflow/builder/flow.py`

```python
def __init__(self, rules: NextSpec, rng: Optional[np.random.Generator] = None):
    """
    Checks the rules and parses their conditions.

    Args:
        rules: The rules, in one of the forms above.
        rng: The generator weights draw from, such as
            `sampler.generator("route.<task>")`. Needed only for weights.

    Raises:
        ValueError: If the rules are malformed or a condition is refused.
    """
    self._function: Optional[Callable[[Upstream], Optional[str]]] = None
    self._when: List[Tuple[Expression, str]] = []
    self._default: Optional[str] = None
    self._names: List[str] = []
    # Where the rules are written, which a weight that fails when read names
    self.where = ""
    self._cumulative: Optional[np.ndarray] = None
    # Weights with a text in them: each weight is a number or an `Expression`,
    # read when a task finishes
    self._weights: Optional[List[Union[int, float, Expression]]] = None
    self.rng = rng
    self.tasks: Optional[Set[str]] = set()

    rules = plain(rules)
    if rules is None:
        return
    if isinstance(rules, str):
        self._default = rules
        self.tasks = {rules}
        return
    if callable(rules):
        self._function = rules
        self.tasks = None
        return
    if not isinstance(rules, Mapping):
        raise ValueError(
            f"next must be a task name, rules or a function, got {rules!r}"
        )
    unknown = set(rules) - {"when", "default", "weights"}
    if unknown:
        raise ValueError(f"next does not take {', '.join(sorted(unknown))}")
    if "weights" in rules:
        if "when" in rules or "default" in rules:
            raise ValueError(
                "next takes weights, or when rules with a default, not both"
            )
        self._set_weights(rules["weights"])
        return
    for rule in rules.get("when") or []:
        if not isinstance(rule, Mapping) or set(rule) != {"condition", "task"}:
            raise ValueError(
                f"each when rule needs a condition and a task, got {rule!r}"
            )
        self._when.append(
            (Expression(rule["condition"], names=ANY_NAME), str(rule["task"]))
        )
    self._default = rules.get("default")
    if not self._when and self._default is None:
        raise ValueError("next needs when rules, a default or weights")
    self.tasks = {task for _, task in self._when} | (
        {self._default} if self._default is not None else set()
    )
```

#### Attributes

##### computed

```python
computed
```

True when a weight is an expression, so the shares are known only when a task finishes.

##### conditions

```python
conditions
```

The parsed conditions, in rule order.

##### ends

```python
ends
```

Whether the flow always ends, because there are no rules.

##### probabilities

```python
probabilities
```

The share of finished instances each next task receives, where the rules fix it: 1.0 for a task name, the normalised weights for weights, and an empty mapping when the flow ends. None for when rules or a function, whose split depends on the run.

##### reads_scope

```python
reads_scope
```

Whether choosing the next task reads the task's names: a `when` rule or a weight that is an expression.

##### weighted

```python
weighted
```

True when the rules are weights, which draw from `rng`.

#### Methods:

##### choose

```python
choose(
    upstream, env=None, levels=None, item=None, scope=None
)
```

Returns the next task's name, or None when the flow ends.

Parameters:

| Name       | Type                          | Description                                                                                                 | Default    |
| ---------- | ----------------------------- | ----------------------------------------------------------------------------------------------------------- | ---------- |
| `upstream` | `Upstream`                    | What the finished task hands on.                                                                            | *required* |
| `env`      | `Any`                         | The environment, for registry[...] and t in conditions.                                                     | `None`     |
| `levels`   | `Optional[Mapping[str, Any]]` | Stores and containers by name, for level.<name>.                                                            | `None`     |
| `item`     | `Any`                         | The item the finished task's store get took, for item.<field>.                                              | `None`     |
| `scope`    | `Optional[Scope]`             | What the conditions read, when the caller has built it; it replaces the one built from the arguments above. | `None`     |

Returns:

| Type            | Description                              |
| --------------- | ---------------------------------------- |
| `Optional[str]` | Optional\[str\]: The next task, or None. |

Raises:

| Type         | Description                                  |
| ------------ | -------------------------------------------- |
| `ValueError` | If a condition reads a name that is missing. |

Source code in `src/desflow/builder/flow.py`

```python
def choose(
    self,
    upstream: Upstream,
    env: Any = None,
    levels: Optional[Mapping[str, Any]] = None,
    item: Any = None,
    scope: Optional[Scope] = None,
) -> Optional[str]:
    """
    Returns the next task's name, or None when the flow ends.

    Args:
        upstream: What the finished task hands on.
        env: The environment, for `registry[...]` and `t` in conditions.
        levels: Stores and containers by name, for `level.<name>`.
        item: The item the finished task's store get took, for `item.<field>`.
        scope: What the conditions read, when the caller has built it; it
            replaces the one built from the arguments above.

    Returns:
        Optional[str]: The next task, or None.

    Raises:
        ValueError: If a condition reads a name that is missing.
    """
    return next_task(self, upstream, self.rng, env, levels, item, scope)
```

### desflow.Transfer

```python
Transfer(
    container=None,
    store=None,
    amount=1.0,
    priority=0.0,
    filter=None,
    wait=True,
    item=None,
)
```

What a task takes from, or adds to, a store or a container.

A container transfer moves an amount: a number, an expression such as `payload.quantity`, or in Python a function of the task id and the upstream payload. A store transfer moves one item: a `get` takes the next item, and a `put` adds the task's finished payload.

A put with `wait=False` is made and not waited for: the task goes on at once, as a SimPy process that calls `store.put(item)` without `yield`. The put stays in the queue, completes in first in, first out order whenever there is room, and is never cancelled by an interrupt, a patience or an abandon. It publishes no record, a drain does not wait for it, and one still queued when the run ends is dropped.

Attributes:

| Name        | Type            | Description                                                                 |
| ----------- | --------------- | --------------------------------------------------------------------------- |
| `container` | `Optional[str]` | The container's name, or a Reference to a member of a family of containers. |
| `store`     | `Optional[str]` | The store's name, or a Reference.                                           |
| `amount`    |                 | The amount, for a container.                                                |
| `wait`      | `bool`          | False for a put the task does not wait for.                                 |

Checks the transfer.

Parameters:

| Name        | Type                                   | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | Default |
| ----------- | -------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------- |
| `container` | `Optional[str]`                        | The container's name, or a Member of a family.                                                                                                                                                                                                                                                                                                                                                                                                                                                                 | `None`  |
| `store`     | `Optional[str]`                        | The store's name, instead of a container, or a Member.                                                                                                                                                                                                                                                                                                                                                                                                                                                         | `None`  |
| `amount`    | `Amount`                               | For a container, a number, an expression or a function.                                                                                                                                                                                                                                                                                                                                                                                                                                                        | `1.0`   |
| `priority`  | `Any`                                  | For a put into a priority store, any value SimPy can order: a number, a string, a tuple, or an expression or function that returns one, lowest served first. A string is an expression. It is kept as given, so "10" from a function compares as text and priorities of types that cannot be compared raise TypeError at the put. Ignored by a fifo store.                                                                                                                                                     | `0.0`   |
| `filter`    | `Union[str, Callable[..., Any], None]` | For a store get, which item it takes: a condition such as "item.size == attr.size", where item.<field> reads the item offered, or a function of the item returning True. A function with more than one parameter, one of them after the first named entity, also receives the entity that makes the get, by that name: lambda item, entity: .... A function with one parameter is called with the item, whatever the parameter is named. The get takes the oldest item that matches and waits while none does. | `None`  |
| `wait`      | `bool`                                 | False for a put the task does not wait for (see above). Defaults to True.                                                                                                                                                                                                                                                                                                                                                                                                                                      | `True`  |
| `item`      | `Any`                                  | For a store put, the item to put: a constant, text, or a {gen: ...} generator read when the put is made. None puts the task's finished payload, as a SimPy put(x) of the task's own value does.                                                                                                                                                                                                                                                                                                                | `None`  |

Raises:

| Type         | Description                                                                                                                                                                                                               |
| ------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ValueError` | If not exactly one of container and store is given, an amount is given for a store, a priority is given for a container, the amount is malformed, the priority is an expression that is malformed, or wait is not a bool. |

Source code in `src/desflow/builder/flow.py`

```python
def __init__(
    self,
    container: Optional[str] = None,
    store: Optional[str] = None,
    amount: Amount = 1.0,
    priority: Any = 0.0,
    filter: Union[str, Callable[..., Any], None] = None,
    wait: bool = True,
    item: Any = None,
):
    """
    Checks the transfer.

    Args:
        container: The container's name, or a `Member` of a family.
        store: The store's name, instead of a container, or a `Member`.
        amount: For a container, a number, an expression or a function.
        priority: For a put into a priority store, any value SimPy can order: a
            number, a string, a tuple, or an expression or function that
            returns one, lowest served first. A string is an expression. It is
            kept as given, so `"10"` from a function compares as text and
            priorities of types that cannot be compared raise `TypeError` at
            the put. Ignored by a `fifo` store.
        filter: For a store get, which item it takes: a condition such as
            `"item.size == attr.size"`, where `item.<field>` reads the item
            offered, or a function of the item returning True. A function with
            more than one parameter, one of them after the first named `entity`,
            also receives the entity that makes the get, by that name: `lambda
            item, entity: ...`. A function with one parameter is called with the
            item, whatever the parameter is named. The get takes the oldest item that matches
            and waits while none does.
        wait: False for a put the task does not wait for (see above). Defaults
            to True.
        item: For a store put, the item to put: a constant, text, or a `{gen:
            ...}` generator read when the put is made. None puts the task's
            finished payload, as a SimPy `put(x)` of the task's own value does.

    Raises:
        ValueError: If not exactly one of container and store is given, an
            amount is given for a store, a priority is given for a
            container, the amount is malformed, the priority is an expression
            that is malformed, or `wait` is not a bool.
    """
    if not isinstance(wait, bool):
        raise ValueError(f"wait must be true or false, got {wait!r}")
    self.wait = wait
    if container is not None:
        container = name_of(container, "container")
    if store is not None:
        store = name_of(store, "store")
    if (container is None) == (store is None):
        raise ValueError("a get or put names one container or one store")
    if store is not None and amount != 1.0:
        raise ValueError("a store moves one item, so it takes no amount")
    if container is not None and priority != 0.0:
        raise ValueError("priority orders a store's items, so it needs a store")
    if container is not None and filter is not None:
        raise ValueError("a filter picks a store's item, so it needs a store")
    if item is not None and store is None:
        raise ValueError("item is the value a store put adds, so it needs a store")
    self.container = container
    self.store = store
    self.amount = amount
    self.priority = priority
    self.item = item
    self._expression: Optional[Expression] = None
    if isinstance(amount, str):
        self._expression = Expression(amount, names=ANY_NAME)
    elif not callable(amount) and (
        isinstance(amount, bool) or not isinstance(amount, numbers.Real)
    ):
        raise ValueError(
            f"amount must be a number or an expression, got {amount!r}"
        )
    if (
        container is not None
        and isinstance(amount, numbers.Real)
        and not isinstance(amount, bool)
    ):
        _checked_amount(amount, f"the amount of container '{container}'")
    self.filter = filter
    self._filter_expression: Optional[Expression] = None
    self._filter_takes_entity = False
    if isinstance(filter, str):
        self._filter_expression = Expression(filter)
    elif filter is not None and not callable(filter):
        raise ValueError(
            f"filter must be a condition or a function, got {filter!r}"
        )
    elif filter is not None:
        self._filter_takes_entity = _names_entity(filter)
    self._priority_expression: Optional[Expression] = None
    if isinstance(priority, str):
        self._priority_expression = Expression(priority, names=ANY_NAME)
```

#### Attributes

##### expressions

```python
expressions
```

Every expression the transfer holds, so a loader can check its names.

##### reference_expressions

```python
reference_expressions
```

The parsed `key` or `lowest` of a reference the transfer names.

##### target

```python
target
```

The name of the store or container.

#### Methods:

##### amount_for

```python
amount_for(task_id, upstream, scope)
```

Returns the amount for one task instance.

Parameters:

| Name       | Type                 | Description                       | Default    |
| ---------- | -------------------- | --------------------------------- | ---------- |
| `task_id`  | `Any`                | The instance id.                  | *required* |
| `upstream` | `Optional[Upstream]` | What the previous task handed on. | *required* |
| `scope`    | `Scope`              | What an expression's names read.  | *required* |

Returns:

| Type                | Description                                                      |
| ------------------- | ---------------------------------------------------------------- |
| `Union[int, float]` | Union\[int, float\]: The amount, as written when it is a number. |

Source code in `src/desflow/builder/flow.py`

```python
def amount_for(
    self, task_id: Any, upstream: Optional[Upstream], scope: Scope
) -> Union[int, float]:
    """
    Returns the amount for one task instance.

    Args:
        task_id: The instance id.
        upstream: What the previous task handed on.
        scope: What an expression's names read.

    Returns:
        Union[int, float]: The amount, as written when it is a number.
    """
    if self._expression is not None:
        return self._read_amount(self._expression.evaluate(scope))
    if callable(self.amount):
        return self._read_amount(self.amount(task_id, payload_of(upstream)))
    return as_given(self.amount)
```

##### filter_for

```python
filter_for(scope, entity=None)
```

Returns the function a store get offers each item to, or None for any item.

Parameters:

| Name     | Type    | Description                                                                                          | Default    |
| -------- | ------- | ---------------------------------------------------------------------------------------------------- | ---------- |
| `scope`  | `Scope` | What the condition's other names read, taken when the get is made; item is set to each item offered. | *required* |
| `entity` | `Any`   | The entity that makes the get, passed by name to a function that names a parameter entity.           | `None`     |

Returns:

| Type                              | Description                                                             |
| --------------------------------- | ----------------------------------------------------------------------- |
| `Optional[Callable[[Any], bool]]` | Optional\[Callable\[[Any], bool\]\]: True for an item the get may take. |

Source code in `src/desflow/builder/flow.py`

```python
def filter_for(
    self, scope: Scope, entity: Any = None
) -> Optional[Callable[[Any], bool]]:
    """
    Returns the function a store get offers each item to, or None for any item.

    Args:
        scope: What the condition's other names read, taken when the get is made;
            `item` is set to each item offered.
        entity: The entity that makes the get, passed by name to a function that
            names a parameter `entity`.

    Returns:
        Optional[Callable[[Any], bool]]: True for an item the get may take.
    """
    if self._filter_expression is not None:
        condition = self._filter_expression

        def matches(item: Any) -> bool:
            scope.item = item
            return bool(condition.evaluate(scope))

        return matches
    if self._filter_takes_entity:
        function = self.filter

        def matches_entity(item: Any) -> bool:
            return bool(function(item, entity=entity))  # type: ignore[misc,call-arg,operator]

        return matches_entity
    return None if isinstance(self.filter, str) else self.filter
```

##### of

```python
of(spec)
```

Returns a transfer from itself or a mapping such as `{"container": "stock", "amount": 2}`.

Parameters:

| Name   | Type                                 | Description                                                              | Default    |
| ------ | ------------------------------------ | ------------------------------------------------------------------------ | ---------- |
| `spec` | `Union[Transfer, Mapping[str, Any]]` | A mapping with container or store and an optional amount, or a Transfer. | *required* |

Returns:

| Name       | Type       | Description   |
| ---------- | ---------- | ------------- |
| `Transfer` | `Transfer` | The transfer. |

Raises:

| Type         | Description                                    |
| ------------ | ---------------------------------------------- |
| `ValueError` | If the mapping has other keys or is malformed. |

Source code in `src/desflow/builder/flow.py`

```python
@classmethod
def of(cls, spec: Union["Transfer", Mapping[str, Any]]) -> "Transfer":
    """
    Returns a transfer from itself or a mapping such as
    `{"container": "stock", "amount": 2}`.

    Args:
        spec: A mapping with `container` or `store` and an optional `amount`, or
            a `Transfer`.

    Returns:
        Transfer: The transfer.

    Raises:
        ValueError: If the mapping has other keys or is malformed.
    """
    if isinstance(spec, Transfer):
        return spec
    if not isinstance(spec, Mapping):
        raise ValueError(f"a get or put is a mapping, got {spec!r}")
    unknown = set(spec) - {
        "container",
        "store",
        "amount",
        "priority",
        "filter",
        "wait",
        "item",
    }
    if unknown:
        raise ValueError(f"a get or put does not take {', '.join(sorted(unknown))}")
    return cls(**spec)
```

##### priority_for

```python
priority_for(task_id, upstream, scope)
```

Returns the priority for one put into a priority store, lowest first.

Parameters:

| Name       | Type                 | Description                       | Default    |
| ---------- | -------------------- | --------------------------------- | ---------- |
| `task_id`  | `Any`                | The instance id.                  | *required* |
| `upstream` | `Optional[Upstream]` | What the previous task handed on. | *required* |
| `scope`    | `Scope`              | What an expression's names read.  | *required* |

Returns:

| Name  | Type  | Description                                                        |
| ----- | ----- | ------------------------------------------------------------------ |
| `Any` | `Any` | The priority as it was given or computed, not changed to a number. |

Source code in `src/desflow/builder/flow.py`

```python
def priority_for(
    self, task_id: Any, upstream: Optional[Upstream], scope: Scope
) -> Any:
    """
    Returns the priority for one put into a priority store, lowest first.

    Args:
        task_id: The instance id.
        upstream: What the previous task handed on.
        scope: What an expression's names read.

    Returns:
        Any: The priority as it was given or computed, not changed to a number.
    """
    if self._priority_expression is not None:
        return self._priority_expression.evaluate(scope)
    if callable(self.priority):
        return self.priority(task_id, payload_of(upstream))
    return self.priority
```

### desflow.Expression

```python
Expression(
    text,
    records=False,
    names=None,
    rule=False,
    batch=False,
    member=False,
    strings=False,
)
```

A parsed and checked expression, ready to evaluate against a `Scope`.

Attributes:

| Name         | Type                  | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| ------------ | --------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `text`       | `str`                 | The expression as written.                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `references` | `Dict[str, Set[str]]` | The names it reads, by source: payload, attr, level, users, queue, putters, getters, item, wait, signal, handle, process, registry and name (the bare names), so a loader can check them in advance. count and items hold the store names the two functions read, and store_item the item.<field> names inside them, which read each item the store holds and not the item of a get. has holds the attribute names has(attr.<name>) tests, which need not exist. |
| `where`      | `str`                 | The place of the expression in a blueprint, such as model.yaml:12: tasks.t.fail, which an evaluation error names first; empty when it has none.                                                                                                                                                                                                                                                                                                                  |

Parses and checks an expression.

Parameters:

| Name      | Type                       | Description                                                                                                                                                                       | Default    |
| --------- | -------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `text`    | `str`                      | The expression, such as level.stock == 0 or payload.total > 100.                                                                                                                  | *required* |
| `records` | `bool`                     | True for an egress when, whose expression reads the record (record.stream_type, record.key, record.task and record.value.<field>) and nothing else.                               | `False`    |
| `names`   | `Optional[Container[str]]` | The bare names it may read, such as a task's vars. None refuses every bare name but t, pi and e; ANY_NAME accepts any, for a loader that checks them against the vars afterwards. | `None`     |
| `rule`    | `bool`                     | True for the when and victim of a preempt rule, which also read request.<field> and holder.<field> and none of the entity's names.                                                | `False`    |
| `batch`   | `bool`                     | True for a batch's close_when, which also reads batch.size (how many members the batch holds) and batch.age (the seconds since its first member joined).                          | `False`    |
| `member`  | `bool`                     | True for the lowest of a reference, which also reads member.key, member.users, member.queue, member.level, member.count, member.putters and member.getters.                       | `False`    |
| `strings` | `bool`                     | True where the whole expression may be a text, such as 'phone'.                                                                                                                   | `False`    |

Raises:

| Type         | Description                                                                                           |
| ------------ | ----------------------------------------------------------------------------------------------------- |
| `ValueError` | If it is not valid Python or uses anything outside the whitelist. The message names what was refused. |

Source code in `src/desflow/core/expressions.py`

```python
def __init__(
    self,
    text: str,
    records: bool = False,
    names: Optional[Container[str]] = None,
    rule: bool = False,
    batch: bool = False,
    member: bool = False,
    strings: bool = False,
):
    """
    Parses and checks an expression.

    Args:
        text: The expression, such as `level.stock == 0 or payload.total > 100`.
        records: True for an egress `when`, whose expression reads the record
            (`record.stream_type`, `record.key`, `record.task` and
            `record.value.<field>`) and nothing else.
        names: The bare names it may read, such as a task's vars. None refuses
            every bare name but `t`, `pi` and `e`; `ANY_NAME` accepts any, for a loader that
            checks them against the vars afterwards.
        rule: True for the `when` and `victim` of a preempt rule, which also read
            `request.<field>` and `holder.<field>` and none of the entity's names.
        batch: True for a batch's `close_when`, which also reads `batch.size` (how
            many members the batch holds) and `batch.age` (the seconds since its
            first member joined).
        member: True for the `lowest` of a reference, which also reads
            `member.key`, `member.users`, `member.queue`, `member.level`,
            `member.count`, `member.putters` and `member.getters`.
        strings: True where the whole expression may be a text, such as `'phone'`.

    Raises:
        ValueError: If it is not valid Python or uses anything outside the
            whitelist. The message names what was refused.
    """
    if not isinstance(text, str):
        raise ValueError(f"an expression must be text, got {text!r}")
    self.text = text
    self.where = ""
    self._records = records
    self._names = names
    self._rule = rule
    self._batch = batch
    self._member = member
    # The reads of a family by index, such as `users.desk[attr.k]`, and the reads
    # with no index, as (source, name), so a loader can match them to the families
    self.indexed: Set[Tuple[str, str]] = set()
    self.plain: Set[Tuple[str, str]] = set()
    nested = f"'{text}' is nested too deeply"
    try:
        tree = ast.parse(text.strip(), mode="eval")
    except SyntaxError as exc:
        raise ValueError(f"'{text}' is not a valid expression: {exc.msg}") from None
    except (RecursionError, MemoryError):
        raise ValueError(nested) from None
    if _depth_of(tree) > _LARGEST_DEPTH:
        raise ValueError(nested)
    tree = _attr_indexes_as_reads(tree)
    self.references: Dict[str, Set[str]] = {
        "payload": set(),
        "attr": set(),
        "level": set(),
        "users": set(),
        "queue": set(),
        "putters": set(),
        "getters": set(),
        "count": set(),
        "items": set(),
        "store_item": set(),
        "item": set(),
        "wait": set(),
        "signal": set(),
        "handle": set(),
        "process": set(),
        "registry": set(),
        "name": set(),
        "has": set(),
        "arg": set(),
        "cause": set(),
        "unit": set(),
        "upstream": set(),
        "held": set(),
        "waiting": set(),
        "putting": set(),
        "getting": set(),
        "running": set(),
        "members": set(),
        "each": set(),
        "member": set(),
        "flag": set(),
        "loop": set(),
    }
    # The `request.` and `holder.` reads of a preempt rule, such as `holder.rank`
    self.rule_reads: Set[str] = set()
    # The names of the comprehensions being checked
    self._local: Set[str] = set()
    # The record names an egress `when` reads, such as `value.event_type`
    self.record_names: Set[str] = set()
    # True inside the arguments of count() and items()
    self._in_call = False
    self._check(tree.body, strings=strings)
    self._tree = tree.body
```

#### Attributes

##### constant

```python
constant
```

Any: The value of an expression that is one constant, such as `'phone'`, or None for any other.

##### reads_queues

```python
reads_queues
```

bool: Whether the expression reads a queue length or what a store holds, so a wait on it is checked again after a change of a queue length.

#### Methods:

##### compared

```python
compared()
```

The value as one Python function of the attributes and the payload, for an expression that only compares `attr.<name>`, `payload.<field>` and constants. None for any other.

It raises where `evaluate` may still find a value or names the expression in its error, so a caller evaluates the expression after an error.

Source code in `src/desflow/core/expressions.py`

```python
def compared(self) -> Optional[Callable[[Any, Any], Any]]:
    """The value as one Python function of the attributes and the payload, for an
    expression that only compares `attr.<name>`, `payload.<field>` and constants.
    None for any other.

    It raises where `evaluate` may still find a value or names the expression in
    its error, so a caller evaluates the expression after an error."""
    if not all(isinstance(node, _COMPARED_NODES) for node in ast.walk(self._tree)):
        return None
    known: Dict[str, Any] = {}

    class Fields(ast.NodeTransformer):
        def visit_Constant(self, node: ast.Constant) -> ast.AST:
            name = f"c{len(known)}"
            known[name] = node.value
            return ast.Name(name, ast.Load())

        def visit_Attribute(self, node: ast.Attribute) -> ast.AST:
            base, parts = _chain(node)
            if not isinstance(base, ast.Name) or len(parts) != 1:
                raise _NotCompared
            if base.id not in ("attr", "payload"):
                raise _NotCompared
            name = f"c{len(known)}"
            known[name] = parts[0]
            return ast.Subscript(
                ast.Name(base.id, ast.Load()),
                ast.Name(name, ast.Load()),
                ast.Load(),
            )

        def visit_Name(self, node: ast.Name) -> ast.AST:
            raise _NotCompared

    try:
        body = Fields().visit(copy.deepcopy(self._tree))
    except _NotCompared:
        return None
    whole = ast.parse("lambda attr, payload: 0", mode="eval")
    whole.body.body = body  # type: ignore[attr-defined]
    code = compile(ast.fix_missing_locations(whole), "<condition>", "eval")
    return eval(code, known)  # type: ignore[no-any-return]
```

##### evaluate

```python
evaluate(scope)
```

Evaluates the expression.

Parameters:

| Name    | Type    | Description          | Default    |
| ------- | ------- | -------------------- | ---------- |
| `scope` | `Scope` | What its names read. | *required* |

Returns:

| Name  | Type  | Description                                                          |
| ----- | ----- | -------------------------------------------------------------------- |
| `Any` | `Any` | The value, such as a bool for a condition or a number for an amount. |

Raises:

| Type         | Description                                                                                                                                            |
| ------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `ValueError` | If a name it reads is missing, or the arithmetic fails, such as a division by zero. The message names the expression, after its place when it has one. |

Source code in `src/desflow/core/expressions.py`

```python
def evaluate(self, scope: Scope) -> Any:
    """
    Evaluates the expression.

    Args:
        scope: What its names read.

    Returns:
        Any: The value, such as a bool for a condition or a number for an amount.

    Raises:
        ValueError: If a name it reads is missing, or the arithmetic fails, such
            as a division by zero. The message names the expression, after its
            place when it has one.
    """
    if _WORK.depth == 0:
        _WORK.made = 0
    _WORK.depth += 1
    place = f"{self.where}: " if self.where else ""
    try:
        return self._read(scope)
    except RecursionError:
        raise ValueError(f"{place}'{self.text}' is nested too deeply") from None
    except MemoryError:
        raise ValueError(
            f"{place}cannot evaluate '{self.text}': it needs more memory than "
            "there is"
        ) from None
    except (KeyError, IndexError, ArithmeticError, TypeError, ValueError) as exc:
        reason = exc.args[0] if isinstance(exc, KeyError) else exc
        raise ValueError(
            f"{place}cannot evaluate '{self.text}': {reason}"
        ) from None
    finally:
        _WORK.depth -= 1
```

##### inputs

```python
inputs(scope)
```

What the expression depends on, for a wait that checks it after each change.

Many tasks may wait on conditions while the model changes thousands of times a second, and to evaluate all of them after each change takes most of the run.

Parameters:

| Name    | Type    | Description                                                        | Default    |
| ------- | ------- | ------------------------------------------------------------------ | ---------- |
| `scope` | `Scope` | What its names read. The function returned reads the same objects. | *required* |

Returns:

| Type                          | Description                                                                                                                                                                                                                                                                                        |
| ----------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `Optional[Callable[[], Any]]` | Optional\[Callable\[[], Any\]\]: A function that gives the values of the levels, queues, attributes and parameters it reads, as a tuple that is equal while the result cannot change, or None at a moment when that cannot be told. None when the expression also reads something else, such as t. |

Source code in `src/desflow/core/expressions.py`

```python
def inputs(self, scope: Scope) -> Optional[Callable[[], Any]]:
    """What the expression depends on, for a wait that checks it after each change.

    Many tasks may wait on conditions while the model changes thousands of times a
    second, and to evaluate all of them after each change takes most of the run.

    Args:
        scope: What its names read. The function returned reads the same objects.

    Returns:
        Optional[Callable[[], Any]]: A function that gives the values of the levels,
            queues, attributes and parameters it reads, as a tuple that is equal
            while the result cannot change, or None at a moment when that cannot be
            told. None when the expression also reads something else, such as `t`.
    """
    readers: List[Callable[[], Any]] = []
    if not self._add_inputs(self._tree, scope, readers):
        return None

    def read() -> Any:
        try:
            found = tuple([reader() for reader in readers])
        except Exception:
            return None  # the evaluation raises it, with the place
        for value in found:
            if type(value) not in _UNCHANGING:
                return None
        return found

    return read
```

##### outside_run

```python
outside_run(names=True, hidden=())
```

Names the sources the expression reads that a place reading the run only cannot: the entity's `attr` and `has`, `payload`, `item`, a `wait` branch, `process` and, unless `names` is False, a bare name. The constants `pi` and `e` are not bare names here, unless the owner of the place has a var of that name, which the place cannot read.

Parameters:

| Name     | Type            | Description                                                      | Default |
| -------- | --------------- | ---------------------------------------------------------------- | ------- |
| `names`  | `bool`          | Whether a bare name counts, as it does where no var is readable. | `True`  |
| `hidden` | `Iterable[str]` | The names of the owner's vars, such as an arrival's vars.        | `()`    |

Returns:

| Type            | Description                                                             |
| --------------- | ----------------------------------------------------------------------- |
| `Optional[str]` | Optional\[str\]: The sources, such as attr, payload; None when it reads |
| `Optional[str]` | none of them.                                                           |

Source code in `src/desflow/core/expressions.py`

```python
def outside_run(
    self, names: bool = True, hidden: Iterable[str] = ()
) -> Optional[str]:
    """Names the sources the expression reads that a place reading the run only
    cannot: the entity's `attr` and `has`, `payload`, `item`, a `wait` branch,
    `process` and, unless `names` is False, a bare name. The constants `pi` and
    `e` are not bare names here, unless the owner of the place has a var of that
    name, which the place cannot read.

    Args:
        names: Whether a bare name counts, as it does where no var is readable.
        hidden: The names of the owner's vars, such as an arrival's `vars`.

    Returns:
        Optional[str]: The sources, such as `attr, payload`; None when it reads
        none of them.
    """
    found = [
        kind
        for kind in (
            "attr",
            "payload",
            "item",
            "wait",
            "handle",
            "process",
            "arg",
            "cause",
            "unit",
            "upstream",
            "each",
            "member",
        )
        if self.references[kind] or (kind == "attr" and self.references["has"])
    ]
    found.extend(sorted(self.references["flag"]))
    bare = self.references["name"] - (set(CONSTANTS) - set(hidden))
    if names and bare:
        found.append("the name " + ", ".join(sorted(bare)))
    return ", ".join(found) if found else None
```

### desflow.Scope

```python
Scope(
    payload=dict(),
    attributes=dict(),
    levels=dict(),
    resources=dict(),
    registry=None,
    now=0.0,
    item=None,
    waits=dict(),
    signals=dict(),
    process=dict(),
    record=None,
    names=dict(),
    entity=None,
    args=None,
    cause=None,
    upstream=None,
    item_priority=None,
    done_count=None,
    loops=dict(),
    peek=None,
    instances=None,
    has_item=False,
    stream=None,
    handles=None,
    request=None,
    holder=None,
    batch=None,
    each=None,
    member=None,
    families=dict(),
    family_keys=dict(),
    unit=None,
)
```

What the names in an expression read.

Attributes:

| Name            | Type                                           | Description                                                                                                                                                            |
| --------------- | ---------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `payload`       | `Optional[Mapping[str, Any]]`                  | The upstream payload, read as payload.<field>; None when it is null.                                                                                                   |
| `attributes`    | `Mapping[str, Any]`                            | The entity's attributes, read as attr.<name>.                                                                                                                          |
| `levels`        | `Mapping[str, Any]`                            | Stores and containers by name, read as level.<name>, putters.<name> and getters.<name> (the puts and gets waiting), and, for a store, count(<name>) and items(<name>). |
| `resources`     | `Mapping[str, Any]`                            | Resources by name, read as users.<name> (units held) and queue.<name> (requests waiting).                                                                              |
| `registry`      | `Optional[Any]`                                | The simulation registry, read as registry\["<path>"\].                                                                                                                 |
| `now`           | `float`                                        | The simulation time, read as t.                                                                                                                                        |
| `item`          | `Optional[Mapping[str, Any]]`                  | The item a store get took, or a filter's candidate, read as item.<field>.                                                                                              |
| `waits`         | `Mapping[str, Mapping[str, Any]]`              | The task's wait branches by name, each a mapping of done, ok and value, read as wait.<branch>.<part>.                                                                  |
| `signals`       | `Mapping[str, Any]`                            | Signals by name, read as signal.<name>.<part>.                                                                                                                         |
| `process`       | `Mapping[str, Any]`                            | The running task's name, instance and target, read as process.<part>.                                                                                                  |
| `record`        | `Optional[Mapping[str, Any]]`                  | The record an egress when is offered, read as record.stream_type, record.key, record.task and record.value.<field>.                                                    |
| `names`         | `Mapping[str, Any]`                            | The bare names: a task's vars, and the names of an expr generator.                                                                                                     |
| `entity`        | `Optional[str]`                                | The key of the entity the task runs for, which gen: entity gives; None where no task runs.                                                                             |
| `args`          | `Optional[Mapping[str, Any]]`                  | The process's local names, read as arg.<name>: what the parent passed and what set_args wrote; None where no task runs.                                                |
| `cause`         | `Optional[Mapping[str, Any]]`                  | The cause of the interrupt the task was reached by, read as cause.<name>; None where none reached it.                                                                  |
| `upstream`      | `Optional[Mapping[str, Any]]`                  | The payload of the task that routed here, read as upstream.<field>.                                                                                                    |
| `item_priority` | `Any`                                          | The priority of the item a priority store gave, or None.                                                                                                               |
| `done_count`    | `Optional[int]`                                | How many branches of a when group are done, or None.                                                                                                                   |
| `loops`         | `Mapping[str, Any]`                            | The names of the comprehensions being evaluated.                                                                                                                       |
| `peek`          | `Optional[Callable[[], Any]]`                  | Gives the time of the next scheduled event.                                                                                                                            |
| `instances`     | `Optional[Callable[[str], Collection[Scope]]]` | Gives the scopes of the running instances of a task.                                                                                                                   |
| `has_item`      | `bool`                                         | Whether a get has given the task an item (it may be None).                                                                                                             |
| `stream`        | `Any`                                          | The stream previous follows for the entity, or None where no task runs.                                                                                                |
| `handles`       | `Optional[Callable[[str], Any]]`               | Gives the event opened under a name, read as handle.<name>.<part>; None where no task runs.                                                                            |
| `request`       | `Optional[Mapping[str, Any]]`                  | The request a preempt rule tests, read as request.rank, request.time, request.preempt and request.key; None elsewhere.                                                 |
| `holder`        | `Optional[Mapping[str, Any]]`                  | The user whose unit it would take, read as holder.rank, .time, .preempt, .key, .since and holder.attr.<name>; None elsewhere.                                          |
| `batch`         | `Optional[Mapping[str, Any]]`                  | The open batch a close_when tests; None elsewhere.                                                                                                                     |
| `each`          | `Optional[Mapping[str, Any]]`                  | The element an each branch is made for, read as each.index and each.value; None elsewhere.                                                                             |
| `member`        | `Optional[Mapping[str, Any]]`                  | The member a lowest is read for, read as member.<name>; None elsewhere.                                                                                                |
| `families`      | `Mapping[str, Any]`                            | The declared families by name, which members() and a read of a member that does not exist yet use.                                                                     |
| `family_keys`   | `Mapping[str, List[Any]]`                      | The keys of the members the run has made, by family name, which members() reads.                                                                                       |
| `unit`          | `Optional[Mapping[str, Any]]`                  | The name and speed of the named unit that serves the task, read as unit.<part>; None where none does.                                                                  |

#### Methods:

##### with_names

```python
with_names(names)
```

This scope with other bare names; the rest is shared, not copied. It is `dataclasses.replace(scope, names=names)` at a fraction of the cost, for the places that need it at every record.

Parameters:

| Name    | Type                | Description                      | Default    |
| ------- | ------------------- | -------------------------------- | ---------- |
| `names` | `Mapping[str, Any]` | The bare names of the new scope. | *required* |

Source code in `src/desflow/core/expressions.py`

```python
def with_names(self, names: Mapping[str, Any]) -> "Scope":
    """This scope with other bare names; the rest is shared, not copied. It is
    `dataclasses.replace(scope, names=names)` at a fraction of the cost, for the
    places that need it at every record.

    Args:
        names: The bare names of the new scope.
    """
    return self._with(names=names)
```

## Loading a Model

`SimulationContext.from_yaml` is the usual entry point for a blueprint. `from_yaml` calls `build`, which returns the context and the `run` section. `load_context` loads a blueprint or a Python file, in the builder or the low-level form, from a folder, local or in object storage, in the way `desflow run` loads a blueprint. `desflow run --sample` and `--stdout` pass a `Preview` to these functions. `preview_builder` changes a context that a Python file defines, so that it runs as such a preview. `check_model` checks a blueprint or a Python file as `desflow check` does and returns a `ModelCheck`.

### desflow.load_context

```python
load_context(
    folder, entry, preview=None, variables=None, now=None
)
```

Builds the simulation that `entry` in `folder` defines.

An entry ending in `.py` is a Python file: it is imported under a new module name each call, with `folder` first on `sys.path` during the import, so its imports resolve from its folder, not from a file of another folder loaded earlier, and its `if __name__ == "__main__":` block does not run. Its `DESFLOW_APP` names the simulation to use; without it, the file must define exactly one `SimulationContext` at module level, or no context and exactly one `LowLevelModel`, which is loaded as the model of a new context. Any other entry is a YAML blueprint, built by `SimulationContext.from_yaml`.

Parameters:

| Name        | Type                          | Description                                                                                                                                                                                                                                                                                             | Default    |
| ----------- | ----------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `folder`    | `Union[str, Path]`            | A local folder, or a URI that pyarrow.fs.FileSystem.from_uri reads, such as s3://bucket/sims/shop or file:///srv/shop. A URI folder is copied to a temporary local folder first, which is removed when the process ends, because !python references and Python imports resolve from the entry's folder. | *required* |
| `entry`     | `str`                         | The entry file's name inside folder.                                                                                                                                                                                                                                                                    | *required* |
| `preview`   | `Optional[Preview]`           | The preview desflow run --sample and --stdout make. A builder file is imported first, and its sinks are then replaced as a blueprint's are (preview_builder).                                                                                                                                           | `None`     |
| `variables` | `Optional[Mapping[str, str]]` | Values for ${NAME}, used before the environment, as desflow run --var NAME=VALUE gives them. A Python file finds them in os.environ while it is imported.                                                                                                                                               | `None`     |
| `now`       | `Optional[datetime]`          | The moment that now and relative times such as -1d in a blueprint count from, with a time zone. The moment the file is read, when not given. A Python file computes its own times, so it is not used for one.                                                                                           | `None`     |

Returns:

| Name                | Type                | Description                     |
| ------------------- | ------------------- | ------------------------------- |
| `SimulationContext` | `SimulationContext` | The built context, not yet run. |

Raises:

| Type                 | Description                                                                                         |
| -------------------- | --------------------------------------------------------------------------------------------------- |
| `NoContextError`     | If a Python entry defines no context and no LowLevelModel. It is a ValueError.                      |
| `EntryNotFoundError` | If folder is a URI and entry is not a file in it. It is a ValueError.                               |
| `ValueError`         | If a Python entry defines several contexts with no DESFLOW_APP, or DESFLOW_APP names no simulation. |
| `ImportError`        | If folder is a URI and pyarrow is not installed.                                                    |
| `BlueprintError`     | If a blueprint is invalid.                                                                          |

Source code in `src/desflow/loading.py`

```python
def load_context(
    folder: Union[str, Path],
    entry: str,
    preview: Optional[Preview] = None,
    variables: Optional[Mapping[str, str]] = None,
    now: Optional[datetime] = None,
) -> SimulationContext:
    """Builds the simulation that `entry` in `folder` defines.

    An entry ending in `.py` is a Python file: it is imported under a new module
    name each call, with `folder` first on `sys.path` during the import, so its
    imports resolve from its folder, not from a file of another folder loaded
    earlier, and its `if __name__ == "__main__":` block does not run. Its
    `DESFLOW_APP` names the simulation to use; without it, the file must define exactly
    one `SimulationContext` at module level, or no context and exactly one
    `LowLevelModel`, which is loaded as the model of a new context. Any other entry
    is a YAML blueprint, built by `SimulationContext.from_yaml`.

    Args:
        folder: A local folder, or a URI that `pyarrow.fs.FileSystem.from_uri`
            reads, such as `s3://bucket/sims/shop` or `file:///srv/shop`. A URI
            folder is copied to a temporary local folder first, which is removed
            when the process ends, because `!python` references and Python imports
            resolve from the entry's folder.
        entry: The entry file's name inside `folder`.
        preview: The preview `desflow run --sample` and `--stdout` make. A
            builder file is imported first, and its sinks are then replaced as a
            blueprint's are (`preview_builder`).
        variables: Values for `${NAME}`, used before the environment, as `desflow
            run --var NAME=VALUE` gives them. A Python file finds them in `os.environ`
            while it is imported.
        now: The moment that `now` and relative times such as `-1d` in a blueprint
            count from, with a time zone. The moment the file is read, when not
            given. A Python file computes its own times, so it is not used for one.

    Returns:
        SimulationContext: The built context, not yet run.

    Raises:
        NoContextError: If a Python entry defines no context and no
            `LowLevelModel`. It is a `ValueError`.
        EntryNotFoundError: If `folder` is a URI and `entry` is not a file in it. It
            is a `ValueError`.
        ValueError: If a Python entry defines several contexts with no `DESFLOW_APP`,
            or `DESFLOW_APP` names no simulation.
        ImportError: If `folder` is a URI and pyarrow is not installed.
        BlueprintError: If a blueprint is invalid.
    """
    local = _local_folder(folder)
    path = local / entry
    if isinstance(folder, str) and "://" in folder and not path.is_file():
        raise EntryNotFoundError(f"no file {folder}/{entry}")
    if not is_builder_file(path):
        return SimulationContext.from_yaml(path, preview, variables, now)
    with _environment(variables or {}):
        context = _python_context(path)
    if preview is not None:
        preview_builder(context, preview)
    # analyze(verify=True) builds a new copy from the local file
    parts_of(context).defaults.source = functools.partial(
        load_context, local, entry, variables=variables
    )
    return context
```

### desflow.blueprint.build

```python
build(path, preview=None, variables=None, now=None)
```

Reads, validates and builds a blueprint file.

The structure, keys and names of the whole file are validated with or without a preview. A preview builds none of the connectors it replaces or skips, so it checks only their type; their config is checked only by a run that builds them, such as `desflow run FILE` without `--sample` or `--stdout`.

Parameters:

| Name        | Type                          | Description                                                                                                             | Default    |
| ----------- | ----------------------------- | ----------------------------------------------------------------------------------------------------------------------- | ---------- |
| `path`      | `Union[str, Path]`            | The YAML file.                                                                                                          | *required* |
| `preview`   | `Optional[Preview]`           | Replace the file's egress with a JSON console, and for a sample leave out its ingress; None builds the file as written. | `None`     |
| `variables` | `Optional[Mapping[str, str]]` | Values for ${NAME} that are used before the environment, as desflow run --var NAME=VALUE gives them.                    | `None`     |

Returns:

| Type                            | Description                                                   |
| ------------------------------- | ------------------------------------------------------------- |
| `Tuple[SimulationContext, Run]` | The built context, and the run section for whoever starts it. |

Raises:

| Type             | Description                                                  |
| ---------------- | ------------------------------------------------------------ |
| `BlueprintError` | If the file is invalid. The message names the file and line. |

Source code in `src/desflow/blueprint/build.py`

```python
def build(
    path: Union[str, Path],
    preview: Optional[Preview] = None,
    variables: Optional[Mapping[str, str]] = None,
    now: Optional[datetime] = None,
) -> Tuple[SimulationContext, Run]:
    """Reads, validates and builds a blueprint file.

    The structure, keys and names of the whole file are validated with or without
    a preview. A preview builds none of the connectors it replaces or skips, so it
    checks only their type; their config is checked only by a run that builds
    them, such as `desflow run FILE` without `--sample` or `--stdout`.

    Args:
        path: The YAML file.
        preview: Replace the file's egress with a JSON console, and for a sample
            leave out its ingress; None builds the file as written.
        variables: Values for `${NAME}` that are used before the environment, as
            `desflow run --var NAME=VALUE` gives them.

    Returns:
        The built context, and the `run` section for whoever starts it.

    Raises:
        BlueprintError: If the file is invalid. The message names the file and line.
    """
    built = load_blueprint(path, preview, variables, now)
    return built.context, built.run
```

### desflow.blueprint.Preview

```python
Preview(sample=None)
```

A preview run of a blueprint, as `desflow run --sample` and `--stdout` make.

Every egress entry is replaced by a JSON console on stdout, with one more console for labels when the file has a `when: labels` entry and one for the trace when it has a `when: trace` entry, so no sink module the file names by a short `type` is imported, and no sink is written to.

Attributes:

| Name     | Type            | Description                                                                                                                                                                           |
| -------- | --------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `sample` | `Optional[int]` | Print this many events, unpaced and with no ingress, then stop. None, for --stdout, prints every record of the run as it is paced, except the system.simulation.lag_seconds readings. |

### desflow.blueprint.preview_builder

```python
preview_builder(context, preview)
```

Makes a context that a builder file defined run as a preview, as a blueprint built with the same preview runs.

Every egress sink the file added is replaced by a JSON console on stdout, with one more console for labels when the file added a labels sink and one for the trace when it added a trace sink. A sample also leaves out the ingress, and runs unpaced from `logical_start_time`, with `go_live_at` cleared, until it has printed that many events. The file's connectors are already built, because importing the file built them, but none of them is set up or written to.

Parameters:

| Name      | Type                | Description                                        | Default    |
| --------- | ------------------- | -------------------------------------------------- | ---------- |
| `context` | `SimulationContext` | The context the builder file defines, not yet run. | *required* |
| `preview` | `Preview`           | The preview desflow run --sample makes.            | *required* |

Source code in `src/desflow/blueprint/build.py`

```python
def preview_builder(context: SimulationContext, preview: Preview) -> None:
    """Makes a context that a builder file defined run as a preview, as a blueprint
    built with the same preview runs.

    Every egress sink the file added is replaced by a JSON console on stdout, with
    one more console for labels when the file added a labels sink and one for the
    trace when it added a trace sink. A sample also leaves out the ingress, and runs
    unpaced from `logical_start_time`, with `go_live_at` cleared, until it has
    printed that many events. The file's connectors are already built, because
    importing the file built them, but none of them is set up or written to.

    Args:
        context: The context the builder file defines, not yet run.
        preview: The preview `desflow run --sample` makes.
    """
    sinks = parts_of(context).sinks
    kinds = []
    if any(sink.label for sink in sinks.egress):
        kinds.append(LABELS)
    if any(sink.trace for sink in sinks.egress):
        kinds.append(TRACE)
    sinks.egress, sinks.names = [], []
    if preview.sample is not None:
        sinks.ingress = []
    _add_preview_consoles(context, preview, kinds)
    run_as_sample(context, preview)
```

### desflow.blueprint.check_model

```python
check_model(file, variables=None)
```

Checks one blueprint or builder file as `desflow check` does, without running it.

For a YAML blueprint that is accepted, it also reads the `run` section and the start time, with the loader that `desflow run` uses.

Parameters:

| Name        | Type                          | Description                                                     | Default    |
| ----------- | ----------------------------- | --------------------------------------------------------------- | ---------- |
| `file`      | `Path`                        | A YAML blueprint, or a Python file with a module-level context. | *required* |
| `variables` | `Optional[Mapping[str, str]]` | Values for ${NAME} in a blueprint, as --var gives them.         | `None`     |

Returns:

| Name         | Type         | Description                                                                                                        |
| ------------ | ------------ | ------------------------------------------------------------------------------------------------------------------ |
| `ModelCheck` | `ModelCheck` | The built context, or why the file was refused, and for an accepted YAML blueprint its run section and start time. |

Raises:

| Type        | Description                                                                          |
| ----------- | ------------------------------------------------------------------------------------ |
| `Exception` | An error of a YAML file other than a BlueprintError, an ImportError or a ValueError. |

Source code in `src/desflow/blueprint/model_check.py`

```python
def check_model(
    file: Path, variables: Optional[Mapping[str, str]] = None
) -> ModelCheck:
    """Checks one blueprint or builder file as `desflow check` does, without running it.

    For a YAML blueprint that is accepted, it also reads the `run` section and the
    start time, with the loader that `desflow run` uses.

    Args:
        file: A YAML blueprint, or a Python file with a module-level context.
        variables: Values for `${NAME}` in a blueprint, as `--var` gives them.

    Returns:
        ModelCheck: The built context, or why the file was refused, and for an
            accepted YAML blueprint its `run` section and start time.

    Raises:
        Exception: An error of a YAML file other than a `BlueprintError`, an
            `ImportError` or a `ValueError`.
    """
    from desflow.blueprint.loader import read_document
    from desflow.cli.check import check_file

    checked = check_file(file, variables)
    if checked.context is None or is_builder_file(file):
        return ModelCheck(checked.context, checked.problem, checked.no_context)
    data = read_document(file, variables=variables)[0]
    start = (data.get("simulation") or {}).get("logical_start_time")
    if start is not None and not isinstance(start, str):
        start = str(start)
    return ModelCheck(checked.context, None, False, checked.run, start)
```

### desflow.blueprint.ModelCheck

Bases: `NamedTuple`

What `check_model` found in one file.

Attributes:

| Name         | Type                          | Description                                                                                                                                                              |
| ------------ | ----------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `context`    | `Optional[SimulationContext]` | The built context, or None when the file was refused.                                                                                                                    |
| `problem`    | `Optional[str]`               | Why the file was refused, as one message, or None.                                                                                                                       |
| `no_context` | `bool`                        | True when the file is a Python file refused only because it defines no module-level SimulationContext, as a Low-level file does.                                         |
| `run`        | `Optional[Run]`               | The run section of a YAML blueprint that was accepted, else None.                                                                                                        |
| `start`      | `Optional[str]`               | The simulation.logical_start_time of an accepted YAML blueprint as the file gives it after ${NAME} and !include are read, as text even when YAML read a time, else None. |

### desflow.blueprint.Run

Bases: `StrictModel`

The `run` section.

`before` lists `!python` functions called with no arguments before the run starts, for setup such as creating topics or tables. `stop` ends the run before `until` at the next firing of a signal, `{signal: name}`, or when a condition first holds, `{condition: ...}`. `drain`, `true` or `{limit: 1 h}`, stops the arrivals at `until` and runs on until no entity is left in the model.

`segments` runs the model in parts and publishes a reading after each, as a SimPy program that calls `env.run(until=...)` in a loop does: a list of `RunSegment`, or `{every: <time>}` for equal parts up to `until`. `steps: true` publishes `system.simulation.step`, `{step, now, peek}`, after each model event, as a loop of `env.step()` and `env.peek()` reads them. `sync: true` calls `env.sync()` as the run starts. A run with no `until` ends when no model event is left, except that a list of segments with no `until` whose last entry has an `until` or a `stop` ends there, as a SimPy program that stops calling `env.run` does; a last entry `{}` runs to the end.

#### Methods:

##### drain_setting

```python
drain_setting()
```

`drain` in the form `SimulationContext.run` takes.

Source code in `src/desflow/blueprint/models.py`

```python
def drain_setting(self) -> Any:
    """`drain` in the form `SimulationContext.run` takes."""
    if isinstance(self.drain, Drain):
        return {"limit": self.drain.limit}
    return self.drain or None
```

### desflow.blueprint.RunSegment

Bases: `StrictModel`

A `run.segments` entry: the run goes on to `until` or to `stop`, then waits for the next entry.

An entry has at most one of `until` and `stop`; `{}` runs to the end. After the segment stops, `look` names a task whose new entity reads the model before any event at the stop time runs, and `sync` re-anchors the wall clock at the start of the segment. A record at `system.simulation.segment` reports `index`, `now` and `peek` (null when no model event is left) as the segment ends.

### desflow.blueprint.SegmentEvery

Bases: `StrictModel`

`run.segments: {every: 10 s}`: a segment every `every` seconds up to `run.until`.

### desflow.blueprint.Drain

Bases: `StrictModel`

A `run.drain` mapping: the longest a drain may run after `until`.

### desflow.blueprint.BlueprintError

Bases: `ValueError`

A blueprint that cannot be built. The message names the file and line.
