# Python Rules

This page lists which argument stands for which key of a blueprint, and what is refused. [Builder API](https://jaehyeon.me/desflow/latest/build-a-model/ways-to-write-it/builder-api/index.md) and [Low-level API](https://jaehyeon.me/desflow/latest/build-a-model/ways-to-write-it/low-level-api/index.md) teach the two ways, and [Python API](https://jaehyeon.me/desflow/latest/reference/api/index.md) lists every class.

______________________________________________________________________

## Builder Arguments by Call

| Call                  | Arguments                                                                                  |
| --------------------- | ------------------------------------------------------------------------------------------ |
| `add_arrival`         | `group`, `active`, `off_mode`, `initial`, and the distribution parameters.                 |
| `add_arrival_replay`  | `time`, `unit`, `fields`, `on_invalid`, `active`, `off_mode`, `attributes`, `key`, `vars`. |
| `add_initial_arrival` | `initial` entities at the start, with `spawn`, `attributes`, `key`, `gap`, `vars`.         |
| `add_resource`        | `queue`, `preempt`, `queue_limit`, `type`, `family`, `members`.                            |
| `add_signal`          | `once`, `on`, `family`, `members`, `defused`.                                              |
| `with_stats`          | `level`, `interval`, `on_change`, `trace`.                                                 |
| `add_readings`        | `interval` and a mapping of reading names to expressions.                                  |
| `add_breakdown`       | `resource`, `time_to_failure`, `repair`, `work`, `clock`.                                  |
| `add_egress`          | `when`, `batch_size`, `flush_interval`, `envelope`, `name`, `faults`.                      |

A task takes the keys of a blueprint task. A key with several parts takes a class of [Setting Classes](https://jaehyeon.me/desflow/latest/reference/api/settings/index.md):

- **`seize`, `release`, `open`, `cancel`, `signal`, `interrupt`, `resume`.** A name, or the class for the key, such as `Request`, `Wait` or `Fire`. A request that `open` makes has a `preempted` attribute, which is true once a higher priority took the unit.
- **`preempt`.** A boolean or a boolean word: `preempt="f"` is false, as in YAML.
- **`on_interrupt`, `on_interrupt_next`, `on_interrupt_run`.** `on_interrupt_run` and `resume` take the same forms as the keys of those names. `on_renege`, `on_balk` and `on_fail` take no extra argument.
- **`listen` and `fail_reason`.** `listen` takes a `Listen`. `fail_reason` is text, an expression or a generator. `add_signal(defused=True)` and the `on=` actions `fail`, `defused`, `priority` and `when` are the blueprint forms.
- **`spawn`.** A `Spawn` with `task`, `count` (a number, an expression or a function), `copy_attributes` and `args`. `count` as text reads the run and the names of the running process.
- **`set_args`, `activate`, `deactivate`.** `set_args` writes values in the flow's own process arguments, after `set`. `activate` and `deactivate` switch on or off the arrivals the task names, in one name or a list.
- **`batch`.** A `Batch`, with the names of the key.
- **`history`, `Template` and `note_values`.** `history=` keeps rows for a task that a `Template` or an aggregate looks up. Call `note_values("<task>", template)` when a `Template` looks up another task. The task then waits until that task has a record.
- **`Transfer(item=)` and `Signal.processed`.** `Transfer(item=...)` is the item a store `put` adds: a constant, text or a generator, and `Signal.processed` is true once the signal has fired and its callbacks have run.

A few more:

- **Files of a `row` generator** are read from the folder where you start the script, at the call that adds the generator. A blueprint reads them from its own folder.
- **`with_stats(on_change=True)`** also publishes the readings of a resource right after each request and release. It needs a level above `none`.
- **`with_stats(trace=True)`** publishes one record for each event, only to sinks added with `when="trace"`. `env.trace_events(False)` switches it off during a run.
- **`add_breakdown(clock="calendar")`** counts the time to failure from the last repair, and `clock="busy"` only while the resource is in use.
- **`compile_parameters()`** gives a resource three paths: `current_cap`, `max_cap` and `queue_limit`. A new limit applies from the next request, and removes nobody who waits.
- **`environment=`** takes a subclass of `DynamicRealtimeEnvironment` whose `__init__` passes its `**kwargs` on.
- **`context.publish(name, value)`** puts the `sim_id` in front of the name. The low-level `env.publish_telemetry` does not.

______________________________________________________________________

## Refused Arguments

A mistake in a name, a number or a combination of arguments raises `ValueError` before the clock starts, and the message says what to change.

Two tasks that take the same resources in opposite order can wait for each other forever. The builder accepts them, with a warning.

These raise an error during a run:

- `advance()`, `step()` or `flush()` before `start()` or after the end raise `RuntimeError`. `advance()` to a time that is not after `now` raises `ValueError`.
- `context.subscribe(event)` raises `RuntimeError` for an event that has already happened, or outside a process.

Resources are fixed when the run starts. To add one later, see [Add Resources Mid-run](https://jaehyeon.me/desflow/latest/build-a-model/resources-and-queues/add-resources-mid-run/index.md).

______________________________________________________________________

## Builder Arguments for Arrivals

An arrival with a computed gap, a limit and a key, and a task whose record is built from generators:

```python
app = SimulationContext(
    sim_id="Shop",
    factor=0.0,
    random_seed=42,
    logical_start_time=datetime(2026, 1, 1, tzinfo=timezone.utc),
)
app.add_egress(ConsoleEgress())
app.add_resource("packers", current_cap=1, max_cap=2)
app.add_service("packing", dist="constant", value=20)
app.add_arrival(
    "orders",
    gap="30 s",  # a number, a duration, an expression or a generator
    first_at=5,  # the first gap ends at 5 s; a time in the past arrives at once
    max_events=4,  # stops itself after the fourth start; needs a spawn
    vars={"size": generator({"gen": "integer", "bounds": [1, 5]})},  # read by key
    key=generator({"gen": "sequence", "format": "order-{}"}),
    attributes={"size": generator({"gen": "var", "name": "size"})},
    spawn="pack_order",
)
```

Write a generator with `generator({...})` and a payload with `Template(...)`, both from `desflow.values`:

```python
payload = Template(
    {"size": {"gen": "attr", "name": "size"}, "shift": {"gen": "var", "name": "shift"}},
    vars={"label": {"gen": "uuid"}},  # drawn for each instance of the task
    vars_once={
        "shift": {"gen": "one_of", "choices": ["early", "late"]}
    },  # for each entity
)


@app.task(
    service_id="packing",
    resource_id="packers",
    history=100,  # rows kept for a Template or an aggregate that looks this task up
    next="record",
)
def pack_order(task_id: int):
    return payload


@app.task()
def record(task_id: int, upstream):
    return NO_RECORD  # the task runs and publishes no finished record
```

The first order starts at 5 s, then one every 30 s, and the fourth is the last. The keys are `order-0` to `order-3`. `record` runs but publishes no finished record.

______________________________________________________________________

## Builder Arguments for Holding and Waiting

A task that holds a unit, opens a request by name, listens for a signal, and gives up when it waits too long:

```python
app.add_resource("bench", current_cap=1, max_cap=1, queue="priority")
# One desk for each key: desk[0] and desk[1], made when the run starts
app.add_resource("desk", current_cap=1, family=True, members=2)
app.add_signal("closing", once=True, defused=True)
app.add_variable("closings_seen", 0)
```

```python
@app.task(
    # A name, or a Request with priority, preempt and patience
    seize=Request(resource="bench", priority=1, preempt="f", patience=15),
    service_time=18,
    release="bench",  # frees the oldest unit of bench the flow holds
    # A request for desk[1], opened as a handle, and cancelled again
    open={"spare": Wait(request=Member(of="desk", key=1))},
    cancel="spare",
    on_renege="gave_up",  # the task a flow goes to after it leaves the line
    listen=Listen(
        signal="closing",
        on=[On(path="Shop.variables.closings_seen", value=1)],
    ),
)
def pack(task_id: int):
    return {"event_type": "packed"}


@app.task()
def gave_up(task_id: int, upstream):
    return {"event_type": "left", "key": upstream.key}
```

An order arrives every 10 s and packing takes 18 s. The third order waits from 30 s, loses its patience after 15 s and goes to `gave_up`, with the record `{'event_type': 'left', 'key': 'orders-3'}`.

______________________________________________________________________

## Low-level Forms of the Keys

- **Generated values.** `ValueRuntime.value(spec, entity=None)` evaluates a typed generator from `desflow.values.generator`, or any value that holds one, now. Call it on the same object each time: a `sequence` counts and a `unique` choice refuses on it. A `row` generator is read from the working directory at the call, and a missing or unusable file raises `ValueError` naming the generator's place and the file. A `row` gives a mapping, so a place that needs a number or text takes it only inside another generator.
- **Resources and signals.** `DynamicResourceRequest.preempted` is true once a request of a higher rank took the unit. `Signal.fire(value, urgent, after, priority)` and `Signal.fail(reason, urgent, after, priority, defused)` take a `priority`, and `fail` takes `defused`. `Signal.processed` is true once the latest firing's event has been processed.
- **Transfers.** `Transfer(item=...)` is the item a store `put` adds.
- **Trace.** `env.trace_events()` switches the event trace on, and `env.trace_events(False)` off. A trace record goes only to the sinks added as trace sinks.
- **Order of events.** `env.schedule(event, priority, delay)` is SimPy's own. `simpy.events.URGENT` puts an event before the others of the same time.

______________________________________________________________________

## Read a Value, an Expression and a Trace

`env.registry.get(path)` gives the registry's `DynamicValue` for a path. Its `value` is the value now, and `name` is the path:

```python
env = DynamicRealtimeEnvironment(factor=0.0)
env.registry.register_sim_parameter(
    SimParameter(
        sim_id="Shop",
        resources={"packers": CapacityConfig(current_cap=2, max_cap=5)},
    )
)
packers: DynamicValue = env.registry.get("Shop.resources.packers.current_cap")
print(packers.name, packers.value)
```

This prints `Shop.resources.packers.current_cap 2`.

An `Expression` is parsed and checked when it is made, and `evaluate` reads its names from a `Scope`. A scope you make yourself holds only the parts you give it, here a payload and the time `t`:

```python
rule = Expression("payload.total > 100 and t >= 60")
scope = Scope(payload={"total": 120}, now=75.0)
print(rule.evaluate(scope))
```

This prints `True`.

`read_trace` reads the arrivals of a trace, from a CSV or Parquet path or from a list of mappings, into a list of `Row` objects. Each has its `time`, its row `number` and the `fields` that become the entity's attributes:

```python
rows: list[Row] = read_trace(
    [{"time": 0.5, "id": "a"}, {"time": 2.0, "id": "b"}], fields=["id"]
)
for row in rows:
    print(row.number, row.time, row.fields)
```

This prints `1 0.5 {'id': 'a'}` and `2 2.0 {'id': 'b'}`.

______________________________________________________________________

## Low-level Checks

Each call checks only what it reads, when it runs:

- **An unregistered path raises `KeyError`** when a resource, a process or a `registry.get` asks for it, so register the parameters before creating anything that reads them.
- **A record without egress is dropped.** Until `setup_egress` runs, `publish_event` and `publish_telemetry` do nothing, without an error.
- **A `Sampler()` with no seed draws nothing at random,** as [Arrivals and Services](https://jaehyeon.me/desflow/latest/build-a-model/when-things-happen/arrivals-and-services/#each-distribution-has-its-own-random-numbers) explains, so give it a seed.
- **`strict` is left unset by default.** It is true when `factor` is above 0 or `go_live_at` is set, and false otherwise. [Strict Pacing](https://jaehyeon.me/desflow/latest/run-live/speed-and-pacing/#strict-pacing) gives what it does in each API.
- **An unhandled failure stops the run under `stop`.** `DynamicRealtimeEnvironment(on_unhandled_failure=...)` is `stop` by default, as a plain SimPy environment is. Under `stop`, a one-shot `Signal` failure that nobody waits for raises `SignalFailed`, and the run stops. Pass `"continue"` to defuse such a failure and let the run go on. A re-arming signal's failure is always defused, and `Signal.fail(reason, defused=True)` defuses one failure of a one-shot signal. A failure with an empty or 0 reason keeps that reason. An exception raised in a process stops the run under both settings. The keyword must be `stop` or `continue`.

______________________________________________________________________

## Full Files

Builder Arguments for Arrivals

```python
"""The arguments the builder takes for the keys of a blueprint.

tests/docs runs this file and checks the records it prints. Every run in it is
unpaced and short.
"""

from datetime import datetime, timezone

from desflow import NO_RECORD, ConsoleEgress, SimulationContext
from desflow.values import Template, generator

app = SimulationContext(
    sim_id="Shop",
    factor=0.0,
    random_seed=42,
    logical_start_time=datetime(2026, 1, 1, tzinfo=timezone.utc),
)
app.add_egress(ConsoleEgress())
app.add_resource("packers", current_cap=1, max_cap=2)
app.add_service("packing", dist="constant", value=20)
app.add_arrival(
    "orders",
    gap="30 s",  # a number, a duration, an expression or a generator
    first_at=5,  # the first gap ends at 5 s; a time in the past arrives at once
    max_events=4,  # stops itself after the fourth start; needs a spawn
    vars={"size": generator({"gen": "integer", "bounds": [1, 5]})},  # read by key
    key=generator({"gen": "sequence", "format": "order-{}"}),
    attributes={"size": generator({"gen": "var", "name": "size"})},
    spawn="pack_order",
)

payload = Template(
    {"size": {"gen": "attr", "name": "size"}, "shift": {"gen": "var", "name": "shift"}},
    vars={"label": {"gen": "uuid"}},  # drawn for each instance of the task
    vars_once={
        "shift": {"gen": "one_of", "choices": ["early", "late"]}
    },  # for each entity
)


@app.task(
    service_id="packing",
    resource_id="packers",
    history=100,  # rows kept for a Template or an aggregate that looks this task up
    next="record",
)
def pack_order(task_id: int):
    return payload


@app.task()
def record(task_id: int, upstream):
    return NO_RECORD  # the task runs and publishes no finished record


app.run(until="3 min")
```

Builder Arguments for Holding and Waiting

```python
"""The builder arguments for holding, leaving a line, signals and families.

tests/docs runs this file and checks the records it prints. Every run in it is
unpaced and short.
"""

from datetime import datetime, timezone

from desflow import ConsoleEgress, Listen, Member, On, Request, SimulationContext, Wait

app = SimulationContext(
    sim_id="Shop",
    factor=0.0,
    random_seed=42,
    logical_start_time=datetime(2026, 1, 1, tzinfo=timezone.utc),
)
app.add_egress(ConsoleEgress())

app.add_resource("bench", current_cap=1, max_cap=1, queue="priority")
# One desk for each key: desk[0] and desk[1], made when the run starts
app.add_resource("desk", current_cap=1, family=True, members=2)
app.add_signal("closing", once=True, defused=True)
app.add_variable("closings_seen", 0)
app.add_arrival("orders", dist="constant", value=10, spawn="pack", max_events=3)


@app.task(
    # A name, or a Request with priority, preempt and patience
    seize=Request(resource="bench", priority=1, preempt="f", patience=15),
    service_time=18,
    release="bench",  # frees the oldest unit of bench the flow holds
    # A request for desk[1], opened as a handle, and cancelled again
    open={"spare": Wait(request=Member(of="desk", key=1))},
    cancel="spare",
    on_renege="gave_up",  # the task a flow goes to after it leaves the line
    listen=Listen(
        signal="closing",
        on=[On(path="Shop.variables.closings_seen", value=1)],
    ),
)
def pack(task_id: int):
    return {"event_type": "packed"}


@app.task()
def gave_up(task_id: int, upstream):
    return {"event_type": "left", "key": upstream.key}


app.run(until="2 min")
```

Read a Value, an Expression and a Trace

```python
"""The reads of the Low-level API page: a registry value, an expression and a trace.

tests/docs runs the file, so every call shown on the page is checked.
"""

from desflow import (
    CapacityConfig,
    DynamicRealtimeEnvironment,
    DynamicValue,
    Expression,
    Row,
    Scope,
    SimParameter,
    read_trace,
)

env = DynamicRealtimeEnvironment(factor=0.0)
env.registry.register_sim_parameter(
    SimParameter(
        sim_id="Shop",
        resources={"packers": CapacityConfig(current_cap=2, max_cap=5)},
    )
)
packers: DynamicValue = env.registry.get("Shop.resources.packers.current_cap")
print(packers.name, packers.value)

rule = Expression("payload.total > 100 and t >= 60")
scope = Scope(payload={"total": 120}, now=75.0)
print(rule.evaluate(scope))

rows: list[Row] = read_trace(
    [{"time": 0.5, "id": "a"}, {"time": 2.0, "id": "b"}], fields=["id"]
)
for row in rows:
    print(row.number, row.time, row.fields)
```
