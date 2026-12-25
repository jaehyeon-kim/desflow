# Run Length

This page shows how a run starts and ends, described in [Time and Pacing](index.md): the [warm-up](../../learn/concepts/output-analysis.md#one-run-starts-empty), the initial time, the work that is open at the start, the run length, stopping early, draining, stepping and running in segments.

---

## What It Is

A study decides how long to watch the shop: a working day that ends at closing time, or a long run that leaves out its empty start. These settings decide when a run starts measuring, when it stops, and what happens to the orders still in the shop at the end.

---

## How to Use It

### Warm-up

`warmup` leaves the start of a run out of what it reports. It is one time per run, in simulation seconds or a duration. No sink receives a record or telemetry stamped before it, and the built-in statistics are reset once at that moment, so they describe the rest of the run. A run without it sends everything, which is what a data generator usually wants.

=== "YAML"

    ```yaml title="docs/snippets/yaml/trusting_results.yaml:warmup"
    # Records and statistics start after the first 2 minutes; 0 keeps everything
    warmup: ${WARMUP:-2 min}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/pacing.py:warmup"
    # No sink receives a record stamped before 10 minutes, and the statistics restart then
    measured = SimulationContext(sim_id="Shop", factor=0.0, warmup="10 min")
    # In the low-level API, the warm-up is set with the sinks:
    # env.setup_egress(sinks, warmup=600)
    ```

=== "Low-level"

    The warm-up is an argument of the sinks, because it is the sinks that leave records out: `env.setup_egress(sinks, warmup=600)`. A run with no sink has no records to leave out. When the warm-up is set through the builder, the statistics are also reset at it.

The warm-up drops early records. `go_live_at` drops nothing, and only decides which sink gets each record. [Trusting Results](../../learn/studies/trusting-results.md) shows how to choose a warm-up length.

### Initial Time

`initial_time` is the reading of the simulation clock when the run starts, 0 when left out, in seconds or as a duration. A model of a shift that starts at 8 in the morning can start its clock at 8 hours. Every event time, every record's `sim_ts` and `until` then read that clock. A record's `timestamp` is still `logical_start_time` plus `sim_ts`, to within 1 millisecond, because `timestamp` is written to the millisecond and the rest is cut off:

=== "YAML"

    ```yaml title="docs/snippets/yaml/initial_time.yaml:initial-time"
    simulation:
      sim_id: Shop
      factor: 0
      # The clock starts at 8 h, so the first order at 8 h 10 min is at sim_ts 29400
      initial_time: 8 h
    ```

=== "Builder"

    ```python title="docs/snippets/pages/pacing.py:initial-time"
    # The clock starts at 8 hours: event times, sim_ts and until all read it
    shift = SimulationContext(sim_id="Shop", factor=0.0, initial_time="8 h")
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/pacing.py:low-level-initial-time"
    # The clock starts at 8 hours, in seconds, as in SimPy's Environment(initial_time=)
    morning = DynamicRealtimeEnvironment(factor=0.0, initial_time=8 * 3600)
    ```

`until` is a clock reading too, so a run with `initial_time: 8 h` and `until: 16 h` lasts 8 hours. A scenario step's `at` and the `warmup` are different: they are lengths of time from the start of the run. Look at where each falls on the clock of that run:

![A run on its clock: it starts at initial_time 8 h, the 10-minute warm-up ends at 8 h 10 min, a step at 30 min applies at 8.5 h, and until ends the run at 16 h](../../assets/diagrams/run-clock.png)

With `initial_time: 8 h`, a step at `30 min` applies at 8.5 hours, and a warm-up of `10 min` ends at 8 hours 10 minutes.

The state the run starts with holds from the initial time, before the first arrival: a resource's `current_cap`, a container's `level`, a store's `items` and an arrival's `attributes`. The tests check each against plain SimPy ([SimPy Compatibility](../../simpy/compatibility.md)).

### Start with Open Work

A run starts with an empty shop unless you say otherwise. To ask when today's orders will be done, start it with the orders that are in the shop now. `start_state.entities` lists them, each with its `key`, the `task` it is at, and how far it has come:

- `waiting` is how long the entity has waited there. The entities that wait join their queue in the order of their arrival, the longest wait first. The time counts for the task's `patience`, which is drawn from those that are longer than the wait, and for the `timeout` of its `batch`.
- `in_service` is how long its service has gone on. The entity holds a unit when the run starts, the one that `unit` names or any. The rest of its service is drawn from the service times that are longer than what has passed.
- `branches` gives the place of each child flow that the task waits for: `done`, or a mapping like that of an entity. A branch made with [`each`](../tasks-and-processes/signals-and-waiting.md#wait-for-a-computed-number-of-branches) takes a list, with one place for each element.
- An entity with none of them begins the task.

`attributes` are what the entity carries, and the run draws those of its arrival that are left out. A model with several arrivals needs `arrival`, the one it came from.

=== "YAML"

    ```yaml title="docs/snippets/yaml/start_state.yaml:state"
    start_state:
      entities:
        # Ben has worked on order-16 for 4 of its 5 minutes, and Ana on order-17 for 2
        - {key: order-16, task: approve, in_service: 4 min, unit: ben}
        - {key: order-17, task: approve, in_service: 2 min, unit: ana}
        # Waiting for a clerk; the longest wait is served first
        - key: order-18
          task: approve
          waiting: 20 min
          attributes: {amount: 300}
        # Waiting for two child flows, one of which has ended
        - key: order-19
          task: checks
          branches:
            stock: done
            credit: {task: check_credit, in_service: 1 min}
    ```

    The entities can also be in a JSON Lines file, which a program can write each morning:

    ```yaml title="docs/snippets/yaml/start_state_file.yaml:state"
    start_state:
      entities: start_state_orders.jsonl  # one entity on each line, relative to this file
    ```

    A child flow can wait for child flows of its own, so `branches` nest. `args` gives the names that a task reads as `arg.<name>`, which the parent or an earlier task would have passed:

    ```yaml title="docs/snippets/yaml/start_state_nested.yaml:state"
    start_state:
      entities:
        # Its invoice is written, and its two boxes are at different places
        - key: order-7
          arrival: orders
          task: prepare
          branches:
            invoice: done
            parcel:
              task: collect
              branches:
                large:
                  task: fill
                  args: {box: large}
                  in_service: 2 min
                  unit: cy
                small:
                  task: fill
                  args: {box: small}
                  waiting: 6 min
        # A return whose reason was noted before it came to this task
        - key: return-3
          arrival: returns
          task: inspect
          args: {reason: broken}
          waiting: 3 min
    ```

=== "Builder"

    ```python title="docs/snippets/pages/start_state.py:state"
    app.add_start_state(
        [
            # Ben has worked on order-16 for 4 of its 5 minutes, and Ana on order-17 for 2
            {"key": "order-16", "task": "approve", "in_service": "4 min", "unit": "ben"},
            {"key": "order-17", "task": "approve", "in_service": "2 min", "unit": "ana"},
            # Waiting for a clerk; the longest wait is served first
            {
                "key": "order-18",
                "task": "approve",
                "waiting": "20 min",
                "attributes": {"amount": 300},
            },
            # Waiting for two child flows, one of which has ended
            {
                "key": "order-19",
                "task": "checks",
                "branches": {
                    "stock": "done",
                    "credit": {"task": "check_credit", "in_service": "1 min"},
                },
            },
        ]
    )
    ```

=== "Low-level"

    Start a process for each open order before `env.run()`, those in service first, because SimPy starts processes in the order in which they are made.

Ben ends order-16 after the minute that is left of its 5, and takes order-18, which has waited longest. An entity publishes `started` at the start when it is in service, and `queued` only when it begins to wait after the start.

Some states cannot be given, and some settings do not fit one:

- **Units:** more entities in service than units on duty are refused, and so are a `unit` that is off duty and more in a queue than its `queue_limit` allows.
- **Held units:** an entity holds only the unit of its own service. It cannot be in service at a task whose resource is a member of a family that the run chooses.
- **Tasks that an entity can only begin:** at a task with `open`, `listen`, `cancel`, `seize`, `subscribe` or `release`, an entity takes no `waiting`, `in_service` or `branches`. A task with `wait` or `get` takes no `in_service`.
- **Waits:** an entity whose task waits for a `timeout` begins that wait again, so it takes no `waiting`.
- **Batches and several resources:** a batch, or a task that holds several resources, cannot be in service at the start. List their entities as waiting.
- **Decisions:** a task with [`decide`](../tasks-and-processes/decisions.md) whose service is under way does not ask again, so its entity needs the attribute that `into` names.
- **Warm-up:** leave it out, because it drops the start that you describe.
- **Estimates:** `desflow explain` does not cover such a model.

`desflow discover --open-at` writes the start state [from a log](../model-parts/event-logs.md#start-from-the-open-cases).

### Run Length

`until` is in simulation seconds. `run()` and a blueprint's `run.until` also take a duration such as `"10 min"`, `"8 hours"` or `"1 week"`. A month counts as 30 days and a year as 365.

`desflow run FILE --until TIME` overrides `run.until` for one run, without editing the file: `desflow run shop.yaml --until "10 min"` runs `shop.yaml` for 10 simulation minutes, whatever its `run.until` says.

=== "YAML"

    ```yaml title="docs/snippets/yaml/environment.yaml:run-length"
    run:
      # A duration, such as 1 week, or a number of seconds
      until: ${RUN_FOR:-1 hour}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/pacing.py:run-length"
    app.add_resource("packers", current_cap=1, max_cap=1)
    app.run(until="1 week")  # 604,800 simulation seconds; a number is seconds too
    ```

=== "Low-level"

    `env.run(until=604800)` takes seconds only, as SimPy's `run` does.

The run stops at `until` before any event due at exactly that time, as SimPy's `run(until=...)` does: an order due at the horizon never arrives, and a task due to finish there stays unfinished. Statistics published at teardown read the model at `until`.

Events due at the same time run by priority, and then in the order they were scheduled (SimPy 4.1.2, `core.py`: `schedule` and `run`; `URGENT` and `NORMAL` in `events.py`). A priority of 0 is urgent and 1 is the default. `run(until=...)` schedules its stop at urgent priority, so the stop comes before the ordinary events due at that time. A `fire` action with a `priority` takes part in the same order, and its `after` gives the delay. How a scenario step or a change from an ingress connector ranks among them is in [Live Parameters](../live-runs-and-connectors/live-parameters.md#script-an-experiment). Here two orders are packed at 5 seconds, and one is due at the horizon of 10 seconds:

=== "YAML"

    A blueprint has no way to schedule a bare event. Its `fire` action takes `priority` and `after`, as [Signals and Waiting](../tasks-and-processes/signals-and-waiting.md) describes, and the Low-level tab shows the order with three processes.

=== "Builder"

    The builder schedules no bare event either. `Signal.fire(priority=...)` and the `fire` action of `task(on=...)` take the same priority, and the Low-level tab shows the order with three processes.

=== "Low-level"

    ```python title="docs/snippets/pages/pacing.py:same-time"
    ties = DynamicRealtimeEnvironment(factor=0.0)
    packed = []


    def pack(name, seconds):
        yield ties.timeout(seconds)
        packed.append(name)


    ties.process(pack("first", 5))
    ties.process(pack("second", 5))  # due at the same time: runs after "first"
    ties.process(pack("at the horizon", 10))
    ties.run(until=10)
    print(packed)  # ['first', 'second']: nothing due at 10 runs
    ```

Without `until`, a run ends when no model event is left, as SimPy's does. The events of desflow's own, such as the statistics timer and the flush timers, repeat for as long as the run lasts, so they never keep it going. A run with an arrival never runs out of model events, and a run that waits for changes from an ingress connector has none of its own. Give such a run an `until`, a `stop` or a drain, or stop it with Ctrl+C.

### Stop Early

`stop` ends the run before `until` when something happens. It takes these forms:

- `{signal: name}` ends the run at the next firing of a signal. `{signal: {of: family, key: expression}}` names one member of a family of signals. desflow reads the key once, as the run starts, outside every task, so a key that reads `attr.` is refused when the file loads.
- `{condition: ...}` ends it at the first moment a condition holds. The condition is checked after every change of a level, a capacity, a registry value or a signal, and after every finished task.
- In the builder, `run(stop=...)` also takes a signal's name, or a function of the context that returns any SimPy event, such as `lambda context: context.env.timeout(30)`. The function is called once the run is built.
- In the low-level API, the same is SimPy's `env.run(until=event)`.

The run ends at whichever comes first, `stop` or `until`, and no other event at that moment runs after it. When both fall at the same moment, `until` ends the run, as SimPy's own `until` would.

`run()` and `finish()` return what SimPy's `env.run(until=event)` returns: the value of the event that ended the run:

| What ended the run | Value returned |
|---|---|
| A `stop` on a signal | the signal's value, such as the finished payload of the task that fired it |
| A `stop` on a condition | `True` |
| A `stop` on a function's event | the event's own value |
| `until`, a drain, or `until` and the stop at the same moment | `None` |

If the signal fails, the run still closes, and the sinks receive their records. Then `run()` raises the `SignalFailed` the signal failed with, as SimPy raises the exception of a failed event. `desflow run` reports it and exits with an error.

### Drain

A fixed horizon cuts the run at `until` with orders still in the shop. A **drain** stops the arrivals at `until` and keeps running until every entity in the model has left. Set it with `drain: true`, or with `drain: {limit: 1 h}` to stop at the latest 1 hour after `until`. `desflow run --drain` sets it from the command line. The environment's own processes, such as the statistics timer, never hold a drain open. The `end-conditions` example closes the shop at 120 seconds, drains for at most a minute, and stops at once if the boxes run out:

=== "YAML"

    ```yaml title="examples/yaml/end_conditions.yaml:run"
    run:
      # No new orders after closing time.
      until: 120
      # Then pack the orders in the shop, for at most 60 seconds.
      drain: {limit: 60}
      # Stop at once when the last box is taken.
      stop: {condition: level.boxes == 0}
    ```

=== "Builder"

    ```python title="examples/builder/end_conditions_example.py:run"
    app.run(
        # No new orders after closing time
        until=120,
        # Then pack the orders in the shop, for at most 60 seconds
        drain={"limit": 60},
        # Stop at once when the last box is taken
        stop={"condition": "level.boxes == 0"},
    )
    ```

    `context.stop_arrivals()` stops the arrival loops by hand, as a drain does at `until`.

=== "Low-level"

    ```python title="examples/low-level/end_conditions_example.py:run"
    def run_to_end(env, shop, source):
        """Runs to closing time, then drains for at most 60 s, or until no boxes are left."""
        out_of_boxes = env.event()

        def check():
            if shop["boxes"].level == 0 and not out_of_boxes.triggered:
                out_of_boxes.succeed()

        env.watch_changes(check)
        # Closing time, unless the boxes run out first, which ends the run at once
        env.run(until=env.timeout(120) | out_of_boxes)
        if out_of_boxes.triggered:
            return
        source.interrupt()  # no new orders after closing time
        packed = env.all_of([p for p in shop["orders"] if p.is_alive])
        env.run(until=packed | env.timeout(60) | out_of_boxes)
    ```

    The low-level API writes a drain as SimPy does: interrupt the source process, then run until all the admitted processes end.

An arrival with `max_events` stops itself after its last start. An arrival with `count` or `keys` has one loop for each entity, and `stop_arrivals()` and a drain end all of them. The run ends when the loops have stopped and the flows have drained.

With statistics at `basic` or above, `flows.<arrival>.started`, `finished` and `in_system` say how many entities entered, left and are still in the model. From `minimal`, `tasks.<task>.in_progress` says how many instances of each task are queued or being served. [End Conditions](../../learn/first-model/end-conditions.md) compares a fixed horizon with a drain, and `desflow examples get end-conditions` downloads this model in all three forms.

### Step and Peek

`start()` builds everything `run()` builds and starts every process, with the clock still at its start. Two methods then move through the model one event at a time, as SimPy's `env.step()` and `env.peek()` do:

- `step()` processes the next event of the model.
- `peek()` gives the time of the next event, or infinity when none is left.

Both count only the model's events, so a script steps the model as it would in SimPy. The events desflow adds do not count: the statistics timer, the flush timers, the lag and ingress monitors, and a resource's capacity watcher. `peek()` skips them, and `step()` runs those due before the model's next event in the same call. When only desflow's events are left, `step()` raises `EmptySchedule` and `peek()` gives infinity. `finish()` and `run()` still process them. Once a `row` generator with `on_end: stop`, or the last entry of `run.segments`, has ended the run, `step()` raises `RuntimeError`, as `advance()` does, and `peek()` gives infinity, so a loop of `peek()` and `step()` ends.

The blueprint reads the same clock after each model event: `run: {steps: true}` publishes `system.simulation.step`, with the step number, `now` and `peek`, and `run: {sync: true}` calls `env.sync()` as the run starts. The builder takes `run(steps=True, sync=True)`, and a run with `steps` takes no `segments`, `stop` or `drain`:

=== "YAML"

    ```yaml title="docs/snippets/yaml/run_steps.yaml:steps"
    run:
      until: 1 min
      # system.simulation.step after each model event
      steps: true
      # env.sync() as the run starts
      sync: true
    ```

=== "Builder"

    ```python title="docs/snippets/pages/pacing.py:run-steps"
    stepper = SimulationContext(sim_id="Shop", factor=0.0)
    stepper.add_arrival("orders", dist="constant", value=20, spawn="tick")


    @stepper.task()
    def tick(task_id):
        return {"event_type": "order_packed"}


    # system.simulation.step after each model event, and env.sync() as the run starts
    stepper.run(until="1 min", steps=True, sync=True)
    ```

=== "Low-level"

    The low-level API reads `env.now` and `env.peek()` in a loop of `env.step()`, as SimPy does.

The first readings of the blueprint, with the order the model made at each step:

<!-- records: run-steps -->
```text
[TEL] {'sim_ts': 0.0, 'timestamp': '...', 'path_id': 'system.simulation.step', 'value': {'step': 1, 'now': 0, 'peek': 20.0}}
[TEL] {'sim_ts': 20.0, 'timestamp': '...', 'path_id': 'system.simulation.step', 'value': {'step': 2, 'now': 20.0, 'peek': 20.0}}
[EVT] {'sim_ts': 20.0, 'timestamp': '...', 'key': 'orders-1', 'task': 'pack_order', 'instance': 0, 'value': {'event_type': 'order_packed'}}
[TEL] {'sim_ts': 20.0, 'timestamp': '...', 'path_id': 'system.simulation.step', 'value': {'step': 3, 'now': 20.0, 'peek': 20.0}}
[TEL] {'sim_ts': 20.0, 'timestamp': '...', 'path_id': 'system.simulation.step', 'value': {'step': 4, 'now': 20.0, 'peek': 40.0}}
[TEL] {'sim_ts': 40.0, 'timestamp': '...', 'path_id': 'system.simulation.step', 'value': {'step': 5, 'now': 40.0, 'peek': 40.0}}
[EVT] {'sim_ts': 40.0, 'timestamp': '...', 'key': 'orders-2', 'task': 'pack_order', 'instance': 1, 'value': {'event_type': 'order_packed'}}
```

`finish()` runs a started run on to the end that `run()` would reach (`until`, the `stop` or the end of the drain), then closes it. `run()` is `start()` followed by `finish()`. After `advance()` or `step()`, `finish()` closes the run as follows:

- When the clock has reached `until` or passed it, and there is no `stop` or `drain`, `finish()` closes the run at once, as a run that ended at `until` does.
- When `step()` brought the clock to exactly `until`, the records hold the run's records, which end with the final statistics. They also hold the records of the events at `until` that `step()` processed, as in SimPy. A statistics reading due at `until` is not published again, and the close adds only the values that changed after it.
- After steps past `until`, the run closes where the steps stopped, with the final statistics at that time.

`close()` ends the run where it is. A context from `from_yaml` steps the same way:

=== "YAML"

    `SimulationContext.from_yaml("shop.yaml")` returns a context with the same `start()`, `peek()`, `step()` and `close()`, as the Builder tab shows.

=== "Builder"

    ```python title="docs/snippets/pages/pacing.py:step"
    def every_ten(context):
        while True:
            yield context.env.timeout(10)


    stepped = SimulationContext(sim_id="Shop", factor=0.0).add_process(every_ten)
    stepped.start()  # builds everything run() builds; the clock is still at 0
    while stepped.peek() < 30:  # the time of the next event
        stepped.step()  # processes the next model event, after desflow's own events due before it
    print(f"stopped before {stepped.peek()} at {stepped.env.now}")
    stepped.close()  # the teardown run() does at its end
    ```

=== "Low-level"

    `env.peek()` and `env.step()` on a `DynamicRealtimeEnvironment` skip desflow's own events in the same way, and `env.run(until=...)` runs on from where the steps stopped.

It prints `stopped before 30 at 20`. Stepping does not stop at `until`: compare `peek()` with the time you want to stop at.

### Run in Segments

`advance(until)` runs a started run up to a time and returns with the run still open, so a script can read the model, change it with `context.env`, or wait, then run the next segment. `finish()` runs on to the end, as it does after `start()`:

=== "YAML"

    `run.segments` lists the parts. A segment ends at an `until` or when a `stop` holds, and `{}` runs to the end. `look` names a task whose new entity reads the model where the segment stops, before any event due at that time runs. The task must take no time: a `look` task with a service time, or a wait that does not end at once, stops the run with an error that names it. `sync: true` on a segment moves the wall-clock anchor to the start of the segment. After each segment the run publishes `system.simulation.segment` with the segment's `index`, `now` and `peek`, which is null when no model event is left:

    ```yaml title="docs/snippets/yaml/run_segments.yaml:look"
    tasks:
      pack_order:
        service: packing
        resource: packers
        payload: {event_type: order_packed}
      # An order of this task reads the model where a segment stops, before any event due
      # at that time runs
      look:
        payload:
          event_type: queue_read
          waiting: {gen: expr, expr: queue.packers}
    ```

    ```yaml title="docs/snippets/yaml/run_segments.yaml:segments"
    run:
      until: 3 min
      segments:
        - {until: 1 min, look: look}
        # Ends at the first moment 4 orders wait; sync re-anchors the wall clock for the
        # segment, which changes nothing at factor 0
        - stop: {condition: queue.packers >= 4}
          look: look
          sync: true
        # No end of its own: runs to the end of the run
        - {}
    ```

    The readings of the first two segments:

    <!-- records: run-segments -->
    ```text
    [EVT] {'sim_ts': 60.0, 'timestamp': '...', 'key': 'look-1', 'task': 'look', 'instance': 0, 'value': {'event_type': 'queue_read', 'waiting': 1}}
    [TEL] {'sim_ts': 60.0, 'timestamp': '...', 'path_id': 'system.simulation.segment', 'value': {'index': 0, 'now': 60.0, 'peek': 60.0}}
    [EVT] {'sim_ts': 180.0, 'timestamp': '...', 'key': 'look-2', 'task': 'look', 'instance': 1, 'value': {'event_type': 'queue_read', 'waiting': 2}}
    [TEL] {'sim_ts': 180.0, 'timestamp': '...', 'path_id': 'system.simulation.segment', 'value': {'index': 1, 'now': 180.0, 'peek': 180.0}}
    ```

    The second segment ends at 180 seconds, the end of the run, because 4 orders never waited at one moment in this run, so its `stop` condition did not apply.

    `segments: {every: 30 s}` makes equal parts up to `until`, which must be finite. A list whose last entry has an `until` or a `stop` and a run with no `until` end there, and a last entry `{}` runs to the end:

    ```yaml title="docs/snippets/yaml/run_segments_every.yaml:every"
    run:
      until: 2 min
      # A segment every 30 seconds up to until
      segments: {every: 30 s}
    ```

=== "Builder"

    `run(segments=[...])` takes the same entries as dictionaries. `advance()` runs a started run in parts by hand:

    ```python title="docs/snippets/pages/pacing.py:run-segments"
    shop = SimulationContext(sim_id="Shop", factor=0.0, random_seed=42)
    shop.add_resource("packers", current_cap=1)
    shop.add_service("packing", dist="constant", value=40)
    shop.add_arrival("orders", dist="exponential", rate=0.05, spawn="pack_order")


    @shop.task(service_id="packing", resource_id="packers")
    def pack_order(task_id):
        return {"event_type": "order_packed"}


    @shop.task()
    def look(task_id):
        """An order of this task reads the model where a segment stops."""
        return {
            "event_type": "queue_read",
            "waiting": len(shop.get_resource("packers").queue),
        }


    shop.run(
        until="3 min",
        segments=[
            {"until": "1 min", "look": "look"},
            {"stop": {"condition": "queue.packers >= 4"}, "look": "look", "sync": True},
            {},  # no end of its own: runs to the end of the run
        ],
    )
    ```

    ```python title="docs/snippets/pages/pacing.py:segments"
    def pulse(context):
        while True:
            yield context.env.timeout(10)


    segmented = SimulationContext(sim_id="Shop", factor=0.0).add_process(pulse)
    segmented.start(until=60)
    segmented.advance(25)  # runs the model to 25; the events at 25 wait for the next call
    segmented.advance("40 s")  # a duration is seconds from the start, not from now
    segmented.flush()  # waits until every sink has written the records so far
    print(f"paused at {segmented.env.now}")
    segmented.finish()  # on to start()'s until, 60, and closes
    ```

=== "Low-level"

    Call `env.run(until=...)` again for each segment, as in SimPy. The records are the same as those of one run.

It prints `paused at 40.0`. A run in segments gives the same records as one `run()`, the telemetry and statistics included, because nothing is flushed at a segment boundary. The same holds for a script that calls `env.run(until=...)` again on a low-level environment, as in SimPy. A few rules:

- `until` is a reading of the simulation clock after `now`, in seconds or as a duration such as `"10 min"`. It can also be an event, as the third rule in this list describes. A time that is not after `now` raises `ValueError`, as SimPy does. `advance()` before `start()` or after `close()` raises `RuntimeError`.
- The run stops at the earlier of `until` and its own end: `start()`'s `until`, the `stop` or the end of a drain. A later `advance()` raises `RuntimeError`, so call `finish()` or `close()`. `finish()` returns the end's value: `None` for `until` or a drain, and the stop's value for a stop. For a failed stop, it raises the stop's exception again.
- `until` may be an event, such as `context.signal("gate").wait()`: the run stops where the event fires and returns its value, and the next `advance()` goes on, as SimPy's `env.run(until=event)` does.
- The event that ends a segment stays in the queue: `peek()` gives the segment's time and `step()` processes it.
- `advance()` does not move the wall-clock anchor. A paced run that waited between segments is behind when it goes on, so call `env.resume_pacing()` first.
- Each sink writes from its own thread, so when `advance()` returns a sink can still be writing records of the segment. `flush()` sends the records published so far and waits until each sink has written the ones routed to it, so another process or a reader sees the whole segment before the run goes on. A Kafka sink has written a record when the broker has confirmed it. A failed write is handled as during the run: a record the sink refuses is logged and dropped, and a Kafka sink that loses its broker sends the batch again once the broker is back. Meanwhile `flush()` waits, and raises `RuntimeError` after 30 seconds with no progress. The records are the same as without the call. On a low-level environment, call `env.flush_egress()`.

### Set Up Before the Run

`run.before` lists functions called with no arguments, once, at the start of `run()`. Connectors already create what they write to when they can: Kafka its event and telemetry topics, Postgres the tables under `tables`, and Parquet and JSONL their folders. `run.before` is for any other setup, such as creating the topics of a router.

Put such setup in a function rather than at the top of the module. The module is imported when the file is loaded, so its top-level code runs even when a blueprint is loaded and never run. This function creates the folder `events` when the run starts:

=== "YAML"

    ```yaml title="docs/snippets/yaml/run_before.yaml:before"
    run: {until: 1 min, before: [!python run_before_logic.make_output_folder]}
    ```

    ```python title="docs/snippets/yaml/run_before_logic.py"
    """Python for docs/snippets/yaml/run_before.yaml: a setup function."""

    import os


    def make_output_folder() -> None:
        """Called once by run.before, when the run starts, not when the file is loaded."""
        os.makedirs("events", exist_ok=True)
    ```

=== "Builder"

    The Builder API has no `run.before`: call the function before `run()`, as the [YAML form](#set-up-before-the-run) calls it.

=== "Low-level"

    The low-level API has no `run.before`: call the function before `env.run()`, as the [YAML form](#set-up-before-the-run) calls it.

---

## How It Works

**The end of the model and the end of the run.** The model ends when the clock stops: at `until`, at a `stop`, or when a drain empties the model. The run ends after that, at `close()`, which `run()` calls in a `finally` block. `close()` publishes the last statistics, still stamped at the time the model ended. It then flushes and stops the egress connectors, and then stops the ingress connectors. A sink may take a while to drain its queue, but no record it receives is later than the model's end.

---

## Stability and Limits

The limits of this page are listed with those of the whole section, in [Stability and Limits](index.md#stability-and-limits) on the Time and Pacing page.

---

## Example: End Conditions

The `end-conditions` example shows a drain after closing time, a stop when the boxes run out, and the counts of orders still in the shop. It needs no Docker service and ends on its own.

The tutorial page [End Conditions](../../learn/first-model/end-conditions.md) teaches these features step by step.

=== "YAML"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get end-conditions --api yaml
        cd end-conditions/yaml

        # 3. Run it
        desflow run end_conditions.yaml
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get end-conditions --api yaml
        cd end-conditions/yaml

        # 3. Run it
        desflow run end_conditions.yaml
        ```

    The whole file is [`examples/yaml/end_conditions.yaml`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/yaml/end_conditions.yaml).

=== "Builder"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get end-conditions --api builder
        cd end-conditions/builder

        # 3. Run it
        uv run --no-project --with desflow end_conditions_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get end-conditions --api builder
        cd end-conditions/builder

        # 3. Run it
        python end_conditions_example.py
        ```

    The whole file is [`examples/builder/end_conditions_example.py`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/builder/end_conditions_example.py).

=== "Low-level"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get end-conditions --api low-level
        cd end-conditions/low-level

        # 3. Run it
        uv run --no-project --with desflow end_conditions_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get end-conditions --api low-level
        cd end-conditions/low-level

        # 3. Run it
        python end_conditions_example.py
        ```

    The whole file is [`examples/low-level/end_conditions_example.py`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/low-level/end_conditions_example.py).
