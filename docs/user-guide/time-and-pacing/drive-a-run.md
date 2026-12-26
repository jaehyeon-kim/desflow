# Drive a Run from Python

Normally a run goes from start to end by itself. Sometimes you want to stop, look, change something and go on: in a notebook, in a test, or when another program decides. This page shows how to go in parts, or event by event.

---

## Run in Segments

In Python, `start()` builds the model and `advance()` runs a part of it, as the Builder tab shows. A YAML file lists its parts:

=== "YAML"

    To drive a YAML model by hand, load it with `SimulationContext.from_yaml("shop.yaml")` and call `start()` and `advance()` as the Builder tab does. To let it stop by itself, `run.segments` lists the parts. A segment ends at an `until` or when a `stop` holds, and `{}` runs to the end. `look` names a task whose new entity reads the model where the segment stops, before any event due at that time runs. The task must take no time: a `look` task with a service time, or a wait that does not end at once, stops the run with an error that names it. `sync: true` on a segment moves the wall-clock anchor to the start of the segment. After each segment the run publishes `system.simulation.segment` with the segment's `index`, `now` and `peek`, which is null when no model event is left:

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

    `advance()` runs a started run in parts by hand:

    ```python title="docs/snippets/pages/pacing.py:segments"
    def pulse(context):
        while True:
            yield context.env.timeout(10)


    segmented = SimulationContext(sim_id="Shop", factor=0.0).add_process(pulse)
    segmented.start(until=60)
    try:
        segmented.advance(25)  # to 25; the events at 25 wait for the next call
        segmented.advance("40 s")  # a duration is seconds from the start, not from now
        segmented.flush()  # waits until every sink has written the records so far
        print(f"paused at {segmented.env.now}")
        segmented.finish()  # on to start()'s until, 60, and closes
    finally:
        segmented.close()  # after an error the sinks are still open; else it does nothing
    ```

    It prints `paused at 40.0`. `run(segments=[...])` takes the entries of the YAML tab as dictionaries:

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

=== "Low-level"

    Call `env.run(until=...)` again for each segment, as in SimPy. The records are the same as those of one run.

- **`start()`** builds the model. The clock is still at the beginning.
- **`advance(until)`** runs up to this time and comes back. The time counts from the start of the run, not from now. It can also be an event, such as `context.signal("gate").wait()`.
- **`finish()`** runs to the end and closes. `run()` is `start()` and `finish()` together.
- **`close()`** ends the run where it is. Put it into `finally`: when `advance()` raises an error, the sinks are still open.

**Splitting changes nothing.** You get the same records as from one run.

**Before another program reads the records, call `flush()`.** Sinks write in the background, so the last records may not be there yet when `advance()` comes back. `flush()` waits for them, and raises an error when a sink has failed, or after 30 seconds without progress. In the low-level API it is `env.flush_egress()`.

**In a program that runs for long, call `flush()` after every part.** `advance()` does not tell you that a sink has failed. It stops only when the queue of the sink is full, which takes 2,000 batches.

**In real time, call [`env.resume_pacing()`](clocks-and-pacing.md#go-on-after-a-pause)** after a break. Otherwise the run is behind by as long as you waited.

An `advance()` to a time that has passed raises `ValueError`. When the run has reached its end, call `finish()` or `close()`.

### Look and Change While It Stands Still

Between two calls of `advance()`, with a model called `app`:

| To | Write |
|---|---|
| read the time | `app.env.now` |
| count the orders that wait for a packer | `len(app.get_resource("packers").queue)` |
| read all statistics, if they are [switched on](../results/statistics.md#choose-a-level) | `app.env.stats.readings()` |
| read a live value | `app.env.registry.get("Shop.resources.packers.current_cap").value` |
| change it | `app.env.registry.update("Shop.resources.packers.current_cap", 3)` |

The change takes effect when the run goes on. [Find the Path](../live-runs-and-connectors/live-parameters.md#find-the-path) lists the paths.

---

## Inside a Service

A run blocks the thread that calls it. In a web service or an asyncio program, give it a thread of its own. **Only this thread may touch the model.** Do not call `advance()`, `close()` or `registry.update()` from another one. Leave a message instead, and read the messages between two parts:

=== "YAML"

    Use the code of the Builder tab, and load your file in place of `shop()`: `SimulationContext.from_yaml("shop.yaml")`. Set `factor` and `strict: false` under `simulation`.

=== "Builder"

    ```python title="docs/snippets/pages/run_in_a_service.py:service"
    class LiveShop:
        """Only the thread of `run` touches the model. The others leave it messages."""

        def __init__(self):
            self.changes = queue.Queue()  # (path, value), from any thread
            self.stopping = threading.Event()
            self.waiting = 0  # the length of the queue, for any thread to read

        def run(self):
            app = shop()
            app.start(until="1 min")
            try:
                for end in range(5, 61, 5):
                    if self.stopping.is_set():
                        break
                    while not self.changes.empty():
                        app.env.registry.update(*self.changes.get())
                    app.advance(end)
                    app.flush()  # raises when a sink has failed
                    self.waiting = len(app.get_resource("packers").queue)
            finally:
                app.close()


    async def main():
        live = LiveShop()
        run = asyncio.create_task(asyncio.to_thread(live.run))
        await asyncio.sleep(0.3)  # your service does its work here
        print(f"{live.waiting} orders wait")
        live.changes.put(("Shop.resources.packers.current_cap", 5))
        await run  # raises what the run raised
        print(f"{live.waiting} orders wait with 5 packers")
    ```

=== "Low-level"

    The class is the same. `env.run(until=end)` takes the place of `app.advance(end)`, `env.flush_egress()` that of `app.flush()`, and `env.teardown()` that of `app.close()`.

It prints how many orders wait before and after the change. To stop the run early, call `live.stopping.set()`: it ends after the part that is running, so keep the parts short. `strict=False`, or `strict: false` in a file, lets a run in real time go on when a part comes late, as [Strict Pacing](clocks-and-pacing.md#strict-pacing) explains.

Changes can also come from Kafka, Redis or a file, with an [ingress](../live-runs-and-connectors/ingress.md) and no code. The [server](../../server/index.md) does all this for you, with a REST API.

---

## Step and Peek

To look at every single event, use `step()`, which runs the next one, and `peek()`, which tells its time:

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

It prints `stopped before 30 at 20`. `peek()` gives infinity when nothing is left. **`step()` does not stop at `until`**, so compare with `peek()` as the example does.

Only the events of your model count. desflow has some of its own, for statistics and for writing, and runs them along the way.

---

## See Every Step in the Records

A blueprint can do the same without a script. With `steps: true`, the run publishes a reading after each event:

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

`now` is the time of the event, and `peek` that of the next. Several steps can have the same time. This is for finding out why something happens in the wrong order. A run with `steps` has no `segments`, `stop` or `drain`.
