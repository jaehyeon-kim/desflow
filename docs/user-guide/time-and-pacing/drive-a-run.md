# Drive a Run from Python

A Python program can run a model in segments or event by event, and read and change it in between. Use this in a notebook, in a test, or when another program controls the run.

---

## Steps of run()

`run()` checks the model, builds everything, runs it, and closes the connections at the end:

![The steps of run(), top to bottom. Check the tasks, call run.before and build the environment. Make the Sampler from random_seed, or from a seed drawn and logged. Switch on statistics and register the parameters. Start ingress, then egress with its warm-up. Build resources, stores and containers, start loops and processes, and call env.run(until). In finally, tear down](../../assets/diagrams/run-sequence.png)

The last step happens also after an error or Ctrl+C, so every sink that still works gets the records that were waiting. Before `run()` there is only a description. Helpers such as `context.spawn` work only while the model runs, and raise a `RuntimeError` before that.

---

## Run in Segments

In Python, four calls drive a run:

- **`start()`** builds the model. The clock is still at the beginning.
- **`advance(until)`** runs up to this time and comes back. The time counts from the start of the run, not from now. It can also be an event, such as `context.signal("gate").wait()`.
- **`finish()`** runs to the end and closes. `run()` is `start()` and `finish()` together.
- **`close()`** ends the run where it is. Put it into `finally`: when `advance()` raises an error, the sinks are still open.

A YAML file can also list its parts:

=== "YAML"

    You can also load a file in Python with `SimulationContext.from_yaml("shop.yaml")`, and call `start()` and `advance()` as the Builder tab does. To let the file stop by itself, list the parts under `run.segments`. Here a task named `look` reads the queue at the end of a part:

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

    - A segment ends at its `until`, or when its `stop` holds. `{}` runs to the end.
    - `look` names the task that reads the model there, before anything else that is due at that time. It must take no time.
    - `sync: true` starts the real-time clock anew for the segment, as [Resume After a Pause](clocks-and-pacing.md#resume-after-a-pause) explains.
    - After each segment the run publishes `system.simulation.segment`: its `index`, the time (`now`) and the time of the next event (`peek`).

    The readings of the first two segments:

    <!-- records: run-segments -->
    ```text
    [EVT] {'sim_ts': 60.0, 'timestamp': '...', 'key': 'look-1', 'task': 'look', 'instance': 0, 'value': {'event_type': 'queue_read', 'waiting': 1}}
    [TEL] {'sim_ts': 60.0, 'timestamp': '...', 'path_id': 'system.simulation.segment', 'value': {'index': 0, 'now': 60.0, 'peek': 60.0}}
    [EVT] {'sim_ts': 180.0, 'timestamp': '...', 'key': 'look-2', 'task': 'look', 'instance': 1, 'value': {'event_type': 'queue_read', 'waiting': 2}}
    [TEL] {'sim_ts': 180.0, 'timestamp': '...', 'path_id': 'system.simulation.segment', 'value': {'index': 1, 'now': 180.0, 'peek': 180.0}}
    ```

    The second segment ends at 180 seconds, the end of the run, because there were never 4 orders waiting at one moment.

    `every` makes equal parts, and needs an `until`:

    ```yaml title="docs/snippets/yaml/run_segments_every.yaml:every"
    run:
      until: 2 min
      # A segment every 30 seconds up to until
      segments: {every: 30 s}
    ```

=== "Builder"

    `advance()` runs a started run in parts by hand:

    ```python title="docs/snippets/full/drive-a-run/advance.py:advance"
    app.start(until=60)
    try:
        app.advance(25)  # to 25; the events at 25 wait for the next call
        app.advance("40 s")  # a duration is seconds from the start, not from now
        app.flush()  # waits until every sink has written the records so far
        print(f"paused at {app.env.now}")
        app.finish()  # on to start()'s until, 60, and closes
    finally:
        app.close()  # after an error the sinks are still open; else it does nothing
    ```

    It prints `paused at 40.0`. To let the run stop by itself, give `run` a list with a `Segment` for each entry of the YAML tab, as in `app.run(until="3 min", segments=SEGMENTS)`:

    ```python title="docs/snippets/full/drive-a-run/run_segments.py:segments"
    app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
    app.add_resource("packers", current_cap=1)
    app.add_service("packing", dist="constant", value=40)
    app.add_arrival("orders", dist="exponential", rate=0.05, spawn="pack_order")


    @app.task(service_id="packing", resource_id="packers")
    def pack_order(task_id):
        return {"event_type": "order_packed"}


    @app.task()
    def look(task_id):
        """An order of this task reads the model where a segment stops."""
        waiting = len(app.get_resource("packers").queue)
        return {"event_type": "queue_read", "waiting": waiting}


    SEGMENTS = [
        Segment(until="1 min", look="look"),
        Segment(stop=Stop(condition="queue.packers >= 4"), look="look", sync=True),
        Segment(),  # no end of its own: runs to the end of the run
    ]
    ```

=== "Low-level"

    Call `env.run(until=...)` again for each segment, as in SimPy. The records are the same as those of one run:

    ```python title="docs/snippets/full/drive-a-run/advance_low_level.py:advance"
    try:
        env.run(until=25)  # to 25; the events at 25 wait for the next call
        env.run(until=40)  # from there to 40
        env.flush_egress()  # waits until every sink has written the records so far
        print(f"paused at {env.now}")
        env.run(until=60)
    finally:
        env.teardown()
    ```

**Splitting changes nothing.** You get the same records as from one run.

**Before another program reads the records, call `flush()`.** Sinks write in the background, so the last records may not be there yet when `advance()` comes back. `flush()` waits for them, and raises an error when a sink has failed, or after 30 seconds without progress. In the low-level API it is `env.flush_egress()`.

**In a program that runs for long, call `flush()` after every part.** `advance()` does not tell you that a sink has failed. It stops only when the queue of the sink is full, which takes 2,000 batches.

**In real time, call [`env.resume_pacing()`](clocks-and-pacing.md#resume-after-a-pause)** after a break. Otherwise the run is behind by as long as you waited.

An `advance()` to a time that has passed raises `ValueError`. When the run has reached its end, call `finish()` or `close()`.

### Read and Change Between Segments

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

## Run Inside a Web Service

A run blocks the thread that calls it. In a web service or an asyncio program, give it a thread of its own. **Only this thread may touch the model.** Do not call `advance()`, `close()` or `registry.update()` from another one. Leave a message instead, and read the messages between two parts:

=== "YAML"

    Set `factor` and `strict: false` under `simulation` in the file, and load it in the thread:

    ```python title="docs/snippets/full/drive-a-run/service_yaml.py:service"
    class LiveShop:
        """Only the thread of `run` touches the model. The others leave it messages."""

        def __init__(self):
            self.changes = queue.Queue()  # (path, value), from any thread
            self.stopping = threading.Event()
            self.waiting = 0  # the length of the queue, for any thread to read

        def run(self):
            app = SimulationContext.from_yaml("shop.yaml")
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

    `shop()` returns the environment and the packers, and starts the arrivals:

    ```python title="docs/snippets/full/drive-a-run/service_low_level.py:service"
    class LiveShop:
        """Only the thread of `run` touches the model. The others leave it messages."""

        def __init__(self):
            self.changes = queue.Queue()  # (path, value), from any thread
            self.stopping = threading.Event()
            self.waiting = 0  # the length of the queue, for any thread to read

        def run(self):
            env, packers = shop()
            try:
                for end in range(5, 61, 5):
                    if self.stopping.is_set():
                        break
                    while not self.changes.empty():
                        env.registry.update(*self.changes.get())
                    env.run(until=end)
                    env.flush_egress()  # raises when a sink has failed
                    self.waiting = len(packers.queue)
            finally:
                env.teardown()


    async def main():
        live = LiveShop()
        run = asyncio.create_task(asyncio.to_thread(live.run))
        await asyncio.sleep(0.3)  # your service does its work here
        print(f"{live.waiting} orders wait")
        live.changes.put(("Shop.resources.packers.current_cap", 5))
        await run  # raises what the run raised
        print(f"{live.waiting} orders wait with 5 packers")
    ```

It prints how many orders wait before and after the change. To stop the run early, call `live.stopping.set()`: it ends after the part that is running, so keep the parts short. For a service that runs until somebody stops it, leave out `until`, and count with `for end in itertools.count(5, 5)`. `strict=False`, or `strict: false` in a file, lets a run in real time go on when a part comes late, as [Strict Pacing](clocks-and-pacing.md#strict-pacing) explains.

Changes can also come from Kafka, Redis or a file, with an [ingress](../live-runs-and-connectors/ingress.md) and no code. The [server](../../server/index.md) does all this for you, with a REST API.

---

## Step and Peek

To look at every single event, use `step()`, which runs the next one, and `peek()`, which tells its time:

=== "YAML"

    ```python title="docs/snippets/full/drive-a-run/step_yaml.py:step"
    app = SimulationContext.from_yaml("shop.yaml")
    app.start()  # builds everything run() builds; the clock is still at 0
    while app.peek() < 30:  # the time of the next event
        app.step()  # processes the next model event
    print(f"stopped before {app.peek():.1f} at {app.env.now:.1f}")
    app.close()  # the teardown run() does at its end
    ```

=== "Builder"

    ```python title="docs/snippets/full/drive-a-run/step.py:step"
    app.start()  # builds everything run() builds; the clock is still at 0
    while app.peek() < 30:  # the time of the next event
        app.step()  # processes the next model event
    print(f"stopped before {app.peek():.1f} at {app.env.now:.1f}")
    app.close()  # the teardown run() does at its end
    ```

=== "Low-level"

    ```python title="docs/snippets/full/drive-a-run/step_low_level.py:step"
    while env.peek() < 30:  # the time of the next event
        env.step()  # processes the next model event
    print(f"stopped before {env.peek():.1f} at {env.now:.1f}")
    ```

    `env.run(until=...)` runs on from where the steps stopped.

In the Builder and Low-level scripts an order comes every 20 seconds, so they print `stopped before 40.0 at 25.0`. The YAML shop has random orders, and prints `stopped before 32.9 at 28.9`. `peek()` gives infinity when nothing is left. **`step()` does not stop at `until`**, so compare with `peek()` as the example does.

Only the events of your model count. desflow has some of its own, for statistics and for writing, and runs them along the way.

---

## Trace Every Event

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

    ```python title="docs/snippets/full/drive-a-run/run_steps.py:steps"
    # system.simulation.step after each model event, and env.sync() as the run starts
    app.run(until="1 min", steps=True, sync=True)
    ```

=== "Low-level"

    ```python title="docs/snippets/full/drive-a-run/run_steps_low_level.py:steps"
    while env.peek() < 60:
        env.step()
        # After each model event, when the next one is due
        env.publish_telemetry("Shop.next_event", env.peek())
    ```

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

---

## Full Files

??? example "Run in Segments"

    === "YAML"

        ```yaml title="docs/snippets/yaml/run_segments.yaml"
        # Run segments: the shop is read where each segment ends.
        #
        # The first segment ends at 1 minute. The second ends when 4 orders wait for a packer.
        # At each stop, an order of the task `look` reads how many orders wait. The last
        # segment, `{}`, runs on to the end of the run.
        #
        # Needs: nothing.
        # Run it with: desflow run docs/snippets/yaml/run_segments.yaml

        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        egress:
          - {type: Console}

        resources:
          packers: {current_cap: 1}

        services:
          packing: {dist: constant, value: 40 s}

        arrivals:
          orders: {dist: exponential, rate: 0.05, spawn: pack_order}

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

        ```yaml title="docs/snippets/yaml/run_segments_every.yaml"
        # Equal run segments: a reading of the run after every 30 seconds.
        #
        # Needs: nothing.
        # Run it with: desflow run docs/snippets/yaml/run_segments_every.yaml

        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        egress:
          - {type: Console}

        arrivals:
          orders: {dist: constant, value: 20 s, spawn: pack_order}

        tasks:
          pack_order:
            payload: {event_type: order_packed}

        run:
          until: 2 min
          # A segment every 30 seconds up to until
          segments: {every: 30 s}
        ```

    === "Builder"

        ```python title="docs/snippets/full/drive-a-run/advance.py"
        """Runs a shop in parts, and prints the records of each part.

        Run it with: python advance.py
        """

        from desflow import ConsoleEgress, SimulationContext

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_resource("packers", current_cap=1)
        app.add_arrival("orders", dist="constant", value=20, spawn="pack_order")


        @app.task(resource_id="packers", service_time=5)
        def pack_order(task_id):
            return {"event_type": "order_packed"}


        app.add_egress(ConsoleEgress(format="json"))
        app.start(until=60)
        try:
            app.advance(25)  # to 25; the events at 25 wait for the next call
            app.advance("40 s")  # a duration is seconds from the start, not from now
            app.flush()  # waits until every sink has written the records so far
            print(f"paused at {app.env.now}")
            app.finish()  # on to start()'s until, 60, and closes
        finally:
            app.close()  # after an error the sinks are still open; else it does nothing
        ```

        ```python title="docs/snippets/full/drive-a-run/run_segments.py"
        """Run segments: the shop is read where each segment ends. The builder form of
        run_segments.yaml. Run it with: python run_segments.py
        """

        from desflow import ConsoleEgress, Segment, SimulationContext, Stop

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_resource("packers", current_cap=1)
        app.add_service("packing", dist="constant", value=40)
        app.add_arrival("orders", dist="exponential", rate=0.05, spawn="pack_order")


        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id):
            return {"event_type": "order_packed"}


        @app.task()
        def look(task_id):
            """An order of this task reads the model where a segment stops."""
            waiting = len(app.get_resource("packers").queue)
            return {"event_type": "queue_read", "waiting": waiting}


        SEGMENTS = [
            Segment(until="1 min", look="look"),
            Segment(stop=Stop(condition="queue.packers >= 4"), look="look", sync=True),
            Segment(),  # no end of its own: runs to the end of the run
        ]

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="3 min", segments=SEGMENTS)
        ```

    === "Low-level"

        ```python title="docs/snippets/full/drive-a-run/advance_low_level.py"
        """Runs a shop in parts, and prints the records of each part.

        Run it with: python advance_low_level.py
        """

        import itertools

        import simpy

        from desflow import ConsoleEgress, DynamicRealtimeEnvironment


        def orders(env, packers):
            for number in itertools.count(1):
                yield env.timeout(20)
                env.process(pack_order(env, packers, f"orders-{number}"))


        def pack_order(env, packers, key):
            with packers.request() as request:
                yield request
                yield env.timeout(5)
            env.publish_event(key, {"event_type": "order_packed"}, task="pack_order")


        env = DynamicRealtimeEnvironment(factor=0)
        env.setup_egress([ConsoleEgress(format="json")])
        env.process(orders(env, simpy.Resource(env, capacity=1)))

        try:
            env.run(until=25)  # to 25; the events at 25 wait for the next call
            env.run(until=40)  # from there to 40
            env.flush_egress()  # waits until every sink has written the records so far
            print(f"paused at {env.now}")
            env.run(until=60)
        finally:
            env.teardown()
        ```

??? example "Run Inside a Web Service"

    === "YAML"

        ```yaml title="docs/snippets/full/drive-a-run/shop.yaml"
        # A small shop for the scripts that load a blueprint and drive the run themselves. It
        # runs a hundred times faster than real time, so a minute takes 0.6 seconds.
        simulation: {sim_id: Shop, factor: 0.01, strict: false, random_seed: 42}

        resources:
          packers: {current_cap: 1, max_cap: 5}

        arrivals:
          orders: {dist: exponential, rate: 0.5, spawn: pack_order}

        tasks:
          pack_order:
            resource: packers
            service_time: 4
            payload: {event_type: order_packed}
        ```

        ```python title="docs/snippets/full/drive-a-run/service_yaml.py"
        """A run inside an asyncio service, in a thread of its own.

        Needs shop.yaml beside it. Run it with: python service_yaml.py
        """

        import asyncio
        import queue
        import threading

        from desflow import SimulationContext


        class LiveShop:
            """Only the thread of `run` touches the model. The others leave it messages."""

            def __init__(self):
                self.changes = queue.Queue()  # (path, value), from any thread
                self.stopping = threading.Event()
                self.waiting = 0  # the length of the queue, for any thread to read

            def run(self):
                app = SimulationContext.from_yaml("shop.yaml")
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


        if __name__ == "__main__":
            asyncio.run(main())
        ```

    === "Builder"

        ```python title="docs/snippets/pages/run_in_a_service.py"
        """The Drive a Run page: a run inside an asyncio service, in a thread of its own."""

        import asyncio
        import queue
        import threading

        from desflow import SimulationContext


        def shop() -> SimulationContext:
            """A shop at a hundred times real speed: its minute takes 0.6 seconds."""
            app = SimulationContext(sim_id="Shop", factor=0.01, random_seed=42, strict=False)
            app.add_resource("packers", current_cap=1, max_cap=5)
            app.add_service("packing", dist="constant", value=4)
            app.add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")

            @app.task(service_id="packing", resource_id="packers")
            def pack_order(task_id):
                return {"event_type": "order_packed"}

            return app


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


        if __name__ == "__main__":
            asyncio.run(main())
        ```

    === "Low-level"

        ```python title="docs/snippets/full/drive-a-run/service_low_level.py"
        """A run inside an asyncio service, in a thread of its own.

        Run it with: python service_low_level.py
        """

        import asyncio
        import queue
        import threading

        from desflow import (
            CapacityConfig,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            Sampler,
            SimParameter,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
            service={"packing": DistributionConfig(dist="constant", value=4)},
            resources={"packers": CapacityConfig(current_cap=1, max_cap=5)},
        )


        def pack_order(env, sampler, packers):
            with packers.request() as request:
                yield request
                packing = env.registry.get_config("Shop.service.packing")
                yield env.timeout(sampler.sample(packing))


        def orders(env, sampler, packers):
            while True:
                gap = env.registry.get_config("Shop.arrival.orders")
                yield env.timeout(sampler.sample(gap))
                env.process(pack_order(env, sampler, packers))


        def shop():
            """A shop at a hundred times real speed: its minute takes 0.6 seconds."""
            env = DynamicRealtimeEnvironment(factor=0.01, strict=False)
            env.registry.register_sim_parameter(PARAMS)
            packers = DynamicResource(env, "Shop", "packers")
            env.process(orders(env, Sampler(seed=42), packers))
            return env, packers


        class LiveShop:
            """Only the thread of `run` touches the model. The others leave it messages."""

            def __init__(self):
                self.changes = queue.Queue()  # (path, value), from any thread
                self.stopping = threading.Event()
                self.waiting = 0  # the length of the queue, for any thread to read

            def run(self):
                env, packers = shop()
                try:
                    for end in range(5, 61, 5):
                        if self.stopping.is_set():
                            break
                        while not self.changes.empty():
                            env.registry.update(*self.changes.get())
                        env.run(until=end)
                        env.flush_egress()  # raises when a sink has failed
                        self.waiting = len(packers.queue)
                finally:
                    env.teardown()


        async def main():
            live = LiveShop()
            run = asyncio.create_task(asyncio.to_thread(live.run))
            await asyncio.sleep(0.3)  # your service does its work here
            print(f"{live.waiting} orders wait")
            live.changes.put(("Shop.resources.packers.current_cap", 5))
            await run  # raises what the run raised
            print(f"{live.waiting} orders wait with 5 packers")


        if __name__ == "__main__":
            asyncio.run(main())
        ```

??? example "Step and Peek"

    === "YAML"

        ```yaml title="docs/snippets/full/drive-a-run/shop.yaml"
        # A small shop for the scripts that load a blueprint and drive the run themselves. It
        # runs a hundred times faster than real time, so a minute takes 0.6 seconds.
        simulation: {sim_id: Shop, factor: 0.01, strict: false, random_seed: 42}

        resources:
          packers: {current_cap: 1, max_cap: 5}

        arrivals:
          orders: {dist: exponential, rate: 0.5, spawn: pack_order}

        tasks:
          pack_order:
            resource: packers
            service_time: 4
            payload: {event_type: order_packed}
        ```

        ```python title="docs/snippets/full/drive-a-run/step_yaml.py"
        """Runs a blueprint one event at a time.

        Needs shop.yaml beside it. Run it with: python step_yaml.py
        """

        from desflow import SimulationContext

        app = SimulationContext.from_yaml("shop.yaml")
        app.start()  # builds everything run() builds; the clock is still at 0
        while app.peek() < 30:  # the time of the next event
            app.step()  # processes the next model event
        print(f"stopped before {app.peek():.1f} at {app.env.now:.1f}")
        app.close()  # the teardown run() does at its end
        ```

    === "Builder"

        ```python title="docs/snippets/full/drive-a-run/step.py"
        """Runs a shop one event at a time.

        Run it with: python step.py
        """

        from desflow import SimulationContext

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_resource("packers", current_cap=1)
        app.add_arrival("orders", dist="constant", value=20, spawn="pack_order")


        @app.task(resource_id="packers", service_time=5)
        def pack_order(task_id):
            return {"event_type": "order_packed"}


        app.start()  # builds everything run() builds; the clock is still at 0
        while app.peek() < 30:  # the time of the next event
            app.step()  # processes the next model event
        print(f"stopped before {app.peek():.1f} at {app.env.now:.1f}")
        app.close()  # the teardown run() does at its end
        ```

    === "Low-level"

        ```python title="docs/snippets/full/drive-a-run/step_low_level.py"
        """Runs a shop one event at a time.

        Run it with: python step_low_level.py
        """

        import itertools

        import simpy

        from desflow import ConsoleEgress, DynamicRealtimeEnvironment


        def orders(env, packers):
            for number in itertools.count(1):
                yield env.timeout(20)
                env.process(pack_order(env, packers, f"orders-{number}"))


        def pack_order(env, packers, key):
            with packers.request() as request:
                yield request
                yield env.timeout(5)
            env.publish_event(key, {"event_type": "order_packed"}, task="pack_order")


        env = DynamicRealtimeEnvironment(factor=0)
        env.setup_egress([ConsoleEgress(format="json")])
        env.process(orders(env, simpy.Resource(env, capacity=1)))

        while env.peek() < 30:  # the time of the next event
            env.step()  # processes the next model event
        print(f"stopped before {env.peek():.1f} at {env.now:.1f}")
        env.teardown()
        ```

??? example "Trace Every Event"

    === "YAML"

        ```yaml title="docs/snippets/yaml/run_steps.yaml"
        # Run steps: a reading of the run after every model event.
        #
        # `steps` publishes `system.simulation.step`, with the step number, the clock and the
        # time of the next event, as a loop of `env.step()` and `env.peek()` reads them.
        # `sync` calls `env.sync()` as the run starts.
        #
        # Needs: nothing.
        # Run it with: desflow run docs/snippets/yaml/run_steps.yaml

        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        egress:
          - {type: Console}

        arrivals:
          orders: {dist: constant, value: 20 s, spawn: pack_order}

        tasks:
          pack_order:
            payload: {event_type: order_packed}

        run:
          until: 1 min
          # system.simulation.step after each model event
          steps: true
          # env.sync() as the run starts
          sync: true
        ```

    === "Builder"

        ```python title="docs/snippets/full/drive-a-run/run_steps.py"
        """Publishes a reading after every event. The builder form of run_steps.yaml.

        Run it with: python run_steps.py
        """

        from desflow import ConsoleEgress, SimulationContext

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_arrival("orders", dist="constant", value=20, spawn="pack_order")


        @app.task()
        def pack_order(task_id):
            return {"event_type": "order_packed"}


        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            # system.simulation.step after each model event, and env.sync() as the run starts
            app.run(until="1 min", steps=True, sync=True)
        ```

    === "Low-level"

        ```python title="docs/snippets/full/drive-a-run/run_steps_low_level.py"
        """Publishes the time of the next event after every event.

        Run it with: python run_steps_low_level.py
        """

        import itertools

        from desflow import ConsoleEgress, DynamicRealtimeEnvironment


        def orders(env):
            for number in itertools.count(1):
                yield env.timeout(20)
                env.publish_event(f"orders-{number}", {"event_type": "order_packed"})


        env = DynamicRealtimeEnvironment(factor=0)
        env.setup_egress([ConsoleEgress(format="json")])
        env.process(orders(env))
        while env.peek() < 60:
            env.step()
            # After each model event, when the next one is due
            env.publish_telemetry("Shop.next_event", env.peek())
        env.teardown()
        ```
