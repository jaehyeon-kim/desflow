# Model Breakdowns

A resource can fail at random and be repaired. A queue builds up while it is down, and takes time to clear afterwards. This page adds breakdowns to a packing station, sets what happens to the order in service, and measures the downtime.

---

## Before You Start

- [Interruptions](../../learn/shop-logic/interruptions.md) explains `on_interrupt`.
- For a fault that only makes the work slower, use [Random Incidents](../../user-guide/live-runs-and-connectors/scenarios.md#random-incidents), which stops no work.

---

## Steps

### Give the Resource a Breakdown

A breakdown needs two times: `time_to_failure`, how long the station works before it fails, and `repair`, how long it stays down. This station of two units fails about once a minute (`rate: 0.0167`), and a repair takes 5 to 15 seconds:

=== "YAML"

    ```yaml title="examples/yaml/breakdowns.yaml:station"
    resources:
      station:
        current_cap: 2
        max_cap: 3
        breakdown:
          # Calendar time from a repair, or the start, to the next failure.
          # A failure every 60 s on average (rate 0.0167)
          time_to_failure: {dist: exponential, rate: 0.0167}
          repair: {dist: uniform, low: 5 s, high: 15 s}
          # The orders being packed are interrupted, and follow their on_interrupt.
          work: interrupt
    ```

=== "Builder"

    ```python title="examples/builder/breakdowns_example.py:station"
    .add_resource("station", current_cap=2, max_cap=3)
    .add_breakdown(
        "station",
        # Calendar time from a repair, or the start, to the next failure
        # A failure every 60 s on average (rate 0.0167)
        time_to_failure=DistributionConfig(dist="exponential", rate=0.0167),
        repair=DistributionConfig(dist="uniform", low=5, high=15),
        # The orders being packed are interrupted, and follow their on_interrupt
        work="interrupt",
    )
    ```

=== "Low-level"

    ```python title="examples/low-level/breakdowns_example.py:station"
    breakdowns={
        "station": BreakdownConfig(
            # Calendar time from a repair, or the start, to the next failure
            # A failure every 60 s on average (rate 0.0167)
            time_to_failure=DistributionConfig(dist="exponential", rate=0.0167),
            repair=DistributionConfig(dist="uniform", low=5, high=15),
            # The orders being packed are interrupted
            work="interrupt",
        )
    },
    ```

    The breakdowns run as a SimPy process, started beside the arrivals:

    ```python title="examples/low-level/breakdowns_example.py:processes"
    def processes(env, sampler, station):
        """The breakdowns and the arrivals, in the builder's order."""
        return [
            # A SimPy process: down at each failure, repaired after each repair time
            run_breakdowns(env, station, sampler, work="interrupt"),
            order_generator(env, sampler, station),
        ]
    ```

    An interrupted order catches `simpy.Interrupt`, whose cause is `"breakdown"`, gives back its request and asks again, as the full file shows. `station.fail()` and `station.repair()` put a resource down and back by hand.

All units fail together. Until the repair ends, no order starts. At each failure the station publishes a record with the status `down`, and at each repair one with `repaired`. The key of both is the name of the station.

You can change both times during a run, at `Shop.breakdown.station.time_to_failure` and `Shop.breakdown.station.repair`, for example to see what better maintenance would bring.

If you change the number of units while the station is down, the new number counts from the end of the repair.

### Choose What Happens to the Work in Service

`work` sets what happens to the order that is being packed when the station fails:

- `interrupt`, the default, stops it at once.
- `finish` lets it finish. Only new work has to wait.

### Choose What an Interrupted Order Does

With `interrupt`, the task says how it goes on, in `on_interrupt`:

- `resume`: pack what was left, as soon as the order gets the station back.
- `restart`: pack again from the start, as soon as it gets the station back.
- `abandon`: the order is lost.

**An interrupted order goes to the back of the queue.** If the station has a [`queue_limit`](../../user-guide/resources/units-and-queues.md#queue-limit) and the queue is full, the order leaves. After the repair, the station first takes the orders that waited. On many machines the part stays where it is and goes on. For that, let the queue go by the time of arrival: give the arrival `attributes: {came: {gen: expr, expr: t}}`, and the resource `queue: {rank: attr.came}`. The interrupted order came before the ones that wait, so it is first again.

### Count Only the Time the Station Works

By default the time to failure passes also while the station is idle. With `clock: busy` it passes only while at least one unit is in use.

Here a station fails after 5 seconds of work. One order comes at 10 seconds and takes 8:

=== "YAML"

    ```yaml title="docs/snippets/yaml/breakdowns_busy.yaml:busy"
    resources:
      station:
        current_cap: 1
        breakdown:
          time_to_failure: {dist: constant, value: 5}
          repair: {dist: constant, value: 2}
          work: finish
          # Count the time to failure only while a unit is in use. The default, calendar,
          # counts it from the start or the last repair, busy or idle.
          clock: busy
    ```

=== "Builder"

    ```python title="docs/snippets/guides/breakdowns_busy.py:busy"
    app.add_breakdown(
        "station",
        time_to_failure=DistributionConfig(dist="constant", value=5),
        repair=DistributionConfig(dist="constant", value=2),
        work="finish",
        # Count the time to failure only while a unit is in use. The default,
        # "calendar", counts it from the start or the last repair, busy or idle.
        clock=clock,
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/guides/breakdowns_busy_low_level.py:busy"
    breakdowns={
        "station": BreakdownConfig(
            time_to_failure=DistributionConfig(dist="constant", value=5),
            repair=DistributionConfig(dist="constant", value=2),
            work="finish",
            # Count the time to failure only while a unit is in use. The default,
            # "calendar", counts it from the start or the last repair.
            clock=clock,
        )
    },
    ```

    The process that fails and repairs the station takes the same `clock`:

    ```python title="docs/snippets/guides/breakdowns_busy_low_level.py:process"
    # A SimPy process that puts the station down at each failure and repairs it;
    # clock is passed to it as well as set in the config
    env.process(
        run_breakdowns(env, station, Sampler(seed=42), work="finish", clock=clock)
    )
    ```

The station fails at 15 seconds, 5 seconds into the order: `[(15.0, 'down'), (17.0, 'repaired')]`. With the default, `clock: calendar`, it fails at 5, 12, 19 and 26 seconds, although it is idle most of the time.

In the Builder and Low-level blocks, `clock` is the argument of the function that builds the model: `"busy"` or `"calendar"`.

??? note "Rules for the two times"

    - A time to failure is drawn at the start and after each repair.
    - The two times cannot both always be 0, because the station would fail for ever at one instant. Such a model is refused. If a live change does it, the run stops with an error that names the station.
    - The run also stops after 10,000 failures at one instant, for example with a normal distribution whose mean is far below 0.
    - With `clock: busy`, a `resource`, a `seize`, a `request` in a wait and an `open` unit all count as in use. A time to failure of 0 fails when the first unit is given out.
    - A station that is down keeps the units that its users hold, so it is not idle until they give them back.
    - In a low-level process, `when_busy()` succeeds when the resource next holds a unit after holding none, and `when_idle()` when it next holds none.

---

## Check the Result

Run the example below and read the last values of the station and the task:

| Statistic | Value | Meaning |
|---|---|---|
| `Shop.stats.resources.station.failures` | 5 | the station failed five times |
| `Shop.stats.resources.station.downtime` | 38.6 | it was down for 38.6 of the 300 seconds, 12.9% |
| `Shop.stats.tasks.pack.interrupted` | 8 | eight orders were stopped |
| `Shop.stats.tasks.pack.resumed` | 8 | and all eight were packed later |

The first failure is at 5.6 seconds and is repaired at 10.9.

Look at the waits beside the downtime. A station that is down 12.9% of the time can do that much less work, and [waits grow quickly](../../learn/first-model/queues-and-capacity.md) when a station is nearly full.

---

## Example

The `breakdowns` example is the model above: two units at a packing station, an order every 1.67 seconds on average (`rate: 0.6`), and every order packed once the station is back. It needs no Docker service and ends on its own after 300 simulation seconds.

=== "YAML"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get breakdowns --api yaml
        cd breakdowns/yaml

        # 3. Run it
        desflow run breakdowns.yaml
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get breakdowns --api yaml
        cd breakdowns/yaml

        # 3. Run it
        desflow run breakdowns.yaml
        ```

=== "Builder"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get breakdowns --api builder
        cd breakdowns/builder

        # 3. Run it
        uv run --no-project --with desflow breakdowns_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get breakdowns --api builder
        cd breakdowns/builder

        # 3. Run it
        python breakdowns_example.py
        ```

=== "Low-level"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get breakdowns --api low-level
        cd breakdowns/low-level

        # 3. Run it
        uv run --no-project --with desflow breakdowns_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get breakdowns --api low-level
        cd breakdowns/low-level

        # 3. Run it
        python breakdowns_example.py
        ```

---

## Full Files

??? example "Example"

    === "YAML"

        ```yaml title="examples/yaml/breakdowns.yaml"
        # Breakdowns: a packing station that fails and is repaired, in YAML.
        #
        # The YAML version of breakdowns_example.py, which --api builder downloads. The packing
        # station breaks down about once a minute and takes 5 to 15 seconds to repair. A
        # breakdown stops the orders being packed: each gives the station back, queues again,
        # and packs what it had left once the station is repaired.
        #
        # Needs no containers. Runs unpaced and ends after 300 simulation seconds.
        # Run it from its folder with: desflow run breakdowns.yaml

        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        resources:
          station:
            current_cap: 2
            max_cap: 3
            breakdown:
              # Calendar time from a repair, or the start, to the next failure.
              # A failure every 60 s on average (rate 0.0167)
              time_to_failure: {dist: exponential, rate: 0.0167}
              repair: {dist: uniform, low: 5 s, high: 15 s}
              # The orders being packed are interrupted, and follow their on_interrupt.
              work: interrupt

        services:
          packing: {dist: triangular, low: 1 s, mode: 2 s, high: 4 s}

        arrivals:
          # An order every 1.67 s on average (rate 0.6)
          orders: {dist: exponential, rate: 0.6, spawn: pack}

        tasks:
          pack:
            service: packing
            resource: station
            # Packs what it had left once the station is back.
            on_interrupt: resume
            payload: {event_type: order_packed}

        # Every 60 seconds: the station's down state, downtime and failures.
        stats: {level: basic, interval: 60}

        run: {until: 300}
        ```

    === "Builder"

        ```python title="examples/builder/breakdowns_example.py"
        """Breakdowns: a packing station that fails and is repaired, builder API.

        The packing station breaks down about once a minute and takes 5 to 15 seconds to
        repair. A breakdown stops the orders being packed: each gives the station back,
        queues again, and packs what it had left once the station is repaired.

        Needs no containers. Runs unpaced and ends after 300 simulation seconds.
        """

        import logging

        from desflow import ConsoleEgress, DistributionConfig, SimulationContext

        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
            datefmt="%H:%M:%S",
        )

        app = (
            SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            .add_egress(ConsoleEgress())
            .add_resource("station", current_cap=2, max_cap=3)
            .add_breakdown(
                "station",
                # Calendar time from a repair, or the start, to the next failure
                # A failure every 60 s on average (rate 0.0167)
                time_to_failure=DistributionConfig(dist="exponential", rate=0.0167),
                repair=DistributionConfig(dist="uniform", low=5, high=15),
                # The orders being packed are interrupted, and follow their on_interrupt
                work="interrupt",
            )
            .add_service("packing", dist="triangular", low=1, mode=2, high=4)
            # An order every 1.67 s on average (rate 0.6)
            .add_arrival("orders", dist="exponential", rate=0.6)
            # Every 60 seconds: the station's down state, downtime and failures
            .with_stats("basic", interval=60.0)
        )


        # Packs what it had left once the station is back
        @app.task(service_id="packing", resource_id="station", on_interrupt="resume")
        def pack(task_id, context):
            return {"event_type": "order_packed"}


        @app.arrival_loop("orders")
        def order_loop(context):
            while True:
                entity = yield context.wait_for_arrival("orders")
                context.spawn(pack(context.next_instance("pack"), context, entity=entity))


        def run():
            """Runs 300 simulation seconds."""
            app.run(until=300)


        if __name__ == "__main__":
            run()
        ```

    === "Low-level"

        ```python title="examples/low-level/breakdowns_example.py"
        """Breakdowns: a packing station that fails and is repaired, low-level API.

        The low-level version of `builder/breakdowns_example.py`. `run_breakdowns` is a SimPy
        process that puts the station down about once a minute and repairs it after 5 to 15
        seconds. A breakdown interrupts the orders being packed: each catches the
        `simpy.Interrupt`, gives the station back, queues again, and packs what it had left.

        Needs no containers. Runs unpaced and ends after 300 simulation seconds.
        """

        import itertools
        import logging

        import simpy

        from desflow import (
            BreakdownConfig,
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            Sampler,
            SimParameter,
            run_breakdowns,
        )

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            # An order every 1.67 s on average (rate 0.6)
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.6)},
            service={
                "packing": DistributionConfig(dist="triangular", low=1, mode=2, high=4),
            },
            resources={"station": CapacityConfig(current_cap=2, max_cap=3)},
            breakdowns={
                "station": BreakdownConfig(
                    # Calendar time from a repair, or the start, to the next failure
                    # A failure every 60 s on average (rate 0.0167)
                    time_to_failure=DistributionConfig(dist="exponential", rate=0.0167),
                    repair=DistributionConfig(dist="uniform", low=5, high=15),
                    # The orders being packed are interrupted
                    work="interrupt",
                )
            },
        )


        def pack(env, sampler, station, key, task_id):
            """Packs one order; a breakdown sends it back to the queue with what it had left."""
            path_id = "Shop.service.packing"

            def publish(value):
                env.publish_event(key, value, task="pack", instance=task_id)

            env.stats.flow_started("orders")
            publish(
                {"path_id": path_id, "sim_id": "Shop", "service": "packing", "status": "queued"}
            )
            env.stats.task_queued("pack", task_id)
            remaining, started = None, False
            while True:
                request = station.request()
                since = None
                try:
                    yield request
                    if started:
                        publish(
                            {
                                "path_id": path_id,
                                "sim_id": "Shop",
                                "service": "packing",
                                "status": "resumed",
                            }
                        )
                        env.stats.task_resumed("pack", task_id)
                    else:
                        publish(
                            {
                                "path_id": path_id,
                                "sim_id": "Shop",
                                "service": "packing",
                                "status": "started",
                            }
                        )
                        env.stats.task_started("pack", task_id)
                        started = True
                    if remaining is None:
                        remaining = sampler.sample(env.registry.get_config(path_id))
                    since = env.now
                    yield env.timeout(remaining)
                    publish({"event_type": "order_packed"})
                    env.stats.task_finished("pack", task_id)
                    station.release(request)
                    break
                except simpy.Interrupt as interrupt:
                    request.cancel()
                    station.release(request)
                    if since is not None:
                        remaining -= env.now - since
                    value = {
                        "path_id": path_id,
                        "sim_id": "Shop",
                        "service": "packing",
                        "status": "interrupted",
                    }
                    publish({**value, "cause": interrupt.cause})
                    env.stats.task_interrupted("pack", task_id)
            env.stats.flow_finished("orders")


        def order_generator(env, sampler, station):
            gap = env.registry.get_config("Shop.arrival.orders")
            for number in itertools.count(1):
                yield env.timeout(sampler.sample(gap))
                env.process(pack(env, sampler, station, f"orders-{number}", number - 1))


        def build(env):
            return DynamicResource(env, "Shop", "station")


        def processes(env, sampler, station):
            """The breakdowns and the arrivals, in the builder's order."""
            return [
                # A SimPy process: down at each failure, repaired after each repair time
                run_breakdowns(env, station, sampler, work="interrupt"),
                order_generator(env, sampler, station),
            ]


        def run():
            env = DynamicRealtimeEnvironment(factor=0)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress([ConsoleEgress()])
            # Every 60 seconds: the station's down state, downtime and failures
            env.setup_stats("Shop", "basic", interval=60.0)
            sampler = Sampler(seed=42)
            station = build(env)
            for process in processes(env, sampler, station):
                env.process(process)
            try:
                env.run(until=300)
            finally:
                env.teardown()


        if __name__ == "__main__":
            run()
        ```

??? example "Count Only the Time the Station Works"

    === "YAML"

        ```yaml title="docs/snippets/yaml/breakdowns_busy.yaml"
        # The Model Breakdowns guide: a station that fails after 5 seconds of work, not after
        # 5 seconds of time. One order arrives at 10 seconds and takes 8. Run it with:
        # desflow run breakdowns_busy.yaml --stdout
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        resources:
          station:
            current_cap: 1
            breakdown:
              time_to_failure: {dist: constant, value: 5}
              repair: {dist: constant, value: 2}
              work: finish
              # Count the time to failure only while a unit is in use. The default, calendar,
              # counts it from the start or the last repair, busy or idle.
              clock: busy

        services:
          packing: {dist: constant, value: 8}

        arrivals:
          orders: {dist: constant, value: 10, first_at: 10, max_events: 1, spawn: pack}

        tasks:
          pack:
            resource: station
            service: packing
            payload: {event_type: packed}

        run: {until: 30}
        ```

    === "Builder"

        ```python title="docs/snippets/guides/breakdowns_busy.py"
        """The Model Breakdowns guide: a station that fails after 5 seconds of work.

        `down_periods_yaml(clock)` runs docs/snippets/yaml/breakdowns_busy.yaml, with its clock
        set to `clock`, and `down_periods(clock)` builds the same model. Both return the
        (time, status) of each record the station publishes.
        """

        import asyncio
        import queue
        import tempfile
        from pathlib import Path

        from desflow import DistributionConfig, SimulationContext


        class Capture:
            """An egress that keeps every event it receives."""

            def __init__(self):
                self.events = []

            async def run(self, egress_queue):
                try:
                    while True:
                        try:
                            batch = egress_queue.get_nowait()
                            self.events += [r for r in batch if r["stream_type"] == "event"]
                        except queue.Empty:
                            await asyncio.sleep(0.005)
                except asyncio.CancelledError:
                    pass


        def _station_periods(app: SimulationContext, capture: Capture) -> list:
            app.run(until=30)
            return [
                (e["sim_ts"], e["value"]["status"])
                for e in capture.events
                if e["key"] == "station"
            ]


        def down_periods(clock: str = "busy") -> list:
            """(time, status) of the station's failures and repairs."""
            app = SimulationContext("Shop", factor=0)
            capture = Capture()
            app.add_egress(capture)
            app.add_service("packing", dist="constant", value=8)
            app.add_arrival(
                "orders", dist="constant", value=10, first_at=10, max_events=1, spawn="pack"
            )
            app.add_resource("station", current_cap=1)
            app.add_breakdown(
                "station",
                time_to_failure=DistributionConfig(dist="constant", value=5),
                repair=DistributionConfig(dist="constant", value=2),
                work="finish",
                # Count the time to failure only while a unit is in use. The default,
                # "calendar", counts it from the start or the last repair, busy or idle.
                clock=clock,
            )

            @app.task(service_id="packing", resource_id="station")
            def pack(task_id):
                return {"event_type": "packed"}

            return _station_periods(app, capture)


        def down_periods_yaml(clock: str = "busy", path: str = "breakdowns_busy.yaml") -> list:
            text = (
                Path(path).read_text(encoding="utf-8").replace("clock: busy", f"clock: {clock}")
            )
            with tempfile.TemporaryDirectory() as tmp:
                copy = Path(tmp) / "breakdowns.yaml"
                copy.write_text(text, encoding="utf-8")
                app = SimulationContext.from_yaml(copy)
                capture = Capture()
                app.add_egress(capture)
                return _station_periods(app, capture)


        if __name__ == "__main__":
            print("check: busy clock:", down_periods("busy"))
            print("check: calendar clock:", down_periods("calendar"))
        ```

    === "Low-level"

        ```python title="docs/snippets/guides/breakdowns_busy_low_level.py"
        """The Model Breakdowns guide, low-level API: a station that fails after 5 seconds of
        work, not after 5 seconds of time.

        `down_periods(clock)` returns the (time, status) of each record the station
        publishes. One order arrives at 10 seconds and takes 8.
        """

        import asyncio
        import queue

        from desflow import (
            BreakdownConfig,
            CapacityConfig,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            Sampler,
            SimParameter,
            run_breakdowns,
        )


        class Capture:
            """An egress that keeps every event it receives."""

            def __init__(self):
                self.events = []

            async def run(self, egress_queue):
                try:
                    while True:
                        try:
                            batch = egress_queue.get_nowait()
                            self.events += [r for r in batch if r["stream_type"] == "event"]
                        except queue.Empty:
                            await asyncio.sleep(0.005)
                except asyncio.CancelledError:
                    pass


        def down_periods(clock: str = "busy") -> list:
            """(time, status) of the station's failures and repairs."""
            params = SimParameter(
                sim_id="Shop",
                resources={"station": CapacityConfig(current_cap=1)},
                breakdowns={
                    "station": BreakdownConfig(
                        time_to_failure=DistributionConfig(dist="constant", value=5),
                        repair=DistributionConfig(dist="constant", value=2),
                        work="finish",
                        # Count the time to failure only while a unit is in use. The default,
                        # "calendar", counts it from the start or the last repair.
                        clock=clock,
                    )
                },
            )
            env = DynamicRealtimeEnvironment(factor=0)
            env.registry.register_sim_parameter(params)
            capture = Capture()
            env.setup_egress([capture])
            station = DynamicResource(env, "Shop", "station")

            def order():
                yield env.timeout(10)
                with station.request() as request:
                    yield request
                    yield env.timeout(8)

            # A SimPy process that puts the station down at each failure and repairs it;
            # clock is passed to it as well as set in the config
            env.process(
                run_breakdowns(env, station, Sampler(seed=42), work="finish", clock=clock)
            )
            env.process(order())
            try:
                env.run(until=30)
            finally:
                env.teardown()
            return [
                (e["sim_ts"], e["value"]["status"])
                for e in capture.events
                if e["key"] == "station"
            ]


        if __name__ == "__main__":
            print("check: busy clock:", down_periods("busy"))
            print("check: calendar clock:", down_periods("calendar"))
        ```
