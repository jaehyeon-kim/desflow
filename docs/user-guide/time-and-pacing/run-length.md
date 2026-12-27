# Start, End and Warm-up

These settings define when a run ends, what happens to the entities that are still in the model, and from when the statistics count.

---

## End After a Time

`until` is the time at which the run ends:

=== "YAML"

    ```yaml title="docs/snippets/full/run-length/run_length.yaml:run-length"
    run:
      # A duration, such as 1 week, or a number of seconds
      until: 1 hour
    ```

=== "Builder"

    ```python title="docs/snippets/full/run-length/run_length.py:run-length"
    app.run(until="1 hour")  # a number is seconds
    ```

=== "Low-level"

    ```python title="docs/snippets/full/run-length/run_length_low_level.py:run-length"
    env.run(until=3600)  # an hour; seconds only, as SimPy's run takes them
    ```

Write seconds, or a time such as `"10 min"`, `"8 hours"` or `"1 week"`. To try another length without changing the file, use `desflow run shop.yaml --until "10 min"`.

**What is due exactly at `until` does not happen any more.** An order that would arrive at that very second does not arrive.

**Without `until`**, a run ends when nothing is left to happen. An arrival goes on for ever, unless it has `max_events`. So do live changes from outside. Such a run needs an `until`, a `stop` or Ctrl+C.

---

## Stop Early

A run can end at a condition or a signal, before `until`:

- `stop: {condition: level.boxes == 0}` ends the run as soon as this is true.
- `stop: {signal: fire_alarm}` ends it when the [signal](../tasks-and-processes/signals-and-waiting.md) fires. For one signal of a family, write `{signal: {of: gate, key: 3}}`.

You can have `stop` and `until` together. Whichever comes first ends the run.

In the builder, `run(stop=...)` also takes a function that returns a SimPy event, and `run()` returns why it ended: the value of the signal or the event, `True` for a condition, or `None` for `until`. If the signal **fails**, the records are still written, and then `run()` raises `SignalFailed`.

---

## Drain

A **drain** stops the arrivals at `until`, and the run goes on until the last entity has left:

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
        drain=Drain(limit=60),
        # Stop at once when the last box is taken
        stop=Stop(condition="level.boxes == 0"),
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

Set `drain: true`, or a limit after which even the open orders are cut off. From the command line, use `desflow run --drain`.

**Give a limit when an order might never leave,** such as one that waits for a signal that nobody sends. `drain: true` waits for it. When nothing else happens in the model, the run ends with a warning that names how many are left. But a resource with a `breakdown` keeps the model busy, and then the run never ends.

**Effect on the waits:** without a drain, the orders with the longest waits are often the ones that are cut off, and your average looks too good. [End Conditions](../../learn/first-model/end-conditions.md) in the tutorial compares the two.

`flows.<arrival>.in_system` counts the entities that are still in the model, from the statistics level `basic` on.

---

## Warm-up

At the start no order waits, so the first ones are packed at once. If you want to know how a normal hour looks, leave out the start:

=== "YAML"

    ```yaml title="docs/snippets/full/run-length/run_length.yaml:warmup"
    # Records and statistics start after the first 10 minutes; 0 keeps everything
    warmup: 10 min
    ```

=== "Builder"

    ```python title="docs/snippets/full/run-length/run_length.py:warmup"
    # Records and statistics start after the first 10 minutes; 0 keeps everything
    warmup="10 min",
    ```

=== "Low-level"

    ```python title="docs/snippets/full/run-length/run_length_low_level.py:warmup"
    # The sinks leave out the records of the first 10 minutes
    env.setup_egress([ConsoleEgress(format="json")], warmup=600)
    ```

    The warm-up is an argument of the sinks, because it is the sinks that leave records out. A run with no sink has no records to leave out. When the warm-up is set through the builder, the statistics are also reset at it.

No sink gets a record from before that time, and the statistics start again from 0. [Trusting Results](../../learn/studies/trusting-results.md) shows how long a warm-up should be.

Do not confuse it with [`go_live_at`](clocks-and-pacing.md#go-live), which throws nothing away.

---

## Initial Time

`initial_time` sets the simulation time at the start, such as 8 hours for a shift that starts at 08:00:

=== "YAML"

    ```yaml title="docs/snippets/yaml/initial_time.yaml:initial-time"
    simulation:
      sim_id: Shop
      factor: 0
      # The clock starts at 8 h, so the first order at 8 h 10 min is at sim_ts 29400
      initial_time: 8 h
    ```

=== "Builder"

    ```python title="docs/snippets/full/run-length/initial_time.py:initial-time"
    # The clock starts at 8 h, so the first order at 8 h 10 min is at sim_ts 29400
    app = SimulationContext(sim_id="Shop", factor=0, initial_time="8 h")
    ```

=== "Low-level"

    ```python title="docs/snippets/full/run-length/initial_time_low_level.py:initial-time"
    # The clock starts at 8 hours, in seconds, as in SimPy's Environment(initial_time=)
    env = DynamicRealtimeEnvironment(factor=0, initial_time=8 * 3600)
    ```

Then `until: 16 h` means four in the afternoon, so the run lasts 8 hours. But the times of a `scenario` step and of the `warmup` count from the start of the run:

![A run on its clock: it starts at initial_time 8 h, the 10-minute warm-up ends at 8 h 10 min, a step at 30 min applies at 8.5 h, and until ends the run at 16 h](../../assets/diagrams/run-clock.png)

---

## Set Up Before the Run

`run.before` calls your functions once, when the run starts, for example to create a folder. In an experiment or with replications, that is once for each run:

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

    The builder has no `run.before`. Call your function in the script, before `run()`.

=== "Low-level"

    The low-level API has no `run.before`. Call your function in the script, before `env.run()`.

The usual things need no setup. Kafka topics, PostgreSQL tables and the folders of files are created for you.

Write a function, and do not put the setup at the top of the module. That code would run each time somebody loads the file, even without a run.

---

## Order at One Instant

You need this only when the order of two events at the same time matters. The one that was planned first goes first:

=== "YAML"

    A blueprint has no way to schedule a bare event. Its `fire` action takes `priority` and `after`, as [Actions on Events](../tasks-and-processes/actions-on-events.md) describes, and the Low-level tab shows the order with three processes.

=== "Builder"

    The builder schedules no bare event either. `Signal.fire(priority=...)` and the `fire` action of `task(on=...)` take the same priority, and the Low-level tab shows the order with three processes.

=== "Low-level"

    ```python title="docs/snippets/full/run-length/same_time.py:same-time"
    env = DynamicRealtimeEnvironment(factor=0)
    packed = []


    def pack(name, seconds):
        yield env.timeout(seconds)
        packed.append(name)


    env.process(pack("first", 5))
    env.process(pack("second", 5))  # due at the same time: runs after "first"
    env.process(pack("at the end", 10))
    env.run(until=10)
    print(packed)  # ['first', 'second']: nothing due at 10 runs
    ```

**A failure or an urgent order at the moment a service ends** also follows this rule. If it was planned before the service began, it goes first: the order publishes `interrupted` or `preempted`, has 0 seconds left, and is finished at the same moment.

The end of the run goes before all others at that time. A `fire` with a `priority` can go before its neighbours too. This is SimPy's rule. [Scenarios](../live-runs-and-connectors/scenarios.md#write-a-scenario) says when a scenario step comes.

After the last event, desflow publishes the final statistics, waits until all sinks have written, and closes.

---

## Example: End Conditions

The shop closes at 120 seconds, finishes its orders for at most a minute, and stops at once if the boxes run out. It needs no other service and ends on its own.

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

    The whole file is in [Full Files](#full-files).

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

    The whole file is in [Full Files](#full-files).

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

    The whole file is in [Full Files](#full-files).

---

## Full Files

??? example "End After a Time, and Warm-up"

    === "YAML"

        ```yaml title="docs/snippets/full/run-length/run_length.yaml"
        # The end and the warm-up of a run: records and statistics of an hour, without its first
        # 10 minutes. Run it with: desflow run run_length.yaml
        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          # Records and statistics start after the first 10 minutes; 0 keeps everything
          warmup: 10 min

        resources:
          packers: {current_cap: 1}

        arrivals:
          orders: {dist: exponential, mean: 5 min, spawn: pack_order}

        tasks:
          pack_order:
            resource: packers
            service_time: 4 min
            payload: {event_type: order_packed}

        egress:
          - type: Console
            config: {format: json}

        run:
          # A duration, such as 1 week, or a number of seconds
          until: 1 hour
        ```

    === "Builder"

        ```python title="docs/snippets/full/run-length/run_length.py"
        """The end and the warm-up of a run: records and statistics of an hour, without its first
        10 minutes. Run it with: python run_length.py
        """

        from desflow import ConsoleEgress, SimulationContext

        app = SimulationContext(
            sim_id="Shop",
            factor=0,
            random_seed=42,
            # Records and statistics start after the first 10 minutes; 0 keeps everything
            warmup="10 min",
        )
        app.add_resource("packers", current_cap=1)
        app.add_arrival("orders", dist="exponential", mean="5 min", spawn="pack_order")


        @app.task(resource_id="packers", service_time="4 min")
        def pack_order(task_id):
            return {"event_type": "order_packed"}


        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="1 hour")  # a number is seconds
        ```

    === "Low-level"

        ```python title="docs/snippets/full/run-length/run_length_low_level.py"
        """The end and the warm-up of a run: the records of an hour, without its first 10 minutes.

        Run it with: python run_length_low_level.py
        """

        import itertools

        import simpy

        from desflow import (
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            Sampler,
            SimParameter,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", mean=300)},
        )


        def orders(env, sampler, packers):
            gap = env.registry.get_config("Shop.arrival.orders")
            for number in itertools.count(1):
                yield env.timeout(sampler.sample(gap))
                env.process(pack_order(env, packers, f"orders-{number}"))


        def pack_order(env, packers, key):
            with packers.request() as request:
                yield request
                yield env.timeout(240)
            env.publish_event(key, {"event_type": "order_packed"}, task="pack_order")


        env = DynamicRealtimeEnvironment(factor=0)
        env.registry.register_sim_parameter(PARAMS)
        # The sinks leave out the records of the first 10 minutes
        env.setup_egress([ConsoleEgress(format="json")], warmup=600)
        env.process(orders(env, Sampler(seed=42), simpy.Resource(env, capacity=1)))
        try:
            env.run(until=3600)  # an hour; seconds only, as SimPy's run takes them
        finally:
            env.teardown()
        ```

??? example "Initial Time"

    === "YAML"

        ```yaml title="docs/snippets/yaml/initial_time.yaml"
        # The initial time of the Time and Pacing page: the clock starts at 8 hours.
        # Run it with: desflow run initial_time.yaml
        simulation:
          sim_id: Shop
          factor: 0
          # The clock starts at 8 h, so the first order at 8 h 10 min is at sim_ts 29400
          initial_time: 8 h

        egress:
          - {type: Console}

        arrivals:
          orders: {dist: constant, value: 10 min, spawn: take_order}

        tasks:
          take_order:
            payload: {event_type: order_taken}

        run:
          # A run of 8 h ends at 16 h on the clock: until is the clock reading, not a length
          until: 16 h
        ```

    === "Builder"

        ```python title="docs/snippets/full/run-length/initial_time.py"
        """A clock that starts at 8 hours. The builder form of initial_time.yaml.

        Run it with: python initial_time.py
        """

        from desflow import ConsoleEgress, SimulationContext

        # The clock starts at 8 h, so the first order at 8 h 10 min is at sim_ts 29400
        app = SimulationContext(sim_id="Shop", factor=0, initial_time="8 h")
        app.add_arrival("orders", gap="10 min", spawn="take_order")


        @app.task()
        def take_order(task_id):
            return {"event_type": "order_taken"}


        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="16 h")  # until is the time on the clock, not a length
        ```

    === "Low-level"

        ```python title="docs/snippets/full/run-length/initial_time_low_level.py"
        """A clock that starts at 8 hours. The low-level form of initial_time.yaml.

        Run it with: python initial_time_low_level.py
        """

        import itertools

        from desflow import ConsoleEgress, DynamicRealtimeEnvironment


        def orders(env):
            for number in itertools.count(1):
                yield env.timeout(600)
                env.publish_event(f"orders-{number}", {"event_type": "order_taken"})


        # The clock starts at 8 hours, in seconds, as in SimPy's Environment(initial_time=)
        env = DynamicRealtimeEnvironment(factor=0, initial_time=8 * 3600)
        env.setup_egress([ConsoleEgress(format="json")])
        env.process(orders(env))
        env.run(until=16 * 3600)  # until is the time on the clock, not a length
        env.teardown()
        ```

??? example "Set Up Before the Run"

    === "YAML"

        ```yaml title="docs/snippets/yaml/run_before.yaml"
        # The Run Length guide: a setup function called once, when the run starts. Needs
        # run_before_logic.py beside it. Run it with: desflow run run_before.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        resources:
          packers: {current_cap: 1, max_cap: 1}

        services:
          packing: {dist: constant, value: 1.5}

        arrivals:
          orders: {dist: exponential, rate: 0.5, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload: {event_type: order_packed}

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

        The builder has no `run.before`. Call your function in the script, before `run()`.

    === "Low-level"

        The low-level API has no `run.before`. Call your function in the script, before `env.run()`.

??? example "Order at One Instant"

    === "YAML"

        A blueprint has no way to schedule a bare event, so there is no file.

    === "Builder"

        The builder schedules no bare event, so there is no file.

    === "Low-level"

        ```python title="docs/snippets/full/run-length/same_time.py"
        """The order of events that are due at the same time.

        Run it with: python same_time.py
        """

        from desflow import DynamicRealtimeEnvironment

        env = DynamicRealtimeEnvironment(factor=0)
        packed = []


        def pack(name, seconds):
            yield env.timeout(seconds)
            packed.append(name)


        env.process(pack("first", 5))
        env.process(pack("second", 5))  # due at the same time: runs after "first"
        env.process(pack("at the end", 10))
        env.run(until=10)
        print(packed)  # ['first', 'second']: nothing due at 10 runs
        env.teardown()
        ```

??? example "Drain, and Example: End Conditions"

    === "YAML"

        ```yaml title="examples/yaml/end_conditions.yaml"
        # End conditions: a drain after closing time, and a stop when the boxes run out, in
        # YAML.
        #
        # The YAML version of end_conditions_example.py, which --api builder downloads. Orders
        # arrive until the shop closes at 120 seconds; then the run drains, packing the orders
        # already in the shop for at most 60 seconds more. Each order takes a box, and the run
        # stops at once if the boxes run out first. The statistics count the orders that
        # started, finished and are still in the shop.
        #
        # Needs no containers. Runs unpaced and ends on its own.
        # Run it from its folder with: desflow run end_conditions.yaml

        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        resources:
          packers: {current_cap: 1, max_cap: 4}

        containers:
          boxes: {current_cap: 100, max_cap: 100, level: 60}

        services:
          packing: {dist: triangular, low: 1 s, mode: 2 s, high: 4 s}

        arrivals:
          orders: {dist: exponential, rate: 0.45, spawn: pack}

        tasks:
          pack:
            service: packing
            resource: packers
            get: {container: boxes, amount: 1}
            payload: {event_type: order_packed}

        # Every 30 seconds and at the end: flows.orders.started, finished and in_system.
        stats: {level: basic, interval: 30}

        run:
          # No new orders after closing time.
          until: 120
          # Then pack the orders in the shop, for at most 60 seconds.
          drain: {limit: 60}
          # Stop at once when the last box is taken.
          stop: {condition: level.boxes == 0}
        ```

    === "Builder"

        ```python title="examples/builder/end_conditions_example.py"
        """End conditions: a drain after closing time, and a stop when the boxes run out, builder API.

        Orders arrive until the shop closes at 120 seconds; then the run drains, packing the
        orders already in the shop for at most 60 seconds more. Each order takes a box, and
        the run stops at once if the boxes run out first. The statistics count the orders
        that started, finished and are still in the shop.

        Needs no containers. Runs unpaced and ends on its own.
        """

        import logging

        from desflow import ConsoleEgress, Drain, SimulationContext, Stop, Transfer

        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
            datefmt="%H:%M:%S",
        )

        app = (
            SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            .add_egress(ConsoleEgress())
            .add_resource("packers", current_cap=1, max_cap=4)
            .add_container("boxes", current_cap=100, max_cap=100, level=60)
            .add_service("packing", dist="triangular", low=1, mode=2, high=4)
            .add_arrival("orders", dist="exponential", rate=0.45)
            # Every 30 seconds and at the end: flows.orders.started, finished and in_system
            .with_stats("basic", interval=30.0)
        )


        @app.task(
            service_id="packing",
            resource_id="packers",
            get=Transfer(container="boxes", amount=1),
        )
        def pack(task_id, context):
            return {"event_type": "order_packed"}


        @app.arrival_loop("orders")
        def order_loop(context):
            while True:
                entity = yield context.wait_for_arrival("orders")
                context.spawn(pack(context.next_instance("pack"), context, entity=entity))


        def run():
            app.run(
                # No new orders after closing time
                until=120,
                # Then pack the orders in the shop, for at most 60 seconds
                drain=Drain(limit=60),
                # Stop at once when the last box is taken
                stop=Stop(condition="level.boxes == 0"),
            )


        if __name__ == "__main__":
            run()
        ```

    === "Low-level"

        ```python title="examples/low-level/end_conditions_example.py"
        """End conditions: a drain after closing time, and a stop when the boxes run out, low-level API.

        The low-level version of `builder/end_conditions_example.py`. Orders arrive until the
        shop closes at 120 seconds; then the source process is interrupted and the run goes
        on until every order in the shop is packed, for at most 60 seconds more. Each order
        takes a box, and the run stops at once if the boxes run out first.

        Needs no containers. Runs unpaced and ends on its own.
        """

        import itertools
        import logging

        import simpy

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            ContainerConfig,
            DistributionConfig,
            DynamicContainer,
            DynamicRealtimeEnvironment,
            DynamicResource,
            Sampler,
            SimParameter,
        )

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.45)},
            service={
                "packing": DistributionConfig(dist="triangular", low=1, mode=2, high=4),
            },
            resources={"packers": CapacityConfig(current_cap=1, max_cap=4)},
            containers={"boxes": ContainerConfig(current_cap=100, max_cap=100, level=60)},
        )


        def pack(env, sampler, shop, key, task_id):
            path_id = "Shop.service.packing"

            def publish(value):
                env.publish_event(key, value, task="pack", instance=task_id)

            env.stats.flow_started("orders")
            publish(
                {"path_id": path_id, "sim_id": "Shop", "service": "packing", "status": "queued"}
            )
            env.stats.task_queued("pack", task_id)
            with shop["packers"].request() as req:
                yield req
                yield shop["boxes"].get(1)
                publish(
                    {
                        "path_id": path_id,
                        "sim_id": "Shop",
                        "service": "packing",
                        "status": "started",
                    }
                )
                env.stats.task_started("pack", task_id)
                yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
                publish({"event_type": "order_packed"})
                env.stats.task_finished("pack", task_id)
            env.stats.flow_finished("orders")


        def order_generator(env, sampler, shop):
            gap = env.registry.get_config("Shop.arrival.orders")
            try:
                for number in itertools.count(1):
                    yield env.timeout(sampler.sample(gap))
                    process = env.process(
                        pack(env, sampler, shop, f"orders-{number}", number - 1)
                    )
                    shop["orders"].append(process)
            except simpy.Interrupt:
                pass  # closing time: no new orders


        def build(env):
            return {
                "packers": DynamicResource(env, "Shop", "packers"),
                "boxes": DynamicContainer(env, "Shop", "boxes"),
                "orders": [],
            }


        def processes(env, sampler, shop):
            shop["source"] = order_generator(env, sampler, shop)
            return [shop["source"]]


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


        def run():
            env = DynamicRealtimeEnvironment(factor=0)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress([ConsoleEgress()])
            # Every 30 seconds and at the end: flows.orders.started, finished and in_system
            env.setup_stats("Shop", "basic", interval=30.0)
            sampler = Sampler(seed=42)
            shop = build(env)
            source = env.process(processes(env, sampler, shop)[0])
            try:
                run_to_end(env, shop, source)
            finally:
                env.teardown()


        if __name__ == "__main__":
            run()
        ```
