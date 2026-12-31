# Built-in Statistics

A run can measure its waits, its queues, its counts and the use of its resources with no code. The statistics are off by default.

---

## Choose a Level

Each level includes those before it:

| Level | Measures | Statistics |
|---|---|---|
| `none` | nothing. This is the default | |
| `minimal` | the current state | `in_use`, `queue_length`, `utilization`, `capacity`, `level`, `in_progress` and the like |
| `basic` | counts and averages over time | `finished`, `started`, `in_system`, `failed`, `reneged` and averages over time such as `utilization_avg` |
| `typical` | waits and service times | `wait_mean`, `wait_max`, `service_mean`, `service_max` |
| `all` | percentiles | `wait_p50`, `wait_p95`, `wait_p99`, and the same for `service` |

=== "YAML"

    ```yaml title="docs/snippets/full/statistics/levels.yaml:levels"
    # none (the default), minimal, basic, typical or all, each adding to the one before;
    # published every interval of simulation time and once at the end
    stats: {level: typical, interval: 1 min}
    ```

    `stats: typical` is the short form, with the 10-second interval. The interval takes seconds or a duration.

=== "Builder"

    ```python title="docs/snippets/full/statistics/levels.py:levels"
    # none (the default), minimal, basic, typical or all, each adding to the one before;
    # published every interval of simulation seconds and once at the end
    app.with_stats("typical", interval=60)
    ```

=== "Low-level"

    ```python title="docs/snippets/full/statistics/levels_low_level.py:levels"
    env.setup_stats("Shop", "typical", interval=60)  # before or after the resources
    ```

    Resources, stores and containers add themselves to `env.stats` when they are built. Tasks are your own processes, so each reports its steps:

    ```python title="docs/snippets/full/statistics/levels_low_level.py:report"
    # A low-level task reports its own steps to the statistics
    env.stats.task_queued("pack_order", task_id)
    with packers.request() as request:
        yield request
        env.stats.task_started("pack_order", task_id)
        yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
    env.stats.task_finished("pack_order", task_id)
    env.stats.flow_finished("orders")  # the order leaves the shop
    ```

**Closed hours count.** `utilization_avg` is an average over the whole run, nights included. A team that is busy all day, from 9 to 17, shows 33%.

**Choice of the level:** `typical` is enough for most studies. `all` remembers every single wait, so do not use it for a generator that runs for days. [Speed Figures](../../reference/performance/speed-figures.md#cost-of-the-statistics) shows what each level costs.

The values are published every 10 simulated seconds, or as often as `interval` says, and once more at the end. [Statistic Definitions](statistic-definitions.md) lists every name and says what it counts.

---

## Names of the Statistics

A name says where the value comes from: `Shop.stats.tasks.pack_order.wait_mean` is the mean wait at the task `pack_order`. The pattern is `<sim_id>.stats.<kind>.<name>.<statistic>`.

The kinds are `resources`, `units`, `stores`, `containers`, `tasks` and `flows`. A flow is everything that one arrival started, so `Shop.stats.flows.orders.finished` counts the orders that are done.

These are the last values of a run of two minutes:

<!-- records: statistics-final -->
```text
[TEL] {'sim_ts': 120.0, 'timestamp': '...', 'path_id': 'Shop.stats.resources.packers.capacity', 'value': 2}
[TEL] {'sim_ts': 120.0, 'timestamp': '...', 'path_id': 'Shop.stats.resources.packers.in_use', 'value': 2}
[TEL] {'sim_ts': 120.0, 'timestamp': '...', 'path_id': 'Shop.stats.resources.packers.queue_length', 'value': 1}
[TEL] {'sim_ts': 120.0, 'timestamp': '...', 'path_id': 'Shop.stats.resources.packers.utilization', 'value': 100.0}
[TEL] {'sim_ts': 120.0, 'timestamp': '...', 'path_id': 'Shop.stats.resources.packers.utilization_avg', 'value': 60.18894483201572}
[TEL] {'sim_ts': 120.0, 'timestamp': '...', 'path_id': 'Shop.stats.resources.packers.queue_length_avg', 'value': 0.2614487300647045}
[TEL] {'sim_ts': 120.0, 'timestamp': '...', 'path_id': 'Shop.stats.tasks.pack_order.in_progress', 'value': 3}
[TEL] {'sim_ts': 120.0, 'timestamp': '...', 'path_id': 'Shop.stats.tasks.pack_order.finished', 'value': 53}
[TEL] {'sim_ts': 120.0, 'timestamp': '...', 'path_id': 'Shop.stats.tasks.pack_order.wait_mean', 'value': 0.5197319258327968}
[TEL] {'sim_ts': 120.0, 'timestamp': '...', 'path_id': 'Shop.stats.tasks.pack_order.wait_max', 'value': 3.499903738251632}
[TEL] {'sim_ts': 120.0, 'timestamp': '...', 'path_id': 'Shop.stats.tasks.pack_order.service_mean', 'value': 2.649184782997398}
[TEL] {'sim_ts': 120.0, 'timestamp': '...', 'path_id': 'Shop.stats.tasks.pack_order.service_max', 'value': 7.591874747378057}
[TEL] {'sim_ts': 120.0, 'timestamp': '...', 'path_id': 'Shop.stats.flows.orders.finished', 'value': 53}
[TEL] {'sim_ts': 120.0, 'timestamp': '...', 'path_id': 'Shop.stats.flows.orders.started', 'value': 56}
[TEL] {'sim_ts': 120.0, 'timestamp': '...', 'path_id': 'Shop.stats.flows.orders.in_system', 'value': 3}
```

The packers were busy 60% of the time, and an order waited half a second on average, but one waited 3.5 seconds. At the end both packers were busy and one order waited. To read the values from a program:

=== "YAML"

    `desflow run --stdout` prints the same values as telemetry records, as above.

=== "Builder"

    ```python title="docs/snippets/full/statistics/levels.py:read"
    # Every statistic, by its name, during or after the run
    readings = app.env.stats.readings()
    print(readings["Shop.stats.resources.packers.utilization_avg"])
    ```

=== "Low-level"

    ```python title="docs/snippets/full/statistics/levels_low_level.py:read"
    # Every statistic the level publishes, by its published name
    readings = app.env.stats.readings()
    print(f"mean wait {readings['Shop.stats.tasks.pack_order.wait_mean']:.2f} s")
    ```

**One run is one sample.** Another seed gives other numbers. Before you decide anything, repeat the run: [Number of Runs and Warm-up](../repeat-the-run/number-of-runs-and-warm-up.md).

---

## Time in the System

The time that an order spends in the shop, from its arrival to the end of its last task, needs one task that waits for all the others. Its mean wait is then the mean time in the system:

=== "YAML"

    ```yaml title="docs/snippets/full/statistics/time_in_system.yaml:visit"
    arrivals:
      orders: {dist: exponential, rate: 0.6, spawn: visit}

    tasks:
      # Starts the first task, and waits until the order has finished its last one
      visit:
        wait:
          all:
            done: {task: pack_order}
        payload: null  # publishes no record of its own
    ```

    ```bash
    desflow run time_in_system.yaml --replications 10 --measure tasks.visit.wait_mean
    ```

=== "Builder"

    ```python title="docs/snippets/full/statistics/time_in_system.py:visit"
    app.add_arrival("orders", dist="exponential", rate=0.6, spawn="visit")


    # Starts the first task, and waits until the order has finished its last one
    @app.task(wait=Wait(all={"done": Wait(task="pack_order")}))
    def visit(task_id):
        return None  # publishes no record of its own
    ```

    ```bash
    desflow run time_in_system.py --until 1h --replications 10 --measure tasks.visit.wait_mean
    ```

=== "Low-level"

    ```python title="docs/snippets/full/statistics/time_in_system_low_level.py:visit"
    def visit(env, key, task_id):
        # The wait of the task "visit" is the whole time from arrival to last step
        env.stats.task_queued("visit", task_id)
        with packers.request() as request:
            yield request
            packing = env.registry.get_config("Shop.service.packing")
            yield env.timeout(sampler.sample(packing))
        env.publish_event(key, {"event_type": "order_packed"})
        yield env.timeout(1)  # the label
        env.publish_event(key, {"event_type": "order_labelled"})
        env.stats.task_started("visit", task_id)
        env.stats.task_finished("visit", task_id)
    ```

    ```bash
    desflow run time_in_system_low_level.py --until 1h --replications 10 --measure tasks.visit.wait_mean
    ```

```text
measure                   n          mean    half-width (95%)
tasks.visit.wait_mean    10         11.24               1.078
```

An order spends 11.24 seconds in the shop on average. With a `queue_limit` or `patience`, an order that leaves early counts too, with its short time, so the mean is lower than that of the served orders.

For a run that you have already, [Analyse the Event Log](analyse-the-event-log.md) works the time out from the records.

---

## Custom Readings

A reading of your own is an expression. It is published every `interval` as `<sim_id>.<name>`:

=== "YAML"

    ```yaml title="docs/snippets/full/statistics/own_readings.yaml:readings"
    telemetry:
      # Readings of your own: two expressions, evaluated every 30 seconds
      - interval: 30
        readings:
          waiting_per_packer: "queue.packers /
            max(registry['Shop.resources.packers.current_cap'], 1)"
          arrival_rate: "registry['Shop.arrival.orders.rate']"
    ```

=== "Builder"

    ```python title="docs/snippets/full/statistics/own_readings.py:readings"
    # Readings of your own: two expressions, evaluated every 30 seconds
    app.add_readings(
        30,
        {
            "waiting_per_packer": "queue.packers / max(registry['Shop.resources.packers.current_cap'], 1)",
            "arrival_rate": "registry['Shop.arrival.orders.rate']",
        },
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/full/statistics/own_readings_low_level.py:readings"
    def packers_report(env):
        """Orders waiting per packer, and the live arrival rate, every 30 seconds."""
        while True:
            waiting = len(packers.queue) / max(packers.capacity, 1)
            env.publish_telemetry("Shop.waiting_per_packer", waiting)
            rate = env.registry.get("Shop.arrival.orders.rate").value
            env.publish_telemetry("Shop.arrival_rate", rate)
            yield env.timeout(30)
    ```

An expression can use the queues, the levels, the parameters and the time `t`. It knows nothing about a single order.

If an expression is not enough, write a function:

=== "YAML"

    ```yaml title="docs/snippets/full/statistics/levels.yaml:custom"
    telemetry:
      # Readings of your own: called as packers_report(context) every 30 seconds
      - {interval: 30, function: !python shop_logic.packers_report}
    ```

    The function is in `shop_logic.py`, beside the blueprint:

    ```python title="docs/snippets/full/statistics/shop_logic.py:packers-report"
    def packers_report(context):
        """A custom reading: orders waiting per packer, and the live arrival rate."""
        packers = context.get_resource("packers")
        waiting = len(packers.queue)
        context.publish("waiting_per_packer", waiting / max(packers.capacity, 1))
        rate = context.env.registry.get(f"{context.sim_id}.arrival.orders.rate").value
        context.publish("arrival_rate", rate)  # as Shop.arrival_rate
    ```

=== "Builder"

    ```python title="docs/snippets/full/statistics/levels.py:custom"
    @app.telemetry_loop(interval=30.0)
    def packers_report(context: SimulationContext):
        """Readings of your own: orders waiting per packer, and the live arrival rate."""
        packers = context.get_resource("packers")
        waiting = len(packers.queue)
        context.publish("waiting_per_packer", waiting / max(packers.capacity, 1))
        rate = context.env.registry.get("Shop.arrival.orders.rate").value
        context.publish("arrival_rate", rate)  # as Shop.arrival_rate
    ```

=== "Low-level"

    ```python title="docs/snippets/full/statistics/levels_low_level.py:custom"
    def packers_report(env):
        """Orders waiting per packer, and the live arrival rate, every 30 seconds."""
        while True:
            waiting = len(packers.queue) / max(packers.capacity, 1)
            env.publish_telemetry("Shop.waiting_per_packer", waiting)
            rate = env.registry.get("Shop.arrival.orders.rate").value
            env.publish_telemetry("Shop.arrival_rate", rate)
            yield env.timeout(30)
    ```

---

## Publish at Each Change

Every 10 seconds may be too coarse: a queue can grow and vanish in between. With `on_change`, a resource also reports right after each request and each release:

=== "YAML"

    ```yaml title="docs/snippets/full/statistics/own_readings.yaml:on-change"
    # The readings of level minimal, and one more set after each request and release
    stats: {level: minimal, on_change: true}
    ```

=== "Builder"

    ```python title="docs/snippets/full/statistics/own_readings.py:on-change"
    # The readings of level minimal, and one more set after each request and release
    app.with_stats("minimal", on_change=True)
    ```

=== "Low-level"

    ```python title="docs/snippets/full/statistics/own_readings_low_level.py:on-change"
    env.stats.on_change = True  # a reading after each request and release
    ```

---

## Trace the Events

`trace` publishes one record for every single event, to find out why something happens, and only a sink with `when: trace` gets them:

=== "YAML"

    ```yaml title="docs/snippets/full/statistics/event_trace.yaml:trace"
    egress:
      # Only a sink with when: trace receives the trace records
      - {type: Console, when: trace}

    # With only trace set, the level is none
    stats: {trace: true}
    ```

=== "Builder"

    ```python title="docs/snippets/full/statistics/event_trace.py:trace"
    # Only a sink with when="trace" receives the trace records
    app.add_egress(ConsoleEgress(format="json"), when="trace")
    app.with_stats("none", trace=True)
    ```

=== "Low-level"

    ```python title="docs/snippets/full/statistics/event_trace_low_level.py:trace"
    # Only a sink with when="trace" receives the trace records
    app.add_egress(ConsoleEgress(format="json"), when="trace")
    app.with_stats("none", trace=True)
    ```

[Record Format](../../generate-and-send-data/write-records-out/record-format.md) shows such a record.

To print each step of a run while you look for an error in Python, use [Print Each Step](../../build-a-model/time-and-run-control/drive-a-run-from-python.md#print-each-step).

---

## Example: Measuring a Run

The packers are measured every 5 minutes, after a warm-up of 3 minutes. Then packing slows down, and a second sink gets a record that says so. It needs no other service and ends on its own. [Measuring a Run](../../learn/first-model/measuring-a-run.md) in the tutorial explains it.

=== "YAML"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get measuring --api yaml
        cd measuring/yaml

        # 3. Run it
        desflow run measuring.yaml
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get measuring --api yaml
        cd measuring/yaml

        # 3. Run it
        desflow run measuring.yaml
        ```

    ```yaml title="examples/yaml/measuring.yaml:measure"
    # Every level: readings, counts and time averages, mean and maximum wait and service,
    # and their 50th, 95th and 99th percentiles, such as Shop.stats.tasks.pack.wait_p95.
    stats: {level: all, interval: 5 min}

    scenario:
      # Packing slows from 4 to 4.8 seconds on average. The record is the ground truth.
      - at: 12 min
        path: Shop.service.packing.scale
        value: 1.2
        record: {fault: slow_packing, cause: new packing material}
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
        desflow examples get measuring --api builder
        cd measuring/builder

        # 3. Run it
        uv run --no-project --with desflow measuring_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get measuring --api builder
        cd measuring/builder

        # 3. Run it
        python measuring_example.py
        ```

    ```python title="examples/builder/measuring_example.py:fault"
    def slow_packing(context):
        """Packing slows from 4 to 4.8 seconds on average at 12 minutes, with its label."""
        yield context.env.timeout(720)
        path = "Shop.service.packing.scale"
        registry = context.env.registry
        old = registry.get(path).value
        registry.update(path, 1.2)
        context.env.publish_label(
            {"fault": "slow_packing", "cause": "new packing material"},
            path=path,
            old=old,
            new=registry.get(path).value,
        )


    app.add_process(slow_packing)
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
        desflow examples get measuring --api low-level
        cd measuring/low-level

        # 3. Run it
        uv run --no-project --with desflow measuring_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get measuring --api low-level
        cd measuring/low-level

        # 3. Run it
        python measuring_example.py
        ```

    ```python title="examples/low-level/measuring_example.py:measure"
    # Every level, published every 5 minutes, such as Shop.stats.tasks.pack.wait_p95
    env.setup_stats("Shop", "all", interval=300)
    # The second sink receives the ground-truth records, and nothing else
    env.setup_egress(
        [ConsoleEgress(), ConsoleEgress()], labels=[False, True], warmup=WARMUP
    )
    ```

    The whole file is in [Full Files](#full-files).

---

## Full Files

??? example "Choose a Level"

    === "YAML"

        ```yaml title="docs/snippets/full/statistics/levels.yaml"
        # Statistics of level typical every minute, and a function that publishes two readings
        # of its own every 30 seconds. The function is in shop_logic.py, in the same folder.
        # Run it with: desflow run levels.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        resources:
          packers: {current_cap: 2, max_cap: 5}

        services:
          packing: {dist: gamma, shape: 4, scale: 0.75 s}

        arrivals:
          orders: {dist: exponential, rate: 0.6, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload: {event_type: order_packed}

        # none (the default), minimal, basic, typical or all, each adding to the one before;
        # published every interval of simulation time and once at the end
        stats: {level: typical, interval: 1 min}

        telemetry:
          # Readings of your own: called as packers_report(context) every 30 seconds
          - {interval: 30, function: !python shop_logic.packers_report}

        run: {until: 2 min}
        ```

        ```python title="docs/snippets/full/statistics/shop_logic.py"
        """The function that levels.yaml names. Keep the two files in one folder."""


        def packers_report(context):
            """A custom reading: orders waiting per packer, and the live arrival rate."""
            packers = context.get_resource("packers")
            waiting = len(packers.queue)
            context.publish("waiting_per_packer", waiting / max(packers.capacity, 1))
            rate = context.env.registry.get(f"{context.sim_id}.arrival.orders.rate").value
            context.publish("arrival_rate", rate)  # as Shop.arrival_rate


        ```

    === "Builder"

        ```python title="docs/snippets/full/statistics/levels.py"
        """Statistics of level typical every minute, and a function that publishes two readings of
        its own every 30 seconds.

        Run it with: python levels.py
        """

        from desflow import ConsoleEgress, SimulationContext

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_resource("packers", current_cap=2, max_cap=5)
        app.add_service("packing", dist="gamma", shape=4, scale=0.75)
        # An order every 1.67 s on average (rate 0.6)
        app.add_arrival("orders", dist="exponential", rate=0.6, spawn="pack_order")


        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id):
            return {"event_type": "order_packed"}


        # none (the default), minimal, basic, typical or all, each adding to the one before;
        # published every interval of simulation seconds and once at the end
        app.with_stats("typical", interval=60)


        @app.telemetry_loop(interval=30.0)
        def packers_report(context: SimulationContext):
            """Readings of your own: orders waiting per packer, and the live arrival rate."""
            packers = context.get_resource("packers")
            waiting = len(packers.queue)
            context.publish("waiting_per_packer", waiting / max(packers.capacity, 1))
            rate = context.env.registry.get("Shop.arrival.orders.rate").value
            context.publish("arrival_rate", rate)  # as Shop.arrival_rate


        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="2 min")
            # Every statistic, by its name, during or after the run
            readings = app.env.stats.readings()
            print(readings["Shop.stats.resources.packers.utilization_avg"])
        ```

    === "Low-level"

        ```python title="docs/snippets/full/statistics/levels_low_level.py"
        """Statistics of level typical every minute, and a process that publishes two readings of
        its own every 30 seconds.

        Run it with: python levels_low_level.py
        """

        import itertools

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicResource,
            SimParameter,
            SimulationContext,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            # An order every 1.67 s on average (rate 0.6)
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.6)},
            service={"packing": DistributionConfig(dist="gamma", shape=4, scale=0.75)},
            resources={"packers": CapacityConfig(current_cap=2, max_cap=5)},
        )


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its processes."""
            env.registry.register_sim_parameter(PARAMS)
            env.setup_stats("Shop", "typical", interval=60)  # before or after the resources
            packers = DynamicResource(env, "Shop", "packers")  # adds itself to env.stats

            def pack_order(env, key, task_id):
                path_id = "Shop.service.packing"
                # A low-level task reports its own steps to the statistics
                env.stats.task_queued("pack_order", task_id)
                with packers.request() as request:
                    yield request
                    env.stats.task_started("pack_order", task_id)
                    yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
                env.stats.task_finished("pack_order", task_id)
                env.stats.flow_finished("orders")  # the order leaves the shop
                env.publish_event(key, {"event_type": "order_packed"})

            def orders(env):
                gap = env.registry.get_config("Shop.arrival.orders")
                for task_id in itertools.count():
                    yield env.timeout(sampler.sample(gap))
                    env.stats.flow_started("orders")  # the order enters the shop
                    env.process(pack_order(env, f"orders-{task_id + 1}", task_id))

            def packers_report(env):
                """Orders waiting per packer, and the live arrival rate, every 30 seconds."""
                while True:
                    waiting = len(packers.queue) / max(packers.capacity, 1)
                    env.publish_telemetry("Shop.waiting_per_packer", waiting)
                    rate = env.registry.get("Shop.arrival.orders.rate").value
                    env.publish_telemetry("Shop.arrival_rate", rate)
                    yield env.timeout(30)


            return [env.process(orders(env)), env.process(packers_report(env))]


        # The desflow commands read this context
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="2 min")
            # Every statistic the level publishes, by its published name
            readings = app.env.stats.readings()
            print(f"mean wait {readings['Shop.stats.tasks.pack_order.wait_mean']:.2f} s")
        ```

??? example "Custom Readings"

    === "YAML"

        ```yaml title="docs/snippets/full/statistics/own_readings.yaml"
        # Readings of your own as expressions, and a reading at each change of a resource.
        # Run it with: desflow run own_readings.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        resources:
          packers: {current_cap: 2, max_cap: 5}

        services:
          packing: {dist: gamma, shape: 4, scale: 0.75 s}

        arrivals:
          orders: {dist: exponential, rate: 0.6, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload: {event_type: order_packed}

        # The readings of level minimal, and one more set after each request and release
        stats: {level: minimal, on_change: true}

        telemetry:
          # Readings of your own: two expressions, evaluated every 30 seconds
          - interval: 30
            readings:
              waiting_per_packer: "queue.packers /
                max(registry['Shop.resources.packers.current_cap'], 1)"
              arrival_rate: "registry['Shop.arrival.orders.rate']"

        run: {until: 2 min}
        ```

    === "Builder"

        ```python title="docs/snippets/full/statistics/own_readings.py"
        """Readings of your own as expressions, and a reading at each change of a resource.

        Run it with: python own_readings.py
        """

        from desflow import ConsoleEgress, SimulationContext

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_resource("packers", current_cap=2, max_cap=5)
        app.add_service("packing", dist="gamma", shape=4, scale=0.75)
        # An order every 1.67 s on average (rate 0.6)
        app.add_arrival("orders", dist="exponential", rate=0.6, spawn="pack_order")


        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id):
            return {"event_type": "order_packed"}


        # The readings of level minimal, and one more set after each request and release
        app.with_stats("minimal", on_change=True)
        # Readings of your own: two expressions, evaluated every 30 seconds
        app.add_readings(
            30,
            {
                "waiting_per_packer": "queue.packers / max(registry['Shop.resources.packers.current_cap'], 1)",
                "arrival_rate": "registry['Shop.arrival.orders.rate']",
            },
        )

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="2 min")
        ```

    === "Low-level"

        ```python title="docs/snippets/full/statistics/own_readings_low_level.py"
        """Readings of your own from a process, and a reading at each change of a resource.

        Run it with: python own_readings_low_level.py
        """

        import itertools

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicResource,
            SimParameter,
            SimulationContext,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            # An order every 1.67 s on average (rate 0.6)
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.6)},
            service={"packing": DistributionConfig(dist="gamma", shape=4, scale=0.75)},
            resources={"packers": CapacityConfig(current_cap=2, max_cap=5)},
        )


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its processes."""
            env.registry.register_sim_parameter(PARAMS)
            env.setup_stats("Shop", "minimal")
            env.stats.on_change = True  # a reading after each request and release
            packers = DynamicResource(env, "Shop", "packers")

            def pack_order(env, key):
                with packers.request() as request:
                    yield request
                    time = env.registry.get_config("Shop.service.packing")
                    yield env.timeout(sampler.sample(time))
                env.publish_event(key, {"event_type": "order_packed"})

            def orders(env):
                gap = env.registry.get_config("Shop.arrival.orders")
                for number in itertools.count(1):
                    yield env.timeout(sampler.sample(gap))
                    env.process(pack_order(env, f"orders-{number}"))

            def packers_report(env):
                """Orders waiting per packer, and the live arrival rate, every 30 seconds."""
                while True:
                    waiting = len(packers.queue) / max(packers.capacity, 1)
                    env.publish_telemetry("Shop.waiting_per_packer", waiting)
                    rate = env.registry.get("Shop.arrival.orders.rate").value
                    env.publish_telemetry("Shop.arrival_rate", rate)
                    yield env.timeout(30)


            return [env.process(orders(env)), env.process(packers_report(env))]


        # The desflow commands read this context
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="2 min")
        ```

??? example "Trace the Events"

    === "YAML"

        ```yaml title="docs/snippets/full/statistics/event_trace.yaml"
        # The event trace: one record for each event the environment processes.
        # Run it with: desflow run event_trace.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          # Only a sink with when: trace receives the trace records
          - {type: Console, when: trace}

        # With only trace set, the level is none
        stats: {trace: true}

        resources:
          packers: {current_cap: 2, max_cap: 5}

        services:
          packing: {dist: gamma, shape: 4, scale: 0.75 s}

        arrivals:
          orders: {dist: exponential, rate: 0.6, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload: {event_type: order_packed}

        run: {until: 10}
        ```

    === "Builder"

        ```python title="docs/snippets/full/statistics/event_trace.py"
        """The event trace: one record for each event the environment processes.

        Run it with: python event_trace.py
        """

        from desflow import ConsoleEgress, SimulationContext

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_resource("packers", current_cap=2, max_cap=5)
        app.add_service("packing", dist="gamma", shape=4, scale=0.75)
        # An order every 1.67 s on average (rate 0.6)
        app.add_arrival("orders", dist="exponential", rate=0.6, spawn="pack_order")


        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id):
            return {"event_type": "order_packed"}


        # Only a sink with when="trace" receives the trace records
        app.add_egress(ConsoleEgress(format="json"), when="trace")
        app.with_stats("none", trace=True)

        if __name__ == "__main__":
            app.run(until=10)
        ```

    === "Low-level"

        ```python title="docs/snippets/full/statistics/event_trace_low_level.py"
        """The event trace: one record for each event the environment processes.

        Run it with: python event_trace_low_level.py
        """

        import itertools

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicResource,
            SimParameter,
            SimulationContext,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            # An order every 1.67 s on average (rate 0.6)
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.6)},
            service={"packing": DistributionConfig(dist="gamma", shape=4, scale=0.75)},
            resources={"packers": CapacityConfig(current_cap=2, max_cap=5)},
        )


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its processes."""
            env.registry.register_sim_parameter(PARAMS)
            packers = DynamicResource(env, "Shop", "packers")

            def pack_order(env, key):
                with packers.request() as request:
                    yield request
                    time = env.registry.get_config("Shop.service.packing")
                    yield env.timeout(sampler.sample(time))
                env.publish_event(key, {"event_type": "order_packed"})

            def orders(env):
                gap = env.registry.get_config("Shop.arrival.orders")
                for number in itertools.count(1):
                    yield env.timeout(sampler.sample(gap))
                    env.process(pack_order(env, f"orders-{number}"))

            return [env.process(orders(env))]


        # The desflow commands read this context
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model)

        # Only a sink with when="trace" receives the trace records
        app.add_egress(ConsoleEgress(format="json"), when="trace")
        app.with_stats("none", trace=True)

        if __name__ == "__main__":
            app.run(until=10)
        ```

??? example "Example: Measuring a Run"

    === "YAML"

        ```yaml title="examples/yaml/measuring.yaml"
        # Measuring a run in YAML: built-in statistics, a warm-up and ground-truth records.
        #
        # The YAML version of measuring_example.py, which --api builder downloads. The shop
        # publishes every statistic of its packers and its pack task every 5 minutes. The first
        # 3 minutes are a warm-up: no sink receives records from them, and the statistics start
        # again when it ends, so they measure the busy shop, not the empty one it started as. At
        # 12 minutes packing slows down, and a ground-truth record says so, on a sink of its
        # own that receives nothing else.
        #
        # Needs no containers. Runs unpaced and ends after 20 simulation minutes.
        # Run it from its folder with: desflow run measuring.yaml

        simulation: {sim_id: Shop, factor: 0, random_seed: 42, warmup: 3 min}

        egress:
          # Events and statistics from the end of the warm-up on.
          - {type: Console}
          # Ground-truth records only, for a scorer that checks what a detector found.
          - {type: Console, when: labels}

        resources:
          packers: {current_cap: 2, max_cap: 4}

        services:
          # A mean of 4 seconds (shape times scale).
          packing: {dist: gamma, shape: 4, scale: 1}

        arrivals:
          orders: {dist: exponential, rate: 0.4, spawn: pack}

        tasks:
          pack:
            service: packing
            resource: packers
            payload: {event_type: order_packed}

        # Every level: readings, counts and time averages, mean and maximum wait and service,
        # and their 50th, 95th and 99th percentiles, such as Shop.stats.tasks.pack.wait_p95.
        stats: {level: all, interval: 5 min}

        scenario:
          # Packing slows from 4 to 4.8 seconds on average. The record is the ground truth.
          - at: 12 min
            path: Shop.service.packing.scale
            value: 1.2
            record: {fault: slow_packing, cause: new packing material}

        run: {until: 20 min}
        ```

    === "Builder"

        ```python title="examples/builder/measuring_example.py"
        """Measuring a run, builder API: built-in statistics, a warm-up and ground truth.

        The shop publishes every statistic of its packers and its pack task every 5 minutes.
        The first 3 minutes are a warm-up: no sink receives records from them, and the
        statistics start again when it ends, so they measure the busy shop, not the empty
        one it started as. At 12 minutes packing slows down, and a ground-truth record says
        so, on a sink of its own that receives nothing else.

        Needs no containers. Runs unpaced and ends after 20 simulation minutes.
        """

        import logging

        from desflow import ConsoleEgress, SimulationContext

        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
            datefmt="%H:%M:%S",
        )

        app = (
            SimulationContext(sim_id="Shop", factor=0, random_seed=42, warmup="3 min")
            # Events and statistics from the end of the warm-up on
            .add_egress(ConsoleEgress())
            # Ground-truth records only, for a scorer that checks what a detector found
            .add_egress(ConsoleEgress(), when="labels")
            .add_resource("packers", current_cap=2, max_cap=4)
            # A mean of 4 seconds (shape times scale)
            .add_service("packing", dist="gamma", shape=4, scale=1)
            .add_arrival("orders", dist="exponential", rate=0.4)
            # Every level, published every 5 minutes, such as Shop.stats.tasks.pack.wait_p95
            .with_stats("all", interval=300)
        )


        @app.task(service_id="packing", resource_id="packers")
        def pack(task_id, context):
            """Packs one order."""
            return {"event_type": "order_packed"}


        @app.arrival_loop("orders")
        def order_loop(context):
            """Spawns a pack task for every order."""
            task_id = 0
            while True:
                entity = yield context.wait_for_arrival("orders")
                context.spawn(pack(task_id, context, entity=entity))
                task_id += 1


        def slow_packing(context):
            """Packing slows from 4 to 4.8 seconds on average at 12 minutes, with its label."""
            yield context.env.timeout(720)
            path = "Shop.service.packing.scale"
            registry = context.env.registry
            old = registry.get(path).value
            registry.update(path, 1.2)
            context.env.publish_label(
                {"fault": "slow_packing", "cause": "new packing material"},
                path=path,
                old=old,
                new=registry.get(path).value,
            )


        app.add_process(slow_packing)


        def run():
            """Runs 20 simulation minutes."""
            app.run(until="20 min")


        if __name__ == "__main__":
            run()
        ```

    === "Low-level"

        ```python title="examples/low-level/measuring_example.py"
        """Measuring a run, low-level API: built-in statistics, a warm-up and ground truth.

        The low-level version of `builder/measuring_example.py`. `env.setup_stats` publishes
        every statistic of the packers and the pack task every 5 minutes. The pack task
        reports when each order is queued, started and finished to `env.stats`, which is
        what the builder's tasks do for you. `setup_egress` ends a 3-minute warm-up: no sink
        receives records from it, and the statistics start again when it ends. At 12
        minutes packing slows down, and `env.publish_label` sends a ground-truth record to
        the labels sink only.

        Needs no containers. Runs unpaced and ends after 20 simulation minutes.
        """

        import logging

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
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
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.4)},
            service={"packing": DistributionConfig(dist="gamma", shape=4, scale=1)},
            resources={"packers": CapacityConfig(current_cap=2, max_cap=4)},
        )
        WARMUP = 180.0  # seconds


        def pack(env, sampler, packers, key, task_id):
            """The task lifecycle, reported to the statistics at each step."""
            path_id = "Shop.service.packing"

            def publish(value):
                env.publish_event(key, value, task="pack", instance=task_id)

            env.stats.flow_started("orders")  # the order enters the shop
            publish(
                {"path_id": path_id, "sim_id": "Shop", "service": "packing", "status": "queued"}
            )
            env.stats.task_queued("pack", task_id)
            with packers.request() as req:
                yield req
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
            # The order leaves the shop: one more finished flow for its arrival
            env.stats.flow_finished("orders")


        def order_generator(env, sampler, packers):
            """Spawns a pack task for every order, keyed orders-1, orders-2 and so on."""
            gap = env.registry.get_config("Shop.arrival.orders")
            task_id = 0
            while True:
                yield env.timeout(sampler.sample(gap))
                env.process(pack(env, sampler, packers, f"orders-{task_id + 1}", task_id))
                task_id += 1


        def slow_packing(env):
            """Packing slows from 4 to 4.8 seconds on average at 12 minutes, with its label."""
            yield env.timeout(720)
            path = "Shop.service.packing.scale"
            old = env.registry.get(path).value
            env.registry.update(path, 1.2)
            env.publish_label(
                {"fault": "slow_packing", "cause": "new packing material"},
                path=path,
                old=old,
                new=env.registry.get(path).value,
            )


        def build(env):
            """Builds the packers."""
            return DynamicResource(env, "Shop", "packers")


        def processes(env, sampler, packers):
            """The orders and the fault."""
            return [order_generator(env, sampler, packers), slow_packing(env)]


        def run():
            env = DynamicRealtimeEnvironment(factor=0)
            env.registry.register_sim_parameter(PARAMS)
            # Every level, published every 5 minutes, such as Shop.stats.tasks.pack.wait_p95
            env.setup_stats("Shop", "all", interval=300)
            # The second sink receives the ground-truth records, and nothing else
            env.setup_egress(
                [ConsoleEgress(), ConsoleEgress()], labels=[False, True], warmup=WARMUP
            )
            sampler = Sampler(seed=42)
            packers = build(env)
            for process in processes(env, sampler, packers):
                env.process(process)
            try:
                env.run(until=1200)
            finally:
                env.teardown()


        if __name__ == "__main__":
            run()
        ```

??? example "Time in the System"

    === "YAML"

        ```yaml title="docs/snippets/full/statistics/time_in_system.yaml"
        # The mean time that an order spends in the shop, from its arrival to its last task.
        # Run it with:
        # desflow run time_in_system.yaml --replications 10 --measure tasks.visit.wait_mean
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        stats: typical

        run: {until: 1 h}

        resources:
          packers: {current_cap: 2, max_cap: 5}

        services:
          packing: {dist: gamma, shape: 4, scale: 0.75}
          labelling: {dist: constant, value: 1 s}

        arrivals:
          orders: {dist: exponential, rate: 0.6, spawn: visit}

        tasks:
          # Starts the first task, and waits until the order has finished its last one
          visit:
            wait:
              all:
                done: {task: pack_order}
            payload: null  # publishes no record of its own
          pack_order:
            service: packing
            resource: packers
            payload: {event_type: order_packed}
            next: label_order
          label_order:
            service: labelling
            payload: {event_type: order_labelled}
        ```

    === "Builder"

        ```python title="docs/snippets/full/statistics/time_in_system.py"
        """The mean time that an order spends in the shop, from its arrival to its last task.

        Run it with: desflow run time_in_system.py --until 1h --replications 10 --measure tasks.visit.wait_mean
        """

        from desflow import SimulationContext, Wait

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.with_stats("typical")
        app.add_resource("packers", current_cap=2, max_cap=5)
        app.add_service("packing", dist="gamma", shape=4, scale=0.75)
        app.add_service("labelling", dist="constant", value=1)

        app.add_arrival("orders", dist="exponential", rate=0.6, spawn="visit")


        # Starts the first task, and waits until the order has finished its last one
        @app.task(wait=Wait(all={"done": Wait(task="pack_order")}))
        def visit(task_id):
            return None  # publishes no record of its own


        @app.task(service_id="packing", resource_id="packers", next="label_order")
        def pack_order(task_id):
            return {"event_type": "order_packed"}


        @app.task(service_id="labelling")
        def label_order(task_id):
            return {"event_type": "order_labelled"}
        ```

    === "Low-level"

        ```python title="docs/snippets/full/statistics/time_in_system_low_level.py"
        """The mean time that an order spends in the shop, from its arrival to its last task.

        Run it with: desflow run time_in_system_low_level.py --until 1h --replications 10 --measure tasks.visit.wait_mean
        """

        import itertools

        from desflow import (
            CapacityConfig,
            DistributionConfig,
            DynamicResource,
            SimParameter,
            SimulationContext,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            # An order every 1.67 s on average (rate 0.6)
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.6)},
            service={"packing": DistributionConfig(dist="gamma", shape=4, scale=0.75)},
            resources={"packers": CapacityConfig(current_cap=2, max_cap=5)},
        )


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its processes."""
            env.registry.register_sim_parameter(PARAMS)
            env.setup_stats("Shop", "typical")
            packers = DynamicResource(env, "Shop", "packers")

            def visit(env, key, task_id):
                # The wait of the task "visit" is the whole time from arrival to last step
                env.stats.task_queued("visit", task_id)
                with packers.request() as request:
                    yield request
                    packing = env.registry.get_config("Shop.service.packing")
                    yield env.timeout(sampler.sample(packing))
                env.publish_event(key, {"event_type": "order_packed"})
                yield env.timeout(1)  # the label
                env.publish_event(key, {"event_type": "order_labelled"})
                env.stats.task_started("visit", task_id)
                env.stats.task_finished("visit", task_id)


            def orders(env):
                gap = env.registry.get_config("Shop.arrival.orders")
                for task_id in itertools.count():
                    yield env.timeout(sampler.sample(gap))
                    env.process(visit(env, f"orders-{task_id + 1}", task_id))

            return env.process(orders(env))


        # The desflow commands read this context
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model)
        ```
