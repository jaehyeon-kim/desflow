# Built-in Statistics

How long did the orders wait? How busy were the packers? You need no code to find out. Switch the statistics on, and the run measures itself.

---

## Choose a Level

Each level answers one more question, and includes those before it:

| Level | It tells you | You get |
|---|---|---|
| `none` | nothing. This is the default | |
| `minimal` | what is going on now | `in_use`, `queue_length`, `utilization`, `capacity`, `level`, `in_progress` and the like |
| `basic` | how much got done | `finished`, `started`, `in_system`, `failed`, `reneged` and averages over time such as `utilization_avg` |
| `typical` | how long it took | `wait_mean`, `wait_max`, `service_mean`, `service_max` |
| `all` | how long the slowest had to wait | `wait_p50`, `wait_p95`, `wait_p99`, and the same for `service` |

=== "YAML"

    ```yaml title="docs/snippets/yaml/statistics.yaml:levels"
    # none (the default), minimal, basic, typical or all, each adding to the one before;
    # published every interval of simulation time and once at the end
    stats: {level: typical, interval: 1 min}
    ```

    `stats: typical` is the short form, with the 10-second interval. The interval takes seconds or a duration.

=== "Builder"

    ```python title="docs/snippets/pages/built_in_statistics.py:builder-levels"
    # none (the default), minimal, basic, typical or all, each adding to the one before;
    # published every interval of simulation seconds and once at the end
    app.with_stats("typical", interval=60)
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/built_in_statistics.py:low-level-levels"
    env.setup_stats("Shop", "typical", interval=60)  # before or after the resources
    ```

    Resources, stores and containers add themselves to `env.stats` when they are built. Tasks are your own processes, so each reports its steps:

    ```python title="docs/snippets/pages/built_in_statistics.py:low-level-report"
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

**Which one?** `typical` is right for most questions. `all` remembers every single wait, so do not use it for a generator that runs for days. `typical` makes a run about 30% slower than no statistics, as [What It Costs](../../simpy/coming-from-simpy.md#what-it-costs) shows.

The values are published every 10 simulated seconds, or as often as `interval` says, and once more at the end. [Statistic Names](../../reference/statistics.md) lists every name.

---

## Read the Names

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

    ```python title="docs/snippets/pages/shop_forms.py:readings"
    # Every statistic, by its name, during or after the run
    readings = app.env.stats.readings()
    print(readings["Shop.stats.resources.packers.utilization_avg"])
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/built_in_statistics.py:low-level-read"
    # Every statistic the level publishes, by its published name
    readings = env.stats.readings()
    print(f"mean wait {readings['Shop.stats.tasks.pack_order.wait_mean']:.2f} s")
    ```

**One run is one sample.** Another seed gives other numbers. Before you decide anything, repeat the run: [Number of Runs and Warm-up](replications.md).

---

## Add Readings of Your Own

The number you need is not there? Write it as an expression, and it is published every `interval` as `<sim_id>.<name>`:

=== "YAML"

    ```yaml title="docs/snippets/yaml/statistics_readings.yaml:readings"
    telemetry:
      # Readings of your own: two expressions, evaluated every 30 seconds
      - interval: 30
        readings:
          waiting_per_packer: "queue.packers /
            max(registry['Shop.resources.packers.current_cap'], 1)"
          arrival_rate: "registry['Shop.arrival.orders.rate']"
    ```

=== "Builder"

    ```python title="docs/snippets/pages/statistics_options.py:readings"
    # Readings of your own: two expressions, evaluated every 30 seconds
    readings.add_readings(
        30,
        {
            "waiting_per_packer": "queue.packers / max(registry['Shop.resources.packers.current_cap'], 1)",
            "arrival_rate": "registry['Shop.arrival.orders.rate']",
        },
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/shop_parts_low_level.py:readings"
    def packers_report(env):
        """Orders waiting per packer, and the live arrival rate, every 30 seconds."""
        while True:
            waiting = len(packers.queue) / max(packers.capacity, 1)
            env.publish_telemetry("Shop.waiting_per_packer", waiting)
            rate = env.registry.get("Shop.arrival.orders.rate").value
            env.publish_telemetry("Shop.arrival_rate", rate)
            yield env.timeout(30)

    env.process(packers_report(env))
    ```

An expression can use the queues, the levels, the parameters and the time `t`. It knows nothing about a single order.

If an expression is not enough, write a function:

=== "YAML"

    ```yaml title="docs/snippets/yaml/statistics.yaml:custom"
    telemetry:
      # Readings of your own: called as packers_report(context) every 30 seconds
      - {interval: 30, function: !python shop_logic.packers_report}
    ```

    The function is in `shop_logic.py`, beside the blueprint:

    ```python title="docs/snippets/yaml/shop_logic.py:packers-report"
    def packers_report(context):
        """A custom reading: orders waiting per packer, and the live arrival rate."""
        packers = context.get_resource("packers")
        waiting = len(packers.queue)
        context.publish("waiting_per_packer", waiting / max(packers.capacity, 1))
        rate = context.env.registry.get(f"{context.sim_id}.arrival.orders.rate").value
        context.publish("arrival_rate", rate)  # as Shop.arrival_rate
    ```

=== "Builder"

    ```python title="docs/snippets/pages/built_in_statistics.py:builder-custom"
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

    ```python title="docs/snippets/pages/shop_parts_low_level.py:readings"
    def packers_report(env):
        """Orders waiting per packer, and the live arrival rate, every 30 seconds."""
        while True:
            waiting = len(packers.queue) / max(packers.capacity, 1)
            env.publish_telemetry("Shop.waiting_per_packer", waiting)
            rate = env.registry.get("Shop.arrival.orders.rate").value
            env.publish_telemetry("Shop.arrival_rate", rate)
            yield env.timeout(30)

    env.process(packers_report(env))
    ```

---

## Publish at Each Change

Every 10 seconds may be too coarse: a queue can grow and vanish in between. With `on_change`, a resource also reports right after each request and each release:

=== "YAML"

    ```yaml title="docs/snippets/yaml/statistics_readings.yaml:on-change"
    # The readings of level minimal, and one more set after each request and release
    stats: {level: minimal, on_change: true}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/statistics_options.py:on-change"
    # The readings of level minimal, and one more set after each request and release
    on_change.with_stats("minimal", on_change=True)
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/statistics_options.py:low-level-on-change"
    env.stats.on_change = True  # a reading after each request and release
    ```

---

## Trace the Events

When you do not understand why something happens, look at every single event. `trace` publishes one record for each, and only a sink with `when: trace` gets them:

=== "YAML"

    ```yaml title="docs/snippets/yaml/statistics_trace.yaml:trace"
    egress:
      # Only a sink with when: trace receives the trace records
      - {type: Console, when: trace}

    # With only trace set, the level is none
    stats: {trace: true}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/statistics_options.py:trace"
    # Only a sink with when="trace" receives the trace records
    trace.add_egress(ConsoleEgress(), when="trace")
    trace.with_stats("none", trace=True)
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/statistics_options.py:low-level-trace"
    env.setup_egress([sink], traces=[True])  # a trace sink gets only the trace
    env.trace_events()
    ```

[Record Fields and Telemetry](../../reference/records-and-telemetry.md) shows such a record.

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

    The whole file is [`examples/yaml/measuring.yaml`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/yaml/measuring.yaml).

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

    The whole file is [`examples/builder/measuring_example.py`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/builder/measuring_example.py).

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

    The whole file is [`examples/low-level/measuring_example.py`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/low-level/measuring_example.py).
