# Measuring a Run

So far the shop has been judged by one number, the wait. A manager would ask more: how busy are the packers, how long is the queue, how many orders left the shop? **What does a run tell me?** desflow measures all of this if you ask it to.

The model is the busy hour with 3 packers from [Queues and Capacity](queues-and-capacity.md). Packing no longer takes 1.5 seconds every time. Somebody measured how long 40 orders took at the bench, and the model picks one of those 40 values at random for each order. [Choosing Inputs](../inputs/choosing-inputs.md#use-measured-times) says more about that choice.

---

## Switch On Statistics

One line does it. `typical` is a level: it measures the use of each resource, the queues, the counts and the waits. [Choose a Level](../../user-guide/results/statistics.md#choose-a-level) has the others:

=== "YAML"

    ```yaml title="docs/snippets/yaml/measuring_a_run.yaml:stats"
    # Counts, time averages, and the mean and maximum wait and service, every 10 s
    stats: typical
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/measuring_a_run.py:stats"
    # Counts, time averages, and the mean and maximum wait and service, every 10 s
    .with_stats("typical")
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/measuring_a_run_low_level.py:stats"
    # Counts, time averages, and the mean and maximum wait and service, every 10 s
    env.setup_stats("Shop", "typical", interval=10)
    ```

    The environment keeps the statistics in `env.stats`. Resources report their own changes. A low-level process has no task for desflow to watch, so the process reports each step itself. It calls `env.stats.task_queued`, `task_started` and `task_finished` with the task's name and instance id, and `flow_started` and `flow_finished` when the order enters and leaves the shop. The full file below shows them.

The run publishes the numbers every 10 seconds and once more at the end, to every sink. desflow calls such regular readings **telemetry**, and what happens to a single order an event. In Python you can also read them when the run is over:

=== "YAML"

    ```yaml title="docs/snippets/yaml/measuring_a_run.yaml:read"
    # The statistics are telemetry, so every sink receives them
    egress:
      - {type: Console}
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/measuring_a_run.py:read"
    if __name__ == "__main__":
        app.run(until="1 h")
        # The statistics are telemetry, so the console printed them; read them here too
        for name, value in app.env.stats.readings().items():
            print(f"{name} = {value}")
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/measuring_a_run_low_level.py:read"
    if __name__ == "__main__":
        env = run()
        # The statistics are telemetry, so the console printed them; read them here too
        for name, value in env.stats.readings().items():
            print(f"{name} = {value}")
    ```

Save the files from [Full Files](#full-files) in one folder. The run also prints every event of the hour, about 24,000 lines, so keep only the statistics of the last moment:

=== "YAML"

    `grep` shows the lines that hold a text, and `2>&1` gives it everything that the run prints:

    ```bash
    desflow run measuring_a_run.yaml 2>&1 | grep "\[TEL\] {'sim_ts': 3600.0"
    ```

=== "Builder"

    `2>/dev/null` hides the events:

    ```bash
    python measuring_a_run.py 2>/dev/null
    ```

    Each number is a line such as `Shop.stats.tasks.pack_order.finished = 6488`.

=== "Low-level"

    `2>/dev/null` hides the events:

    ```bash
    python measuring_a_run_low_level.py 2>/dev/null
    ```

    Each number is a line such as `Shop.stats.tasks.pack_order.finished = 6488`.

<!-- records: measuring-final -->
```text
[TEL] {'sim_ts': 3600.0, 'timestamp': '...', 'path_id': 'Shop.stats.resources.packers.capacity', 'value': 3}
[TEL] {'sim_ts': 3600.0, 'timestamp': '...', 'path_id': 'Shop.stats.resources.packers.in_use', 'value': 3}
[TEL] {'sim_ts': 3600.0, 'timestamp': '...', 'path_id': 'Shop.stats.resources.packers.queue_length', 'value': 0}
[TEL] {'sim_ts': 3600.0, 'timestamp': '...', 'path_id': 'Shop.stats.resources.packers.utilization', 'value': 100.0}
[TEL] {'sim_ts': 3600.0, 'timestamp': '...', 'path_id': 'Shop.stats.resources.packers.utilization_avg', 'value': 89.98409865705875}
[TEL] {'sim_ts': 3600.0, 'timestamp': '...', 'path_id': 'Shop.stats.resources.packers.queue_length_avg', 'value': 3.617867825881605}
[TEL] {'sim_ts': 3600.0, 'timestamp': '...', 'path_id': 'Shop.stats.tasks.pack_order.in_progress', 'value': 3}
[TEL] {'sim_ts': 3600.0, 'timestamp': '...', 'path_id': 'Shop.stats.tasks.pack_order.finished', 'value': 6488}
[TEL] {'sim_ts': 3600.0, 'timestamp': '...', 'path_id': 'Shop.stats.tasks.pack_order.wait_mean', 'value': 2.0065204395584315}
[TEL] {'sim_ts': 3600.0, 'timestamp': '...', 'path_id': 'Shop.stats.tasks.pack_order.wait_max', 'value': 11.938984807219526}
[TEL] {'sim_ts': 3600.0, 'timestamp': '...', 'path_id': 'Shop.stats.tasks.pack_order.service_mean', 'value': 1.4977034525277377}
[TEL] {'sim_ts': 3600.0, 'timestamp': '...', 'path_id': 'Shop.stats.tasks.pack_order.service_max', 'value': 2.7000000000000455}
[TEL] {'sim_ts': 3600.0, 'timestamp': '...', 'path_id': 'Shop.stats.flows.orders.finished', 'value': 6488}
[TEL] {'sim_ts': 3600.0, 'timestamp': '...', 'path_id': 'Shop.stats.flows.orders.started', 'value': 6491}
[TEL] {'sim_ts': 3600.0, 'timestamp': '...', 'path_id': 'Shop.stats.flows.orders.in_system', 'value': 3}
```

**Without `grep`, such as in PowerShell,** write the statistics of the last moment to a file and open it: `desflow run measuring_a_run.yaml --summary result.json --log-level error`. The command warns that the console then shows no records, which is what you want here.

Each name says what was measured: `Shop.stats.tasks.pack_order.wait_mean` is the mean wait of the task `pack_order`. A name with `flows` follows an order through the whole shop, from its arrival until it leaves. The ones to read first:

| Question | Statistic | In this run |
|---|---|---|
| How busy were the packers? | `utilization_avg` | 90% of the time |
| How long was the queue? | `queue_length_avg` | 3.62 orders on average |
| How long did an order wait? | `wait_mean` | 2.01 seconds on average |
| What was the worst wait? | `wait_max` | 11.94 seconds |
| How long did packing take? | `service_mean` | 1.50 seconds on average |
| How many orders were packed? | `finished` | 6,488 |
| How many were still in the shop at the end? | `in_system` | 3 |

The worst wait is almost six times the average, so do not promise the average to a customer. The worst wait of one run is no promise either, because another hour can be worse. For a promise, the level `all` adds `wait_p95`, the wait that 95 of 100 orders stay under.

`utilization`, without `_avg`, is the value at that one moment: at the end of the hour all three packers happened to be busy, so it says 100. For the whole run, read the names that end in `_avg`.

---

## Why the Average Is Exact

Suppose one packer is busy for 2 seconds, then three for 4 seconds, then two for 4 seconds. The average is not (1 + 3 + 2) ÷ 3 = 2, because the one packer was busy for a shorter time. Each number has to count for as long as it lasted:

![Busy packers over 10 seconds: 1 for 2 seconds, 3 for 4 seconds, 2 for 4 seconds; the areas 2, 12 and 8 add up to 22, so the time-weighted average is 2.2 busy packers, while a reading at 10 seconds sees 2](../../assets/diagrams/stats-time-weighted.png)

desflow does this sum each time a value changes, so the averages miss nothing. If you look at the queue only now and then, as a chart that reads it every 10 seconds does, you miss what happens in between:

![The number of orders waiting over the first five minutes, between 0 and 17; readings every 10 seconds average 2.33, while the time-weighted average is 2.30](../../assets/charts/measuring-queue.png)

Here the readings average 2.33 orders and the true average is 2.30, so they are close. In a short run, or with few readings, they can be far apart.

---

## Check That the Numbers Agree

A wrong model can still print tidy numbers. A quick check finds many mistakes: the average queue must equal the orders that arrive per second times the average wait. This is [Little's Law](../concepts/queueing-basics.md#littles-law).

- 6,488 orders in 3,600 seconds are 1.80 orders a second.
- 1.80 × 2.01 seconds of wait = 3.62 orders waiting, and `queue_length_avg` says 3.62.

You can check the packers in the same way: 1.80 orders a second × 1.50 seconds of packing ÷ 3 packers = 0.90, and `utilization_avg` says 90%. If numbers like these do not agree, look for a mistake in the model or in how you read it. [Checking and Validating](../concepts/checking-and-validating.md#check-the-statistics-against-each-other) has more checks.

---

## Key Takeaways

- Statistics are off until you ask for a level, such as `stats: typical`.
- Read the names that end in `_avg` or `_mean` for the whole run, and `wait_max` for the worst case.
- An average over time counts each value for as long as it lasted, so it is exact.
- Check that the numbers agree with each other before you trust them.

[Statistic Names](../../reference/statistics.md) lists every statistic.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/yaml/measuring_a_run.yaml"
        # The Measuring a Run tutorial: the busy hour, with built-in statistics.
        # Run it with: desflow run measuring_a_run.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        resources:
          packers: {current_cap: 3, max_cap: 10}

        arrivals:
          orders: {dist: exponential, rate: 1.8, spawn: pack_order}

        services:
          # The 40 packing times measured at the bench, in seconds
          packing:
            dist: empirical
            values: [1.5, 2.5, 2.4, 1.2, 1.3, 1.2, 1.8, 1.4, 2.0, 0.7, 2.7, 1.4, 1.9, 1.4, 1.3,
                     1.8, 2.0, 1.4, 1.4, 1.9, 1.1, 0.8, 1.7, 1.1, 0.7, 1.1, 1.2, 0.9, 0.8, 1.5,
                     2.1, 1.3, 1.1, 1.7, 1.9, 1.3, 1.8, 2.2, 1.4, 1.1]

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload: {event_type: order_packed}

        # Counts, time averages, and the mean and maximum wait and service, every 10 s
        stats: typical

        # The statistics are telemetry, so every sink receives them
        egress:
          - {type: Console}

        run: {until: 1 h}
        ```

    === "Builder"

        ```python title="docs/snippets/tutorials/measuring_a_run.py"
        """The Measuring a Run tutorial: the busy hour, with built-in statistics, builder.

        Three packers, orders at 1.8 a second and the measured packing times. Every record,
        the statistics included, is printed to the terminal, and the script prints the final
        statistics again at the end.
        """

        import logging

        from desflow import ConsoleEgress, SimulationContext

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )

        # The 40 packing times measured at the bench, in seconds
        MEASURED = [
            1.5, 2.5, 2.4, 1.2, 1.3, 1.2, 1.8, 1.4, 2.0, 0.7,
            2.7, 1.4, 1.9, 1.4, 1.3, 1.8, 2.0, 1.4, 1.4, 1.9,
            1.1, 0.8, 1.7, 1.1, 0.7, 1.1, 1.2, 0.9, 0.8, 1.5,
            2.1, 1.3, 1.1, 1.7, 1.9, 1.3, 1.8, 2.2, 1.4, 1.1,
        ]  # fmt: skip

        app = (
            SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            .add_resource("packers", current_cap=3, max_cap=10)
            .add_arrival("orders", dist="exponential", rate=1.8, spawn="pack_order")
            .add_service("packing", dist="empirical", values=MEASURED)
            # Counts, time averages, and the mean and maximum wait and service, every 10 s
            .with_stats("typical")
            .add_egress(ConsoleEgress())
        )


        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id: int):
            return {"event_type": "order_packed"}


        if __name__ == "__main__":
            app.run(until="1 h")
            # The statistics are telemetry, so the console printed them; read them here too
            for name, value in app.env.stats.readings().items():
                print(f"{name} = {value}")
        ```

    === "Low-level"

        ```python title="docs/snippets/tutorials/measuring_a_run_low_level.py"
        """The Measuring a Run tutorial: the busy hour, with built-in statistics, low-level.

        Three packers, orders at 1.8 a second and the measured packing times. The order
        process reports each step to the environment's statistics, which publish them as
        telemetry; the script prints the final statistics again at the end.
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

        # The 40 packing times measured at the bench, in seconds
        MEASURED = [
            1.5, 2.5, 2.4, 1.2, 1.3, 1.2, 1.8, 1.4, 2.0, 0.7,
            2.7, 1.4, 1.9, 1.4, 1.3, 1.8, 2.0, 1.4, 1.4, 1.9,
            1.1, 0.8, 1.7, 1.1, 0.7, 1.1, 1.2, 0.9, 0.8, 1.5,
            2.1, 1.3, 1.1, 1.7, 1.9, 1.3, 1.8, 2.2, 1.4, 1.1,
        ]  # fmt: skip

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=1.8)},
            service={"packing": DistributionConfig(dist="empirical", values=MEASURED)},
            resources={"packers": CapacityConfig(current_cap=3, max_cap=10)},
        )


        def pack_order(env, sampler, packers, key, task_id):
            """One order, which reports each step to the statistics."""
            path_id = "Shop.service.packing"

            def publish(value):
                env.publish_event(key, value, task="pack_order", instance=task_id)

            publish(
                {"path_id": path_id, "sim_id": "Shop", "service": "packing", "status": "queued"}
            )
            env.stats.task_queued("pack_order", task_id)
            with packers.request() as request:
                yield request
                publish(
                    {
                        "path_id": path_id,
                        "sim_id": "Shop",
                        "service": "packing",
                        "status": "started",
                    }
                )
                env.stats.task_started("pack_order", task_id)
                yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
                publish({"event_type": "order_packed"})
            env.stats.task_finished("pack_order", task_id)
            env.stats.flow_finished("orders")  # the order leaves the shop


        def order_generator(env, sampler, packers):
            arrival = env.registry.get_config("Shop.arrival.orders")
            task_id = 0
            while True:
                yield env.timeout(sampler.sample(arrival))
                env.stats.flow_started("orders")  # the order enters the shop
                env.process(pack_order(env, sampler, packers, f"orders-{task_id + 1}", task_id))
                task_id += 1


        def run(until=3600, factor=0.0):
            env = DynamicRealtimeEnvironment(factor=factor)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress([ConsoleEgress()])
            # Counts, time averages, and the mean and maximum wait and service, every 10 s
            env.setup_stats("Shop", "typical", interval=10)
            packers = DynamicResource(env, "Shop", "packers")
            env.process(order_generator(env, Sampler(seed=42), packers))
            try:
                env.run(until=until)
            finally:
                env.teardown()
            return env


        if __name__ == "__main__":
            env = run()
            # The statistics are telemetry, so the console printed them; read them here too
            for name, value in env.stats.readings().items():
                print(f"{name} = {value}")
        ```
