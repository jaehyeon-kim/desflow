# Replaying Recorded Orders

The shop wrote down when each order of one morning came in: 1,963 orders in an hour. A model with random arrivals at the same rate says that one packer keeps the waits short. **Would one packer have coped on that real morning?** To find out, feed the model the real orders in place of random ones.

---

## Get the Recorded Orders

Save the files from [Full Files](#full-files) in one folder, and download the orders into it:

```bash
curl -O https://raw.githubusercontent.com/jaehyeon-kim/desflow/main/docs/snippets/tutorials/local_replay_orders.csv
```

In PowerShell, write `curl.exe` in place of `curl`. Or open the address in a browser and save the page under its name.

The file has one row for each order, with the time it was placed:

```text
ordered_at,order_id,items
2026-10-01T09:00:00.3,A10001,2
2026-10-01T09:00:02.0,A10002,2
```

---

## Replay the Rows

A `replay` takes the place of the distribution. Each row becomes one order, at the time in the row, and it carries the columns you name in `fields`:

=== "YAML"

    ```yaml title="docs/snippets/yaml/local_replay.yaml:replay"
    arrivals:
      orders:
        # Each row is one order, at its recorded time, carrying its order_id and items
        replay:
          path: local_replay_orders.csv
          time: ordered_at
          unit: timestamp
          fields: [order_id, items]
          # A row without a valid time is left out, with a warning naming it
          on_invalid: skip
        spawn: pack_order
    ```

    The `path` is relative to the blueprint.

=== "Builder"

    ```python title="docs/snippets/tutorials/local_replay.py:replay"
    # Each row is one order, at its recorded time, carrying its order_id and items
    app.add_arrival_replay(
        "orders",
        TRACE,
        time="ordered_at",
        unit="timestamp",
        fields=["order_id", "items"],
        # A row without a valid time is left out, with a warning naming it
        on_invalid="skip",
    )
    ```

    The source can also be a list of dicts. The arrival loop is written as for any other arrival:

    ```python title="docs/snippets/tutorials/local_replay.py:loop"
    @app.arrival_loop("orders")
    def order_generator(context: SimulationContext):
        task_id = 0
        while True:
            # The wait for the next row, as for any other arrival
            order = yield context.wait_for_arrival("orders")
            context.spawn(pack_order(task_id, entity=order))
            task_id += 1
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/local_replay_low_level.py:replay"
    def replayed_orders(env, sampler, packers):
        """Starts one order at each row's time, carrying its order_id and items."""
        rows = read_trace(
            TRACE,
            time="ordered_at",
            unit="timestamp",
            fields=["order_id", "items"],
            # A row without a valid time is left out, with a warning naming it
            on_invalid="skip",
            start=START,
        )
        for task_id, row in enumerate(rows):
            # A row at or after the end of the run never arrives
            yield env.timeout(row.time - env.now)
            key = f"orders-{task_id + 1}"
            env.process(pack_order(env, sampler, packers, key, task_id, row.fields))
    ```

    `read_trace` reads and checks the rows. Each `row` has its simulation `time`, its row `number` and its `fields`.

The clock of the run starts at 09:00 on the recorded day, which the model sets as its `logical_start_time`. That is how desflow knows that 09:15 in the file is 15 minutes into the run.

Real files have faults, and this one has a row without a time. `on_invalid: skip` leaves it out and says so:

```text
Skipped row 501, which has no valid ordered_at: ''
```

[Replay and Message Arrivals](../../user-guide/model-parts/arrivals-from-data.md) has the rules for the time column and the other sources, such as a Parquet file or a query.

---

## Compare with Random Arrivals

Run the recorded morning, then the model with random arrivals at the same rate:

=== "YAML"

    The second run is the model. Copy `local_replay.yaml` to `local_replay_modelled.yaml`, and replace its `replay:` block with `dist: exponential` and `rate: 0.545`, an order every 1.83 seconds on average.

    ```bash
    # The recorded orders: orders packed, mean wait and longest wait
    desflow run local_replay.yaml --stdout | grep -E 'pack_order\.(finished|wait_mean|wait_max)"' | tail -3
    # The modelled orders
    desflow run local_replay_modelled.yaml --stdout | grep -E 'pack_order\.(finished|wait_mean|wait_max)"' | tail -3
    ```

    <!-- records: replay-yaml -->
    ```text
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.finished","value":1962}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.wait_mean","value":91.3063678043811}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.wait_max","value":295.39999999999986}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.finished","value":1984}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.wait_mean","value":3.7877552416477402}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.wait_max","value":19.23704444923061}
    ```

=== "Builder"

    ```bash
    python local_replay.py 2>/dev/null
    ```

    ```text
    recorded: 1962 packed, mean wait 91.31 s, longest 295.40 s
    modelled: 1984 packed, mean wait  3.79 s, longest  19.24 s
    ```

=== "Low-level"

    ```bash
    python local_replay_low_level.py 2>/dev/null
    ```

    ```text
    recorded: 1962 packed, mean wait 91.31 s, longest 295.40 s
    modelled: 1984 packed, mean wait  3.79 s, longest  19.24 s
    ```

| Orders | Mean wait | Longest wait |
|---|---|---|
| recorded | 91 seconds | 295 seconds |
| random, at the same rate | 3.8 seconds | 19 seconds |

**One packer would not have coped.** The real orders wait more than 20 times as long, although about the same number came in the hour. The picture shows why:

![Waits by the time packing started: the recorded orders wait up to 295 s after the bursts at 15 and 40 minutes; the exponential model stays near 0 all hour](../../assets/charts/replay-waits.png)

Twice that morning, at 09:15 and at 09:40, many orders came within three minutes. Each time the queue took more than ten minutes to clear. Random arrivals at the average rate have small clusters and no such bursts, so the model never saw the problem.

---

## What to Do About It

An average rate says how many orders come, and not when. If a replay and your model disagree as they do here, the model is missing a pattern. You have two ways to go on:

- **Keep replaying the file** if your question is about days like the ones you recorded.
- **Add the bursts to the model** with a schedule, as in [Changing Demand](changing-demand.md), if you want to ask about days you have not seen.

---

## Key Takeaways

- A replay uses the real times of the orders, so it keeps the bursts that an average hides.
- Compare your model with a replay of real data before you trust its waits.

[Checking and Validating](../concepts/checking-and-validating.md#compare-with-the-real-shop) explains how to compare a model with the real thing.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/yaml/local_replay.yaml"
        # The Replaying Orders tutorial: a recorded morning of orders, at their recorded times.
        # Run it with: desflow run local_replay.yaml
        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          # Simulation time 0 is 09:00 on the recorded day
          logical_start_time: 2026-10-01T09:00:00

        resources:
          packers: {current_cap: 1, max_cap: 2}

        services:
          packing: {dist: constant, value: 1.5 s}

        arrivals:
          orders:
            # Each row is one order, at its recorded time, carrying its order_id and items
            replay:
              path: local_replay_orders.csv
              time: ordered_at
              unit: timestamp
              fields: [order_id, items]
              # A row without a valid time is left out, with a warning naming it
              on_invalid: skip
            spawn: pack_order

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload: {event_type: order_packed}

        # Orders packed, and the mean and longest wait, at the end
        stats: {level: typical, interval: 2 h}

        egress:
          - {type: Console}

        run: {until: 1 h}
        ```

    === "Builder"

        ```python title="docs/snippets/tutorials/local_replay.py"
        """The Replaying Orders tutorial: a recorded morning of orders, against a model of it.

        One packer and 1.5 seconds of packing. The orders of 09:00 to 10:00 on 1 October 2026
        arrive at their recorded times from local_replay_orders.csv. A second run draws
        exponential gaps at the same mean rate: an order every 1.83 seconds on average (rate
        0.545). Every record is printed to the terminal, and the script prints the waits of both
        runs. To see only those lines, run:
        python local_replay.py 2>/dev/null
        """

        import logging
        from datetime import datetime
        from pathlib import Path

        from desflow import ConsoleEgress, SimulationContext

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )

        TRACE = Path(__file__).resolve().parent / "local_replay_orders.csv"


        def shop(replay: bool) -> SimulationContext:
            """One packer, with the recorded orders or with a model of them."""
            app = (
                SimulationContext(
                    sim_id="Shop",
                    factor=0,
                    random_seed=42,
                    # Simulation time 0 is 09:00 on the recorded day
                    logical_start_time=datetime(2026, 10, 1, 9, 0),
                )
                .add_resource("packers", current_cap=1, max_cap=2)
                .add_service("packing", dist="constant", value=1.5)
                # Orders packed, and the mean and longest wait, at the end
                .with_stats("typical", interval=7200)
                .add_egress(ConsoleEgress())
            )
            if replay:
                # Each row is one order, at its recorded time, carrying its order_id and items
                app.add_arrival_replay(
                    "orders",
                    TRACE,
                    time="ordered_at",
                    unit="timestamp",
                    fields=["order_id", "items"],
                    # A row without a valid time is left out, with a warning naming it
                    on_invalid="skip",
                )
            else:
                # The same mean rate: 1,963 orders in the hour
                app.add_arrival("orders", dist="exponential", rate=0.545)

            @app.task(service_id="packing", resource_id="packers")
            def pack_order(task_id: int):
                return {"event_type": "order_packed"}

            @app.arrival_loop("orders")
            def order_generator(context: SimulationContext):
                task_id = 0
                while True:
                    # The wait for the next row, as for any other arrival
                    order = yield context.wait_for_arrival("orders")
                    context.spawn(pack_order(task_id, entity=order))
                    task_id += 1


            return app


        def outcomes(replay: bool) -> dict:
            """Runs the hour and returns the orders packed and their waits."""
            app = shop(replay)
            app.run(until="1 h")
            r = app.env.stats.readings()
            name = "Shop.stats.tasks.pack_order.{}".format
            return {
                "finished": r[name("finished")],
                "wait_mean": r[name("wait_mean")],
                "wait_max": r[name("wait_max")],
            }


        if __name__ == "__main__":
            for replay in (True, False):
                r = outcomes(replay)
                label = "recorded" if replay else "modelled"
                print(
                    f"{label}: {r['finished']} packed, "
                    f"mean wait {r['wait_mean']:5.2f} s, longest {r['wait_max']:6.2f} s"
                )
        ```

    === "Low-level"

        ```python title="docs/snippets/tutorials/local_replay_low_level.py"
        """The Replaying Orders tutorial: a recorded morning of orders, against a model of it.

        One packer and 1.5 seconds of packing. The orders of 09:00 to 10:00 on 1 October 2026
        arrive at their recorded times from local_replay_orders.csv. A second run draws
        exponential gaps at the same mean rate: an order every 1.83 seconds on average (rate
        0.545). Every record is printed to the terminal, and the script prints the waits of both
        runs. To see only those lines, run:
        python local_replay_low_level.py 2>/dev/null
        """

        import itertools
        import logging
        from datetime import datetime
        from pathlib import Path

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            Sampler,
            SimParameter,
            read_trace,
        )

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )

        TRACE = Path(__file__).resolve().parent / "local_replay_orders.csv"
        START = datetime(2026, 10, 1, 9, 0)  # simulation time 0 is 09:00 on the recorded day
        PARAMS = SimParameter(
            sim_id="Shop",
            # The same mean rate: 1,963 orders in the hour
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.545)},
            service={"packing": DistributionConfig(dist="constant", value=1.5)},
            resources={"packers": CapacityConfig(current_cap=1, max_cap=2)},
        )


        def pack_order(env, sampler, packers, key, task_id, fields):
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


        def replayed_orders(env, sampler, packers):
            """Starts one order at each row's time, carrying its order_id and items."""
            rows = read_trace(
                TRACE,
                time="ordered_at",
                unit="timestamp",
                fields=["order_id", "items"],
                # A row without a valid time is left out, with a warning naming it
                on_invalid="skip",
                start=START,
            )
            for task_id, row in enumerate(rows):
                # A row at or after the end of the run never arrives
                yield env.timeout(row.time - env.now)
                key = f"orders-{task_id + 1}"
                env.process(pack_order(env, sampler, packers, key, task_id, row.fields))


        def modelled_orders(env, sampler, packers):
            arrival = env.registry.get_config("Shop.arrival.orders")
            for task_id in itertools.count():
                yield env.timeout(sampler.sample(arrival))
                key = f"orders-{task_id + 1}"
                env.process(pack_order(env, sampler, packers, key, task_id, {}))


        def run(replay=True, factor=0.0):
            env = DynamicRealtimeEnvironment(factor=factor, logical_start_time=START)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress([ConsoleEgress()])
            # Orders packed, and the mean and longest wait, at the end
            env.setup_stats("Shop", "typical", interval=7200)
            packers = DynamicResource(env, "Shop", "packers")
            orders = replayed_orders if replay else modelled_orders
            env.process(orders(env, Sampler(seed=42), packers))
            try:
                env.run(until=3600)
            finally:
                env.teardown()
            return env


        def outcomes(replay: bool) -> dict:
            """Runs the hour and returns the orders packed and their waits."""
            r = run(replay).stats.readings()
            name = "Shop.stats.tasks.pack_order.{}".format
            return {
                "finished": r[name("finished")],
                "wait_mean": r[name("wait_mean")],
                "wait_max": r[name("wait_max")],
            }


        if __name__ == "__main__":
            for replay in (True, False):
                r = outcomes(replay)
                label = "recorded" if replay else "modelled"
                print(
                    f"{label}: {r['finished']} packed, "
                    f"mean wait {r['wait_mean']:5.2f} s, longest {r['wait_max']:6.2f} s"
                )
        ```
