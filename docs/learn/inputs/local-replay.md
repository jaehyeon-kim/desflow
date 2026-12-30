# Replaying Orders

The shop wrote down when each order of one morning came in: 1,963 orders in an hour. A model with random arrivals at the same rate says that one packer keeps the waits short. This page replays the recorded orders in place of random ones, to see whether one packer is enough for the recorded morning.

---

## Get the Recorded Orders

Save the files from [Full Files](#full-files) in one folder, and download the orders into it:

```bash
curl -O https://raw.githubusercontent.com/jaehyeon-kim/desflow/main/docs/snippets/tutorials/local_replay_orders.csv
```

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

[Replay Recorded Arrivals](../../build-a-model/build-from-your-data/replay-recorded-arrivals.md) replays ten days of a packing line, and has the rules for the time column and the other sources, such as a Parquet file or a query.

---

## Compare with Random Arrivals

Run the recorded morning, then the model with random arrivals at the same rate:

=== "YAML"

    The second run is the model, `local_replay_modelled.yaml`. In place of the `replay:` block it has `dist: exponential` and `rate: 0.545`, an order every 1.83 seconds on average.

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

**One packer is not enough.** The real orders wait more than 20 times as long, although about the same number came in the hour. The picture shows why:

![Waits by the time packing started: the recorded orders wait up to 295 s after the bursts at 15 and 40 minutes; the exponential model stays near 0 all hour](../../assets/charts/replay-waits.png)

Twice that morning, at 09:15 and at 09:40, many orders came within three minutes. Each time the queue took more than ten minutes to clear. Random arrivals at the average rate have small clusters and no such bursts, so the model never saw the problem.

---

## Model the Arrivals

An average rate says how many orders come, and not when. If a replay and your model disagree as they do here, the model is missing a pattern. You have two ways to go on:

- **Keep replaying the file** if your question is about days like the ones you recorded.
- **Add the bursts to the model** with a schedule, as in [Changing Demand](changing-demand.md), if you want to ask about days you have not seen.

---

## Example: Local Replay

`desflow examples get` also has a smaller replay, of one packer and 40 orders. It needs no other service and ends on its own.

=== "YAML"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get local-replay --api yaml
        cd local-replay/yaml

        # 3. Run it
        desflow run local_replay.yaml
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get local-replay --api yaml
        cd local-replay/yaml

        # 3. Run it
        desflow run local_replay.yaml
        ```

=== "Builder"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get local-replay --api builder
        cd local-replay/builder

        # 3. Run it
        uv run --no-project --with desflow local_replay_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get local-replay --api builder
        cd local-replay/builder

        # 3. Run it
        python local_replay_example.py
        ```

=== "Low-level"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get local-replay --api low-level
        cd local-replay/low-level

        # 3. Run it
        uv run --no-project --with desflow local_replay_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get local-replay --api low-level
        cd local-replay/low-level

        # 3. Run it
        python local_replay_example.py
        ```

---

## Key Takeaways

- A replay uses the real times of the orders, so it keeps the bursts that an average hides.
- Compare your model with a replay of real data before you trust its waits.

[Checking a Model](../studies/checking-a-model.md#compare-with-observed-data) explains how to compare a model with the real thing.

---

## Full Files

??? example "Replay the Rows, and Compare with Random Arrivals"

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

        ```yaml title="docs/snippets/full/local-replay/local_replay_modelled.yaml"
        # The Replaying Orders tutorial: the same shop with random arrivals at the same rate.
        # Run it with: desflow run local_replay_modelled.yaml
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
          # An order every 1.83 seconds on average, as many as in the recorded morning
          orders: {dist: exponential, rate: 0.545, spawn: pack_order}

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

    All three read the recorded orders:

    ```text title="docs/snippets/tutorials/local_replay_orders.csv"
    ordered_at,order_id,items
    2026-10-01T09:00:00.3,A10001,2
    2026-10-01T09:00:02.0,A10002,2
    2026-10-01T09:00:03.7,A10003,1
    2026-10-01T09:00:08.4,A10004,4
    2026-10-01T09:00:08.6,A10005,2
    2026-10-01T09:00:09.2,A10006,2
    2026-10-01T09:00:11.4,A10007,2
    2026-10-01T09:00:13.3,A10008,2
    2026-10-01T09:00:17.0,A10009,2
    2026-10-01T09:00:18.9,A10010,2
    2026-10-01T09:00:22.0,A10011,1
    2026-10-01T09:00:25.5,A10012,2
    2026-10-01T09:00:28.8,A10013,2
    2026-10-01T09:00:30.9,A10014,2
    2026-10-01T09:00:31.5,A10015,2
    2026-10-01T09:00:33.8,A10016,4
    2026-10-01T09:00:34.1,A10017,3
    2026-10-01T09:00:38.1,A10018,1
    2026-10-01T09:00:39.5,A10019,2
    2026-10-01T09:00:43.6,A10020,2
    2026-10-01T09:00:46.3,A10021,2
    2026-10-01T09:00:49.0,A10022,2
    2026-10-01T09:00:49.6,A10023,4
    2026-10-01T09:00:50.3,A10024,3
    2026-10-01T09:00:59.6,A10025,1
    2026-10-01T09:01:05.9,A10026,1
    2026-10-01T09:01:09.8,A10027,2
    2026-10-01T09:01:28.8,A10028,1
    2026-10-01T09:01:30.5,A10029,2
    2026-10-01T09:01:30.7,A10030,2
    2026-10-01T09:01:31.7,A10031,1
    2026-10-01T09:01:33.6,A10032,3
    2026-10-01T09:01:34.4,A10033,1
    2026-10-01T09:01:35.9,A10034,1
    2026-10-01T09:01:40.9,A10035,4
    2026-10-01T09:01:43.8,A10036,1
    2026-10-01T09:01:45.8,A10037,3
    2026-10-01T09:01:45.9,A10038,2
    2026-10-01T09:01:48.8,A10039,1
    2026-10-01T09:01:49.9,A10040,4
    2026-10-01T09:01:51.2,A10041,3
    2026-10-01T09:01:52.4,A10042,3
    2026-10-01T09:01:54.5,A10043,3
    2026-10-01T09:01:56.2,A10044,3
    2026-10-01T09:01:56.5,A10045,3
    2026-10-01T09:01:58.1,A10046,3
    2026-10-01T09:02:01.4,A10047,3
    2026-10-01T09:02:03.6,A10048,3
    2026-10-01T09:02:05.2,A10049,2
    2026-10-01T09:02:11.1,A10050,2
    2026-10-01T09:02:11.9,A10051,1
    2026-10-01T09:02:13.2,A10052,2
    2026-10-01T09:02:19.4,A10053,2
    2026-10-01T09:02:20.9,A10054,3
    2026-10-01T09:02:22.7,A10055,2
    2026-10-01T09:02:22.7,A10056,2
    2026-10-01T09:02:23.3,A10057,1
    2026-10-01T09:02:23.6,A10058,1
    2026-10-01T09:02:23.8,A10059,1
    2026-10-01T09:02:26.7,A10060,2
    2026-10-01T09:02:31.9,A10061,1
    2026-10-01T09:02:32.1,A10062,1
    2026-10-01T09:02:34.4,A10063,4
    2026-10-01T09:02:35.9,A10064,1
    2026-10-01T09:02:37.5,A10065,2
    2026-10-01T09:02:38.1,A10066,2
    2026-10-01T09:02:43.3,A10067,1
    2026-10-01T09:02:45.6,A10068,2
    2026-10-01T09:02:47.1,A10069,2
    2026-10-01T09:02:48.6,A10070,1
    2026-10-01T09:02:54.9,A10071,2
    2026-10-01T09:03:05.3,A10072,1
    2026-10-01T09:03:07.2,A10073,2
    2026-10-01T09:03:09.1,A10074,3
    2026-10-01T09:03:11.8,A10075,1
    2026-10-01T09:03:12.7,A10076,1
    2026-10-01T09:03:16.5,A10077,4
    2026-10-01T09:03:18.1,A10078,1
    2026-10-01T09:03:19.7,A10079,1
    2026-10-01T09:03:24.8,A10080,1
    2026-10-01T09:03:26.2,A10081,1
    2026-10-01T09:03:27.0,A10082,2
    2026-10-01T09:03:27.8,A10083,1
    2026-10-01T09:03:27.8,A10084,2
    2026-10-01T09:03:30.4,A10085,1
    2026-10-01T09:03:32.5,A10086,4
    2026-10-01T09:03:34.0,A10087,1
    2026-10-01T09:03:35.8,A10088,2
    2026-10-01T09:03:37.4,A10089,1
    2026-10-01T09:03:43.4,A10090,1
    2026-10-01T09:03:44.1,A10091,4
    2026-10-01T09:03:45.7,A10092,1
    2026-10-01T09:03:47.4,A10093,2
    2026-10-01T09:03:51.6,A10094,1
    2026-10-01T09:03:55.5,A10095,1
    2026-10-01T09:03:57.5,A10096,1
    2026-10-01T09:04:03.1,A10097,2
    2026-10-01T09:04:07.4,A10098,1
    2026-10-01T09:04:08.3,A10099,2
    2026-10-01T09:04:14.2,A10100,4
    2026-10-01T09:04:14.4,A10101,2
    2026-10-01T09:04:17.2,A10102,2
    2026-10-01T09:04:20.9,A10103,2
    2026-10-01T09:04:22.6,A10104,4
    2026-10-01T09:04:24.0,A10105,1
    2026-10-01T09:04:32.0,A10106,3
    2026-10-01T09:04:40.2,A10107,1
    2026-10-01T09:04:44.6,A10108,1
    2026-10-01T09:04:46.1,A10109,2
    2026-10-01T09:04:46.3,A10110,2
    2026-10-01T09:04:47.0,A10111,1
    2026-10-01T09:04:48.7,A10112,1
    2026-10-01T09:04:48.9,A10113,1
    2026-10-01T09:04:52.2,A10114,4
    2026-10-01T09:04:53.5,A10115,2
    2026-10-01T09:04:54.9,A10116,2
    2026-10-01T09:04:54.9,A10117,2
    2026-10-01T09:04:54.9,A10118,1
    2026-10-01T09:04:57.0,A10119,2
    2026-10-01T09:05:03.4,A10120,1
    2026-10-01T09:05:03.6,A10121,3
    2026-10-01T09:05:07.4,A10122,3
    2026-10-01T09:05:08.0,A10123,2
    2026-10-01T09:05:10.3,A10124,1
    2026-10-01T09:05:13.7,A10125,1
    2026-10-01T09:05:21.1,A10126,2
    2026-10-01T09:05:23.7,A10127,1
    2026-10-01T09:05:26.1,A10128,2
    2026-10-01T09:05:26.5,A10129,4
    2026-10-01T09:05:27.4,A10130,1
    2026-10-01T09:05:29.5,A10131,1
    2026-10-01T09:05:33.0,A10132,4
    2026-10-01T09:05:40.2,A10133,1
    2026-10-01T09:05:41.8,A10134,3
    2026-10-01T09:05:44.8,A10135,1
    2026-10-01T09:05:45.1,A10136,1
    2026-10-01T09:05:45.7,A10137,1
    2026-10-01T09:05:47.9,A10138,4
    2026-10-01T09:05:55.4,A10139,1
    2026-10-01T09:06:00.4,A10140,1
    2026-10-01T09:06:02.1,A10141,1
    2026-10-01T09:06:02.3,A10142,2
    2026-10-01T09:06:04.9,A10143,1
    2026-10-01T09:06:11.4,A10144,2
    2026-10-01T09:06:15.1,A10145,3
    2026-10-01T09:06:20.9,A10146,2
    2026-10-01T09:06:21.8,A10147,2
    2026-10-01T09:06:23.1,A10148,1
    2026-10-01T09:06:27.0,A10149,2
    2026-10-01T09:06:28.7,A10150,2
    2026-10-01T09:06:29.3,A10151,2
    2026-10-01T09:06:29.3,A10152,4
    2026-10-01T09:06:29.6,A10153,4
    2026-10-01T09:06:34.8,A10154,4
    2026-10-01T09:06:34.9,A10155,3
    2026-10-01T09:06:35.9,A10156,1
    2026-10-01T09:06:36.9,A10157,2
    2026-10-01T09:06:40.4,A10158,1
    2026-10-01T09:06:40.5,A10159,1
    2026-10-01T09:06:42.2,A10160,2
    2026-10-01T09:06:43.1,A10161,1
    2026-10-01T09:06:44.0,A10162,1
    2026-10-01T09:06:44.9,A10163,1
    2026-10-01T09:06:45.3,A10164,1
    2026-10-01T09:06:52.3,A10165,1
    2026-10-01T09:06:54.3,A10166,4
    2026-10-01T09:06:58.2,A10167,1
    2026-10-01T09:06:58.6,A10168,1
    2026-10-01T09:07:00.4,A10169,1
    2026-10-01T09:07:01.7,A10170,4
    2026-10-01T09:07:02.7,A10171,2
    2026-10-01T09:07:04.9,A10172,2
    2026-10-01T09:07:07.6,A10173,2
    2026-10-01T09:07:07.8,A10174,1
    2026-10-01T09:07:09.0,A10175,1
    2026-10-01T09:07:09.5,A10176,1
    2026-10-01T09:07:15.5,A10177,3
    2026-10-01T09:07:15.7,A10178,2
    2026-10-01T09:07:17.5,A10179,1
    2026-10-01T09:07:21.9,A10180,1
    2026-10-01T09:07:23.3,A10181,4
    2026-10-01T09:07:26.7,A10182,4
    2026-10-01T09:07:27.2,A10183,4
    2026-10-01T09:07:30.1,A10184,1
    2026-10-01T09:07:35.1,A10185,1
    2026-10-01T09:07:35.4,A10186,1
    2026-10-01T09:07:37.2,A10187,4
    2026-10-01T09:07:40.9,A10188,1
    2026-10-01T09:07:42.6,A10189,2
    2026-10-01T09:07:50.1,A10190,4
    2026-10-01T09:07:50.5,A10191,2
    2026-10-01T09:07:55.0,A10192,1
    2026-10-01T09:07:56.1,A10193,1
    2026-10-01T09:07:57.4,A10194,2
    2026-10-01T09:07:58.7,A10195,1
    2026-10-01T09:07:58.9,A10196,1
    2026-10-01T09:07:59.8,A10197,4
    2026-10-01T09:08:00.8,A10198,1
    2026-10-01T09:08:01.5,A10199,4
    2026-10-01T09:08:03.2,A10200,1
    2026-10-01T09:08:06.8,A10201,1
    2026-10-01T09:08:08.0,A10202,4
    2026-10-01T09:08:09.5,A10203,1
    2026-10-01T09:08:10.5,A10204,1
    2026-10-01T09:08:12.0,A10205,1
    2026-10-01T09:08:12.3,A10206,2
    2026-10-01T09:08:16.1,A10207,1
    2026-10-01T09:08:19.9,A10208,4
    2026-10-01T09:08:24.0,A10209,2
    2026-10-01T09:08:28.5,A10210,4
    2026-10-01T09:08:29.1,A10211,1
    2026-10-01T09:08:36.4,A10212,2
    2026-10-01T09:08:41.4,A10213,1
    2026-10-01T09:08:43.9,A10214,3
    2026-10-01T09:08:45.1,A10215,1
    2026-10-01T09:08:48.8,A10216,3
    2026-10-01T09:08:53.3,A10217,2
    2026-10-01T09:08:55.9,A10218,1
    2026-10-01T09:09:03.7,A10219,4
    2026-10-01T09:09:04.7,A10220,2
    2026-10-01T09:09:05.1,A10221,1
    2026-10-01T09:09:07.1,A10222,4
    2026-10-01T09:09:09.1,A10223,4
    2026-10-01T09:09:10.9,A10224,1
    2026-10-01T09:09:11.2,A10225,1
    2026-10-01T09:09:14.2,A10226,4
    2026-10-01T09:09:16.1,A10227,4
    2026-10-01T09:09:18.1,A10228,1
    2026-10-01T09:09:18.7,A10229,2
    2026-10-01T09:09:19.5,A10230,2
    2026-10-01T09:09:20.3,A10231,2
    2026-10-01T09:09:22.2,A10232,1
    2026-10-01T09:09:22.5,A10233,4
    2026-10-01T09:09:23.2,A10234,3
    2026-10-01T09:09:30.6,A10235,2
    2026-10-01T09:09:31.0,A10236,1
    2026-10-01T09:09:33.8,A10237,1
    2026-10-01T09:09:37.2,A10238,1
    2026-10-01T09:09:40.2,A10239,3
    2026-10-01T09:09:40.7,A10240,1
    2026-10-01T09:09:43.1,A10241,1
    2026-10-01T09:09:44.7,A10242,4
    2026-10-01T09:09:45.5,A10243,3
    2026-10-01T09:09:49.8,A10244,3
    2026-10-01T09:09:50.7,A10245,1
    2026-10-01T09:09:51.6,A10246,3
    2026-10-01T09:09:52.3,A10247,1
    2026-10-01T09:09:52.4,A10248,2
    2026-10-01T09:09:53.7,A10249,1
    2026-10-01T09:09:59.1,A10250,1
    2026-10-01T09:10:02.7,A10251,1
    2026-10-01T09:10:04.0,A10252,4
    2026-10-01T09:10:04.0,A10253,3
    2026-10-01T09:10:04.3,A10254,3
    2026-10-01T09:10:04.3,A10255,4
    2026-10-01T09:10:04.6,A10256,3
    2026-10-01T09:10:07.4,A10257,2
    2026-10-01T09:10:09.4,A10258,1
    2026-10-01T09:10:16.0,A10259,2
    2026-10-01T09:10:17.0,A10260,4
    2026-10-01T09:10:20.6,A10261,2
    2026-10-01T09:10:22.8,A10262,1
    2026-10-01T09:10:25.4,A10263,2
    2026-10-01T09:10:27.6,A10264,1
    2026-10-01T09:10:33.8,A10265,1
    2026-10-01T09:10:34.7,A10266,3
    2026-10-01T09:10:35.3,A10267,2
    2026-10-01T09:10:36.8,A10268,1
    2026-10-01T09:10:46.0,A10269,1
    2026-10-01T09:10:51.0,A10270,2
    2026-10-01T09:10:53.7,A10271,4
    2026-10-01T09:10:58.5,A10272,1
    2026-10-01T09:11:01.2,A10273,1
    2026-10-01T09:11:07.3,A10274,3
    2026-10-01T09:11:08.5,A10275,1
    2026-10-01T09:11:15.5,A10276,1
    2026-10-01T09:11:16.5,A10277,2
    2026-10-01T09:11:19.7,A10278,4
    2026-10-01T09:11:21.1,A10279,4
    2026-10-01T09:11:21.1,A10280,2
    2026-10-01T09:11:23.9,A10281,1
    2026-10-01T09:11:24.8,A10282,3
    2026-10-01T09:11:32.3,A10283,2
    2026-10-01T09:11:36.1,A10284,1
    2026-10-01T09:11:36.5,A10285,2
    2026-10-01T09:11:39.9,A10286,1
    2026-10-01T09:11:40.9,A10287,1
    2026-10-01T09:11:46.4,A10288,1
    2026-10-01T09:11:48.3,A10289,1
    2026-10-01T09:11:49.3,A10290,4
    2026-10-01T09:11:51.2,A10291,3
    2026-10-01T09:11:54.3,A10292,2
    2026-10-01T09:11:54.6,A10293,1
    2026-10-01T09:11:56.8,A10294,1
    2026-10-01T09:11:57.1,A10295,1
    2026-10-01T09:11:57.5,A10296,4
    2026-10-01T09:11:58.5,A10297,3
    2026-10-01T09:12:01.0,A10298,1
    2026-10-01T09:12:03.5,A10299,2
    2026-10-01T09:12:03.6,A10300,1
    2026-10-01T09:12:05.7,A10301,1
    2026-10-01T09:12:06.7,A10302,4
    2026-10-01T09:12:07.9,A10303,2
    2026-10-01T09:12:08.5,A10304,1
    2026-10-01T09:12:09.8,A10305,4
    2026-10-01T09:12:10.4,A10306,1
    2026-10-01T09:12:10.7,A10307,1
    2026-10-01T09:12:12.6,A10308,2
    2026-10-01T09:12:15.2,A10309,4
    2026-10-01T09:12:21.7,A10310,1
    2026-10-01T09:12:24.4,A10311,3
    2026-10-01T09:12:25.6,A10312,1
    2026-10-01T09:12:26.3,A10313,1
    2026-10-01T09:12:26.7,A10314,4
    2026-10-01T09:12:26.7,A10315,1
    2026-10-01T09:12:27.5,A10316,2
    2026-10-01T09:12:29.1,A10317,2
    2026-10-01T09:12:29.8,A10318,2
    2026-10-01T09:12:30.7,A10319,1
    2026-10-01T09:12:37.6,A10320,1
    2026-10-01T09:12:39.7,A10321,4
    2026-10-01T09:12:44.1,A10322,1
    2026-10-01T09:12:46.0,A10323,1
    2026-10-01T09:12:48.5,A10324,2
    2026-10-01T09:12:56.2,A10325,3
    2026-10-01T09:12:57.9,A10326,1
    2026-10-01T09:12:58.7,A10327,1
    2026-10-01T09:13:01.1,A10328,2
    2026-10-01T09:13:04.4,A10329,4
    2026-10-01T09:13:05.3,A10330,1
    2026-10-01T09:13:07.9,A10331,2
    2026-10-01T09:13:07.9,A10332,2
    2026-10-01T09:13:17.0,A10333,2
    2026-10-01T09:13:18.5,A10334,1
    2026-10-01T09:13:26.9,A10335,1
    2026-10-01T09:13:29.6,A10336,1
    2026-10-01T09:13:34.3,A10337,2
    2026-10-01T09:13:40.5,A10338,4
    2026-10-01T09:13:46.2,A10339,1
    2026-10-01T09:13:47.4,A10340,1
    2026-10-01T09:13:56.3,A10341,1
    2026-10-01T09:14:03.5,A10342,4
    2026-10-01T09:14:04.1,A10343,1
    2026-10-01T09:14:08.3,A10344,4
    2026-10-01T09:14:09.3,A10345,4
    2026-10-01T09:14:09.8,A10346,2
    2026-10-01T09:14:10.9,A10347,3
    2026-10-01T09:14:13.3,A10348,4
    2026-10-01T09:14:15.2,A10349,1
    2026-10-01T09:14:16.7,A10350,3
    2026-10-01T09:14:20.4,A10351,2
    2026-10-01T09:14:22.5,A10352,1
    2026-10-01T09:14:23.0,A10353,2
    2026-10-01T09:14:25.4,A10354,1
    2026-10-01T09:14:25.8,A10355,1
    2026-10-01T09:14:31.1,A10356,4
    2026-10-01T09:14:38.2,A10357,2
    2026-10-01T09:14:42.2,A10358,1
    2026-10-01T09:14:46.5,A10359,1
    2026-10-01T09:14:49.4,A10360,1
    2026-10-01T09:14:53.2,A10361,4
    2026-10-01T09:14:55.6,A10362,1
    2026-10-01T09:14:55.8,A10363,1
    2026-10-01T09:14:56.9,A10364,2
    2026-10-01T09:15:00.1,A10365,4
    2026-10-01T09:15:00.4,A10366,1
    2026-10-01T09:15:00.5,A10367,4
    2026-10-01T09:15:02.9,A10368,1
    2026-10-01T09:15:03.6,A10369,1
    2026-10-01T09:15:04.2,A10370,2
    2026-10-01T09:15:06.3,A10371,1
    2026-10-01T09:15:06.7,A10372,1
    2026-10-01T09:15:06.8,A10373,3
    2026-10-01T09:15:07.3,A10374,1
    2026-10-01T09:15:07.4,A10375,1
    2026-10-01T09:15:09.0,A10376,2
    2026-10-01T09:15:09.5,A10377,2
    2026-10-01T09:15:09.6,A10378,1
    2026-10-01T09:15:09.7,A10379,4
    2026-10-01T09:15:10.3,A10380,3
    2026-10-01T09:15:10.6,A10381,4
    2026-10-01T09:15:10.7,A10382,1
    2026-10-01T09:15:10.7,A10383,2
    2026-10-01T09:15:10.9,A10384,3
    2026-10-01T09:15:11.1,A10385,1
    2026-10-01T09:15:11.5,A10386,3
    2026-10-01T09:15:12.7,A10387,2
    2026-10-01T09:15:13.4,A10388,4
    2026-10-01T09:15:14.2,A10389,1
    2026-10-01T09:15:14.5,A10390,2
    2026-10-01T09:15:14.8,A10391,2
    2026-10-01T09:15:14.9,A10392,1
    2026-10-01T09:15:15.2,A10393,2
    2026-10-01T09:15:15.6,A10394,1
    2026-10-01T09:15:15.9,A10395,4
    2026-10-01T09:15:16.2,A10396,3
    2026-10-01T09:15:16.3,A10397,1
    2026-10-01T09:15:18.0,A10398,3
    2026-10-01T09:15:19.1,A10399,2
    2026-10-01T09:15:19.2,A10400,1
    2026-10-01T09:15:19.7,A10401,3
    2026-10-01T09:15:19.7,A10402,1
    2026-10-01T09:15:20.3,A10403,3
    2026-10-01T09:15:20.3,A10404,2
    2026-10-01T09:15:23.6,A10405,2
    2026-10-01T09:15:23.7,A10406,1
    2026-10-01T09:15:23.9,A10407,1
    2026-10-01T09:15:24.8,A10408,3
    2026-10-01T09:15:25.6,A10409,1
    2026-10-01T09:15:26.2,A10410,2
    2026-10-01T09:15:26.2,A10411,1
    2026-10-01T09:15:26.9,A10412,1
    2026-10-01T09:15:27.3,A10413,4
    2026-10-01T09:15:28.9,A10414,2
    2026-10-01T09:15:29.0,A10415,2
    2026-10-01T09:15:29.6,A10416,1
    2026-10-01T09:15:32.2,A10417,1
    2026-10-01T09:15:32.4,A10418,2
    2026-10-01T09:15:33.6,A10419,2
    2026-10-01T09:15:35.2,A10420,4
    2026-10-01T09:15:35.4,A10421,2
    2026-10-01T09:15:36.2,A10422,1
    2026-10-01T09:15:36.3,A10423,1
    2026-10-01T09:15:36.3,A10424,3
    2026-10-01T09:15:36.6,A10425,4
    2026-10-01T09:15:37.0,A10426,1
    2026-10-01T09:15:37.4,A10427,3
    2026-10-01T09:15:37.8,A10428,4
    2026-10-01T09:15:38.4,A10429,3
    2026-10-01T09:15:38.9,A10430,2
    2026-10-01T09:15:39.5,A10431,1
    2026-10-01T09:15:40.8,A10432,4
    2026-10-01T09:15:41.1,A10433,3
    2026-10-01T09:15:41.3,A10434,4
    2026-10-01T09:15:41.7,A10435,3
    2026-10-01T09:15:41.7,A10436,2
    2026-10-01T09:15:43.8,A10437,2
    2026-10-01T09:15:45.3,A10438,1
    2026-10-01T09:15:46.1,A10439,1
    2026-10-01T09:15:46.2,A10440,1
    2026-10-01T09:15:46.6,A10441,1
    2026-10-01T09:15:46.7,A10442,2
    2026-10-01T09:15:47.0,A10443,4
    2026-10-01T09:15:47.1,A10444,2
    2026-10-01T09:15:47.2,A10445,4
    2026-10-01T09:15:47.6,A10446,3
    2026-10-01T09:15:48.7,A10447,1
    2026-10-01T09:15:48.7,A10448,4
    2026-10-01T09:15:49.4,A10449,1
    2026-10-01T09:15:49.5,A10450,2
    2026-10-01T09:15:49.5,A10451,1
    2026-10-01T09:15:49.9,A10452,3
    2026-10-01T09:15:50.4,A10453,1
    2026-10-01T09:15:51.6,A10454,2
    2026-10-01T09:15:51.8,A10455,1
    2026-10-01T09:15:51.8,A10456,3
    2026-10-01T09:15:53.2,A10457,3
    2026-10-01T09:15:55.0,A10458,2
    2026-10-01T09:15:55.9,A10459,1
    2026-10-01T09:15:56.6,A10460,1
    2026-10-01T09:15:56.7,A10461,2
    2026-10-01T09:15:56.7,A10462,1
    2026-10-01T09:15:57.0,A10463,2
    2026-10-01T09:15:57.7,A10464,1
    2026-10-01T09:15:58.9,A10465,2
    2026-10-01T09:15:59.3,A10466,2
    2026-10-01T09:15:59.5,A10467,1
    2026-10-01T09:15:59.7,A10468,2
    2026-10-01T09:16:00.3,A10469,2
    2026-10-01T09:16:01.4,A10470,1
    2026-10-01T09:16:01.4,A10471,1
    2026-10-01T09:16:01.6,A10472,2
    2026-10-01T09:16:02.6,A10473,1
    2026-10-01T09:16:03.0,A10474,4
    2026-10-01T09:16:03.0,A10475,1
    2026-10-01T09:16:03.8,A10476,1
    2026-10-01T09:16:04.1,A10477,1
    2026-10-01T09:16:05.7,A10478,2
    2026-10-01T09:16:06.0,A10479,1
    2026-10-01T09:16:06.2,A10480,1
    2026-10-01T09:16:06.3,A10481,2
    2026-10-01T09:16:06.5,A10482,3
    2026-10-01T09:16:06.7,A10483,2
    2026-10-01T09:16:07.9,A10484,4
    2026-10-01T09:16:08.5,A10485,1
    2026-10-01T09:16:09.4,A10486,1
    2026-10-01T09:16:09.8,A10487,1
    2026-10-01T09:16:10.4,A10488,1
    2026-10-01T09:16:12.3,A10489,1
    2026-10-01T09:16:13.6,A10490,1
    2026-10-01T09:16:14.1,A10491,3
    2026-10-01T09:16:14.5,A10492,3
    2026-10-01T09:16:14.8,A10493,1
    2026-10-01T09:16:14.8,A10494,2
    2026-10-01T09:16:15.1,A10495,1
    2026-10-01T09:16:15.3,A10496,2
    2026-10-01T09:16:15.3,A10497,1
    2026-10-01T09:16:15.8,A10498,1
    2026-10-01T09:16:16.8,A10499,3
    2026-10-01T09:16:17.4,A10500,3
    ,A19999,2
    2026-10-01T09:16:17.8,A10501,1
    2026-10-01T09:16:18.7,A10502,1
    2026-10-01T09:16:19.0,A10503,1
    2026-10-01T09:16:19.1,A10504,1
    2026-10-01T09:16:19.1,A10505,1
    2026-10-01T09:16:20.1,A10506,1
    2026-10-01T09:16:20.6,A10507,1
    2026-10-01T09:16:21.3,A10508,2
    2026-10-01T09:16:22.1,A10509,3
    2026-10-01T09:16:22.2,A10510,1
    2026-10-01T09:16:22.9,A10511,2
    2026-10-01T09:16:23.2,A10512,2
    2026-10-01T09:16:24.0,A10513,2
    2026-10-01T09:16:24.2,A10514,3
    2026-10-01T09:16:25.9,A10515,4
    2026-10-01T09:16:26.7,A10516,1
    2026-10-01T09:16:27.3,A10517,3
    2026-10-01T09:16:27.5,A10518,4
    2026-10-01T09:16:28.2,A10519,1
    2026-10-01T09:16:28.4,A10520,2
    2026-10-01T09:16:28.8,A10521,1
    2026-10-01T09:16:28.8,A10522,1
    2026-10-01T09:16:30.3,A10523,2
    2026-10-01T09:16:32.4,A10524,3
    2026-10-01T09:16:32.9,A10525,3
    2026-10-01T09:16:33.1,A10526,1
    2026-10-01T09:16:33.4,A10527,2
    2026-10-01T09:16:33.7,A10528,2
    2026-10-01T09:16:34.4,A10529,3
    2026-10-01T09:16:35.3,A10530,1
    2026-10-01T09:16:35.7,A10531,2
    2026-10-01T09:16:36.0,A10532,4
    2026-10-01T09:16:36.4,A10533,2
    2026-10-01T09:16:38.9,A10534,4
    2026-10-01T09:16:38.9,A10535,1
    2026-10-01T09:16:39.3,A10536,2
    2026-10-01T09:16:39.6,A10537,1
    2026-10-01T09:16:39.9,A10538,4
    2026-10-01T09:16:40.1,A10539,1
    2026-10-01T09:16:40.3,A10540,2
    2026-10-01T09:16:40.8,A10541,2
    2026-10-01T09:16:42.1,A10542,3
    2026-10-01T09:16:42.9,A10543,1
    2026-10-01T09:16:43.0,A10544,2
    2026-10-01T09:16:43.2,A10545,2
    2026-10-01T09:16:43.9,A10546,1
    2026-10-01T09:16:44.4,A10547,2
    2026-10-01T09:16:44.5,A10548,1
    2026-10-01T09:16:45.3,A10549,1
    2026-10-01T09:16:47.4,A10550,1
    2026-10-01T09:16:47.9,A10551,2
    2026-10-01T09:16:48.1,A10552,1
    2026-10-01T09:16:48.5,A10553,2
    2026-10-01T09:16:49.3,A10554,1
    2026-10-01T09:16:50.7,A10555,2
    2026-10-01T09:16:50.7,A10556,1
    2026-10-01T09:16:50.9,A10557,1
    2026-10-01T09:16:51.1,A10558,2
    2026-10-01T09:16:51.4,A10559,2
    2026-10-01T09:16:52.1,A10560,2
    2026-10-01T09:16:53.5,A10561,2
    2026-10-01T09:16:55.6,A10562,2
    2026-10-01T09:16:56.6,A10563,1
    2026-10-01T09:16:57.0,A10564,1
    2026-10-01T09:16:57.0,A10565,2
    2026-10-01T09:16:57.4,A10566,2
    2026-10-01T09:16:58.4,A10567,2
    2026-10-01T09:16:58.4,A10568,2
    2026-10-01T09:16:58.7,A10569,1
    2026-10-01T09:16:58.7,A10570,2
    2026-10-01T09:16:59.2,A10571,2
    2026-10-01T09:16:59.3,A10572,2
    2026-10-01T09:17:01.1,A10573,2
    2026-10-01T09:17:01.5,A10574,3
    2026-10-01T09:17:01.7,A10575,4
    2026-10-01T09:17:02.1,A10576,1
    2026-10-01T09:17:02.5,A10577,2
    2026-10-01T09:17:02.8,A10578,3
    2026-10-01T09:17:02.9,A10579,2
    2026-10-01T09:17:03.6,A10580,3
    2026-10-01T09:17:03.7,A10581,2
    2026-10-01T09:17:04.6,A10582,3
    2026-10-01T09:17:06.5,A10583,1
    2026-10-01T09:17:06.7,A10584,1
    2026-10-01T09:17:07.2,A10585,1
    2026-10-01T09:17:07.3,A10586,1
    2026-10-01T09:17:07.5,A10587,1
    2026-10-01T09:17:08.2,A10588,2
    2026-10-01T09:17:08.4,A10589,1
    2026-10-01T09:17:08.8,A10590,3
    2026-10-01T09:17:09.3,A10591,2
    2026-10-01T09:17:10.0,A10592,2
    2026-10-01T09:17:10.3,A10593,3
    2026-10-01T09:17:12.3,A10594,2
    2026-10-01T09:17:13.4,A10595,1
    2026-10-01T09:17:13.5,A10596,1
    2026-10-01T09:17:13.9,A10597,2
    2026-10-01T09:17:14.0,A10598,3
    2026-10-01T09:17:14.1,A10599,2
    2026-10-01T09:17:14.8,A10600,1
    2026-10-01T09:17:15.5,A10601,2
    2026-10-01T09:17:16.0,A10602,1
    2026-10-01T09:17:16.0,A10603,1
    2026-10-01T09:17:16.1,A10604,3
    2026-10-01T09:17:17.0,A10605,2
    2026-10-01T09:17:17.0,A10606,1
    2026-10-01T09:17:17.1,A10607,1
    2026-10-01T09:17:18.2,A10608,1
    2026-10-01T09:17:18.2,A10609,1
    2026-10-01T09:17:18.8,A10610,2
    2026-10-01T09:17:19.1,A10611,2
    2026-10-01T09:17:19.6,A10612,3
    2026-10-01T09:17:19.8,A10613,1
    2026-10-01T09:17:19.8,A10614,1
    2026-10-01T09:17:20.3,A10615,3
    2026-10-01T09:17:21.4,A10616,1
    2026-10-01T09:17:21.7,A10617,2
    2026-10-01T09:17:22.7,A10618,1
    2026-10-01T09:17:23.5,A10619,4
    2026-10-01T09:17:24.9,A10620,3
    2026-10-01T09:17:27.6,A10621,4
    2026-10-01T09:17:27.7,A10622,1
    2026-10-01T09:17:28.5,A10623,2
    2026-10-01T09:17:28.7,A10624,3
    2026-10-01T09:17:28.9,A10625,2
    2026-10-01T09:17:29.5,A10626,3
    2026-10-01T09:17:29.6,A10627,4
    2026-10-01T09:17:30.6,A10628,1
    2026-10-01T09:17:31.7,A10629,1
    2026-10-01T09:17:31.7,A10630,4
    2026-10-01T09:17:33.1,A10631,4
    2026-10-01T09:17:33.3,A10632,1
    2026-10-01T09:17:33.4,A10633,1
    2026-10-01T09:17:33.6,A10634,2
    2026-10-01T09:17:33.7,A10635,1
    2026-10-01T09:17:34.2,A10636,2
    2026-10-01T09:17:34.7,A10637,1
    2026-10-01T09:17:35.2,A10638,1
    2026-10-01T09:17:36.5,A10639,4
    2026-10-01T09:17:36.8,A10640,2
    2026-10-01T09:17:36.9,A10641,4
    2026-10-01T09:17:37.1,A10642,4
    2026-10-01T09:17:37.6,A10643,1
    2026-10-01T09:17:38.1,A10644,1
    2026-10-01T09:17:38.2,A10645,1
    2026-10-01T09:17:38.6,A10646,2
    2026-10-01T09:17:39.4,A10647,2
    2026-10-01T09:17:39.5,A10648,1
    2026-10-01T09:17:39.5,A10649,1
    2026-10-01T09:17:39.9,A10650,1
    2026-10-01T09:17:41.3,A10651,1
    2026-10-01T09:17:42.5,A10652,1
    2026-10-01T09:17:42.5,A10653,3
    2026-10-01T09:17:44.1,A10654,3
    2026-10-01T09:17:44.7,A10655,3
    2026-10-01T09:17:45.3,A10656,1
    2026-10-01T09:17:45.6,A10657,2
    2026-10-01T09:17:46.1,A10658,1
    2026-10-01T09:17:47.2,A10659,1
    2026-10-01T09:17:47.4,A10660,1
    2026-10-01T09:17:48.2,A10661,1
    2026-10-01T09:17:50.6,A10662,1
    2026-10-01T09:17:51.0,A10663,2
    2026-10-01T09:17:51.1,A10664,3
    2026-10-01T09:17:51.5,A10665,2
    2026-10-01T09:17:51.6,A10666,2
    2026-10-01T09:17:52.3,A10667,1
    2026-10-01T09:17:53.0,A10668,2
    2026-10-01T09:17:53.0,A10669,2
    2026-10-01T09:17:53.2,A10670,3
    2026-10-01T09:17:53.4,A10671,4
    2026-10-01T09:17:53.5,A10672,1
    2026-10-01T09:17:54.0,A10673,1
    2026-10-01T09:17:54.0,A10674,3
    2026-10-01T09:17:54.3,A10675,3
    2026-10-01T09:17:54.4,A10676,1
    2026-10-01T09:17:54.8,A10677,4
    2026-10-01T09:17:55.6,A10678,3
    2026-10-01T09:17:56.0,A10679,3
    2026-10-01T09:17:58.7,A10680,1
    2026-10-01T09:17:58.9,A10681,2
    2026-10-01T09:18:00.2,A10682,1
    2026-10-01T09:18:03.0,A10683,2
    2026-10-01T09:18:04.4,A10684,4
    2026-10-01T09:18:06.5,A10685,2
    2026-10-01T09:18:06.7,A10686,1
    2026-10-01T09:18:10.3,A10687,1
    2026-10-01T09:18:10.5,A10688,4
    2026-10-01T09:18:12.1,A10689,1
    2026-10-01T09:18:13.0,A10690,4
    2026-10-01T09:18:16.4,A10691,2
    2026-10-01T09:18:17.0,A10692,3
    2026-10-01T09:18:17.9,A10693,1
    2026-10-01T09:18:19.6,A10694,1
    2026-10-01T09:18:20.6,A10695,1
    2026-10-01T09:18:26.2,A10696,3
    2026-10-01T09:18:29.3,A10697,1
    2026-10-01T09:18:33.9,A10698,3
    2026-10-01T09:18:35.1,A10699,3
    2026-10-01T09:18:35.6,A10700,2
    2026-10-01T09:18:39.5,A10701,1
    2026-10-01T09:18:40.1,A10702,1
    2026-10-01T09:18:42.9,A10703,2
    2026-10-01T09:18:43.9,A10704,1
    2026-10-01T09:18:47.6,A10705,4
    2026-10-01T09:18:48.8,A10706,2
    2026-10-01T09:18:52.7,A10707,1
    2026-10-01T09:18:53.9,A10708,3
    2026-10-01T09:18:54.3,A10709,2
    2026-10-01T09:18:57.5,A10710,4
    2026-10-01T09:19:00.0,A10711,1
    2026-10-01T09:19:00.4,A10712,1
    2026-10-01T09:19:01.1,A10713,1
    2026-10-01T09:19:05.4,A10714,1
    2026-10-01T09:19:06.3,A10715,1
    2026-10-01T09:19:10.7,A10716,3
    2026-10-01T09:19:12.1,A10717,4
    2026-10-01T09:19:12.5,A10718,1
    2026-10-01T09:19:14.8,A10719,2
    2026-10-01T09:19:15.5,A10720,2
    2026-10-01T09:19:24.0,A10721,1
    2026-10-01T09:19:26.0,A10722,2
    2026-10-01T09:19:26.3,A10723,2
    2026-10-01T09:19:27.1,A10724,2
    2026-10-01T09:19:28.6,A10725,1
    2026-10-01T09:19:29.8,A10726,2
    2026-10-01T09:19:29.8,A10727,2
    2026-10-01T09:19:32.8,A10728,3
    2026-10-01T09:19:35.5,A10729,2
    2026-10-01T09:19:36.5,A10730,2
    2026-10-01T09:19:39.2,A10731,2
    2026-10-01T09:19:45.3,A10732,2
    2026-10-01T09:19:51.0,A10733,2
    2026-10-01T09:19:55.5,A10734,1
    2026-10-01T09:20:02.7,A10735,2
    2026-10-01T09:20:05.3,A10736,2
    2026-10-01T09:20:07.2,A10737,3
    2026-10-01T09:20:07.8,A10738,2
    2026-10-01T09:20:08.8,A10739,4
    2026-10-01T09:20:09.8,A10740,1
    2026-10-01T09:20:15.9,A10741,1
    2026-10-01T09:20:18.9,A10742,2
    2026-10-01T09:20:19.0,A10743,1
    2026-10-01T09:20:20.9,A10744,2
    2026-10-01T09:20:21.6,A10745,2
    2026-10-01T09:20:22.6,A10746,4
    2026-10-01T09:20:25.0,A10747,1
    2026-10-01T09:20:26.3,A10748,2
    2026-10-01T09:20:29.9,A10749,2
    2026-10-01T09:20:31.4,A10750,3
    2026-10-01T09:20:36.7,A10751,1
    2026-10-01T09:20:37.7,A10752,1
    2026-10-01T09:20:37.8,A10753,2
    2026-10-01T09:20:38.3,A10754,4
    2026-10-01T09:20:38.7,A10755,2
    2026-10-01T09:20:43.2,A10756,1
    2026-10-01T09:20:43.9,A10757,4
    2026-10-01T09:20:44.0,A10758,3
    2026-10-01T09:20:44.5,A10759,4
    2026-10-01T09:20:46.0,A10760,2
    2026-10-01T09:20:46.8,A10761,2
    2026-10-01T09:20:49.1,A10762,3
    2026-10-01T09:20:49.3,A10763,4
    2026-10-01T09:20:52.1,A10764,2
    2026-10-01T09:20:54.0,A10765,1
    2026-10-01T09:20:54.0,A10766,2
    2026-10-01T09:20:54.3,A10767,2
    2026-10-01T09:20:55.2,A10768,1
    2026-10-01T09:20:55.8,A10769,1
    2026-10-01T09:20:57.3,A10770,1
    2026-10-01T09:20:59.5,A10771,1
    2026-10-01T09:20:59.9,A10772,3
    2026-10-01T09:21:00.8,A10773,3
    2026-10-01T09:21:02.8,A10774,2
    2026-10-01T09:21:05.8,A10775,1
    2026-10-01T09:21:08.5,A10776,1
    2026-10-01T09:21:10.5,A10777,1
    2026-10-01T09:21:10.7,A10778,2
    2026-10-01T09:21:11.5,A10779,1
    2026-10-01T09:21:12.8,A10780,4
    2026-10-01T09:21:13.3,A10781,2
    2026-10-01T09:21:16.4,A10782,1
    2026-10-01T09:21:27.0,A10783,3
    2026-10-01T09:21:37.7,A10784,4
    2026-10-01T09:21:43.4,A10785,3
    2026-10-01T09:21:46.0,A10786,2
    2026-10-01T09:21:47.0,A10787,1
    2026-10-01T09:21:48.0,A10788,2
    2026-10-01T09:21:50.2,A10789,4
    2026-10-01T09:21:50.9,A10790,2
    2026-10-01T09:21:56.0,A10791,1
    2026-10-01T09:22:00.4,A10792,2
    2026-10-01T09:22:00.4,A10793,4
    2026-10-01T09:22:02.0,A10794,2
    2026-10-01T09:22:02.1,A10795,1
    2026-10-01T09:22:06.0,A10796,1
    2026-10-01T09:22:06.7,A10797,1
    2026-10-01T09:22:10.1,A10798,1
    2026-10-01T09:22:10.6,A10799,1
    2026-10-01T09:22:11.4,A10800,2
    2026-10-01T09:22:15.8,A10801,4
    2026-10-01T09:22:17.0,A10802,2
    2026-10-01T09:22:17.6,A10803,4
    2026-10-01T09:22:17.7,A10804,1
    2026-10-01T09:22:19.0,A10805,1
    2026-10-01T09:22:19.1,A10806,1
    2026-10-01T09:22:22.2,A10807,1
    2026-10-01T09:22:24.8,A10808,1
    2026-10-01T09:22:27.5,A10809,1
    2026-10-01T09:22:30.9,A10810,1
    2026-10-01T09:22:31.8,A10811,2
    2026-10-01T09:22:33.3,A10812,2
    2026-10-01T09:22:33.6,A10813,1
    2026-10-01T09:22:35.3,A10814,2
    2026-10-01T09:22:37.0,A10815,2
    2026-10-01T09:22:38.0,A10816,1
    2026-10-01T09:22:38.9,A10817,2
    2026-10-01T09:22:39.9,A10818,2
    2026-10-01T09:22:40.3,A10819,1
    2026-10-01T09:22:51.0,A10820,1
    2026-10-01T09:22:55.8,A10821,1
    2026-10-01T09:22:56.2,A10822,1
    2026-10-01T09:22:57.0,A10823,3
    2026-10-01T09:23:04.0,A10824,2
    2026-10-01T09:23:08.9,A10825,1
    2026-10-01T09:23:10.6,A10826,1
    2026-10-01T09:23:11.8,A10827,2
    2026-10-01T09:23:12.0,A10828,1
    2026-10-01T09:23:14.3,A10829,2
    2026-10-01T09:23:14.8,A10830,4
    2026-10-01T09:23:16.3,A10831,2
    2026-10-01T09:23:16.9,A10832,2
    2026-10-01T09:23:18.6,A10833,4
    2026-10-01T09:23:20.4,A10834,1
    2026-10-01T09:23:22.1,A10835,3
    2026-10-01T09:23:25.8,A10836,1
    2026-10-01T09:23:26.6,A10837,2
    2026-10-01T09:23:31.5,A10838,1
    2026-10-01T09:23:33.1,A10839,1
    2026-10-01T09:23:35.0,A10840,1
    2026-10-01T09:23:39.4,A10841,4
    2026-10-01T09:23:40.3,A10842,2
    2026-10-01T09:23:54.3,A10843,3
    2026-10-01T09:23:55.5,A10844,2
    2026-10-01T09:23:57.8,A10845,2
    2026-10-01T09:23:59.6,A10846,3
    2026-10-01T09:24:00.0,A10847,4
    2026-10-01T09:24:01.9,A10848,2
    2026-10-01T09:24:11.2,A10849,1
    2026-10-01T09:24:14.3,A10850,2
    2026-10-01T09:24:14.7,A10851,1
    2026-10-01T09:24:18.7,A10852,3
    2026-10-01T09:24:21.2,A10853,1
    2026-10-01T09:24:21.4,A10854,2
    2026-10-01T09:24:24.0,A10855,3
    2026-10-01T09:24:24.1,A10856,1
    2026-10-01T09:24:27.8,A10857,1
    2026-10-01T09:24:34.5,A10858,2
    2026-10-01T09:24:35.0,A10859,1
    2026-10-01T09:24:35.7,A10860,1
    2026-10-01T09:24:37.6,A10861,3
    2026-10-01T09:24:38.6,A10862,2
    2026-10-01T09:24:40.1,A10863,4
    2026-10-01T09:24:40.6,A10864,3
    2026-10-01T09:24:40.7,A10865,1
    2026-10-01T09:24:41.2,A10866,2
    2026-10-01T09:24:41.6,A10867,2
    2026-10-01T09:24:44.0,A10868,2
    2026-10-01T09:24:45.7,A10869,3
    2026-10-01T09:24:47.5,A10870,2
    2026-10-01T09:24:47.6,A10871,1
    2026-10-01T09:24:48.2,A10872,1
    2026-10-01T09:24:49.3,A10873,3
    2026-10-01T09:24:51.1,A10874,1
    2026-10-01T09:24:52.6,A10875,2
    2026-10-01T09:24:55.9,A10876,3
    2026-10-01T09:24:56.3,A10877,4
    2026-10-01T09:24:57.2,A10878,1
    2026-10-01T09:25:00.2,A10879,2
    2026-10-01T09:25:00.3,A10880,3
    2026-10-01T09:25:00.3,A10881,3
    2026-10-01T09:25:00.6,A10882,3
    2026-10-01T09:25:02.7,A10883,4
    2026-10-01T09:25:05.6,A10884,1
    2026-10-01T09:25:09.6,A10885,3
    2026-10-01T09:25:10.3,A10886,1
    2026-10-01T09:25:13.7,A10887,1
    2026-10-01T09:25:14.1,A10888,1
    2026-10-01T09:25:14.6,A10889,1
    2026-10-01T09:25:18.6,A10890,3
    2026-10-01T09:25:19.9,A10891,1
    2026-10-01T09:25:21.3,A10892,1
    2026-10-01T09:25:25.5,A10893,3
    2026-10-01T09:25:26.0,A10894,1
    2026-10-01T09:25:26.6,A10895,1
    2026-10-01T09:25:34.8,A10896,4
    2026-10-01T09:25:35.4,A10897,1
    2026-10-01T09:25:35.8,A10898,1
    2026-10-01T09:25:47.2,A10899,2
    2026-10-01T09:25:48.5,A10900,2
    2026-10-01T09:25:49.8,A10901,2
    2026-10-01T09:25:54.5,A10902,4
    2026-10-01T09:25:57.4,A10903,1
    2026-10-01T09:26:05.6,A10904,1
    2026-10-01T09:26:08.0,A10905,1
    2026-10-01T09:26:09.3,A10906,1
    2026-10-01T09:26:16.4,A10907,1
    2026-10-01T09:26:18.6,A10908,2
    2026-10-01T09:26:18.8,A10909,1
    2026-10-01T09:26:24.2,A10910,4
    2026-10-01T09:26:27.4,A10911,2
    2026-10-01T09:26:27.7,A10912,1
    2026-10-01T09:26:27.9,A10913,4
    2026-10-01T09:26:30.9,A10914,1
    2026-10-01T09:26:33.2,A10915,2
    2026-10-01T09:26:33.6,A10916,2
    2026-10-01T09:26:34.1,A10917,1
    2026-10-01T09:26:36.5,A10918,2
    2026-10-01T09:26:37.0,A10919,2
    2026-10-01T09:26:44.1,A10920,4
    2026-10-01T09:26:53.8,A10921,1
    2026-10-01T09:26:53.8,A10922,2
    2026-10-01T09:27:02.3,A10923,2
    2026-10-01T09:27:04.8,A10924,1
    2026-10-01T09:27:10.6,A10925,4
    2026-10-01T09:27:14.3,A10926,3
    2026-10-01T09:27:15.1,A10927,2
    2026-10-01T09:27:16.2,A10928,1
    2026-10-01T09:27:16.2,A10929,1
    2026-10-01T09:27:18.0,A10930,1
    2026-10-01T09:27:23.1,A10931,1
    2026-10-01T09:27:27.5,A10932,2
    2026-10-01T09:27:29.1,A10933,1
    2026-10-01T09:27:29.5,A10934,1
    2026-10-01T09:27:33.2,A10935,1
    2026-10-01T09:27:35.2,A10936,1
    2026-10-01T09:27:43.5,A10937,4
    2026-10-01T09:27:44.9,A10938,1
    2026-10-01T09:27:47.2,A10939,1
    2026-10-01T09:27:49.3,A10940,2
    2026-10-01T09:27:55.7,A10941,2
    2026-10-01T09:27:58.3,A10942,2
    2026-10-01T09:27:59.3,A10943,1
    2026-10-01T09:28:00.0,A10944,1
    2026-10-01T09:28:02.7,A10945,1
    2026-10-01T09:28:04.2,A10946,1
    2026-10-01T09:28:05.2,A10947,1
    2026-10-01T09:28:09.3,A10948,1
    2026-10-01T09:28:11.1,A10949,1
    2026-10-01T09:28:12.9,A10950,4
    2026-10-01T09:28:13.2,A10951,3
    2026-10-01T09:28:13.9,A10952,2
    2026-10-01T09:28:14.0,A10953,2
    2026-10-01T09:28:16.1,A10954,4
    2026-10-01T09:28:16.3,A10955,3
    2026-10-01T09:28:22.4,A10956,4
    2026-10-01T09:28:24.4,A10957,3
    2026-10-01T09:28:25.5,A10958,2
    2026-10-01T09:28:28.0,A10959,1
    2026-10-01T09:28:30.0,A10960,2
    2026-10-01T09:28:31.5,A10961,1
    2026-10-01T09:28:33.0,A10962,2
    2026-10-01T09:28:33.1,A10963,2
    2026-10-01T09:28:38.5,A10964,2
    2026-10-01T09:28:38.9,A10965,2
    2026-10-01T09:28:39.1,A10966,1
    2026-10-01T09:28:39.4,A10967,1
    2026-10-01T09:28:41.2,A10968,3
    2026-10-01T09:28:41.9,A10969,1
    2026-10-01T09:28:50.4,A10970,1
    2026-10-01T09:28:53.7,A10971,2
    2026-10-01T09:28:53.9,A10972,1
    2026-10-01T09:28:56.1,A10973,1
    2026-10-01T09:28:56.4,A10974,1
    2026-10-01T09:29:04.3,A10975,1
    2026-10-01T09:29:09.9,A10976,1
    2026-10-01T09:29:12.9,A10977,1
    2026-10-01T09:29:13.8,A10978,2
    2026-10-01T09:29:15.3,A10979,3
    2026-10-01T09:29:16.2,A10980,1
    2026-10-01T09:29:21.6,A10981,1
    2026-10-01T09:29:24.4,A10982,2
    2026-10-01T09:29:25.6,A10983,1
    2026-10-01T09:29:27.3,A10984,4
    2026-10-01T09:29:31.8,A10985,1
    2026-10-01T09:29:33.1,A10986,2
    2026-10-01T09:29:34.7,A10987,4
    2026-10-01T09:29:36.9,A10988,2
    2026-10-01T09:29:38.2,A10989,1
    2026-10-01T09:29:41.7,A10990,1
    2026-10-01T09:29:43.8,A10991,1
    2026-10-01T09:29:46.0,A10992,2
    2026-10-01T09:29:47.5,A10993,4
    2026-10-01T09:29:47.6,A10994,2
    2026-10-01T09:29:54.5,A10995,1
    2026-10-01T09:29:55.7,A10996,4
    2026-10-01T09:29:55.7,A10997,2
    2026-10-01T09:29:57.2,A10998,3
    2026-10-01T09:29:57.6,A10999,2
    2026-10-01T09:29:58.3,A11000,4
    2026-10-01T09:30:00.0,A11001,3
    2026-10-01T09:30:00.7,A11002,4
    2026-10-01T09:30:02.1,A11003,1
    2026-10-01T09:30:05.3,A11004,1
    2026-10-01T09:30:05.3,A11005,3
    2026-10-01T09:30:07.5,A11006,1
    2026-10-01T09:30:09.3,A11007,1
    2026-10-01T09:30:16.6,A11008,4
    2026-10-01T09:30:16.9,A11009,4
    2026-10-01T09:30:18.0,A11010,1
    2026-10-01T09:30:18.5,A11011,1
    2026-10-01T09:30:18.7,A11012,1
    2026-10-01T09:30:19.2,A11013,2
    2026-10-01T09:30:20.4,A11014,1
    2026-10-01T09:30:20.7,A11015,2
    2026-10-01T09:30:21.0,A11016,2
    2026-10-01T09:30:31.9,A11017,1
    2026-10-01T09:30:33.1,A11018,1
    2026-10-01T09:30:33.1,A11019,4
    2026-10-01T09:30:33.7,A11020,4
    2026-10-01T09:30:34.4,A11021,1
    2026-10-01T09:30:38.2,A11022,4
    2026-10-01T09:30:40.0,A11023,1
    2026-10-01T09:30:45.8,A11024,1
    2026-10-01T09:30:46.0,A11025,2
    2026-10-01T09:30:46.4,A11026,2
    2026-10-01T09:30:52.2,A11027,4
    2026-10-01T09:30:52.8,A11028,4
    2026-10-01T09:30:57.2,A11029,1
    2026-10-01T09:31:01.1,A11030,1
    2026-10-01T09:31:03.0,A11031,1
    2026-10-01T09:31:08.5,A11032,1
    2026-10-01T09:31:10.4,A11033,1
    2026-10-01T09:31:10.5,A11034,1
    2026-10-01T09:31:18.1,A11035,3
    2026-10-01T09:31:27.3,A11036,1
    2026-10-01T09:31:30.1,A11037,3
    2026-10-01T09:31:34.5,A11038,2
    2026-10-01T09:31:36.2,A11039,2
    2026-10-01T09:31:42.7,A11040,2
    2026-10-01T09:31:50.2,A11041,1
    2026-10-01T09:31:55.7,A11042,1
    2026-10-01T09:32:03.9,A11043,4
    2026-10-01T09:32:06.4,A11044,1
    2026-10-01T09:32:14.8,A11045,3
    2026-10-01T09:32:14.9,A11046,1
    2026-10-01T09:32:15.2,A11047,1
    2026-10-01T09:32:17.7,A11048,2
    2026-10-01T09:32:18.5,A11049,3
    2026-10-01T09:32:18.5,A11050,4
    2026-10-01T09:32:20.8,A11051,4
    2026-10-01T09:32:20.9,A11052,1
    2026-10-01T09:32:27.0,A11053,3
    2026-10-01T09:32:27.2,A11054,1
    2026-10-01T09:32:30.1,A11055,2
    2026-10-01T09:32:32.0,A11056,1
    2026-10-01T09:32:33.8,A11057,1
    2026-10-01T09:32:35.6,A11058,4
    2026-10-01T09:32:37.4,A11059,1
    2026-10-01T09:32:39.1,A11060,2
    2026-10-01T09:32:39.2,A11061,3
    2026-10-01T09:32:40.2,A11062,3
    2026-10-01T09:32:42.0,A11063,4
    2026-10-01T09:32:43.5,A11064,1
    2026-10-01T09:32:44.2,A11065,1
    2026-10-01T09:32:44.2,A11066,1
    2026-10-01T09:32:45.4,A11067,2
    2026-10-01T09:32:45.6,A11068,1
    2026-10-01T09:32:48.3,A11069,2
    2026-10-01T09:32:48.8,A11070,2
    2026-10-01T09:32:49.4,A11071,1
    2026-10-01T09:32:51.4,A11072,1
    2026-10-01T09:32:53.0,A11073,2
    2026-10-01T09:32:54.0,A11074,1
    2026-10-01T09:32:54.8,A11075,3
    2026-10-01T09:32:57.3,A11076,1
    2026-10-01T09:32:57.7,A11077,1
    2026-10-01T09:32:57.9,A11078,2
    2026-10-01T09:32:58.9,A11079,1
    2026-10-01T09:33:02.2,A11080,1
    2026-10-01T09:33:02.5,A11081,3
    2026-10-01T09:33:09.3,A11082,3
    2026-10-01T09:33:14.0,A11083,2
    2026-10-01T09:33:17.6,A11084,1
    2026-10-01T09:33:21.7,A11085,1
    2026-10-01T09:33:23.2,A11086,1
    2026-10-01T09:33:26.0,A11087,3
    2026-10-01T09:33:28.8,A11088,3
    2026-10-01T09:33:29.7,A11089,2
    2026-10-01T09:33:31.4,A11090,3
    2026-10-01T09:33:31.7,A11091,4
    2026-10-01T09:33:31.7,A11092,4
    2026-10-01T09:33:32.8,A11093,1
    2026-10-01T09:33:40.8,A11094,1
    2026-10-01T09:33:42.5,A11095,1
    2026-10-01T09:33:43.8,A11096,1
    2026-10-01T09:33:45.8,A11097,4
    2026-10-01T09:33:47.5,A11098,1
    2026-10-01T09:33:48.5,A11099,4
    2026-10-01T09:33:51.7,A11100,3
    2026-10-01T09:33:53.9,A11101,2
    2026-10-01T09:33:56.4,A11102,4
    2026-10-01T09:33:57.0,A11103,2
    2026-10-01T09:33:58.1,A11104,1
    2026-10-01T09:33:58.8,A11105,3
    2026-10-01T09:33:59.7,A11106,1
    2026-10-01T09:34:02.4,A11107,2
    2026-10-01T09:34:05.1,A11108,1
    2026-10-01T09:34:07.1,A11109,2
    2026-10-01T09:34:07.9,A11110,4
    2026-10-01T09:34:09.7,A11111,3
    2026-10-01T09:34:18.3,A11112,4
    2026-10-01T09:34:19.3,A11113,1
    2026-10-01T09:34:22.5,A11114,1
    2026-10-01T09:34:25.4,A11115,4
    2026-10-01T09:34:27.6,A11116,2
    2026-10-01T09:34:28.2,A11117,1
    2026-10-01T09:34:29.7,A11118,2
    2026-10-01T09:34:36.5,A11119,1
    2026-10-01T09:34:38.7,A11120,1
    2026-10-01T09:34:40.4,A11121,1
    2026-10-01T09:34:43.0,A11122,1
    2026-10-01T09:34:43.3,A11123,1
    2026-10-01T09:34:43.6,A11124,2
    2026-10-01T09:34:45.9,A11125,1
    2026-10-01T09:34:46.7,A11126,3
    2026-10-01T09:34:48.0,A11127,2
    2026-10-01T09:34:48.7,A11128,1
    2026-10-01T09:34:50.1,A11129,1
    2026-10-01T09:34:50.9,A11130,1
    2026-10-01T09:34:51.3,A11131,1
    2026-10-01T09:34:53.7,A11132,1
    2026-10-01T09:34:53.7,A11133,1
    2026-10-01T09:34:55.8,A11134,1
    2026-10-01T09:34:56.1,A11135,1
    2026-10-01T09:35:00.3,A11136,4
    2026-10-01T09:35:01.7,A11137,1
    2026-10-01T09:35:01.9,A11138,1
    2026-10-01T09:35:03.0,A11139,2
    2026-10-01T09:35:03.8,A11140,3
    2026-10-01T09:35:07.3,A11141,2
    2026-10-01T09:35:10.4,A11142,1
    2026-10-01T09:35:14.6,A11143,1
    2026-10-01T09:35:15.3,A11144,1
    2026-10-01T09:35:18.5,A11145,4
    2026-10-01T09:35:19.8,A11146,2
    2026-10-01T09:35:20.6,A11147,4
    2026-10-01T09:35:21.5,A11148,1
    2026-10-01T09:35:21.9,A11149,3
    2026-10-01T09:35:24.2,A11150,4
    2026-10-01T09:35:24.3,A11151,1
    2026-10-01T09:35:24.8,A11152,2
    2026-10-01T09:35:27.7,A11153,3
    2026-10-01T09:35:30.7,A11154,4
    2026-10-01T09:35:34.1,A11155,2
    2026-10-01T09:35:35.3,A11156,4
    2026-10-01T09:35:40.1,A11157,2
    2026-10-01T09:35:42.7,A11158,2
    2026-10-01T09:35:43.1,A11159,4
    2026-10-01T09:35:43.4,A11160,2
    2026-10-01T09:35:44.5,A11161,1
    2026-10-01T09:35:46.7,A11162,2
    2026-10-01T09:35:49.2,A11163,4
    2026-10-01T09:35:50.4,A11164,3
    2026-10-01T09:35:52.7,A11165,1
    2026-10-01T09:35:53.5,A11166,1
    2026-10-01T09:35:55.4,A11167,1
    2026-10-01T09:36:03.8,A11168,2
    2026-10-01T09:36:06.6,A11169,4
    2026-10-01T09:36:07.6,A11170,1
    2026-10-01T09:36:13.7,A11171,1
    2026-10-01T09:36:14.4,A11172,1
    2026-10-01T09:36:16.1,A11173,1
    2026-10-01T09:36:16.2,A11174,3
    2026-10-01T09:36:18.5,A11175,1
    2026-10-01T09:36:19.0,A11176,4
    2026-10-01T09:36:19.4,A11177,1
    2026-10-01T09:36:20.8,A11178,4
    2026-10-01T09:36:22.9,A11179,1
    2026-10-01T09:36:24.3,A11180,2
    2026-10-01T09:36:25.4,A11181,2
    2026-10-01T09:36:27.0,A11182,2
    2026-10-01T09:36:27.2,A11183,3
    2026-10-01T09:36:28.0,A11184,1
    2026-10-01T09:36:28.1,A11185,2
    2026-10-01T09:36:30.3,A11186,3
    2026-10-01T09:36:31.3,A11187,1
    2026-10-01T09:36:32.1,A11188,1
    2026-10-01T09:36:33.4,A11189,1
    2026-10-01T09:36:43.2,A11190,1
    2026-10-01T09:36:45.6,A11191,3
    2026-10-01T09:36:47.4,A11192,1
    2026-10-01T09:36:51.6,A11193,2
    2026-10-01T09:36:58.6,A11194,2
    2026-10-01T09:36:59.4,A11195,1
    2026-10-01T09:37:02.0,A11196,1
    2026-10-01T09:37:09.5,A11197,4
    2026-10-01T09:37:11.1,A11198,2
    2026-10-01T09:37:15.4,A11199,4
    2026-10-01T09:37:16.4,A11200,1
    2026-10-01T09:37:17.6,A11201,1
    2026-10-01T09:37:18.2,A11202,4
    2026-10-01T09:37:19.5,A11203,1
    2026-10-01T09:37:20.8,A11204,3
    2026-10-01T09:37:23.1,A11205,1
    2026-10-01T09:37:28.9,A11206,4
    2026-10-01T09:37:33.5,A11207,3
    2026-10-01T09:37:37.3,A11208,1
    2026-10-01T09:37:39.2,A11209,2
    2026-10-01T09:37:40.4,A11210,2
    2026-10-01T09:37:45.1,A11211,1
    2026-10-01T09:37:49.9,A11212,1
    2026-10-01T09:37:49.9,A11213,1
    2026-10-01T09:37:50.6,A11214,1
    2026-10-01T09:37:51.0,A11215,2
    2026-10-01T09:37:53.3,A11216,3
    2026-10-01T09:37:54.9,A11217,3
    2026-10-01T09:37:58.9,A11218,1
    2026-10-01T09:38:00.2,A11219,3
    2026-10-01T09:38:00.7,A11220,1
    2026-10-01T09:38:00.8,A11221,2
    2026-10-01T09:38:01.0,A11222,1
    2026-10-01T09:38:01.3,A11223,2
    2026-10-01T09:38:01.9,A11224,1
    2026-10-01T09:38:02.2,A11225,2
    2026-10-01T09:38:04.4,A11226,4
    2026-10-01T09:38:06.8,A11227,1
    2026-10-01T09:38:18.8,A11228,1
    2026-10-01T09:38:21.1,A11229,4
    2026-10-01T09:38:22.4,A11230,1
    2026-10-01T09:38:23.3,A11231,2
    2026-10-01T09:38:28.7,A11232,2
    2026-10-01T09:38:29.0,A11233,1
    2026-10-01T09:38:29.1,A11234,3
    2026-10-01T09:38:30.1,A11235,2
    2026-10-01T09:38:30.5,A11236,4
    2026-10-01T09:38:32.9,A11237,1
    2026-10-01T09:38:33.1,A11238,1
    2026-10-01T09:38:33.4,A11239,3
    2026-10-01T09:38:37.5,A11240,2
    2026-10-01T09:38:42.4,A11241,1
    2026-10-01T09:38:44.3,A11242,2
    2026-10-01T09:38:45.9,A11243,1
    2026-10-01T09:38:48.1,A11244,4
    2026-10-01T09:38:48.4,A11245,3
    2026-10-01T09:38:49.4,A11246,1
    2026-10-01T09:38:49.8,A11247,2
    2026-10-01T09:38:51.3,A11248,1
    2026-10-01T09:38:55.9,A11249,2
    2026-10-01T09:38:56.1,A11250,1
    2026-10-01T09:39:10.9,A11251,1
    2026-10-01T09:39:14.7,A11252,4
    2026-10-01T09:39:16.0,A11253,1
    2026-10-01T09:39:23.0,A11254,2
    2026-10-01T09:39:23.3,A11255,2
    2026-10-01T09:39:26.0,A11256,1
    2026-10-01T09:39:27.3,A11257,2
    2026-10-01T09:39:38.7,A11258,4
    2026-10-01T09:39:40.1,A11259,2
    2026-10-01T09:39:40.2,A11260,3
    2026-10-01T09:39:41.8,A11261,1
    2026-10-01T09:39:45.0,A11262,1
    2026-10-01T09:39:59.5,A11263,4
    2026-10-01T09:40:00.2,A11264,1
    2026-10-01T09:40:00.4,A11265,4
    2026-10-01T09:40:00.8,A11266,1
    2026-10-01T09:40:01.6,A11267,4
    2026-10-01T09:40:01.8,A11268,1
    2026-10-01T09:40:02.1,A11269,3
    2026-10-01T09:40:02.3,A11270,3
    2026-10-01T09:40:02.5,A11271,2
    2026-10-01T09:40:03.6,A11272,1
    2026-10-01T09:40:04.1,A11273,2
    2026-10-01T09:40:04.5,A11274,1
    2026-10-01T09:40:04.6,A11275,1
    2026-10-01T09:40:05.2,A11276,3
    2026-10-01T09:40:07.0,A11277,1
    2026-10-01T09:40:07.3,A11278,1
    2026-10-01T09:40:07.4,A11279,3
    2026-10-01T09:40:08.3,A11280,1
    2026-10-01T09:40:08.6,A11281,1
    2026-10-01T09:40:09.3,A11282,2
    2026-10-01T09:40:09.4,A11283,1
    2026-10-01T09:40:09.5,A11284,4
    2026-10-01T09:40:09.7,A11285,2
    2026-10-01T09:40:09.8,A11286,4
    2026-10-01T09:40:10.2,A11287,2
    2026-10-01T09:40:10.4,A11288,1
    2026-10-01T09:40:10.8,A11289,1
    2026-10-01T09:40:11.1,A11290,1
    2026-10-01T09:40:11.8,A11291,1
    2026-10-01T09:40:12.0,A11292,1
    2026-10-01T09:40:12.1,A11293,3
    2026-10-01T09:40:13.1,A11294,1
    2026-10-01T09:40:13.3,A11295,2
    2026-10-01T09:40:13.6,A11296,2
    2026-10-01T09:40:14.1,A11297,1
    2026-10-01T09:40:14.4,A11298,1
    2026-10-01T09:40:15.4,A11299,1
    2026-10-01T09:40:16.4,A11300,1
    2026-10-01T09:40:16.6,A11301,1
    2026-10-01T09:40:18.3,A11302,1
    2026-10-01T09:40:18.5,A11303,4
    2026-10-01T09:40:18.5,A11304,2
    2026-10-01T09:40:20.2,A11305,2
    2026-10-01T09:40:20.2,A11306,1
    2026-10-01T09:40:20.3,A11307,1
    2026-10-01T09:40:20.6,A11308,1
    2026-10-01T09:40:21.0,A11309,1
    2026-10-01T09:40:23.1,A11310,1
    2026-10-01T09:40:23.4,A11311,2
    2026-10-01T09:40:23.5,A11312,2
    2026-10-01T09:40:24.9,A11313,4
    2026-10-01T09:40:25.4,A11314,2
    2026-10-01T09:40:25.9,A11315,1
    2026-10-01T09:40:26.2,A11316,1
    2026-10-01T09:40:27.1,A11317,1
    2026-10-01T09:40:27.4,A11318,1
    2026-10-01T09:40:28.5,A11319,2
    2026-10-01T09:40:28.6,A11320,1
    2026-10-01T09:40:30.6,A11321,2
    2026-10-01T09:40:30.6,A11322,1
    2026-10-01T09:40:31.4,A11323,3
    2026-10-01T09:40:31.4,A11324,4
    2026-10-01T09:40:32.5,A11325,3
    2026-10-01T09:40:32.5,A11326,1
    2026-10-01T09:40:32.8,A11327,1
    2026-10-01T09:40:34.7,A11328,1
    2026-10-01T09:40:35.4,A11329,1
    2026-10-01T09:40:35.8,A11330,1
    2026-10-01T09:40:37.0,A11331,2
    2026-10-01T09:40:38.4,A11332,4
    2026-10-01T09:40:38.5,A11333,2
    2026-10-01T09:40:39.4,A11334,1
    2026-10-01T09:40:39.8,A11335,1
    2026-10-01T09:40:39.9,A11336,1
    2026-10-01T09:40:41.1,A11337,2
    2026-10-01T09:40:41.5,A11338,1
    2026-10-01T09:40:41.6,A11339,4
    2026-10-01T09:40:41.9,A11340,3
    2026-10-01T09:40:42.8,A11341,4
    2026-10-01T09:40:43.5,A11342,1
    2026-10-01T09:40:43.8,A11343,3
    2026-10-01T09:40:44.7,A11344,3
    2026-10-01T09:40:45.0,A11345,1
    2026-10-01T09:40:46.9,A11346,1
    2026-10-01T09:40:47.5,A11347,3
    2026-10-01T09:40:49.3,A11348,1
    2026-10-01T09:40:49.4,A11349,2
    2026-10-01T09:40:50.2,A11350,2
    2026-10-01T09:40:51.7,A11351,4
    2026-10-01T09:40:52.9,A11352,1
    2026-10-01T09:40:54.1,A11353,1
    2026-10-01T09:40:55.0,A11354,1
    2026-10-01T09:40:55.1,A11355,2
    2026-10-01T09:40:55.6,A11356,1
    2026-10-01T09:40:57.7,A11357,2
    2026-10-01T09:40:57.7,A11358,1
    2026-10-01T09:40:57.8,A11359,4
    2026-10-01T09:40:58.3,A11360,2
    2026-10-01T09:40:58.5,A11361,1
    2026-10-01T09:41:00.5,A11362,1
    2026-10-01T09:41:00.9,A11363,1
    2026-10-01T09:41:01.1,A11364,3
    2026-10-01T09:41:02.2,A11365,1
    2026-10-01T09:41:02.3,A11366,4
    2026-10-01T09:41:02.6,A11367,2
    2026-10-01T09:41:03.7,A11368,4
    2026-10-01T09:41:04.6,A11369,2
    2026-10-01T09:41:06.1,A11370,1
    2026-10-01T09:41:06.3,A11371,2
    2026-10-01T09:41:07.2,A11372,4
    2026-10-01T09:41:08.4,A11373,4
    2026-10-01T09:41:08.7,A11374,1
    2026-10-01T09:41:08.8,A11375,1
    2026-10-01T09:41:08.9,A11376,1
    2026-10-01T09:41:09.2,A11377,1
    2026-10-01T09:41:09.8,A11378,2
    2026-10-01T09:41:10.3,A11379,3
    2026-10-01T09:41:10.9,A11380,1
    2026-10-01T09:41:11.2,A11381,3
    2026-10-01T09:41:12.0,A11382,1
    2026-10-01T09:41:12.1,A11383,4
    2026-10-01T09:41:12.2,A11384,1
    2026-10-01T09:41:13.1,A11385,1
    2026-10-01T09:41:13.4,A11386,1
    2026-10-01T09:41:14.2,A11387,2
    2026-10-01T09:41:15.2,A11388,1
    2026-10-01T09:41:15.3,A11389,1
    2026-10-01T09:41:15.7,A11390,3
    2026-10-01T09:41:16.9,A11391,3
    2026-10-01T09:41:17.7,A11392,3
    2026-10-01T09:41:19.2,A11393,1
    2026-10-01T09:41:21.6,A11394,2
    2026-10-01T09:41:22.2,A11395,1
    2026-10-01T09:41:23.2,A11396,3
    2026-10-01T09:41:23.8,A11397,1
    2026-10-01T09:41:24.4,A11398,1
    2026-10-01T09:41:25.3,A11399,3
    2026-10-01T09:41:25.9,A11400,2
    2026-10-01T09:41:26.6,A11401,1
    2026-10-01T09:41:27.0,A11402,2
    2026-10-01T09:41:27.3,A11403,2
    2026-10-01T09:41:27.7,A11404,2
    2026-10-01T09:41:28.1,A11405,1
    2026-10-01T09:41:28.3,A11406,3
    2026-10-01T09:41:28.4,A11407,1
    2026-10-01T09:41:28.7,A11408,2
    2026-10-01T09:41:28.9,A11409,1
    2026-10-01T09:41:29.4,A11410,2
    2026-10-01T09:41:29.7,A11411,4
    2026-10-01T09:41:29.9,A11412,2
    2026-10-01T09:41:30.3,A11413,4
    2026-10-01T09:41:31.0,A11414,1
    2026-10-01T09:41:31.5,A11415,1
    2026-10-01T09:41:31.8,A11416,1
    2026-10-01T09:41:36.1,A11417,4
    2026-10-01T09:41:36.6,A11418,1
    2026-10-01T09:41:36.7,A11419,2
    2026-10-01T09:41:36.9,A11420,3
    2026-10-01T09:41:37.6,A11421,4
    2026-10-01T09:41:39.3,A11422,2
    2026-10-01T09:41:39.5,A11423,3
    2026-10-01T09:41:40.0,A11424,1
    2026-10-01T09:41:40.2,A11425,3
    2026-10-01T09:41:41.3,A11426,4
    2026-10-01T09:41:41.3,A11427,2
    2026-10-01T09:41:42.0,A11428,3
    2026-10-01T09:41:42.5,A11429,3
    2026-10-01T09:41:43.2,A11430,3
    2026-10-01T09:41:45.5,A11431,2
    2026-10-01T09:41:46.1,A11432,2
    2026-10-01T09:41:47.2,A11433,2
    2026-10-01T09:41:47.6,A11434,1
    2026-10-01T09:41:48.2,A11435,3
    2026-10-01T09:41:48.5,A11436,1
    2026-10-01T09:41:49.0,A11437,2
    2026-10-01T09:41:49.1,A11438,2
    2026-10-01T09:41:50.4,A11439,1
    2026-10-01T09:41:50.5,A11440,2
    2026-10-01T09:41:50.8,A11441,1
    2026-10-01T09:41:51.3,A11442,1
    2026-10-01T09:41:51.5,A11443,1
    2026-10-01T09:41:51.8,A11444,1
    2026-10-01T09:41:52.3,A11445,3
    2026-10-01T09:41:53.0,A11446,1
    2026-10-01T09:41:53.1,A11447,2
    2026-10-01T09:41:53.2,A11448,4
    2026-10-01T09:41:53.7,A11449,2
    2026-10-01T09:41:56.8,A11450,1
    2026-10-01T09:41:57.8,A11451,3
    2026-10-01T09:41:58.1,A11452,4
    2026-10-01T09:41:58.9,A11453,1
    2026-10-01T09:41:59.2,A11454,4
    2026-10-01T09:41:59.4,A11455,2
    2026-10-01T09:41:59.6,A11456,1
    2026-10-01T09:42:00.1,A11457,4
    2026-10-01T09:42:00.5,A11458,1
    2026-10-01T09:42:01.0,A11459,3
    2026-10-01T09:42:01.6,A11460,1
    2026-10-01T09:42:02.0,A11461,2
    2026-10-01T09:42:02.1,A11462,1
    2026-10-01T09:42:03.0,A11463,1
    2026-10-01T09:42:03.8,A11464,4
    2026-10-01T09:42:04.2,A11465,4
    2026-10-01T09:42:04.5,A11466,2
    2026-10-01T09:42:04.6,A11467,1
    2026-10-01T09:42:04.9,A11468,1
    2026-10-01T09:42:05.1,A11469,1
    2026-10-01T09:42:05.2,A11470,1
    2026-10-01T09:42:05.5,A11471,1
    2026-10-01T09:42:05.9,A11472,1
    2026-10-01T09:42:06.8,A11473,2
    2026-10-01T09:42:08.0,A11474,1
    2026-10-01T09:42:08.3,A11475,1
    2026-10-01T09:42:09.4,A11476,1
    2026-10-01T09:42:09.6,A11477,2
    2026-10-01T09:42:10.1,A11478,2
    2026-10-01T09:42:10.3,A11479,1
    2026-10-01T09:42:10.3,A11480,1
    2026-10-01T09:42:10.6,A11481,2
    2026-10-01T09:42:10.8,A11482,2
    2026-10-01T09:42:11.1,A11483,2
    2026-10-01T09:42:11.5,A11484,1
    2026-10-01T09:42:12.4,A11485,2
    2026-10-01T09:42:13.7,A11486,1
    2026-10-01T09:42:14.3,A11487,1
    2026-10-01T09:42:14.8,A11488,4
    2026-10-01T09:42:14.9,A11489,1
    2026-10-01T09:42:15.4,A11490,1
    2026-10-01T09:42:16.1,A11491,1
    2026-10-01T09:42:16.2,A11492,1
    2026-10-01T09:42:16.4,A11493,3
    2026-10-01T09:42:17.7,A11494,1
    2026-10-01T09:42:18.7,A11495,2
    2026-10-01T09:42:18.8,A11496,1
    2026-10-01T09:42:18.9,A11497,1
    2026-10-01T09:42:19.2,A11498,2
    2026-10-01T09:42:19.3,A11499,2
    2026-10-01T09:42:20.8,A11500,1
    2026-10-01T09:42:21.0,A11501,3
    2026-10-01T09:42:21.6,A11502,3
    2026-10-01T09:42:22.5,A11503,1
    2026-10-01T09:42:22.6,A11504,1
    2026-10-01T09:42:23.0,A11505,1
    2026-10-01T09:42:24.1,A11506,3
    2026-10-01T09:42:24.6,A11507,1
    2026-10-01T09:42:25.1,A11508,3
    2026-10-01T09:42:25.9,A11509,1
    2026-10-01T09:42:26.4,A11510,2
    2026-10-01T09:42:26.6,A11511,1
    2026-10-01T09:42:27.5,A11512,1
    2026-10-01T09:42:28.7,A11513,1
    2026-10-01T09:42:29.6,A11514,1
    2026-10-01T09:42:29.7,A11515,2
    2026-10-01T09:42:29.8,A11516,3
    2026-10-01T09:42:30.4,A11517,1
    2026-10-01T09:42:30.5,A11518,2
    2026-10-01T09:42:31.9,A11519,3
    2026-10-01T09:42:32.2,A11520,1
    2026-10-01T09:42:32.5,A11521,4
    2026-10-01T09:42:32.8,A11522,2
    2026-10-01T09:42:33.0,A11523,3
    2026-10-01T09:42:33.2,A11524,3
    2026-10-01T09:42:34.4,A11525,2
    2026-10-01T09:42:34.5,A11526,4
    2026-10-01T09:42:35.0,A11527,1
    2026-10-01T09:42:36.1,A11528,1
    2026-10-01T09:42:36.7,A11529,4
    2026-10-01T09:42:38.3,A11530,2
    2026-10-01T09:42:38.6,A11531,4
    2026-10-01T09:42:39.1,A11532,1
    2026-10-01T09:42:39.2,A11533,1
    2026-10-01T09:42:39.8,A11534,4
    2026-10-01T09:42:41.4,A11535,1
    2026-10-01T09:42:42.3,A11536,1
    2026-10-01T09:42:42.5,A11537,2
    2026-10-01T09:42:42.8,A11538,4
    2026-10-01T09:42:43.2,A11539,1
    2026-10-01T09:42:43.5,A11540,3
    2026-10-01T09:42:43.6,A11541,2
    2026-10-01T09:42:43.8,A11542,2
    2026-10-01T09:42:47.0,A11543,1
    2026-10-01T09:42:49.3,A11544,3
    2026-10-01T09:42:49.5,A11545,3
    2026-10-01T09:42:51.0,A11546,3
    2026-10-01T09:42:51.1,A11547,2
    2026-10-01T09:42:51.6,A11548,1
    2026-10-01T09:42:51.8,A11549,1
    2026-10-01T09:42:54.9,A11550,1
    2026-10-01T09:42:55.2,A11551,1
    2026-10-01T09:42:55.2,A11552,1
    2026-10-01T09:42:56.1,A11553,1
    2026-10-01T09:42:56.7,A11554,2
    2026-10-01T09:42:56.7,A11555,4
    2026-10-01T09:42:56.8,A11556,3
    2026-10-01T09:42:56.8,A11557,4
    2026-10-01T09:42:57.2,A11558,1
    2026-10-01T09:42:57.7,A11559,2
    2026-10-01T09:42:58.0,A11560,2
    2026-10-01T09:42:59.2,A11561,2
    2026-10-01T09:43:02.4,A11562,4
    2026-10-01T09:43:05.4,A11563,1
    2026-10-01T09:43:05.4,A11564,1
    2026-10-01T09:43:06.0,A11565,1
    2026-10-01T09:43:06.2,A11566,3
    2026-10-01T09:43:06.6,A11567,1
    2026-10-01T09:43:09.6,A11568,2
    2026-10-01T09:43:16.1,A11569,1
    2026-10-01T09:43:23.8,A11570,1
    2026-10-01T09:43:25.7,A11571,3
    2026-10-01T09:43:25.9,A11572,2
    2026-10-01T09:43:28.2,A11573,1
    2026-10-01T09:43:29.9,A11574,1
    2026-10-01T09:43:32.2,A11575,1
    2026-10-01T09:43:33.0,A11576,3
    2026-10-01T09:43:33.3,A11577,3
    2026-10-01T09:43:34.6,A11578,2
    2026-10-01T09:43:34.9,A11579,2
    2026-10-01T09:43:49.9,A11580,3
    2026-10-01T09:43:55.5,A11581,2
    2026-10-01T09:43:59.3,A11582,3
    2026-10-01T09:43:59.5,A11583,2
    2026-10-01T09:44:01.6,A11584,1
    2026-10-01T09:44:04.8,A11585,1
    2026-10-01T09:44:05.9,A11586,2
    2026-10-01T09:44:06.3,A11587,2
    2026-10-01T09:44:14.6,A11588,1
    2026-10-01T09:44:16.6,A11589,2
    2026-10-01T09:44:16.7,A11590,1
    2026-10-01T09:44:20.2,A11591,1
    2026-10-01T09:44:21.0,A11592,2
    2026-10-01T09:44:27.1,A11593,2
    2026-10-01T09:44:29.0,A11594,2
    2026-10-01T09:44:33.3,A11595,1
    2026-10-01T09:44:34.7,A11596,4
    2026-10-01T09:44:41.0,A11597,2
    2026-10-01T09:44:42.3,A11598,3
    2026-10-01T09:44:42.7,A11599,4
    2026-10-01T09:44:45.1,A11600,1
    2026-10-01T09:44:55.1,A11601,1
    2026-10-01T09:44:55.6,A11602,4
    2026-10-01T09:44:56.8,A11603,1
    2026-10-01T09:44:56.9,A11604,4
    2026-10-01T09:44:58.3,A11605,2
    2026-10-01T09:45:00.4,A11606,1
    2026-10-01T09:45:04.5,A11607,4
    2026-10-01T09:45:05.8,A11608,4
    2026-10-01T09:45:08.2,A11609,1
    2026-10-01T09:45:11.9,A11610,2
    2026-10-01T09:45:12.7,A11611,1
    2026-10-01T09:45:16.3,A11612,4
    2026-10-01T09:45:20.1,A11613,3
    2026-10-01T09:45:21.4,A11614,1
    2026-10-01T09:45:22.2,A11615,4
    2026-10-01T09:45:25.4,A11616,4
    2026-10-01T09:45:27.2,A11617,1
    2026-10-01T09:45:27.6,A11618,2
    2026-10-01T09:45:28.5,A11619,2
    2026-10-01T09:45:31.9,A11620,4
    2026-10-01T09:45:34.7,A11621,4
    2026-10-01T09:45:34.8,A11622,3
    2026-10-01T09:45:35.0,A11623,1
    2026-10-01T09:45:36.5,A11624,1
    2026-10-01T09:45:36.7,A11625,1
    2026-10-01T09:45:37.9,A11626,2
    2026-10-01T09:45:38.1,A11627,1
    2026-10-01T09:45:50.4,A11628,3
    2026-10-01T09:45:51.5,A11629,3
    2026-10-01T09:45:54.2,A11630,2
    2026-10-01T09:45:54.9,A11631,2
    2026-10-01T09:45:55.5,A11632,4
    2026-10-01T09:45:56.5,A11633,3
    2026-10-01T09:45:56.7,A11634,1
    2026-10-01T09:45:58.6,A11635,1
    2026-10-01T09:45:58.9,A11636,1
    2026-10-01T09:46:00.7,A11637,2
    2026-10-01T09:46:03.5,A11638,2
    2026-10-01T09:46:05.0,A11639,1
    2026-10-01T09:46:06.0,A11640,3
    2026-10-01T09:46:09.7,A11641,2
    2026-10-01T09:46:10.0,A11642,1
    2026-10-01T09:46:10.4,A11643,1
    2026-10-01T09:46:12.3,A11644,1
    2026-10-01T09:46:15.0,A11645,1
    2026-10-01T09:46:16.2,A11646,1
    2026-10-01T09:46:18.3,A11647,2
    2026-10-01T09:46:19.9,A11648,1
    2026-10-01T09:46:20.4,A11649,2
    2026-10-01T09:46:23.8,A11650,2
    2026-10-01T09:46:30.4,A11651,1
    2026-10-01T09:46:31.9,A11652,2
    2026-10-01T09:46:37.6,A11653,2
    2026-10-01T09:46:39.8,A11654,1
    2026-10-01T09:46:42.1,A11655,1
    2026-10-01T09:46:42.9,A11656,3
    2026-10-01T09:46:52.4,A11657,1
    2026-10-01T09:46:54.2,A11658,4
    2026-10-01T09:47:05.0,A11659,4
    2026-10-01T09:47:06.0,A11660,4
    2026-10-01T09:47:12.5,A11661,3
    2026-10-01T09:47:15.5,A11662,3
    2026-10-01T09:47:17.1,A11663,3
    2026-10-01T09:47:23.1,A11664,1
    2026-10-01T09:47:29.1,A11665,4
    2026-10-01T09:47:29.4,A11666,2
    2026-10-01T09:47:30.9,A11667,1
    2026-10-01T09:47:36.1,A11668,1
    2026-10-01T09:47:43.2,A11669,2
    2026-10-01T09:47:46.2,A11670,1
    2026-10-01T09:47:46.7,A11671,2
    2026-10-01T09:47:47.1,A11672,2
    2026-10-01T09:47:55.2,A11673,2
    2026-10-01T09:47:59.3,A11674,1
    2026-10-01T09:47:59.5,A11675,3
    2026-10-01T09:48:00.4,A11676,1
    2026-10-01T09:48:01.3,A11677,1
    2026-10-01T09:48:09.7,A11678,2
    2026-10-01T09:48:12.6,A11679,2
    2026-10-01T09:48:16.9,A11680,4
    2026-10-01T09:48:23.1,A11681,1
    2026-10-01T09:48:23.9,A11682,1
    2026-10-01T09:48:25.2,A11683,1
    2026-10-01T09:48:30.2,A11684,2
    2026-10-01T09:48:32.7,A11685,1
    2026-10-01T09:48:39.3,A11686,1
    2026-10-01T09:48:39.4,A11687,3
    2026-10-01T09:48:49.3,A11688,1
    2026-10-01T09:48:49.8,A11689,2
    2026-10-01T09:48:52.2,A11690,2
    2026-10-01T09:48:53.1,A11691,1
    2026-10-01T09:48:53.8,A11692,3
    2026-10-01T09:49:02.9,A11693,1
    2026-10-01T09:49:07.3,A11694,2
    2026-10-01T09:49:10.0,A11695,2
    2026-10-01T09:49:11.9,A11696,4
    2026-10-01T09:49:14.1,A11697,1
    2026-10-01T09:49:14.2,A11698,4
    2026-10-01T09:49:18.6,A11699,1
    2026-10-01T09:49:20.7,A11700,1
    2026-10-01T09:49:22.3,A11701,2
    2026-10-01T09:49:25.0,A11702,1
    2026-10-01T09:49:27.8,A11703,1
    2026-10-01T09:49:28.0,A11704,1
    2026-10-01T09:49:30.5,A11705,1
    2026-10-01T09:49:35.4,A11706,3
    2026-10-01T09:49:35.9,A11707,2
    2026-10-01T09:49:42.6,A11708,1
    2026-10-01T09:49:44.5,A11709,1
    2026-10-01T09:49:46.3,A11710,1
    2026-10-01T09:49:50.1,A11711,4
    2026-10-01T09:49:51.9,A11712,1
    2026-10-01T09:49:55.3,A11713,3
    2026-10-01T09:49:57.7,A11714,4
    2026-10-01T09:50:02.9,A11715,3
    2026-10-01T09:50:06.6,A11716,4
    2026-10-01T09:50:08.0,A11717,3
    2026-10-01T09:50:14.4,A11718,4
    2026-10-01T09:50:14.5,A11719,4
    2026-10-01T09:50:16.7,A11720,2
    2026-10-01T09:50:18.2,A11721,3
    2026-10-01T09:50:23.0,A11722,2
    2026-10-01T09:50:24.6,A11723,2
    2026-10-01T09:50:24.9,A11724,3
    2026-10-01T09:50:30.8,A11725,4
    2026-10-01T09:50:35.5,A11726,2
    2026-10-01T09:50:43.0,A11727,1
    2026-10-01T09:50:43.7,A11728,3
    2026-10-01T09:50:44.4,A11729,2
    2026-10-01T09:50:45.0,A11730,2
    2026-10-01T09:50:45.5,A11731,1
    2026-10-01T09:50:55.7,A11732,1
    2026-10-01T09:50:57.2,A11733,4
    2026-10-01T09:51:00.0,A11734,3
    2026-10-01T09:51:00.3,A11735,2
    2026-10-01T09:51:03.5,A11736,1
    2026-10-01T09:51:05.3,A11737,1
    2026-10-01T09:51:06.3,A11738,1
    2026-10-01T09:51:07.5,A11739,1
    2026-10-01T09:51:11.3,A11740,1
    2026-10-01T09:51:13.8,A11741,2
    2026-10-01T09:51:17.8,A11742,2
    2026-10-01T09:51:20.7,A11743,1
    2026-10-01T09:51:21.5,A11744,4
    2026-10-01T09:51:22.4,A11745,4
    2026-10-01T09:51:23.8,A11746,2
    2026-10-01T09:51:25.1,A11747,2
    2026-10-01T09:51:26.4,A11748,1
    2026-10-01T09:51:27.8,A11749,3
    2026-10-01T09:51:28.0,A11750,1
    2026-10-01T09:51:29.1,A11751,1
    2026-10-01T09:51:30.2,A11752,1
    2026-10-01T09:51:30.8,A11753,3
    2026-10-01T09:51:32.7,A11754,3
    2026-10-01T09:51:34.8,A11755,2
    2026-10-01T09:51:38.3,A11756,2
    2026-10-01T09:51:45.8,A11757,1
    2026-10-01T09:51:46.5,A11758,2
    2026-10-01T09:51:47.5,A11759,3
    2026-10-01T09:51:50.4,A11760,4
    2026-10-01T09:51:53.6,A11761,1
    2026-10-01T09:51:57.5,A11762,1
    2026-10-01T09:52:02.1,A11763,2
    2026-10-01T09:52:03.0,A11764,2
    2026-10-01T09:52:03.2,A11765,2
    2026-10-01T09:52:03.7,A11766,3
    2026-10-01T09:52:04.5,A11767,2
    2026-10-01T09:52:04.7,A11768,1
    2026-10-01T09:52:05.1,A11769,3
    2026-10-01T09:52:08.2,A11770,2
    2026-10-01T09:52:08.8,A11771,3
    2026-10-01T09:52:09.7,A11772,1
    2026-10-01T09:52:10.9,A11773,4
    2026-10-01T09:52:15.3,A11774,1
    2026-10-01T09:52:15.4,A11775,2
    2026-10-01T09:52:16.2,A11776,4
    2026-10-01T09:52:23.9,A11777,1
    2026-10-01T09:52:29.1,A11778,1
    2026-10-01T09:52:29.9,A11779,1
    2026-10-01T09:52:30.1,A11780,1
    2026-10-01T09:52:30.2,A11781,3
    2026-10-01T09:52:34.5,A11782,1
    2026-10-01T09:52:38.1,A11783,2
    2026-10-01T09:52:39.1,A11784,4
    2026-10-01T09:52:43.0,A11785,1
    2026-10-01T09:52:46.4,A11786,2
    2026-10-01T09:52:51.6,A11787,4
    2026-10-01T09:52:53.3,A11788,2
    2026-10-01T09:52:56.6,A11789,2
    2026-10-01T09:52:57.9,A11790,1
    2026-10-01T09:52:58.2,A11791,2
    2026-10-01T09:53:00.9,A11792,3
    2026-10-01T09:53:01.3,A11793,3
    2026-10-01T09:53:01.4,A11794,2
    2026-10-01T09:53:06.2,A11795,3
    2026-10-01T09:53:06.8,A11796,2
    2026-10-01T09:53:07.8,A11797,4
    2026-10-01T09:53:09.8,A11798,1
    2026-10-01T09:53:10.7,A11799,1
    2026-10-01T09:53:11.3,A11800,2
    2026-10-01T09:53:13.6,A11801,1
    2026-10-01T09:53:14.4,A11802,1
    2026-10-01T09:53:17.1,A11803,2
    2026-10-01T09:53:22.8,A11804,1
    2026-10-01T09:53:24.8,A11805,3
    2026-10-01T09:53:25.6,A11806,1
    2026-10-01T09:53:27.1,A11807,2
    2026-10-01T09:53:28.6,A11808,2
    2026-10-01T09:53:30.3,A11809,1
    2026-10-01T09:53:33.3,A11810,2
    2026-10-01T09:53:36.6,A11811,1
    2026-10-01T09:53:40.0,A11812,1
    2026-10-01T09:53:40.4,A11813,2
    2026-10-01T09:53:44.2,A11814,4
    2026-10-01T09:53:45.4,A11815,3
    2026-10-01T09:53:45.9,A11816,2
    2026-10-01T09:53:53.8,A11817,1
    2026-10-01T09:53:56.1,A11818,3
    2026-10-01T09:53:57.3,A11819,2
    2026-10-01T09:53:59.3,A11820,2
    2026-10-01T09:53:59.3,A11821,3
    2026-10-01T09:54:01.2,A11822,1
    2026-10-01T09:54:01.4,A11823,1
    2026-10-01T09:54:06.5,A11824,1
    2026-10-01T09:54:15.8,A11825,2
    2026-10-01T09:54:16.0,A11826,3
    2026-10-01T09:54:16.8,A11827,1
    2026-10-01T09:54:17.2,A11828,1
    2026-10-01T09:54:17.2,A11829,2
    2026-10-01T09:54:17.4,A11830,2
    2026-10-01T09:54:17.4,A11831,1
    2026-10-01T09:54:24.3,A11832,4
    2026-10-01T09:54:25.7,A11833,1
    2026-10-01T09:54:25.8,A11834,1
    2026-10-01T09:54:29.1,A11835,1
    2026-10-01T09:54:31.2,A11836,1
    2026-10-01T09:54:32.9,A11837,3
    2026-10-01T09:54:41.3,A11838,1
    2026-10-01T09:54:41.3,A11839,4
    2026-10-01T09:54:42.8,A11840,1
    2026-10-01T09:54:43.3,A11841,2
    2026-10-01T09:54:44.2,A11842,1
    2026-10-01T09:54:54.3,A11843,1
    2026-10-01T09:54:55.8,A11844,2
    2026-10-01T09:54:58.6,A11845,1
    2026-10-01T09:55:01.5,A11846,4
    2026-10-01T09:55:01.7,A11847,1
    2026-10-01T09:55:03.0,A11848,1
    2026-10-01T09:55:05.9,A11849,3
    2026-10-01T09:55:10.5,A11850,1
    2026-10-01T09:55:16.0,A11851,2
    2026-10-01T09:55:16.8,A11852,1
    2026-10-01T09:55:17.5,A11853,1
    2026-10-01T09:55:17.7,A11854,3
    2026-10-01T09:55:17.7,A11855,2
    2026-10-01T09:55:17.8,A11856,1
    2026-10-01T09:55:19.5,A11857,1
    2026-10-01T09:55:26.5,A11858,1
    2026-10-01T09:55:26.6,A11859,1
    2026-10-01T09:55:27.5,A11860,2
    2026-10-01T09:55:29.8,A11861,1
    2026-10-01T09:55:29.9,A11862,1
    2026-10-01T09:55:29.9,A11863,1
    2026-10-01T09:55:30.3,A11864,1
    2026-10-01T09:55:30.8,A11865,2
    2026-10-01T09:55:32.2,A11866,4
    2026-10-01T09:55:32.4,A11867,1
    2026-10-01T09:55:33.8,A11868,1
    2026-10-01T09:55:34.0,A11869,1
    2026-10-01T09:55:39.7,A11870,3
    2026-10-01T09:55:40.2,A11871,2
    2026-10-01T09:55:42.3,A11872,2
    2026-10-01T09:55:48.2,A11873,1
    2026-10-01T09:55:48.4,A11874,2
    2026-10-01T09:56:03.5,A11875,1
    2026-10-01T09:56:04.8,A11876,2
    2026-10-01T09:56:04.9,A11877,2
    2026-10-01T09:56:07.8,A11878,1
    2026-10-01T09:56:11.5,A11879,2
    2026-10-01T09:56:15.0,A11880,2
    2026-10-01T09:56:19.7,A11881,4
    2026-10-01T09:56:21.2,A11882,4
    2026-10-01T09:56:21.2,A11883,2
    2026-10-01T09:56:22.2,A11884,4
    2026-10-01T09:56:23.8,A11885,1
    2026-10-01T09:56:26.9,A11886,1
    2026-10-01T09:56:29.0,A11887,2
    2026-10-01T09:56:31.3,A11888,1
    2026-10-01T09:56:31.8,A11889,1
    2026-10-01T09:56:36.3,A11890,1
    2026-10-01T09:56:36.5,A11891,3
    2026-10-01T09:56:41.5,A11892,3
    2026-10-01T09:56:42.0,A11893,3
    2026-10-01T09:56:43.6,A11894,3
    2026-10-01T09:56:47.9,A11895,1
    2026-10-01T09:56:58.9,A11896,1
    2026-10-01T09:57:01.6,A11897,1
    2026-10-01T09:57:01.9,A11898,1
    2026-10-01T09:57:03.2,A11899,1
    2026-10-01T09:57:04.3,A11900,1
    2026-10-01T09:57:09.2,A11901,1
    2026-10-01T09:57:09.6,A11902,1
    2026-10-01T09:57:11.6,A11903,1
    2026-10-01T09:57:16.6,A11904,1
    2026-10-01T09:57:18.8,A11905,3
    2026-10-01T09:57:24.7,A11906,1
    2026-10-01T09:57:34.7,A11907,1
    2026-10-01T09:57:40.9,A11908,4
    2026-10-01T09:57:43.5,A11909,1
    2026-10-01T09:57:45.0,A11910,2
    2026-10-01T09:57:46.0,A11911,3
    2026-10-01T09:57:46.7,A11912,4
    2026-10-01T09:57:52.3,A11913,1
    2026-10-01T09:57:52.4,A11914,1
    2026-10-01T09:57:53.6,A11915,1
    2026-10-01T09:58:01.7,A11916,1
    2026-10-01T09:58:05.8,A11917,1
    2026-10-01T09:58:06.0,A11918,1
    2026-10-01T09:58:07.6,A11919,2
    2026-10-01T09:58:11.3,A11920,2
    2026-10-01T09:58:13.0,A11921,1
    2026-10-01T09:58:23.5,A11922,4
    2026-10-01T09:58:27.5,A11923,1
    2026-10-01T09:58:29.5,A11924,1
    2026-10-01T09:58:30.1,A11925,1
    2026-10-01T09:58:32.0,A11926,3
    2026-10-01T09:58:32.2,A11927,1
    2026-10-01T09:58:32.9,A11928,1
    2026-10-01T09:58:34.4,A11929,2
    2026-10-01T09:58:44.3,A11930,2
    2026-10-01T09:58:47.1,A11931,2
    2026-10-01T09:58:49.8,A11932,2
    2026-10-01T09:58:50.2,A11933,3
    2026-10-01T09:58:51.0,A11934,1
    2026-10-01T09:58:55.0,A11935,1
    2026-10-01T09:58:58.3,A11936,3
    2026-10-01T09:58:59.5,A11937,1
    2026-10-01T09:59:03.4,A11938,1
    2026-10-01T09:59:05.2,A11939,1
    2026-10-01T09:59:05.6,A11940,1
    2026-10-01T09:59:05.7,A11941,3
    2026-10-01T09:59:08.2,A11942,4
    2026-10-01T09:59:10.5,A11943,1
    2026-10-01T09:59:19.9,A11944,2
    2026-10-01T09:59:20.0,A11945,4
    2026-10-01T09:59:23.1,A11946,2
    2026-10-01T09:59:26.1,A11947,2
    2026-10-01T09:59:26.4,A11948,2
    2026-10-01T09:59:29.5,A11949,3
    2026-10-01T09:59:29.9,A11950,3
    2026-10-01T09:59:30.3,A11951,4
    2026-10-01T09:59:33.5,A11952,2
    2026-10-01T09:59:33.9,A11953,3
    2026-10-01T09:59:34.3,A11954,1
    2026-10-01T09:59:34.9,A11955,2
    2026-10-01T09:59:36.4,A11956,2
    2026-10-01T09:59:45.5,A11957,4
    2026-10-01T09:59:49.1,A11958,1
    2026-10-01T09:59:51.9,A11959,1
    2026-10-01T09:59:54.0,A11960,1
    2026-10-01T09:59:56.9,A11961,4
    2026-10-01T09:59:57.0,A11962,2
    2026-10-01T09:59:57.1,A11963,2
    2026-10-01T10:00:13.6,A11964,1
    2026-10-01T10:00:13.9,A11965,2
    2026-10-01T10:00:24.0,A11966,4
    2026-10-01T10:00:26.1,A11967,3
    2026-10-01T10:00:28.1,A11968,2
    2026-10-01T10:00:28.1,A11969,2
    2026-10-01T10:00:28.4,A11970,1
    2026-10-01T10:00:28.7,A11971,1
    2026-10-01T10:00:34.4,A11972,3
    2026-10-01T10:00:34.6,A11973,2
    2026-10-01T10:00:34.8,A11974,2
    2026-10-01T10:00:35.5,A11975,4
    2026-10-01T10:00:37.8,A11976,1
    2026-10-01T10:00:38.8,A11977,2
    2026-10-01T10:00:39.3,A11978,2
    2026-10-01T10:00:41.4,A11979,2
    2026-10-01T10:00:46.6,A11980,3
    2026-10-01T10:00:48.0,A11981,3
    2026-10-01T10:00:54.9,A11982,1
    ```

??? example "Example: Local Replay"

    === "YAML"

        ```yaml title="examples/yaml/local_replay.yaml"
        # Local replay: the orders of a recorded morning, at their recorded times, in YAML.
        #
        # The YAML version of local_replay_example.py, which --api builder downloads. Each row
        # of ../local_replay_orders.csv is one order, arriving at its time in seconds from the
        # start of the run and carrying its order_id and items as attributes. The last
        # row is at 73 seconds; after it the arrival stops, and the run ends at 120.
        #
        # Needs no containers. Runs unpaced and ends after 120 simulation seconds.
        # Run it from its folder with: desflow run local_replay.yaml

        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        resources:
          packers: {current_cap: 1, max_cap: 2}

        services:
          packing: {dist: triangular, low: 1 s, mode: 2 s, high: 3 s}

        arrivals:
          orders:
            replay:
              # A CSV or Parquet file, relative to this blueprint
              path: ../local_replay_orders.csv
              time: time
              unit: s
              fields: [order_id, items]
            spawn: pack

        tasks:
          pack:
            service: packing
            resource: packers
            payload: {event_type: order_packed}
            # The recorded fields, carried by each order
            attributes: [order_id, items]

        run: {until: 120}
        ```

        ```text title="examples/local_replay_orders.csv"
        time,order_id,items
        1.0,A1001,2
        2.3,A1002,1
        2.5,A1003,1
        3.6,A1004,1
        9.6,A1005,2
        9.7,A1006,4
        11.1,A1007,2
        11.3,A1008,4
        11.5,A1009,1
        18.9,A1010,1
        18.9,A1011,4
        21.2,A1012,2
        21.3,A1013,2
        22.2,A1014,2
        24.1,A1015,3
        26.2,A1016,2
        26.5,A1017,2
        27.7,A1018,1
        29.8,A1019,2
        31.5,A1020,4
        35.3,A1021,4
        37.5,A1022,4
        38.6,A1023,2
        42.6,A1024,2
        42.8,A1025,3
        44.7,A1026,3
        48.0,A1027,3
        50.3,A1028,1
        50.6,A1029,4
        51.1,A1030,3
        51.5,A1031,4
        52.9,A1032,1
        56.5,A1033,3
        57.5,A1034,3
        59.8,A1035,4
        60.0,A1036,1
        67.2,A1037,4
        70.2,A1038,1
        70.4,A1039,3
        73.0,A1040,4
        ```

    === "Builder"

        ```python title="examples/builder/local_replay_example.py"
        """Local replay: the orders of a recorded morning, at their recorded times, builder API.

        Each row of ../local_replay_orders.csv is one order, arriving at its time in seconds
        from the start of the run and carrying its order_id and items as attributes. The
        last row is at 73 seconds; after it the arrival stops, and the run ends at 120.

        Needs no containers. Runs unpaced and ends after 120 simulation seconds.
        """

        import logging
        from pathlib import Path

        from desflow import ConsoleEgress, SimulationContext

        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
            datefmt="%H:%M:%S",
        )

        TRACE = Path(__file__).resolve().parent.parent / "local_replay_orders.csv"

        app = (
            SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            .add_egress(ConsoleEgress())
            .add_resource("packers", current_cap=1, max_cap=2)
            .add_service("packing", dist="triangular", low=1, mode=2, high=3)
            # A CSV or Parquet file, or a list of dicts
            .add_arrival_replay(
                "orders", TRACE, time="time", unit="s", fields=["order_id", "items"]
            )
        )


        @app.task(service_id="packing", resource_id="packers")
        def pack(task_id, context, entity):
            # The recorded fields, carried by each order
            return {
                "event_type": "order_packed",
                "order_id": entity.attributes["order_id"],
                "items": entity.attributes["items"],
            }


        @app.arrival_loop("orders")
        def order_loop(context):
            while True:
                # The wait for the next row, as for any other arrival
                entity = yield context.wait_for_arrival("orders")
                context.spawn(pack(context.next_instance("pack"), context, entity=entity))


        def run():
            """Runs 120 simulation seconds."""
            app.run(until=120)


        if __name__ == "__main__":
            run()
        ```

        ```text title="examples/local_replay_orders.csv"
        time,order_id,items
        1.0,A1001,2
        2.3,A1002,1
        2.5,A1003,1
        3.6,A1004,1
        9.6,A1005,2
        9.7,A1006,4
        11.1,A1007,2
        11.3,A1008,4
        11.5,A1009,1
        18.9,A1010,1
        18.9,A1011,4
        21.2,A1012,2
        21.3,A1013,2
        22.2,A1014,2
        24.1,A1015,3
        26.2,A1016,2
        26.5,A1017,2
        27.7,A1018,1
        29.8,A1019,2
        31.5,A1020,4
        35.3,A1021,4
        37.5,A1022,4
        38.6,A1023,2
        42.6,A1024,2
        42.8,A1025,3
        44.7,A1026,3
        48.0,A1027,3
        50.3,A1028,1
        50.6,A1029,4
        51.1,A1030,3
        51.5,A1031,4
        52.9,A1032,1
        56.5,A1033,3
        57.5,A1034,3
        59.8,A1035,4
        60.0,A1036,1
        67.2,A1037,4
        70.2,A1038,1
        70.4,A1039,3
        73.0,A1040,4
        ```

    === "Low-level"

        ```python title="examples/low-level/local_replay_example.py"
        """Local replay: the orders of a recorded morning, at their recorded times, low-level API.

        The low-level version of `builder/local_replay_example.py`. `read_trace` reads and
        checks the rows of ../local_replay_orders.csv; a SimPy loop waits for each row's
        time and starts its order, which carries the row's order_id and items. The last
        row is at 73 seconds; after it the arrival stops, and the run ends at 120.

        Needs no containers. Runs unpaced and ends after 120 simulation seconds.
        """

        import itertools
        import logging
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

        TRACE = Path(__file__).resolve().parent.parent / "local_replay_orders.csv"
        PARAMS = SimParameter(
            sim_id="Shop",
            service={"packing": DistributionConfig(dist="triangular", low=1, mode=2, high=3)},
            resources={"packers": CapacityConfig(current_cap=1, max_cap=2)},
        )


        def pack(env, sampler, packers, key, task_id, fields):
            path_id = "Shop.service.packing"

            def publish(value):
                env.publish_event(key, value, task="pack", instance=task_id)

            publish(
                {"path_id": path_id, "sim_id": "Shop", "service": "packing", "status": "queued"}
            )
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
                yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
                publish({"event_type": "order_packed", **fields})


        def replay(env, sampler, packers):
            """Starts one order at each row's time, carrying the row's fields."""
            rows = read_trace(TRACE, time="time", unit="s", fields=["order_id", "items"])
            number = 0
            # Rows with one time start in one step, as the blueprint starts them
            for time, same_time in itertools.groupby(rows, key=lambda row: row.time):
                yield env.timeout(time - env.now)
                for row in same_time:
                    number += 1
                    key = f"orders-{number}"
                    env.process(pack(env, sampler, packers, key, number - 1, row.fields))


        def build(env):
            return DynamicResource(env, "Shop", "packers")


        def processes(env, sampler, packers):
            return [replay(env, sampler, packers)]


        def run():
            env = DynamicRealtimeEnvironment(factor=0)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress([ConsoleEgress()])
            sampler = Sampler(seed=42)
            packers = build(env)
            for process in processes(env, sampler, packers):
                env.process(process)
            try:
                env.run(until=120)
            finally:
                env.teardown()


        if __name__ == "__main__":
            run()
        ```

        ```text title="examples/local_replay_orders.csv"
        time,order_id,items
        1.0,A1001,2
        2.3,A1002,1
        2.5,A1003,1
        3.6,A1004,1
        9.6,A1005,2
        9.7,A1006,4
        11.1,A1007,2
        11.3,A1008,4
        11.5,A1009,1
        18.9,A1010,1
        18.9,A1011,4
        21.2,A1012,2
        21.3,A1013,2
        22.2,A1014,2
        24.1,A1015,3
        26.2,A1016,2
        26.5,A1017,2
        27.7,A1018,1
        29.8,A1019,2
        31.5,A1020,4
        35.3,A1021,4
        37.5,A1022,4
        38.6,A1023,2
        42.6,A1024,2
        42.8,A1025,3
        44.7,A1026,3
        48.0,A1027,3
        50.3,A1028,1
        50.6,A1029,4
        51.1,A1030,3
        51.5,A1031,4
        52.9,A1032,1
        56.5,A1033,3
        57.5,A1034,3
        59.8,A1035,4
        60.0,A1036,1
        67.2,A1037,4
        70.2,A1038,1
        70.4,A1039,3
        73.0,A1040,4
        ```
