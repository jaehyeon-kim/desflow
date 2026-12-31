# desflow run

Runs a model. The examples use the [shop in three forms](index.md#example-model): two packers, an order every 2.5 seconds on average, and 4 seconds of packing on average.

=== "YAML"

    ```bash
    desflow run experiment/yaml/experiment_shop.yaml --until 10min
    ```

=== "Builder"

    ```bash
    desflow run shop.py --until 10min
    ```

=== "Low-level"

    ```bash
    desflow run shop_low_level.py --until 10min
    ```

The run ends at `--until`. A blueprint can set its end under `run` instead. With neither, the run may go on until you stop it with Ctrl+C.

The command imports a Python file and does not run what stands under `if __name__ == "__main__":`. So a sink that the file adds there gets nothing: add it above that line, or start the file with `python shop.py`.

## Preview the First Events

`--sample` prints the first events and stops. It ignores the file's own sinks, so a model that writes to Kafka or a database needs no service:

=== "YAML"

    ```bash
    desflow run experiment/yaml/experiment_shop.yaml --sample 5
    ```

=== "Builder"

    ```bash
    desflow run shop.py --sample 5
    ```

=== "Low-level"

    ```bash
    desflow run shop_low_level.py --sample 5
    ```

<!-- records: cli-sample -->
```text
{"stream_type":"event","sim_ts":0.7853891641174294,"timestamp":"...","key":"orders-1","task":"pack","instance":0,"value":{"path_id":"Shop.service.packing","sim_id":"Shop","service":"packing","status":"queued"}}
{"stream_type":"event","sim_ts":0.7853891641174294,"timestamp":"...","key":"orders-1","task":"pack","instance":0,"value":{"path_id":"Shop.service.packing","sim_id":"Shop","service":"packing","status":"started"}}
{"stream_type":"event","sim_ts":4.186525464662821,"timestamp":"...","key":"orders-1","task":"pack","instance":0,"value":{"event_type":"order_packed"}}
{"stream_type":"event","sim_ts":6.1679236265239235,"timestamp":"...","key":"orders-2","task":"pack","instance":1,"value":{"path_id":"Shop.service.packing","sim_id":"Shop","service":"packing","status":"queued"}}
{"stream_type":"event","sim_ts":6.1679236265239235,"timestamp":"...","key":"orders-2","task":"pack","instance":1,"value":{"path_id":"Shop.service.packing","sim_id":"Shop","service":"packing","status":"started"}}
```

All three forms print these five records. Each order is `queued` when it joins the queue and `started` when a packer takes it. Without `--sample`, the run uses the model's own settings and sinks.

Three more options help while you write a model:

=== "YAML"

    ```bash
    desflow run shop.yaml --var PACKERS=3 --sample 5
    desflow run shop.yaml --sample 5 --watch
    desflow run shop.yaml --sample 5 --log-level warning
    ```

=== "Builder"

    ```bash
    desflow run shop.py --sample 5 --watch
    desflow run shop.py --sample 5 --log-level warning
    ```

=== "Low-level"

    ```bash
    desflow run shop_low_level.py --sample 5 --watch
    desflow run shop_low_level.py --sample 5 --log-level warning
    ```

- **`--var NAME=VALUE`** fills `${NAME}` in a blueprint, here in the `shop.yaml` of [desflow check](check.md). A Python file reads it with `os.environ["NAME"]`.
- **`--watch`** runs the file again each time you save it. It needs the `watch` extra, `pip install "desflow[watch]"`, and ends with Ctrl+C.
- **`--log-level`** is `debug`, `info`, `warning` or `error`. With `warning`, only the events are printed.

### Print Every Record

`--stdout` prints every record of a normal run, not only the first events:

| | `--sample N` | `--stdout` |
|---|---|---|
| Speed | as fast as it can (`factor` 0) | as the file says |
| `logical_start_time`, `random_seed` | kept | kept |
| `go_live_at` and ingress | left out | kept |
| `run.before` | left out, with a warning | left out, with a warning |
| Telemetry | printed, and not counted in `N` | printed |
| `system.simulation.lag_seconds` | not printed | not printed |

Both replace every sink with one JSON console, and a second one for labels when the file has a `when: labels` entry. Only the `type` of the sinks they replace is checked. Their `config` is checked by a run that uses them.

| Combination | Result |
|---|---|
| `--sample` with `--stdout` | Allowed. `--stdout` adds nothing. |
| `--sample` with `--until`, or a file with `run.until` | The run ends at whichever comes first. When `until` comes first, stderr says `sample ended at until with k of N events`. A model that runs out of events first ends the sample too, with exit code 0 and `sample ended with no events left, with k of N events`. |
| `--sample` on a file with `go_live_at` | A backfill-then-live file prints its first history events. `when: history` and `when: live` have no effect, because their entries are replaced. |
| `--sample` on a file that publishes no events | It runs until `until` or Ctrl+C, printing telemetry. |
| `--stdout` on a file with several egress entries | One console prints each record once. Per-entry `batch_size` and `flush_interval` are dropped with the entries, and the `batching` section applies. |
| `--sample` or `--stdout` with `--replications` | Usage error, exit code 2: both print one run. |
| `--sample 0` | Usage error, exit code 2. |

## Repeat a Run

One run is one possible result. `--replications` runs the model several times, each with another seed, and gives the mean of each statistic with its margin of error:

=== "YAML"

    ```bash
    desflow run experiment/yaml/experiment_shop.yaml --replications 10 --seed 42 --until 1h
    ```

=== "Builder"

    ```bash
    desflow run shop.py --replications 10 --seed 42 --until 1h
    ```

=== "Low-level"

    ```bash
    desflow run shop_low_level.py --replications 10 --seed 42 --until 1h
    ```

<!-- records: cli-replications -->
```text
measure                                n          mean    half-width (95%)
resources.packers.capacity            10             2                   0
resources.packers.in_use              10           1.9              0.2262
resources.packers.queue_length        10           3.9               2.298
resources.packers.utilization         10            95               11.31
resources.packers.utilization_avg     10         80.17               1.893
resources.packers.queue_length_avg    10         1.753              0.2404
tasks.pack.in_progress                10           5.8               2.404
tasks.pack.finished                   10          1437                34.6
tasks.pack.wait_mean                  10         4.354              0.5143
tasks.pack.wait_max                   10         28.17               3.833
tasks.pack.service_mean               10         4.013             0.03767
tasks.pack.service_max                10         15.15               1.292
flows.orders.finished                 10          1437                34.6
flows.orders.started                  10          1443               33.77
flows.orders.in_system                10           5.8               2.404

Seed 42; replication seeds: 2684470948, 4091952314, 233227757, 3276785861, 3644269654, 1206282609, 3543069911, 3479688010, 877132087, 1244265337
Repeat one replication with: desflow run experiment/yaml/experiment_shop.yaml --seed <its seed> --until 1h
```

The mean wait is 4.354 seconds. The [half-width](../learn/concepts/output-analysis.md#interval-and-half-width) of 0.5143 says that the true mean lies within about 0.51 seconds of it, with 95% confidence. The last line repeats any one of the runs, with its events. To do the same from a Python script, see [`replicate`](../run-a-study/repeat-the-run/number-of-runs-and-warm-up.md#run-replications).

The names tell you what a row measures. `utilization_avg` and `queue_length_avg` are averages over the run. `utilization`, `in_use`, `queue_length`, `in_progress` and `in_system` are readings at the moment the run ended, so they say little about the hour.

`--measure` chooses the statistics, `--level` the confidence, and `--workers` how many runs go on at once. The number of workers does not change the result:

=== "YAML"

    ```bash
    # Two statistics at a 99% level, two replications at a time
    desflow run experiment/yaml/experiment_shop.yaml --replications 10 --seed 42 --until 1h --measure tasks.pack.wait_mean --measure resources.packers.utilization_avg --level 0.99 --workers 2
    ```

=== "Builder"

    ```bash
    # Two statistics at a 99% level, two replications at a time
    desflow run shop.py --replications 10 --seed 42 --until 1h --measure tasks.pack.wait_mean --measure resources.packers.utilization_avg --level 0.99 --workers 2
    ```

=== "Low-level"

    ```bash
    # Two statistics at a 99% level, two replications at a time
    desflow run shop_low_level.py --replications 10 --seed 42 --until 1h --measure tasks.pack.wait_mean --measure resources.packers.utilization_avg --level 0.99 --workers 2
    ```

<!-- records: cli-measure -->
```text
measure                               n          mean    half-width (99%)
tasks.pack.wait_mean                 10         4.354              0.7389
resources.packers.utilization_avg    10         80.17                2.72

Seed 42; replication seeds: 2684470948, 4091952314, 233227757, 3276785861, 3644269654, 1206282609, 3543069911, 3479688010, 877132087, 1244265337
Repeat one replication with: desflow run experiment/yaml/experiment_shop.yaml --seed <its seed> --until 1h
```

`--precision` chooses the number of runs for you. It adds runs until the half-width of each `--measure` is at most that share of its mean:

=== "YAML"

    ```bash
    # As many replications as a half-width within 10% needs, 200 at most
    desflow run experiment/yaml/experiment_shop.yaml --replications 10 --seed 42 --until 1h --measure tasks.pack.wait_mean --precision 0.1 --max-replications 200
    ```

=== "Builder"

    ```bash
    # As many replications as a half-width within 10% needs, 200 at most
    desflow run shop.py --replications 10 --seed 42 --until 1h --measure tasks.pack.wait_mean --precision 0.1 --max-replications 200
    ```

=== "Low-level"

    ```bash
    # As many replications as a half-width within 10% needs, 200 at most
    desflow run shop_low_level.py --replications 10 --seed 42 --until 1h --measure tasks.pack.wait_mean --precision 0.1 --max-replications 200
    ```

<!-- records: cli-precision -->
```text
measure                  n          mean    half-width (95%)
tasks.pack.wait_mean    32         4.496              0.3892

Stopped after 32 replications: each half-width asked for is within 10% of its mean.
```

[Number of Runs and Warm-up](../run-a-study/repeat-the-run/number-of-runs-and-warm-up.md) explains how to read these results.

## Split a Run

`--split` runs one model as several processes that go on together, so a long run uses more than one core. `--window` is the simulated time after which a run sees the changes of the others. The model says what the runs share. [Runs That Share Data](../generate-and-send-data/size-and-speed/runs-that-share-data.md) explains it, and shows this model of warehouses with packers of their own:

=== "YAML"

    ```bash
    desflow run own_packers.yaml --split 8 --window 10min
    ```

=== "Builder"

    ```bash
    desflow run own_packers.py --until "1 day" --split 8 --window 10min
    ```

=== "Low-level"

    ```bash
    desflow run own_packers_low_level.py --until "1 day" --split 8 --window 10min
    ```

Both options replace what the file says, and `--split 1` runs the model as one. `--sample`, `--stdout` and `--replications` always run it as one.

With `--part`, each computer does one run of the split, and the changes go through the Redis server at `--store`. This is the first of two, and the second computer runs the same command with `--part 2`. `--job` is a name that the parts have in common:

=== "YAML"

    ```bash
    desflow run own_packers.yaml --split 2 --part 1 --job january --store redis://store:6379
    ```

=== "Builder"

    ```bash
    desflow run own_packers.py --until "1 day" --split 2 --part 1 --job january --store redis://store:6379
    ```

=== "Low-level"

    ```bash
    desflow run own_packers_low_level.py --until "1 day" --split 2 --part 1 --job january --store redis://store:6379
    ```

[Use Several Computers](../generate-and-send-data/size-and-speed/runs-that-share-data.md#use-several-computers) says what the parts need, and how to keep the address in the environment.

## Write the Result to a File

`--summary` writes the statistics to a JSON file for another program. [Write the Result to a File](../run-a-study/repeat-the-run/number-of-runs-and-warm-up.md#write-the-result-to-a-file) lists its keys:

=== "YAML"

    ```bash
    desflow run experiment/yaml/experiment_shop.yaml --replications 10 --seed 42 --until 1h --summary results/summary.json
    ```

=== "Builder"

    ```bash
    desflow run shop.py --replications 10 --seed 42 --until 1h --summary results/summary.json
    ```

=== "Low-level"

    ```bash
    desflow run shop_low_level.py --replications 10 --seed 42 --until 1h --summary results/summary.json
    ```

`--stdout` prints every record as a JSON line, in place of writing to the file's sinks. `--drain` stops the arrivals at the end time and runs on until every order has left:

=== "YAML"

    ```bash
    # Every record of a 20-second run that drains, as JSON lines in a file
    desflow run experiment/yaml/experiment_shop.yaml --seed 42 --until 20 --drain --stdout > records.jsonl
    ```

=== "Builder"

    ```bash
    # Every record of a 20-second run that drains, as JSON lines in a file
    desflow run shop.py --seed 42 --until 20 --drain --stdout > records.jsonl
    ```

=== "Low-level"

    ```bash
    # Every record of a 20-second run that drains, as JSON lines in a file
    desflow run shop_low_level.py --seed 42 --until 20 --drain --stdout > records.jsonl
    ```

A low-level model must say which processes start its arrivals, because the drain stops those: its function returns them in a list, as `model` in `shop_low_level.py` does.

With the drain, the last record is the seventh order, packed at 20.502 seconds.

## Help

<!-- help: desflow run -->

## Full Files

??? example "Full files"

    === "YAML"

        Save the second file as `shop.yaml`.

        ```yaml title="examples/yaml/experiment_shop.yaml"
        # The model of the experiment in experiment.yaml: one hour of the shop.
        #
        # The YAML version of the shop function in experiment_example.py, which --api builder
        # downloads. Two packers, orders every 2.5 seconds on average and a packing time of 4
        # seconds on average. It has no sinks and no statistics level: the experiment runs it
        # without sinks and keeps the statistics its measures need.
        #
        # Needs no containers.
        # Run the experiment with: desflow experiment experiment.yaml

        simulation:
          sim_id: Shop
          factor: 0
          # The experiment gives each run its own seed; 42 is for a run on its own.
          random_seed: 42

        resources:
          packers: {current_cap: 2, max_cap: 4}

        services:
          # A mean of 4 seconds (shape times scale).
          packing: {dist: gamma, shape: 4, scale: 1}

        arrivals:
          # An order every 2.5 s on average (rate 0.4)
          orders: {dist: exponential, rate: 0.4, spawn: pack}

        tasks:
          pack:
            service: packing
            resource: packers
            payload: {event_type: order_packed}
        ```

        ```yaml title="docs/snippets/yaml/command_line_shop.yaml"
        # A small shop for the commands of the Command Line page that need a file with a
        # variable and a test. The packers come from PACKERS, 2 when it is not set.
        # Run it with: desflow run shop.yaml --sample 5
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        resources:
          packers: {current_cap: "${PACKERS:-2}", max_cap: 5}

        services:
          packing: {dist: gamma, shape: 4, scale: 1 s}

        arrivals:
          orders: {dist: exponential, rate: 0.4, spawn: pack}

        tasks:
          pack:
            service: packing
            resource: packers
            payload: {event_type: order_packed}

        stats: basic

        run: {until: 10 min}

        # desflow test runs the model once at the seed and compares these statistics
        tests:
          - name: two packers
            expect:
              tasks.pack.finished: 224
              tasks.pack.wait_mean: {value: 2.299, within: 0.001}
        ```

        ```yaml title="docs/snippets/yaml/own_packers.yaml"
        # Runs That Share Data: four runs, each a warehouse with two packers of its own. All of
        # them see when an order of a customer was last packed. OUT is the folder of the files.
        # Run it with: desflow run own_packers.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        run:
          until: 1 day
          split:
            runs: 4
            window: 10 min
            # Each run has two packers and a queue of its own
            own: [resources.packers]
            # The last time of each customer, whichever run packed the order
            share: [variables.last_packed]

        variables:
          last_packed: {ann: 0, bob: 0, cat: 0}

        resources:
          packers: {current_cap: 2, max_cap: 2}

        arrivals:
          orders: {dist: exponential, rate: 0.1, spawn: pack}

        tasks:
          pack:
            vars:
              customer: {gen: one_of, choices: [ann, bob, cat]}
            resource: packers
            service_time: 1 min
            payload:
              customer: {gen: expr, expr: customer}
              seconds_since_last:
                gen: expr
                expr: "t - registry['Shop.variables.last_packed'][customer]"
            on:
              # Changes the time of this customer and leaves the others as they are
              - path: Shop.variables.last_packed
                key: {gen: expr, expr: customer}
                value: {gen: expr, expr: t}

        egress:
          - type: Jsonl
            batch_size: 10000
            config:
              default_path: ${OUT:-warehouses}/packed.jsonl
        ```

    === "Builder"

        ```python title="docs/snippets/cli/shop.py"
        """The shop of the Command Line pages, builder API: two packers, 4 seconds an order."""

        from desflow import ConsoleEgress, SimulationContext


        def shop() -> SimulationContext:
            """A new shop: two packers, and an order every 2.5 seconds on average."""
            app = (
                SimulationContext(sim_id="Shop", factor=0, random_seed=42)
                .add_resource("packers", current_cap=2, max_cap=4)
                # A mean of 4 seconds (shape times scale)
                .add_service("packing", dist="gamma", shape=4, scale=1)
                .add_arrival("orders", dist="exponential", rate=0.4, spawn="pack")
            )

            @app.task(service_id="packing", resource_id="packers")
            def pack(task_id):
                return {"event_type": "order_packed"}

            return app


        # The desflow commands read this context
        app = shop()

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="10 min")
        ```

        ```python title="docs/snippets/guides/own_packers.py"
        """Runs That Share Data, builder API: four runs, each a warehouse with two packers of its own.

        All of them see when an order of a customer was last packed. OUT is the folder of the files.
        Run it with `python own_packers.py`.
        """

        import os

        from desflow import JsonlStorageEgress, On, SimulationContext
        from desflow.values import Template, generator

        OUT = os.getenv("OUT", "warehouses")

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.split(
            runs=4,
            window="10 min",
            # Each run has two packers and a queue of its own
            own=["resources.packers"],
            # The last time of each customer, whichever run packed the order
            share=["variables.last_packed"],
        )
        app.add_variable("last_packed", {"ann": 0, "bob": 0, "cat": 0})
        app.add_resource("packers", current_cap=2, max_cap=2)
        app.add_arrival("orders", "exponential", rate=0.1, spawn="pack")

        SINCE = "t - registry['Shop.variables.last_packed'][customer]"
        PACKED = Template(
            {
                "customer": {"gen": "expr", "expr": "customer"},
                "seconds_since_last": {"gen": "expr", "expr": SINCE},
            },
            name="tasks.pack",
        )


        @app.task(
            name="pack",
            vars={"customer": {"gen": "one_of", "choices": ["ann", "bob", "cat"]}},
            resource_id="packers",
            service_time="1 min",
            on=[
                # Changes the time of this customer and leaves the others as they are
                On(
                    path="Shop.variables.last_packed",
                    key=generator({"gen": "expr", "expr": "customer"}),
                    value=generator({"gen": "expr", "expr": "t"}),
                )
            ],
        )
        def pack(task_id):
            return PACKED


        app.add_egress(JsonlStorageEgress(default_path=f"{OUT}/packed.jsonl"), batch_size=10000)


        if __name__ == "__main__":
            app.run(until="1 day")
        ```

    === "Low-level"

        ```python title="docs/snippets/cli/shop_low_level.py"
        """The shop of the Command Line pages, low-level API: two packers, 4 seconds an order."""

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
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.4)},
            # A mean of 4 seconds (shape times scale)
            service={"packing": DistributionConfig(dist="gamma", shape=4, scale=1)},
            resources={"packers": CapacityConfig(current_cap=2, max_cap=4)},
        )
        SERVICE = "Shop.service.packing"


        def pack(env, sampler, packers, task_id):
            """One order. It publishes its records and reports each step to the statistics."""

            def publish(value):
                env.publish_event(f"orders-{task_id + 1}", value, task="pack", instance=task_id)

            step = {"path_id": SERVICE, "sim_id": "Shop", "service": "packing"}
            publish({**step, "status": "queued"})
            env.stats.flow_started("orders")
            env.stats.task_queued("pack", task_id)
            with packers.request() as request:
                yield request
                publish({**step, "status": "started"})
                env.stats.task_started("pack", task_id)
                yield env.timeout(sampler.sample(env.registry.get_config(SERVICE)))
                publish({"event_type": "order_packed"})
                env.stats.task_finished("pack", task_id)
            env.stats.flow_finished("orders")


        def orders(env, sampler, packers):
            gap = env.registry.get_config("Shop.arrival.orders")
            for task_id in itertools.count():
                yield env.timeout(sampler.sample(gap))
                env.process(pack(env, sampler, packers, task_id))


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            packers = DynamicResource(env, "Shop", "packers")
            return [env.process(orders(env, sampler, packers))]


        def shop() -> SimulationContext:
            """A new shop, for the commands and for functions such as replicate."""
            app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            return app.add_low_level(model)


        # The desflow commands read this context
        app = shop()

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="10 min")
        ```

        ```python title="docs/snippets/guides/own_packers_low_level.py"
        """Runs That Share Data, low-level API: four runs, each a warehouse with two packers of its own.

        All of them see when an order of a customer was last packed. OUT is the folder of the files.
        Run it with `desflow run own_packers_low_level.py --until "1 day"`.
        """

        import os

        from desflow import (
            CapacityConfig,
            DynamicResource,
            JsonlStorageEgress,
            LowLevelModel,
            SimParameter,
            Split,
            part,
        )

        OUT = os.getenv("OUT", "warehouses")
        CUSTOMERS = ["ann", "bob", "cat"]
        LAST_PACKED = "Shop.variables.last_packed"


        def warehouse(env, sampler):
            """The warehouse of one run, with its own packers."""
            registry, rng = env.registry, sampler.rng
            registry.register_sim_parameter(
                SimParameter(
                    sim_id="Shop",
                    variables={"last_packed": dict.fromkeys(CUSTOMERS, 0)},
                    resources={"packers": CapacityConfig(current_cap=2, max_cap=2)},
                )
            )
            env.setup_egress(
                [JsonlStorageEgress(default_path=f"{OUT}/packed.jsonl")], batch_size=10000
            )
            packers = DynamicResource(env, "Shop", "packers")

            def pack(number):
                customer = CUSTOMERS[rng.integers(3)]
                with packers.request() as request:
                    yield request
                    yield env.timeout(60)
                since = env.now - registry.get(LAST_PACKED).value[customer]
                order = {"customer": customer, "seconds_since_last": since}
                env.publish_event(f"orders-{number + 1}", order, "pack", number)
                # Changes the time of this customer and leaves the others as they are
                registry.change(LAST_PACKED, env.now, key=customer)

            def orders():
                number, runs = part()
                while True:
                    yield env.timeout(rng.exponential(10 * runs))
                    env.process(pack(number))
                    number += runs

            return [env.process(orders())]


        model = LowLevelModel(
            warehouse,
            sim_id="Shop",
            split=Split(
                runs=4,
                window="10 min",
                # Each run has two packers and a queue of its own
                own=["resources.packers"],
                # The last time of each customer, whichever run packed the order
                share=["variables.last_packed"],
            ),
        )
        ```
