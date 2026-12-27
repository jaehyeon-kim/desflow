# desflow explain

Works out how busy each resource will be, without a run. Use it to find the bottleneck before you wait for a long simulation. The examples use the [shop in three forms](index.md#example-model): two packers, an order every 2.5 seconds on average, and 4 seconds of packing on average.

!!! warning "Not for low-level models"

    `explain` is the one command that cannot read a [low-level model](../user-guide/writing-a-model/low-level-api.md). It calculates from what a model declares: which task an arrival starts, which resource the task uses, and what comes next. A YAML or a Builder model writes these down. In a low-level model they are lines of your own code, which take effect only when the model runs. Measure such a model with [`desflow run --replications`](run.md#repeat-a-run).

=== "YAML"

    ```bash
    desflow explain experiment/yaml/experiment_shop.yaml
    ```

=== "Builder"

    ```bash
    desflow explain shop.py
    ```

    It reads what the builder declares, so start your tasks with `spawn=` on the arrival, as `shop.py` does. It cannot read an arrival loop written by hand, and gives no figures for its tasks.

=== "Low-level"

    Not supported, for the reason above. This measures how busy the packers are:

    ```bash
    desflow run shop_low_level.py --replications 10 --until 1h --measure resources.packers.utilization_avg
    ```

<!-- records: cli-explain -->
```text
Shop
`-- orders (arrival, rate 0.4/s)
    `-- spawn -> pack (task, rate 0.4/s)
        +-- uses packers (resource)
        `-- next (share 1) -> exit
Resources
+---------------------------------------------------+
| resource |   λ |    μ | c |   ρ | Wq | L | status |
|----------+-----+------+---+-----+----+---+--------|
| packers  | 0.4 | 0.25 | 2 | 0.8 |  - | - | OK     |
+---------------------------------------------------+
packers by units
+-----------------------+
| c |      ρ | status   |
|---+--------+----------|
| 1 |    1.6 | UNSTABLE |
| 2 |    0.8 | OK       |
| 3 | 0.5333 | OK       |
| 4 |    0.4 | OK       |
+-----------------------+
Bottleneck: packers
Not estimated:
  wait at packers: no closed formula for c > 1 with non-exponential times; run --verify to measure it
Hints for utilisation 0.85:
  packers with 2 units: utilisation 0.8, at most 0.85
  packers with 2 units: utilisation 0.85 at a request every 2.35 seconds (25.5 a minute, 0.425 a second)
```

The blueprint and the builder file give the same output. The packers are busy 80% of the time. The columns have the usual symbols of queueing:

| Column | Meaning | Here |
|---|---|---|
| λ (lambda) | orders that arrive each second | 0.4 |
| μ (mu) | orders that one packer can pack each second | 0.25 |
| c | number of packers | 2 |
| ρ (rho) | [utilisation](../learn/concepts/queueing-basics.md#utilisation): the share of the time they are busy | 0.8 |
| Wq | mean wait in the queue | `-`, because no formula applies |
| L | mean number of orders in the shop | `-` |

The status is `OK` below 0.85, `CONGESTED` from 0.85, and `UNSTABLE` from 1, where the queue grows without end. The table by units shows that one packer would not be enough.

## Target Utilisation

The first hint is the smallest number of packers that keeps the utilisation at or below 0.85. The second keeps the packers you have, and says how often orders, which it calls requests, may come. `--target` aims for another utilisation, also above 1 when you want an overload on purpose. This uses the shop of [Queues and Capacity](../learn/first-model/queues-and-capacity.md):

=== "YAML"

    ```bash
    desflow explain queues_and_capacity.yaml --target 1.2
    ```

=== "Builder"

    ```bash
    desflow explain queues_and_capacity.py --target 1.2
    ```

=== "Low-level"

    Work it out by hand: 1.8 orders a second × 1.5 seconds = 2.7 packers' worth of work. With two packers that is a utilisation of 1.35.

<!-- records: queues-overload -->
```text
Hints for utilisation 1.2:
  packers with 2 units: utilisation 1.35, at least 1.2, for deliberate overload
  packers with 1 unit: utilisation 1.2 at a request every 1.25 seconds (48 a minute, 0.8 a second)
```

## Verify with Runs

`--verify` runs the model and compares the measured figures with the calculated ones:

=== "YAML"

    ```bash
    # Ten one-hour runs compared with the analysis, and hints for utilisation 0.9
    desflow explain experiment/yaml/experiment_shop.yaml --verify --replications 10 --seed 42 --until 1h --target 0.9
    ```

=== "Builder"

    ```bash
    # Ten one-hour runs compared with the analysis, and hints for utilisation 0.9
    desflow explain shop.py --verify --replications 10 --seed 42 --until 1h --target 0.9
    ```

=== "Low-level"

    Compare what [`replicate`](run.md#repeat-a-run) measured with your own calculation: 80.17% of the time, plus or minus 1.89, agrees with 80%.

<!-- records: cli-verify -->
```text
Shop
`-- orders (arrival, rate 0.4/s)
    `-- spawn -> pack (task, rate 0.4/s)
        +-- uses packers (resource)
        `-- next (share 1) -> exit
Resources
+---------------------------------------------------+
| resource |   λ |    μ | c |   ρ | Wq | L | status |
|----------+-----+------+---+-----+----+---+--------|
| packers  | 0.4 | 0.25 | 2 | 0.8 |  - | - | OK     |
+---------------------------------------------------+
packers by units
+-----------------------+
| c |      ρ | status   |
|---+--------+----------|
| 1 |    1.6 | UNSTABLE |
| 2 |    0.8 | OK       |
| 3 | 0.5333 | OK       |
| 4 |    0.4 | OK       |
+-----------------------+
Bottleneck: packers
Not estimated:
  wait at packers: no closed formula for c > 1 with non-exponential times
Hints for utilisation 0.9:
  packers with 2 units: utilisation 0.8, at most 0.9
  packers with 2 units: utilisation 0.9 at a request every 2.22 seconds (27 a minute, 0.45 a second)
Verify: 10 runs to 3600 s, seed 42
+------------------------------------------------------------------------+
| node    | measure      | analysis | measured |        ± | result       |
|---------+--------------+----------+----------+----------+--------------|
| packers | utilization  |      0.8 |   0.8017 |  0.01893 | agrees       |
| packers | queue_length |        - |    1.753 |   0.2404 | not compared |
| pack    | wait         |        - |    4.354 |   0.5143 | not compared |
| orders  | throughput   |      0.4 |   0.3992 | 0.009612 | agrees       |
+------------------------------------------------------------------------+
Not compared:
  packers queue_length: no closed formula for c > 1 with non-exponential times
  pack wait: no closed formula for c > 1 with non-exponential times
--verify checks the implementation against the queueing analysis where it applies; it does not show that the model is close enough to the real system
```

The utilisation and the throughput agree, so the model does what the formulas say. The wait has no formula here, so the runs only measure it: 4.354 seconds.

A row can read `differs` although the model is right. The formulas describe a shop that has run for a long time, and a short run begins with an empty one. So try a longer `--until` before you look for a mistake. [Check Against Theory](../how-to/analysis/check-against-theory.md) goes through such a comparison.

## Set a Variable of the File

`explain` has no `--var`. It reads a variable such as `${PACKERS}` of a blueprint from the environment: `PACKERS=3 desflow explain queues_and_capacity.yaml`. A builder file can read the same variable with `os.environ`.

## Use It in a Script

`--json` prints the same as one JSON object. Its shape can change in 1.x, and its `schema_version` changes with it:

=== "YAML"

    ```bash
    desflow explain experiment/yaml/experiment_shop.yaml --json > explain.json
    ```

=== "Builder"

    ```bash
    desflow explain shop.py --json > explain.json
    ```

=== "Low-level"

    `desflow explain` does not read a low-level script.

[How Explain Works](../user-guide/results/how-explain-works.md) says which models the formulas cover, and why a value can be missing.

## Help

<!-- help: desflow explain -->

## Full Files

??? example "Verify with Runs, and Use It in a Script"

    === "YAML"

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

??? example "Target Utilisation"

    === "YAML"

        ```yaml title="docs/snippets/yaml/queues_and_capacity.yaml"
        # The Queues and Capacity tutorial: the shop in its busy hour, as a blueprint.
        # Run it once per number of packers, and read the mean wait from the last lines:
        #   PACKERS=3 desflow run queues_and_capacity.yaml --stdout | grep wait_mean
        simulation:
          sim_id: Shop
          factor: 0  # unpaced: the hour runs in about a second
          random_seed: 42

        services:
          packing: {dist: constant, value: 1.5 s}

        arrivals:
          # The busy hour: 1.8 orders a second, more than one packer can pack
          orders: {dist: exponential, rate: 1.8, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload: {event_type: order_packed}

        egress:
          - {type: Console}

        run: {until: 1 h}

        resources:
          # The number of packers comes from the PACKERS variable, 1 when it is not set
          packers:
            current_cap: ${PACKERS:-1}
            max_cap: 10

        # The mean wait of pack_order, published once an hour and at the end
        stats: {level: typical, interval: 1 h}
        ```

    === "Builder"

        ```python title="docs/snippets/tutorials/queues_and_capacity.py"
        """The Queues and Capacity tutorial: the shop's busy hour, with the builder.

        Orders arrive at 1.8 a second and each takes 1.5 seconds to pack. `explain` prints
        what `desflow explain` prints for the shop. The script runs the hour once for each
        number of packers, unpaced, and prints the mean wait of each run. `network` is the
        shop with a checker and rework.
        """

        from desflow import Next, SimulationContext
        from desflow.explain import render_terminal

        UNTIL = "1 h"  # the busy hour


        def shop(packers: int) -> SimulationContext:
            """The shop in its busy hour, with `packers` packers."""
            app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)  # unpaced
            app.add_service("packing", dist="constant", value=1.5)
            # The busy hour: 1.8 orders a second, more than one packer can pack. Each
            # order starts the task pack_order.
            app.add_arrival("orders", dist="exponential", rate=1.8, spawn="pack_order")
            app.add_resource("packers", current_cap=packers, max_cap=10)
            # The mean wait of pack_order, kept by the run and read at the end
            app.with_stats("typical", interval=3600)

            @app.task(service_id="packing", resource_id="packers")
            def pack_order(task_id):
                return {"event_type": "order_packed"}

            return app


        app = shop(1)  # desflow explain and desflow check read this one


        def explain(packers: int) -> str:
            """The busy hour with `packers` packers, as `desflow explain` prints it."""
            return render_terminal(shop(packers).analyze())


        def network() -> SimulationContext:
            """The busy shop as a network: packed orders are checked, one in ten packed again."""
            app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            app.add_arrival("orders", dist="exponential", rate=1.6, spawn="pack_order")
            app.add_service("packing", dist="constant", value=1.5)
            app.add_service("checking", dist="exponential", rate=2.5)  # 0.4 s on average
            app.add_resource("packers", current_cap=4, max_cap=10)
            app.add_resource("checkers", current_cap=1, max_cap=4)

            @app.task(service_id="packing", resource_id="packers", next="check_order")
            def pack_order(task_id):
                return {"event_type": "order_packed"}

            # Nine in ten pass; the tenth is packed again
            @app.task(
                service_id="checking",
                resource_id="checkers",
                next=Next(weights={"ship_order": 9, "pack_order": 1}),
            )
            def check_order(task_id):
                return {"event_type": "order_checked"}

            @app.task()
            def ship_order(task_id):
                return {"event_type": "order_shipped"}

            # print(render_terminal(app.analyze())) prints what desflow explain prints
            return app


        def mean_wait(packers: int) -> float:
            """Runs the busy hour with `packers` packers and returns the mean wait."""
            app = shop(packers)
            app.run(until=UNTIL)
            return app.env.stats.readings()["Shop.stats.tasks.pack_order.wait_mean"]


        if __name__ == "__main__":
            for packers in range(1, 5):
                print(f"packers {packers}: mean wait {mean_wait(packers):8.2f} s")
        ```

    === "Low-level"

        `explain` cannot read a low-level model.
