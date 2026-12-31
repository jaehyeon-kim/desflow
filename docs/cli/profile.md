# desflow profile

Shows which steps of a run take the time, the slowest first. [Read a Profile](../reference/performance/read-a-profile.md) explains each line of the output and what makes a step faster.

## Example

It uses the [shop in three forms](index.md#example-model). The run needs an end, and at least a fifth of a second of work:

=== "YAML"

    ```bash
    desflow profile shop.yaml --until "30 days"
    ```

=== "Builder"

    ```bash
    desflow profile shop.py --until "30 days"
    ```

=== "Low-level"

    ```bash
    desflow profile shop_low_level.py --until "30 days"
    ```

The output starts with the slowest steps and names what to change. This one is shortened:

```text
Shop takes 8.3 s as one run.

 30.9%  statistics            counting for the statistics
  8.5%    changed             Integrates an object's averages up to now, then takes its ...
  5.8%    _resource_readings
  2.4%    _send               Publishes the readings that differ from what this same time ...
 23.8%  event loop            SimPy and the clock, which run one event after the other
  7.7%    _resume             Resumes the execution of the process with the value of ...
  5.8%    step                Process the next event
  5.0%    schedule            Schedule an *event* with a given *priority* and a *delay*
 15.2%  tasks and arrivals    starting entities and taking them through their tasks
  8.2%    go                  Takes an entity through its tasks and makes their records
  3.4%    entities            Makes the entities of an arrival, one after each gap
  2.1%    run_flow            Starts the flow of an entity
...
Slowest: statistics, 31% of the run. A lower statistics level makes it faster.
```

## Options for the Measurement

| Option | What it does |
|---|---|
| `--sinks` | Writes the records and shows each sink as a step. Without it the records are made and dropped, so your sinks stay as they are |
| `--split 4` | Shows what keeps four runs from being four times as fast |
| `--window "1 hour"` | Tries another window of the split |
| `--store URL` | Sends the changes of the split through Redis, as runs on several computers do |
| `--json` | Prints the figures for a script |

This uses the [model with four warehouses](../generate-and-send-data/size-and-speed/runs-that-share-data.md#give-each-run-its-own-packers). The second command needs Redis:

=== "YAML"

    ```bash
    desflow profile own_packers.yaml --split 4 --window "1 hour" --sinks --until "30 days"
    desflow profile own_packers.yaml --split 4 --store redis://store:6379 --until "30 days"
    ```

=== "Builder"

    ```bash
    desflow profile own_packers.py --split 4 --window "1 hour" --sinks --until "30 days"
    desflow profile own_packers.py --split 4 --store redis://store:6379 --until "30 days"
    ```

=== "Low-level"

    ```bash
    desflow profile own_packers_low_level.py --split 4 --window "1 hour" --sinks --until "30 days"
    desflow profile own_packers_low_level.py --split 4 --store redis://store:6379 --until "30 days"
    ```

The options of [`desflow run`](run.md) that change the work are here too:

```bash
desflow profile shop.yaml --var PACKERS=3 --until "30 days" --drain --seed 7 --json
```

A model that follows the clock is run at full speed here, and the command says so. A model that takes its arrivals or decisions from another program is refused, because its time is that of the messages.

## Help

<!-- help: desflow profile -->

## Full Files

??? example "Example"

    === "YAML"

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

??? example "Options for the Measurement"

    === "YAML"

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
