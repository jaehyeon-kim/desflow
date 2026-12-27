# desflow check

Builds each file without running it, and reports its mistakes: a YAML error, an unknown key, a missing name, an unset variable, or a connector whose extra is not installed. It first reports all wrong keys and values together. When these are right, it builds the model and stops at the first name that is missing, so correct that and check again. It contacts no broker or database.

This small shop has two packers:

=== "YAML"

    It takes the number of packers from a variable and holds one test. Save it as `shop.yaml`:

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

    Its values are Python, so it needs no variables. Save it as `shop.py`:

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

    The [low-level shop](index.md#example-model) of these pages, `shop_low_level.py`. `check` builds its parameters and resources, but its processes do not start.

Give it one file or several, in any form. `--var` sets a variable, and is repeated for more:

```bash
desflow check shop.yaml
desflow check shop.py
desflow check shop_low_level.py
desflow check shop.yaml experiment/yaml/experiment_shop.yaml --var PACKERS=3
```

It prints `ok shop.yaml (sim_id Shop)` for a valid file and every error of an invalid one. It exits with 1 when a file is invalid. `experiment_shop.yaml` also gets a warning, because nothing in it ends the run.

A Python file is imported, so the code at its top level runs. The same holds for a module that `!python` names in a blueprint.

## Check Every Commit

desflow ships no pre-commit hook. A repository that keeps its models in a folder can add its own:

```text title=".pre-commit-config.yaml"
repos:
  - repo: local
    hooks:
      - id: desflow-check
        name: desflow check
        entry: desflow check
        language: system
        files: ^models/.*\.(ya?ml|py)$
```

## Help

<!-- help: desflow check -->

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
