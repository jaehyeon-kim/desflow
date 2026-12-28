# desflow experiment

Runs an [experiment](../run-a-study/compare-designs/run-experiments.md): several designs of a model, each many times on the same random numbers, with a report. The experiment is a YAML file, and its `model` is the path of a simulation in any form. This one compares two packers with three, and checks that three keep the mean wait under 2 seconds:

=== "YAML"

    Download both files with `desflow examples get experiment --api yaml`:

    ```bash
    desflow experiment experiment/yaml/experiment.yaml --output results/packers
    ```

=== "Builder"

    Save this as `experiment.yaml` beside [`shop.py`](index.md#example-model):

    ```yaml title="docs/snippets/cli/experiment.yaml"
    # Two packers or three? The model is the shop of shop.py
    experiment: packers

    model: shop.py

    until: 1 h

    warmup: 3 min

    replications: 20

    seed: 42

    measures: [tasks.pack.wait_mean, resources.packers.utilization_avg]

    variants:
      two: {}
      three: {Shop.resources.packers.current_cap: 3}

    compare:
      - {baseline: two, variant: three}

    checks:
      # The upper end of the interval must be under 2 seconds
      - {measure: tasks.pack.wait_mean, variant: three, max: 2}
    ```

    ```bash
    desflow experiment experiment.yaml --output results/builder
    ```

    `desflow examples get experiment --api builder` has the same experiment in Python, with `run_experiment`.

=== "Low-level"

    Save this as `experiment_low_level.yaml` beside [`shop_low_level.py`](index.md#example-model):

    ```yaml title="docs/snippets/cli/experiment_low_level.yaml"
    # Two packers or three? The model is the shop of shop_low_level.py
    experiment: packers

    model: shop_low_level.py

    until: 1 h

    warmup: 3 min

    replications: 20

    seed: 42

    measures: [tasks.pack.wait_mean, resources.packers.utilization_avg]

    variants:
      two: {}
      three: {Shop.resources.packers.current_cap: 3}

    compare:
      - {baseline: two, variant: three}

    checks:
      # The upper end of the interval must be under 2 seconds
      - {measure: tasks.pack.wait_mean, variant: three, max: 2}
    ```

    ```bash
    desflow experiment experiment_low_level.yaml --output results/low_level
    ```

    `desflow examples get experiment --api low-level` has the same experiment in Python, with `run_experiment`.

<!-- records: cli-experiment -->
```text
Wrote the artifacts and report.md to results/packers
passed: three: tasks.pack.wait_mean max 2, checked 0.5816
```

All three print the same check. It passed: the upper end of the interval of the wait with three packers is 0.5816 seconds, which is below 2. The command exits with 1 when a check fails, so a CI job fails too.

`--output` names the folder of the results. `report.md` in it compares the designs, and [Experiment Results](../run-a-study/compare-designs/experiment-results.md) describes each file.

## Help

<!-- help: desflow experiment -->

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="examples/yaml/experiment.yaml"
        # An experiment in YAML: does a third packer keep the mean wait under 2 seconds?
        #
        # The YAML version of experiment_example.py, which --api builder downloads. The model is
        # experiment_shop.yaml. The experiment runs one hour of it 20 times with two packers
        # and 20 times with three, with the same seeds, after a 3-minute warm-up. It
        # compares the two designs seed by seed, checks the three-packer design against a
        # 2-second bound, and compares the two-packer design with the mean wait observed in
        # the real shop. It writes its artifacts and report to results/packers, and exits 1
        # if the check fails.
        #
        # Needs no containers.
        # Run it with: desflow experiment experiment.yaml

        experiment: packers

        question: Does a third packer keep the mean wait under 2 seconds?

        model: experiment_shop.yaml

        assumptions:
          - Orders arrive at random, at a steady rate, through the hour.
          - Every packer works at the same speed.

        inputs: {Shop.service.packing: 40 packing times measured at the bench}

        until: 1 h

        warmup: 3 min

        replications: 20

        seed: 42

        # Both designs run with the same 20 seeds, so they are compared seed by seed
        pairing: common

        measures: [tasks.pack.wait_mean, resources.packers.utilization_avg]

        variants:
          two: {}
          three: {Shop.resources.packers.current_cap: 3}

        compare:
          - {baseline: two, variant: three}

        checks:
          # The upper end of the interval must be under 2 seconds
          - {measure: tasks.pack.wait_mean, variant: three, max: 2}

        observed:
          # The mean wait measured in the real shop, which has two packers
          file: ../observed_waits.csv
          variant: two

        limits: [One hour of steady demand; the rest of the day is not modelled.]

        output: results/packers
        ```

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

        ```yaml title="docs/snippets/cli/experiment.yaml"
        # Two packers or three? The model is the shop of shop.py
        experiment: packers

        model: shop.py

        until: 1 h

        warmup: 3 min

        replications: 20

        seed: 42

        measures: [tasks.pack.wait_mean, resources.packers.utilization_avg]

        variants:
          two: {}
          three: {Shop.resources.packers.current_cap: 3}

        compare:
          - {baseline: two, variant: three}

        checks:
          # The upper end of the interval must be under 2 seconds
          - {measure: tasks.pack.wait_mean, variant: three, max: 2}
        ```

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

        ```yaml title="docs/snippets/cli/experiment_low_level.yaml"
        # Two packers or three? The model is the shop of shop_low_level.py
        experiment: packers

        model: shop_low_level.py

        until: 1 h

        warmup: 3 min

        replications: 20

        seed: 42

        measures: [tasks.pack.wait_mean, resources.packers.utilization_avg]

        variants:
          two: {}
          three: {Shop.resources.packers.current_cap: 3}

        compare:
          - {baseline: two, variant: three}

        checks:
          # The upper end of the interval must be under 2 seconds
          - {measure: tasks.pack.wait_mean, variant: three, max: 2}
        ```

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
