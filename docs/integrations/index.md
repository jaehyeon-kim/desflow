# Integrations

Run a desflow study from Airflow, Dagster, Prefect or Kestra, on a schedule. The study answers a question every night, and the task fails when the answer is no.

---

## Pages

| Page | What it does |
|---|---|
| [Airflow](airflow.md) | a DAG whose task runs the study, and [a second DAG](airflow.md#write-data-every-night) that writes a day of orders every night |
| [Dagster](dagster.md) | an asset that runs the study and keeps the checked value as metadata |
| [Prefect](prefect.md) | a flow whose task runs the study and returns the checked value |
| [Kestra](kestra.md) | a flow whose task installs desflow in a container, runs the study and keeps its report |

---

## Example Model

The four pages use one shop. It takes an order every 2 seconds on average, and a packer takes 3 seconds on average to pack one:

=== "YAML"

    Save it as `shop.yaml`:

    ```yaml title="docs/snippets/orchestrators/shop.yaml"
    # The shop of the Integrations pages. An order comes every 2 seconds on average,
    # and a packer needs 3 seconds. factor: 0 runs it as fast as it can, not at
    # wall-clock speed.
    simulation: {sim_id: Shop, factor: 0, random_seed: 42}

    resources:
      packers: {current_cap: 2, max_cap: 5}

    services:
      packing: {dist: normal, mean: 3 s, std: 0.5 s}

    arrivals:
      orders: {dist: exponential, rate: 0.5, spawn: pack}

    tasks:
      pack:
        service: packing
        resource: packers
        payload: {event_type: order_packed}
    ```

=== "Builder"

    Save it as `shop.py`:

    ```python title="docs/snippets/orchestrators/shop.py"
    """The shop of the Integrations section, builder API. An order comes every 2 seconds on
    average. factor=0 runs it as fast as it can, not at wall-clock speed.
    """

    from desflow import SimulationContext


    def shop(packers: int = 2) -> SimulationContext:
        """The shop with this many packers."""
        app = (
            SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            .add_resource("packers", current_cap=packers, max_cap=5)
            .add_service("packing", dist="normal", mean=3, std=0.5)
            .add_arrival("orders", dist="exponential", rate=0.5, spawn="pack")
        )

        @app.task(service_id="packing", resource_id="packers")
        def pack(task_id):
            return {"event_type": "order_packed"}

        return app
    ```

=== "Low-level"

    Save it as `shop_low_level.py`:

    ```python title="docs/snippets/orchestrators/shop_low_level.py"
    """The shop of the Integrations section, low-level API. An order comes every 2 seconds
    on average. factor=0 runs it as fast as it can, not at wall-clock speed.
    """

    import itertools

    from desflow import (
        CapacityConfig,
        DistributionConfig,
        DynamicResource,
        SimParameter,
    )

    SERVICE = "Shop.service.packing"


    def pack(env, sampler, packers, task_id):
        """One order, which reports each step to the statistics."""
        env.stats.task_queued("pack", task_id)
        with packers.request() as request:
            yield request
            env.stats.task_started("pack", task_id)
            yield env.timeout(sampler.sample(env.registry.get_config(SERVICE)))
            env.publish_event(
                f"orders-{task_id + 1}",
                {"event_type": "order_packed"},
                task="pack",
                instance=task_id,
            )
            env.stats.task_finished("pack", task_id)


    def orders(env, sampler, packers):
        gap = env.registry.get_config("Shop.arrival.orders")
        for task_id in itertools.count():
            yield env.timeout(sampler.sample(gap))
            env.process(pack(env, sampler, packers, task_id))


    def model(env, sampler, packers=2):
        """Builds the shop in the environment it is given."""
        env.registry.register_sim_parameter(
            SimParameter(
                sim_id="Shop",
                arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
                service={"packing": DistributionConfig(dist="normal", mean=3, std=0.5)},
                resources={"packers": CapacityConfig(current_cap=packers, max_cap=5)},
            )
        )
        env.process(orders(env, sampler, DynamicResource(env, "Shop", "packers")))
    ```

---

## Study with a Check

Do three packers keep the mean wait under 1 second? The study runs one hour of the shop 20 times with other random numbers, and checks the answer. It fails after somebody changes the shop so that three packers are not enough any more. Save it as `shop_check.yaml` beside the shop. Its `model` can have any form:

=== "YAML"

    ```yaml title="docs/snippets/orchestrators/shop_check.yaml"
    # A study of shop.yaml for an orchestrator: do three packers keep the mean wait short?
    #
    # It runs one hour of the shop 20 times with 20 seeds, after a 3-minute warm-up. The
    # command exits 1, and run_experiment raises CheckFailed, when the check fails, and
    # either one fails the orchestrator's task.
    # Run it with: desflow experiment shop_check.yaml

    experiment: packers

    question: Do three packers keep the mean wait under 1 second?

    model: shop.yaml

    until: 1 h

    warmup: 3 min

    replications: 20

    seed: 42

    measures: [tasks.pack.wait_mean]

    variants:
      three: {Shop.resources.packers.current_cap: 3}

    checks:
      # The upper end of the interval must be under 1 second
      - {measure: tasks.pack.wait_mean, variant: three, max: 1}

    output: results/packers
    ```

=== "Builder"

    The same file, with this line in place of `model: shop.yaml`:

    ```yaml title="docs/snippets/orchestrators/shop_check_builder.yaml:model"
    model: !python shop.shop
    ```

=== "Low-level"

    The same file, with this line in place of `model: shop.yaml`:

    ```yaml title="docs/snippets/orchestrators/shop_check_low_level.yaml:model"
    model: {function: !python shop_low_level.model, sim_id: Shop}
    ```

Every form runs with the same command and gives the same answer:

```bash title="docs/snippets/orchestrators/commands.sh:check"
desflow experiment shop_check.yaml
```

```text
passed: three: tasks.pack.wait_mean max 1, checked 0.2728
```

In Python, `run_experiment("shop_check.yaml")` does the same and raises `CheckFailed` when a check fails. [Run Experiments](../run-a-study/compare-designs/run-experiments.md) explains the file and the report it writes.

---

## Failed Runs

A run that fails also fails the task. A run that loses records does not, unless the task checks `app.env.lost_records`, as [Write Data Every Night](airflow.md#write-data-every-night) does. [Exit Codes](../cli/index.md#exit-codes) lists when the `desflow` command fails.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/orchestrators/shop_check.yaml"
        # A study of shop.yaml for an orchestrator: do three packers keep the mean wait short?
        #
        # It runs one hour of the shop 20 times with 20 seeds, after a 3-minute warm-up. The
        # command exits 1, and run_experiment raises CheckFailed, when the check fails, and
        # either one fails the orchestrator's task.
        # Run it with: desflow experiment shop_check.yaml

        experiment: packers

        question: Do three packers keep the mean wait under 1 second?

        model: shop.yaml

        until: 1 h

        warmup: 3 min

        replications: 20

        seed: 42

        measures: [tasks.pack.wait_mean]

        variants:
          three: {Shop.resources.packers.current_cap: 3}

        checks:
          # The upper end of the interval must be under 1 second
          - {measure: tasks.pack.wait_mean, variant: three, max: 1}

        output: results/packers
        ```

        ```yaml title="docs/snippets/orchestrators/shop.yaml"
        # The shop of the Integrations pages. An order comes every 2 seconds on average,
        # and a packer needs 3 seconds. factor: 0 runs it as fast as it can, not at
        # wall-clock speed.
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        resources:
          packers: {current_cap: 2, max_cap: 5}

        services:
          packing: {dist: normal, mean: 3 s, std: 0.5 s}

        arrivals:
          orders: {dist: exponential, rate: 0.5, spawn: pack}

        tasks:
          pack:
            service: packing
            resource: packers
            payload: {event_type: order_packed}
        ```

    === "Builder"

        ```yaml title="docs/snippets/orchestrators/shop_check_builder.yaml"
        # A study of shop.py for an orchestrator: do three packers keep the mean wait short?
        #
        # It runs one hour of the shop 20 times with 20 seeds, after a 3-minute warm-up. The
        # command exits 1, and run_experiment raises CheckFailed, when the check fails, and
        # either one fails the orchestrator's task.
        # Run it with: desflow experiment shop_check_builder.yaml

        experiment: packers

        question: Do three packers keep the mean wait under 1 second?

        model: !python shop.shop

        until: 1 h

        warmup: 3 min

        replications: 20

        seed: 42

        measures: [tasks.pack.wait_mean]

        variants:
          three: {Shop.resources.packers.current_cap: 3}

        checks:
          # The upper end of the interval must be under 1 second
          - {measure: tasks.pack.wait_mean, variant: three, max: 1}

        output: results/packers
        ```

        ```python title="docs/snippets/orchestrators/shop.py"
        """The shop of the Integrations section, builder API. An order comes every 2 seconds on
        average. factor=0 runs it as fast as it can, not at wall-clock speed.
        """

        from desflow import SimulationContext


        def shop(packers: int = 2) -> SimulationContext:
            """The shop with this many packers."""
            app = (
                SimulationContext(sim_id="Shop", factor=0, random_seed=42)
                .add_resource("packers", current_cap=packers, max_cap=5)
                .add_service("packing", dist="normal", mean=3, std=0.5)
                .add_arrival("orders", dist="exponential", rate=0.5, spawn="pack")
            )

            @app.task(service_id="packing", resource_id="packers")
            def pack(task_id):
                return {"event_type": "order_packed"}

            return app
        ```

    === "Low-level"

        ```yaml title="docs/snippets/orchestrators/shop_check_low_level.yaml"
        # A study of shop_low_level.py for an orchestrator: do three packers keep the mean wait
        # short?
        #
        # It runs one hour of the shop 20 times with 20 seeds, after a 3-minute warm-up. The
        # command exits 1, and run_experiment raises CheckFailed, when the check fails, and
        # either one fails the orchestrator's task.
        # Run it with: desflow experiment shop_check_low_level.yaml

        experiment: packers

        question: Do three packers keep the mean wait under 1 second?

        model: {function: !python shop_low_level.model, sim_id: Shop}

        until: 1 h

        warmup: 3 min

        replications: 20

        seed: 42

        measures: [tasks.pack.wait_mean]

        variants:
          three: {Shop.resources.packers.current_cap: 3}

        checks:
          # The upper end of the interval must be under 1 second
          - {measure: tasks.pack.wait_mean, variant: three, max: 1}

        output: results/packers
        ```

        ```python title="docs/snippets/orchestrators/shop_low_level.py"
        """The shop of the Integrations section, low-level API. An order comes every 2 seconds
        on average. factor=0 runs it as fast as it can, not at wall-clock speed.
        """

        import itertools

        from desflow import (
            CapacityConfig,
            DistributionConfig,
            DynamicResource,
            SimParameter,
        )

        SERVICE = "Shop.service.packing"


        def pack(env, sampler, packers, task_id):
            """One order, which reports each step to the statistics."""
            env.stats.task_queued("pack", task_id)
            with packers.request() as request:
                yield request
                env.stats.task_started("pack", task_id)
                yield env.timeout(sampler.sample(env.registry.get_config(SERVICE)))
                env.publish_event(
                    f"orders-{task_id + 1}",
                    {"event_type": "order_packed"},
                    task="pack",
                    instance=task_id,
                )
                env.stats.task_finished("pack", task_id)


        def orders(env, sampler, packers):
            gap = env.registry.get_config("Shop.arrival.orders")
            for task_id in itertools.count():
                yield env.timeout(sampler.sample(gap))
                env.process(pack(env, sampler, packers, task_id))


        def model(env, sampler, packers=2):
            """Builds the shop in the environment it is given."""
            env.registry.register_sim_parameter(
                SimParameter(
                    sim_id="Shop",
                    arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
                    service={"packing": DistributionConfig(dist="normal", mean=3, std=0.5)},
                    resources={"packers": CapacityConfig(current_cap=packers, max_cap=5)},
                )
            )
            env.process(orders(env, sampler, DynamicResource(env, "Shop", "packers")))
        ```
