# Integrations

desflow runs from orchestrators and AI assistants. An orchestrator such as Airflow runs a model or a study as one task of a pipeline, on a schedule. An AI assistant gets the skill and the desflow commands from the plugin, which [AI Assistants](../ai/index.md) describes.

---

## Pages

| Page | What it does |
|---|---|
| [Airflow](airflow.md) | a DAG whose task runs the shop in Python and returns its figures |
| [Dagster](dagster.md) | an asset that runs the shop in Python and keeps its figures as metadata |
| [Prefect](prefect.md) | a flow whose task runs the shop in Python and returns its figures |
| [Kestra](kestra.md) | a flow whose Python task installs desflow in a container and runs the shop |

---

## Example Model

The four orchestrator pages run one shop, in the form that you choose. The shop takes an order every 2 seconds on average, and a packer takes 3 seconds on average to pack one. With a `factor` of 0 the model runs as fast as it can, so an hour of simulated time ends in under a second:

=== "YAML"

    Save it as `shop.yaml`:

    ```yaml title="docs/snippets/orchestrators/shop.yaml"
    # The shop that every page of the Integrations section runs from an orchestrator. An
    # order comes every 2 seconds on average, and the packers come from PACKERS, 2 when
    # it is not set. factor: 0 runs it as fast as it can, not at wall-clock speed.
    # Run it with: desflow run shop.yaml --var PACKERS=3 --until 3600 --seed 7 \
    #   --summary result.json
    simulation: {sim_id: Shop, factor: 0, random_seed: 42}

    resources:
      packers: {current_cap: "${PACKERS:-2}", max_cap: 5}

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

    Run it with: python shop.py
    """

    import json
    from pathlib import Path

    from desflow import SimulationContext

    # The figures that the pages read
    FIGURES = (
        "tasks.pack.finished",
        "tasks.pack.wait_mean",
        "resources.packers.utilization_avg",
    )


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


    def figures(packers: int, seed: int = 7) -> dict:
        """Runs one hour of the shop, and gives its figures."""
        app = shop(packers)
        app.random_seed = seed
        app.with_stats("typical")  # keeps the mean wait as well as the counts
        app.run(until="1 h")
        readings = app.env.stats.readings()
        return {name: readings[f"Shop.stats.{name}"] for name in FIGURES}


    if __name__ == "__main__":
        # The figures of three packers, in a file, as desflow run --summary writes them
        Path("result.json").write_text(json.dumps(figures(packers=3), indent=2))
    ```

=== "Low-level"

    Save it as `shop_low_level.py`:

    ```python title="docs/snippets/orchestrators/shop_low_level.py"
    """The shop of the Integrations section, low-level API. An order comes every 2 seconds
    on average. factor=0 runs it as fast as it can, not at wall-clock speed.

    Run it with: python shop_low_level.py
    """

    import itertools
    import json
    from pathlib import Path

    from desflow import (
        CapacityConfig,
        DistributionConfig,
        DynamicRealtimeEnvironment,
        DynamicResource,
        Sampler,
        SimParameter,
    )

    SERVICE = "Shop.service.packing"
    # The figures that the pages read
    FIGURES = (
        "tasks.pack.finished",
        "tasks.pack.wait_mean",
        "resources.packers.utilization_avg",
    )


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


    def figures(packers: int, seed: int = 7) -> dict:
        """Runs one hour of the shop, and gives its figures."""
        env = DynamicRealtimeEnvironment(factor=0)
        model(env, Sampler(seed=seed), packers)
        env.setup_stats("Shop", "typical")  # keeps the mean wait as well as the counts
        try:
            env.run(until=3600)
            readings = env.stats.readings()
        finally:
            env.teardown()
        return {name: readings[f"Shop.stats.{name}"] for name in FIGURES}


    if __name__ == "__main__":
        # The figures of three packers, in a file, as desflow run --summary writes them
        Path("result.json").write_text(json.dumps(figures(packers=3), indent=2))
    ```

Each page runs the shop with three packers for one simulated hour, at seed 7. In a terminal, this does the same and writes the run's statistics to `result.json`:

=== "YAML"

    ```bash title="docs/snippets/orchestrators/commands.sh:direct"
    desflow run shop.yaml --var PACKERS=3 --until 3600 --seed 7 --summary result.json
    ```

=== "Builder"

    ```bash
    python shop.py
    ```

=== "Low-level"

    ```bash
    python shop_low_level.py
    ```

---

## Output Figures

Every page reads three of the run's statistics. The two Python shops return them from `figures()`. The YAML shop on the Kestra page logs the whole file that `--summary` writes, whose keys [Write the Result to a File](../user-guide/results/replications.md#write-the-result-to-a-file) lists. The three statistics are:

- `tasks.pack.finished`: the orders packed.
- `tasks.pack.wait_mean`: the mean wait for a packer, in seconds.
- `resources.packers.utilization_avg`: the packers' mean utilisation over the run, in percent.

The fixed seed gives every orchestrator and every form the same figures as the terminal.

On the Airflow, Dagster and Prefect pages, an error in the run raises an exception, which fails the task. If the model also writes to a sink, raise one yourself when `app.env.lost_records` is not empty, because `app.run()` does not. On the Kestra page, `desflow run` exits with 0 when the run finishes or is stopped by Ctrl+C or SIGTERM, 1 when the blueprint cannot be loaded or a sink lost records, and 2 when a file is missing or an option is refused. Kestra fails the task on any code other than 0.

---

## Study with a Check

One run shows that the pipeline works. To test whether the shop still meets a target, run a study: many runs with different seeds, and a check of the result. The study is a YAML file, and its `model` can have any form. Save it beside the shop:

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

The command exits with 1 when a check fails, so it fails a Kestra task or an Airflow `BashOperator`. In a Python task, replace the body with `run_experiment(Path(__file__).parent / "shop_check.yaml")`, with `run_experiment` imported from `desflow`. It raises `CheckFailed` when a check fails, which fails the task. [Compare Designs (Experiments)](../user-guide/results/experiments.md) explains the file and the report it writes.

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
        # The shop that every page of the Integrations section runs from an orchestrator. An
        # order comes every 2 seconds on average, and the packers come from PACKERS, 2 when
        # it is not set. factor: 0 runs it as fast as it can, not at wall-clock speed.
        # Run it with: desflow run shop.yaml --var PACKERS=3 --until 3600 --seed 7 \
        #   --summary result.json
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        resources:
          packers: {current_cap: "${PACKERS:-2}", max_cap: 5}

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

        Run it with: python shop.py
        """

        import json
        from pathlib import Path

        from desflow import SimulationContext

        # The figures that the pages read
        FIGURES = (
            "tasks.pack.finished",
            "tasks.pack.wait_mean",
            "resources.packers.utilization_avg",
        )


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


        def figures(packers: int, seed: int = 7) -> dict:
            """Runs one hour of the shop, and gives its figures."""
            app = shop(packers)
            app.random_seed = seed
            app.with_stats("typical")  # keeps the mean wait as well as the counts
            app.run(until="1 h")
            readings = app.env.stats.readings()
            return {name: readings[f"Shop.stats.{name}"] for name in FIGURES}


        if __name__ == "__main__":
            # The figures of three packers, in a file, as desflow run --summary writes them
            Path("result.json").write_text(json.dumps(figures(packers=3), indent=2))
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

        Run it with: python shop_low_level.py
        """

        import itertools
        import json
        from pathlib import Path

        from desflow import (
            CapacityConfig,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            Sampler,
            SimParameter,
        )

        SERVICE = "Shop.service.packing"
        # The figures that the pages read
        FIGURES = (
            "tasks.pack.finished",
            "tasks.pack.wait_mean",
            "resources.packers.utilization_avg",
        )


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


        def figures(packers: int, seed: int = 7) -> dict:
            """Runs one hour of the shop, and gives its figures."""
            env = DynamicRealtimeEnvironment(factor=0)
            model(env, Sampler(seed=seed), packers)
            env.setup_stats("Shop", "typical")  # keeps the mean wait as well as the counts
            try:
                env.run(until=3600)
                readings = env.stats.readings()
            finally:
                env.teardown()
            return {name: readings[f"Shop.stats.{name}"] for name in FIGURES}


        if __name__ == "__main__":
            # The figures of three packers, in a file, as desflow run --summary writes them
            Path("result.json").write_text(json.dumps(figures(packers=3), indent=2))
        ```
