# Dagster

Run a desflow model every night as a Dagster asset, and keep its figures as the asset's metadata. The asset calls desflow in Python and returns the figures.

---

## Before You Start

- [Integrations](index.md#example-model) shows the shop and the figures each page reads.
- Install desflow 1.1 or later with a recent version of Dagster. Any version of Dagster that installs alongside desflow 1.1 or later works:

    ```bash title="docs/snippets/orchestrators/commands.sh:dagster-install"
    pip install desflow dagster
    ```

- Put the shop, such as `shop.yaml`, and `dagster_asset.py` in one folder.

---

## Steps

### Write the Asset

The asset loads the shop from its folder with three packers, runs one simulated hour at seed 7, and returns the three figures as `MaterializeResult` metadata, one number each, which Dagster shows on the asset's page. `with_stats("typical")` switches on the statistics the figures come from, because the mean wait needs the `typical` level. An error in the run raises an exception, which fails the materialization:

=== "YAML"

    ```python title="docs/snippets/orchestrators/dagster_asset.py" hl_lines="22-31"
    """A Dagster asset that runs the shop with desflow and keeps its figures as metadata.

    Keep this file beside shop.yaml. `python dagster_asset.py` materializes the asset once,
    in this process, with no Dagster instance.
    """

    from pathlib import Path

    from dagster import (
        Definitions,
        MaterializeResult,
        ScheduleDefinition,
        asset,
        materialize,
    )
    from desflow import SimulationContext

    # The folder that holds this file and shop.yaml
    FOLDER = Path(__file__).resolve().parent
    # The figures the asset keeps as metadata
    FIGURES = (
        "tasks.pack.finished",
        "tasks.pack.wait_mean",
        "resources.packers.utilization_avg",
    )


    @asset
    def shop_result() -> MaterializeResult:
        app = SimulationContext.from_yaml(FOLDER / "shop.yaml", variables={"PACKERS": "3"})
        app.random_seed = 7
        app.with_stats("typical")  # keeps the mean wait as well as the counts
        app.run(until=3600)
        readings = app.env.stats.readings()
        return MaterializeResult(
            metadata={name: readings[f"Shop.stats.{name}"] for name in FIGURES}
        )


    # Every night at 02:00 UTC, once the schedule is switched on
    nightly = ScheduleDefinition(
        name="nightly", cron_schedule="0 2 * * *", target=[shop_result]
    )
    defs = Definitions(assets=[shop_result], schedules=[nightly])

    if __name__ == "__main__":
        result = materialize([shop_result])
        metadata = result.asset_materializations_for_node("shop_result")[0].metadata
        print({name: value.value for name, value in metadata.items()})
    ```

=== "Builder"

    The file is the same, and the asset calls `figures()` of the builder [shop](index.md#example-model), saved beside it as `shop.py`:

    ```python title="docs/snippets/orchestrators/dagster_asset_builder.py:task"
    from shop import figures


    @asset
    def shop_result() -> MaterializeResult:
        return MaterializeResult(metadata=figures(packers=3))
    ```

=== "Low-level"

    The file is the same, and the asset calls `figures()` of the low-level [shop](index.md#example-model), saved beside it as `shop_low_level.py`:

    ```python title="docs/snippets/orchestrators/dagster_asset_low_level.py:task"
    from shop_low_level import figures


    @asset
    def shop_result() -> MaterializeResult:
        return MaterializeResult(metadata=figures(packers=3))
    ```

`nightly` materializes the asset every night at 02:00 UTC. Dagster adds a schedule switched off, so switch it on once on Dagster's web page, or give it `default_status=DefaultScheduleStatus.RUNNING`. The daemon must be running at that time.

`defs` holds the asset and the schedule for Dagster's own tools: `dagster dev -f dagster_asset.py` starts Dagster's web server and daemon on your machine with the asset in them, once `pip install dagster-webserver` has added the web server, which `dagster` does not install. The `__main__` block materializes the asset once with `materialize()`, which runs in the current process and needs no `DAGSTER_HOME`, web server or daemon.

### Materialize the Asset

Run this from the folder that holds the two files:

```bash title="docs/snippets/orchestrators/commands.sh:dagster-run"
python dagster_asset.py
```

---

## Check the Result

Dagster logs each step of the run, with desflow's log lines among them. The last line the script prints is the asset's metadata:

```text
{'resources.packers.utilization_avg': 49.47475468873524, 'tasks.pack.finished': 1775, 'tasks.pack.wait_mean': 0.25614739363776756}
```

These are the figures that `desflow run shop.yaml --var PACKERS=3 --until 3600 --seed 7 --summary result.json` writes to `result.json` in a terminal. The seed is fixed, so they change only when the shop does. To test a result each night, see [Study with a Check](index.md#study-with-a-check).

---

## Full Files

??? example "Full files"

    === "YAML"

        ```python title="docs/snippets/orchestrators/dagster_asset.py"
        """A Dagster asset that runs the shop with desflow and keeps its figures as metadata.

        Keep this file beside shop.yaml. `python dagster_asset.py` materializes the asset once,
        in this process, with no Dagster instance.
        """

        from pathlib import Path

        from dagster import (
            Definitions,
            MaterializeResult,
            ScheduleDefinition,
            asset,
            materialize,
        )
        from desflow import SimulationContext

        # The folder that holds this file and shop.yaml
        FOLDER = Path(__file__).resolve().parent
        # The figures the asset keeps as metadata
        FIGURES = (
            "tasks.pack.finished",
            "tasks.pack.wait_mean",
            "resources.packers.utilization_avg",
        )


        @asset
        def shop_result() -> MaterializeResult:
            app = SimulationContext.from_yaml(FOLDER / "shop.yaml", variables={"PACKERS": "3"})
            app.random_seed = 7
            app.with_stats("typical")  # keeps the mean wait as well as the counts
            app.run(until=3600)
            readings = app.env.stats.readings()
            return MaterializeResult(
                metadata={name: readings[f"Shop.stats.{name}"] for name in FIGURES}
            )


        # Every night at 02:00 UTC, once the schedule is switched on
        nightly = ScheduleDefinition(
            name="nightly", cron_schedule="0 2 * * *", target=[shop_result]
        )
        defs = Definitions(assets=[shop_result], schedules=[nightly])

        if __name__ == "__main__":
            result = materialize([shop_result])
            metadata = result.asset_materializations_for_node("shop_result")[0].metadata
            print({name: value.value for name, value in metadata.items()})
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

        ```python title="docs/snippets/orchestrators/dagster_asset_builder.py"
        """A Dagster asset that runs the shop with desflow and keeps its figures as metadata.

        Keep this file beside shop.py. `python dagster_asset_builder.py` materializes the asset
        once, in this process, with no Dagster instance.
        """

        from dagster import (
            Definitions,
            MaterializeResult,
            ScheduleDefinition,
            asset,
            materialize,
        )

        from shop import figures


        @asset
        def shop_result() -> MaterializeResult:
            return MaterializeResult(metadata=figures(packers=3))


        # Every night at 02:00 UTC, once the schedule is switched on
        nightly = ScheduleDefinition(
            name="nightly", cron_schedule="0 2 * * *", target=[shop_result]
        )
        defs = Definitions(assets=[shop_result], schedules=[nightly])

        if __name__ == "__main__":
            result = materialize([shop_result])
            metadata = result.asset_materializations_for_node("shop_result")[0].metadata
            print({name: value.value for name, value in metadata.items()})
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

        ```python title="docs/snippets/orchestrators/dagster_asset_low_level.py"
        """A Dagster asset that runs the shop with desflow and keeps its figures as metadata.

        Keep this file beside shop_low_level.py. `python dagster_asset_low_level.py`
        materializes the asset once, in this process, with no Dagster instance.
        """

        from dagster import (
            Definitions,
            MaterializeResult,
            ScheduleDefinition,
            asset,
            materialize,
        )

        from shop_low_level import figures


        @asset
        def shop_result() -> MaterializeResult:
            return MaterializeResult(metadata=figures(packers=3))


        # Every night at 02:00 UTC, once the schedule is switched on
        nightly = ScheduleDefinition(
            name="nightly", cron_schedule="0 2 * * *", target=[shop_result]
        )
        defs = Definitions(assets=[shop_result], schedules=[nightly])

        if __name__ == "__main__":
            result = materialize([shop_result])
            metadata = result.asset_materializations_for_node("shop_result")[0].metadata
            print({name: value.value for name, value in metadata.items()})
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

---

## Sources

Schedules are described in Dagster's [Schedules](https://dagster.io/docs/guides/automate/schedules), and `default_status` in the docstring of `ScheduleDefinition`. `MaterializeResult` and `materialize()` are described in their docstrings in Dagster 1.13.30, in `dagster/_core/definitions/result.py` and `dagster/_core/definitions/materialize.py`.
