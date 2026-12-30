# Dagster

This page runs a desflow study every night as a Dagster asset, and keeps the checked value as the asset's metadata. The asset fails when the shop misses its target.

---

## Before You Start

- [Integrations](index.md#example-model) shows the shop and its study.
- Install desflow beside Dagster:

    ```bash title="docs/snippets/orchestrators/commands.sh:dagster-install"
    pip install desflow dagster
    ```

- Put the shop, its study under the name `shop_check.yaml`, and `dagster_asset.py` in one folder.

---

## Steps

### Write the Asset

The asset is the same for every form, because `shop_check.yaml` names the model. Dagster shows the metadata beside each run of the asset, and draws a chart of a number over the runs:

```python title="docs/snippets/orchestrators/dagster_asset.py" hl_lines="23-29"
"""A Dagster asset that checks every night whether the shop still meets its target.

Keep this file beside shop_check.yaml and the shop. `python dagster_asset.py` materializes
the asset once, in this process, with no Dagster instance.
"""

from pathlib import Path

from dagster import (
    Definitions,
    MaterializeResult,
    ScheduleDefinition,
    asset,
    materialize,
)
from desflow import run_experiment

# The folder that holds this file and shop_check.yaml
FOLDER = Path(__file__).resolve().parent


@asset
def shop_check() -> MaterializeResult:
    # A check that fails raises CheckFailed, which fails the asset
    result = run_experiment(FOLDER / "shop_check.yaml")
    return MaterializeResult(
        metadata={row["measure"]: row["value"] for row in result.checks}
    )


# Every night at 02:00 UTC, once the schedule is switched on
nightly = ScheduleDefinition(
    name="nightly", cron_schedule="0 2 * * *", target=[shop_check]
)
defs = Definitions(assets=[shop_check], schedules=[nightly])

if __name__ == "__main__":
    result = materialize([shop_check])
    metadata = result.asset_materializations_for_node("shop_check")[0].metadata
    print({name: value.value for name, value in metadata.items()})
```

### Materialize the Asset

Run this from the folder that holds the files. It runs in the current process and needs no web server:

```bash title="docs/snippets/orchestrators/commands.sh:dagster-run"
python dagster_asset.py
```

### Switch the Schedule On

1. Install Dagster's web page: `pip install dagster-webserver`.
2. Run `dagster dev -f dagster_asset.py`, which starts the web page and the daemon.
3. On the web page, switch the schedule `nightly` on. The asset then runs every night at 02:00 UTC, as long as the daemon runs.

---

## Check the Result

Dagster logs each step of the run, with desflow's log lines among them. The last line the script prints is the asset's metadata:

```text
{'tasks.pack.wait_mean': 0.2728226999134705}
```

It is the upper end of the 95% confidence interval of the mean wait, in seconds, and it is under 1. The report is in `results/packers/report.md`. To see the asset fail, change `max: 1` in `shop_check.yaml` to `max: 0.1`.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```python title="docs/snippets/orchestrators/dagster_asset.py"
        """A Dagster asset that checks every night whether the shop still meets its target.

        Keep this file beside shop_check.yaml and the shop. `python dagster_asset.py` materializes
        the asset once, in this process, with no Dagster instance.
        """

        from pathlib import Path

        from dagster import (
            Definitions,
            MaterializeResult,
            ScheduleDefinition,
            asset,
            materialize,
        )
        from desflow import run_experiment

        # The folder that holds this file and shop_check.yaml
        FOLDER = Path(__file__).resolve().parent


        @asset
        def shop_check() -> MaterializeResult:
            # A check that fails raises CheckFailed, which fails the asset
            result = run_experiment(FOLDER / "shop_check.yaml")
            return MaterializeResult(
                metadata={row["measure"]: row["value"] for row in result.checks}
            )


        # Every night at 02:00 UTC, once the schedule is switched on
        nightly = ScheduleDefinition(
            name="nightly", cron_schedule="0 2 * * *", target=[shop_check]
        )
        defs = Definitions(assets=[shop_check], schedules=[nightly])

        if __name__ == "__main__":
            result = materialize([shop_check])
            metadata = result.asset_materializations_for_node("shop_check")[0].metadata
            print({name: value.value for name, value in metadata.items()})
        ```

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

        ```python title="docs/snippets/orchestrators/dagster_asset.py"
        """A Dagster asset that checks every night whether the shop still meets its target.

        Keep this file beside shop_check.yaml and the shop. `python dagster_asset.py` materializes
        the asset once, in this process, with no Dagster instance.
        """

        from pathlib import Path

        from dagster import (
            Definitions,
            MaterializeResult,
            ScheduleDefinition,
            asset,
            materialize,
        )
        from desflow import run_experiment

        # The folder that holds this file and shop_check.yaml
        FOLDER = Path(__file__).resolve().parent


        @asset
        def shop_check() -> MaterializeResult:
            # A check that fails raises CheckFailed, which fails the asset
            result = run_experiment(FOLDER / "shop_check.yaml")
            return MaterializeResult(
                metadata={row["measure"]: row["value"] for row in result.checks}
            )


        # Every night at 02:00 UTC, once the schedule is switched on
        nightly = ScheduleDefinition(
            name="nightly", cron_schedule="0 2 * * *", target=[shop_check]
        )
        defs = Definitions(assets=[shop_check], schedules=[nightly])

        if __name__ == "__main__":
            result = materialize([shop_check])
            metadata = result.asset_materializations_for_node("shop_check")[0].metadata
            print({name: value.value for name, value in metadata.items()})
        ```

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

        ```python title="docs/snippets/orchestrators/dagster_asset.py"
        """A Dagster asset that checks every night whether the shop still meets its target.

        Keep this file beside shop_check.yaml and the shop. `python dagster_asset.py` materializes
        the asset once, in this process, with no Dagster instance.
        """

        from pathlib import Path

        from dagster import (
            Definitions,
            MaterializeResult,
            ScheduleDefinition,
            asset,
            materialize,
        )
        from desflow import run_experiment

        # The folder that holds this file and shop_check.yaml
        FOLDER = Path(__file__).resolve().parent


        @asset
        def shop_check() -> MaterializeResult:
            # A check that fails raises CheckFailed, which fails the asset
            result = run_experiment(FOLDER / "shop_check.yaml")
            return MaterializeResult(
                metadata={row["measure"]: row["value"] for row in result.checks}
            )


        # Every night at 02:00 UTC, once the schedule is switched on
        nightly = ScheduleDefinition(
            name="nightly", cron_schedule="0 2 * * *", target=[shop_check]
        )
        defs = Definitions(assets=[shop_check], schedules=[nightly])

        if __name__ == "__main__":
            result = materialize([shop_check])
            metadata = result.asset_materializations_for_node("shop_check")[0].metadata
            print({name: value.value for name, value in metadata.items()})
        ```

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
