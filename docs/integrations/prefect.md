# Prefect

This page runs a desflow study as a task of a Prefect flow, once or every night. The flow returns the checked value, and fails when the shop misses its target.

---

## Before You Start

- [Integrations](index.md#example-model) shows the shop and its study.
- Install desflow beside Prefect 3:

    ```bash title="docs/snippets/orchestrators/commands.sh:prefect-install"
    pip install desflow "prefect>=3,<4"
    ```

- Put the shop, its study under the name `shop_check.yaml`, and `prefect_flow.py` in one folder.

---

## Steps

### Write the Flow

The flow is the same for every form, because `shop_check.yaml` names the model:

```python title="docs/snippets/orchestrators/prefect_flow.py" hl_lines="16-20"
"""A Prefect flow that checks whether the shop still meets its target.

Keep this file beside shop_check.yaml and the shop. `python prefect_flow.py` runs the flow
once; with no Prefect server set, Prefect starts a temporary one for the run.
"""

from pathlib import Path

from desflow import run_experiment
from prefect import flow, task

# The folder that holds this file and shop_check.yaml
FOLDER = Path(__file__).resolve().parent


@task
def check_shop() -> dict:
    # A check that fails raises CheckFailed, which fails the task and the flow
    result = run_experiment(FOLDER / "shop_check.yaml")
    return {row["measure"]: row["value"] for row in result.checks}


@flow
def shop_check() -> dict:
    return check_shop()


if __name__ == "__main__":
    print(shop_check())
```

### Run the Flow Once

Run this from the folder that holds the files:

```bash title="docs/snippets/orchestrators/commands.sh:prefect-run"
python prefect_flow.py
```

With no Prefect server set in `PREFECT_API_URL`, Prefect's default profile starts a temporary server for the run and stops it at the end. It keeps the run in a database under `~/.prefect`, or under `PREFECT_HOME` when that is set.

### Schedule the Flow

Replace the last line of the file, `print(shop_check())`, with `shop_check.serve(name="nightly", cron="0 2 * * *")`. The script then stays running and starts the flow every night at 02:00. Set `PREFECT_API_URL` to a Prefect server that stays up, such as one that `prefect server start` runs.

---

## Check the Result

Prefect logs the flow run and each task run, and the script prints the value the flow returns:

```text
{'tasks.pack.wait_mean': 0.2728226999134705}
```

It is the upper end of the 95% confidence interval of the mean wait, in seconds, and it is under 1. The report is in `results/packers/report.md`. To see the flow fail, change `max: 1` in `shop_check.yaml` to `max: 0.1`.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```python title="docs/snippets/orchestrators/prefect_flow.py"
        """A Prefect flow that checks whether the shop still meets its target.

        Keep this file beside shop_check.yaml and the shop. `python prefect_flow.py` runs the flow
        once; with no Prefect server set, Prefect starts a temporary one for the run.
        """

        from pathlib import Path

        from desflow import run_experiment
        from prefect import flow, task

        # The folder that holds this file and shop_check.yaml
        FOLDER = Path(__file__).resolve().parent


        @task
        def check_shop() -> dict:
            # A check that fails raises CheckFailed, which fails the task and the flow
            result = run_experiment(FOLDER / "shop_check.yaml")
            return {row["measure"]: row["value"] for row in result.checks}


        @flow
        def shop_check() -> dict:
            return check_shop()


        if __name__ == "__main__":
            print(shop_check())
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

        ```python title="docs/snippets/orchestrators/prefect_flow.py"
        """A Prefect flow that checks whether the shop still meets its target.

        Keep this file beside shop_check.yaml and the shop. `python prefect_flow.py` runs the flow
        once; with no Prefect server set, Prefect starts a temporary one for the run.
        """

        from pathlib import Path

        from desflow import run_experiment
        from prefect import flow, task

        # The folder that holds this file and shop_check.yaml
        FOLDER = Path(__file__).resolve().parent


        @task
        def check_shop() -> dict:
            # A check that fails raises CheckFailed, which fails the task and the flow
            result = run_experiment(FOLDER / "shop_check.yaml")
            return {row["measure"]: row["value"] for row in result.checks}


        @flow
        def shop_check() -> dict:
            return check_shop()


        if __name__ == "__main__":
            print(shop_check())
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

        ```python title="docs/snippets/orchestrators/prefect_flow.py"
        """A Prefect flow that checks whether the shop still meets its target.

        Keep this file beside shop_check.yaml and the shop. `python prefect_flow.py` runs the flow
        once; with no Prefect server set, Prefect starts a temporary one for the run.
        """

        from pathlib import Path

        from desflow import run_experiment
        from prefect import flow, task

        # The folder that holds this file and shop_check.yaml
        FOLDER = Path(__file__).resolve().parent


        @task
        def check_shop() -> dict:
            # A check that fails raises CheckFailed, which fails the task and the flow
            result = run_experiment(FOLDER / "shop_check.yaml")
            return {row["measure"]: row["value"] for row in result.checks}


        @flow
        def shop_check() -> dict:
            return check_shop()


        if __name__ == "__main__":
            print(shop_check())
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
