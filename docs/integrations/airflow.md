# Airflow

This page runs a desflow study every night as a task of an Airflow DAG. The task fails when the shop misses its target. A second DAG [writes a day of orders every night](#write-data-every-night), for a pipeline that needs fresh data.

---

## Before You Start

- [Integrations](index.md#example-model) shows the shop and its study.
- Install desflow beside Airflow. On Airflow 2, import `dag` and `task` from `airflow.decorators` instead of `airflow.sdk`:

    ```bash title="docs/snippets/orchestrators/commands.sh:airflow-install"
    pip install desflow apache-airflow
    ```

- Put the shop, its study under the name `shop_check.yaml`, and `airflow_dag.py` in the DAGs folder, which is `~/airflow/dags` unless `AIRFLOW_HOME` names another folder for Airflow's files.

---

## Steps

### Write the DAG

The DAG is the same for every form, because `shop_check.yaml` names the model:

```python title="docs/snippets/orchestrators/airflow_dag.py" hl_lines="24-32"
"""An Airflow DAG that checks every night whether the shop still meets its target.

Put this file, shop_check.yaml and the shop in the DAGs folder. `python airflow_dag.py`
runs the DAG once, in this process, with no scheduler.
"""

from datetime import datetime, timezone
from pathlib import Path

from airflow.sdk import dag, task

# The folder that holds this file and shop_check.yaml
FOLDER = Path(__file__).resolve().parent


# Every night at 02:00 UTC. catchup=False runs no nights that have passed
@dag(
    schedule="0 2 * * *",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
)
def shop_check():
    @task
    def check_shop() -> dict:
        # Imported here, so parsing the DAG file does not import desflow
        from desflow import run_experiment

        # A check that fails raises CheckFailed, which fails the task
        result = run_experiment(FOLDER / "shop_check.yaml")
        return {row["measure"]: row["value"] for row in result.checks}

    check_shop()


check = shop_check()

if __name__ == "__main__":
    run = check.test()
    print(run.get_task_instance("check_shop").xcom_pull(task_ids="check_shop"))
```

- `schedule="0 2 * * *"` starts the DAG every night at 02:00 UTC. With `schedule=None` it starts only by hand.
- Airflow keeps the returned dictionary as the task's XCom value, so a later task can take it as an argument.
- desflow is imported inside the task, so the scheduler does not import it each time it parses the DAG file.

### Run the DAG Once

`dag.test()` runs every task of one DAG run in the current process, with no scheduler or API server. It needs Airflow's metadata database, which `airflow db migrate` creates as a SQLite file in Airflow's home folder. Run these from the DAGs folder:

```bash title="docs/snippets/orchestrators/commands.sh:airflow-run"
# From the DAGs folder, ~/airflow/dags unless AIRFLOW_HOME names another home
airflow db migrate
python airflow_dag.py
```

---

## Check the Result

Airflow logs each task as it runs, with desflow's log lines inside the output of `check_shop`. The last line the script prints is the value of `check_shop`:

```text
{'tasks.pack.wait_mean': 0.2728226999134705}
```

It is the upper end of the 95% confidence interval of the mean wait, in seconds, and it is under 1. The report is in `results/packers/report.md` below the DAGs folder. To see the task fail, change `max: 1` in `shop_check.yaml` to `max: 0.1`.

In a deployed Airflow, the scheduler runs the DAG at 02:00 instead of `python airflow_dag.py`. Switch the DAG on once, in Airflow's web page or with `airflow dags unpause shop_check`, because Airflow pauses a new DAG. Each worker that runs `check_shop` needs desflow installed and the three files in its DAGs folder.

---

## Write Data Every Night

This DAG writes the orders of one day each night, for a pipeline that needs fresh test data. Put it and its shop in the DAGs folder. The shop makes one day of orders:

=== "YAML"

    ```yaml title="docs/snippets/orchestrators/nightly_orders.yaml"
    # One day of orders, for the nightly data DAG of the Airflow page. The DAG gives the
    # day, the seed and the folder.
    simulation:
      sim_id: Shop
      factor: 0
      random_seed: ${SEED:-1}
      logical_start_time: ${DAY:-2026-01-01}T00:00:00

    arrivals:
      orders:
        dist: exponential
        rate: 0.02
        key: {gen: uuid}
        spawn: order

    tasks:
      order:
        payload:
          amount: {gen: uniform, low: 5, high: 200, decimals: 2}

    egress:
      - type: Jsonl
        config: {default_path: "${OUT:-orders}/orders.jsonl"}

    run: {until: 24 h}
    ```

=== "Builder"

    ```python title="docs/snippets/orchestrators/nightly_orders.py"
    """One day of orders, for the nightly data DAG of the Airflow page, builder API."""

    from datetime import datetime

    from desflow import JsonlStorageEgress, SimulationContext
    from desflow.values import Template, generator


    def write_day(day: str, seed: int, out: str) -> None:
        """Writes the orders of a day, such as 2026-01-01, to files in `out`."""
        app = SimulationContext(
            sim_id="Shop",
            factor=0,
            random_seed=seed,
            logical_start_time=datetime.fromisoformat(day),
        )
        app.add_arrival(
            "orders",
            dist="exponential",
            rate=0.02,
            key=generator({"gen": "uuid"}),
            spawn="order",
        )
        app.add_egress(JsonlStorageEgress(default_path=f"{out}/orders.jsonl"))
        payload = Template(
            {"amount": {"gen": "uniform", "low": 5, "high": 200, "decimals": 2}},
            name="tasks.order",
        )

        @app.task()
        def order(task_id):
            return payload

        app.run(until="24 h")
        if app.env.lost_records:
            raise RuntimeError(f"records are lost: {app.env.lost_records}")
    ```

=== "Low-level"

    ```python title="docs/snippets/orchestrators/nightly_orders_low_level.py"
    """One day of orders, for the nightly data DAG of the Airflow page, low-level API."""

    import itertools
    import uuid
    from datetime import datetime

    from desflow import (
        DistributionConfig,
        DynamicRealtimeEnvironment,
        JsonlStorageEgress,
        Sampler,
        SimParameter,
    )

    PARAMS = SimParameter(
        sim_id="Shop",
        arrival={"orders": DistributionConfig(dist="exponential", rate=0.02)},
    )


    def orders(env, sampler):
        """Publishes an order every 50 seconds on average."""
        gap = env.registry.get_config("Shop.arrival.orders")
        keys = sampler.generator("arrivals.orders.key")
        amounts = sampler.generator("tasks.order.payload.amount")
        for number in itertools.count():
            yield env.timeout(sampler.sample(gap))
            key = str(uuid.UUID(bytes=keys.bytes(16), version=4))
            amount = round(float(amounts.uniform(5, 200)), 2)
            env.publish_event(key, {"amount": amount}, task="order", instance=number)


    def write_day(day: str, seed: int, out: str) -> None:
        """Writes the orders of a day, such as 2026-01-01, to files in `out`."""
        env = DynamicRealtimeEnvironment(
            factor=0, logical_start_time=datetime.fromisoformat(day)
        )
        env.setup_egress([JsonlStorageEgress(default_path=f"{out}/orders.jsonl")])
        env.registry.register_sim_parameter(PARAMS)
        env.process(orders(env, Sampler(seed=seed)))
        try:
            env.run(until=24 * 3600)
        finally:
            env.teardown()
        if env.lost_records:
            raise RuntimeError(f"records are lost: {env.lost_records}")
    ```

The DAG empties the folder of the night and writes the day before into it:

=== "YAML"

    ```python title="docs/snippets/orchestrators/airflow_data_dag.py" hl_lines="31-36 47-48"
    """An Airflow DAG that writes one day of orders every night with desflow.

    Put this file and nightly_orders.yaml in the DAGs folder. `python airflow_data_dag.py`
    runs the DAG once, as on 2 January 2026, and writes the orders of 1 January.
    """

    import shutil
    from datetime import date, datetime, timedelta, timezone
    from pathlib import Path

    from airflow.sdk import dag, task

    # The folder that holds this file and nightly_orders.yaml
    FOLDER = Path(__file__).resolve().parent
    # Each night gets a folder of its own below this one
    ORDERS = FOLDER / "orders"


    @dag(
        schedule="0 2 * * *",
        start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
        catchup=False,
        max_active_runs=1,  # so no two runs write one folder at a time
    )
    def nightly_orders():
        @task
        def write_orders(ds=None) -> int:
            """Writes the orders of yesterday. Airflow fills in `ds`, the date of the run."""
            from desflow import SimulationContext

            # At 02:00 the day before is complete, and today has only begun
            day = str(date.fromisoformat(ds) - timedelta(days=1))
            out = ORDERS / day
            # A retry of the same night starts with an empty folder, so no order is there twice
            if out.exists():
                shutil.rmtree(out)
            app = SimulationContext.from_yaml(
                FOLDER / "nightly_orders.yaml",
                variables={
                    "DAY": day,
                    # Another seed, so other orders each night
                    "SEED": day.replace("-", ""),
                    "OUT": str(out),
                },
            )
            app.run()
            if app.env.lost_records:
                raise RuntimeError(f"records are lost: {app.env.lost_records}")
            files = out.glob("*.jsonl")
            return sum(len(file.read_text("utf-8").splitlines()) for file in files)

        write_orders()


    nightly = nightly_orders()

    if __name__ == "__main__":
        run = nightly.test(logical_date=datetime(2026, 1, 2, tzinfo=timezone.utc))
        written = run.get_task_instance("write_orders").xcom_pull(task_ids="write_orders")
        print({"orders": written})
    ```

=== "Builder"

    The DAG is the same, and its task calls `write_day()` of `nightly_orders.py`:

    ```python title="docs/snippets/orchestrators/airflow_data_dag_builder.py:task"
    @task
    def write_orders(ds=None) -> int:
        """Writes the orders of yesterday. Airflow fills in `ds`, the date of the run."""
        from nightly_orders import write_day

        # At 02:00 the day before is complete, and today has only begun
        day = str(date.fromisoformat(ds) - timedelta(days=1))
        out = ORDERS / day
        # A retry of the same night starts with an empty folder, so no order is there twice
        if out.exists():
            shutil.rmtree(out)
        # Another seed, so other orders each night
        write_day(day, int(day.replace("-", "")), str(out))
        files = out.glob("*.jsonl")
        return sum(len(file.read_text("utf-8").splitlines()) for file in files)
    ```

=== "Low-level"

    The DAG is the same, and its task calls `write_day()` of `nightly_orders_low_level.py`:

    ```python title="docs/snippets/orchestrators/airflow_data_dag_low_level.py:task"
    @task
    def write_orders(ds=None) -> int:
        """Writes the orders of yesterday. Airflow fills in `ds`, the date of the run."""
        from nightly_orders_low_level import write_day

        # At 02:00 the day before is complete, and today has only begun
        day = str(date.fromisoformat(ds) - timedelta(days=1))
        out = ORDERS / day
        # A retry of the same night starts with an empty folder, so no order is there twice
        if out.exists():
            shutil.rmtree(out)
        # Another seed, so other orders each night
        write_day(day, int(day.replace("-", "")), str(out))
        files = out.glob("*.jsonl")
        return sum(len(file.read_text("utf-8").splitlines()) for file in files)
    ```

Three things make it safe to run every night:

- **Each night has a folder and a seed of its own.** Airflow fills in `ds`, the date on which the DAG runs, and the DAG takes the day before, which is over. On Airflow 2, and on Airflow 3 with `create_cron_data_intervals` turned on, `ds` is that day already, so leave out the `timedelta`. A run that you start by hand needs a logical date, because `ds` comes from it.
- **An empty folder first.** The names of the files are different each time, so without this a second try would add its orders to those of the first. `max_active_runs=1` keeps two runs from working on one folder at the same time.
- **A failure when records are lost.** `app.env.lost_records` holds the number of lost records for each sink. It is empty when all were written.

**Each night starts with an empty shop.** It knows nothing of the night before: a `sequence` begins again at its first number, and yesterday's customers are gone. That is why the key here is a `uuid`, which is another one each night. For readable ids, put the day in front, with `{gen: format, template: "${DAY}-{n}", names: {n: {gen: sequence}}}`.

**To use the same customers every night,** keep them in a file, and let it start the task that the orders look up. Each row has the time 0, so all customers are there before the first order:

=== "YAML"

    ```yaml title="docs/snippets/orchestrators/same_customers.yaml"
    # The same customers every night: the file customers.csv holds them, and each order
    # belongs to one of them.
    simulation: {sim_id: Shop, factor: 0, random_seed: 42}

    arrivals:
      # All rows of the file have the time 0, so every customer is there at the start
      customers:
        replay: {path: customers.csv, time: time, unit: s, fields: [customer_id, country]}
        spawn: customer
      orders: {dist: exponential, rate: 1, spawn: order}

    tasks:
      customer:
        attributes: [customer_id, country]
        payload:
          customer_id: {gen: attr, name: customer_id}
          country: {gen: attr, name: country}
      order:
        payload:
          order_id: {gen: uuid}
          customer_id: {gen: lookup, task: customer, path: customer_id}

    egress:
      - {type: Console}

    run: {until: 10}
    ```

=== "Builder"

    ```python title="docs/snippets/orchestrators/same_customers.py"
    """The same customers every night, builder API: the file customers.csv holds them, and
    each order belongs to one of them. Run it with: python same_customers.py"""

    from pathlib import Path

    from desflow import SimulationContext
    from desflow.values import Template

    CUSTOMERS = Path(__file__).parent / "customers.csv"


    def shop() -> SimulationContext:
        """The shop, with no sink."""
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        # All rows of the file have the time 0, so every customer is there at the start
        app.add_arrival_replay(
            "customers",
            CUSTOMERS,
            time="time",
            unit="s",
            fields=["customer_id", "country"],
            spawn="customer",
        )
        app.add_arrival("orders", dist="exponential", rate=1, spawn="order")
        order_payload = Template(
            {
                "order_id": {"gen": "uuid"},
                "customer_id": {"gen": "lookup", "task": "customer", "path": "customer_id"},
            },
            name="tasks.order",
        )

        # history keeps the finished records, which the orders look up
        @app.task(history=1000)
        def customer(task_id, entity):
            return dict(entity.attributes)

        @app.task()
        def order(task_id):
            return order_payload

        return app


    if __name__ == "__main__":
        from desflow import ConsoleEgress

        shop().add_egress(ConsoleEgress(format="json")).run(until=10)
    ```

=== "Low-level"

    ```python title="docs/snippets/orchestrators/same_customers_low_level.py"
    """The same customers every night, low-level API: the file customers.csv holds them, and
    each order belongs to one of them. Run it with: python same_customers_low_level.py"""

    import csv
    import itertools
    import uuid
    from pathlib import Path

    from desflow import (
        ConsoleEgress,
        DistributionConfig,
        DynamicRealtimeEnvironment,
        Sampler,
        SimParameter,
    )

    CUSTOMERS = Path(__file__).parent / "customers.csv"
    PARAMS = SimParameter(
        sim_id="Shop",
        arrival={"orders": DistributionConfig(dist="exponential", rate=1)},
    )


    def shop(env, sampler):
        """Publishes every customer of the file, then the orders."""
        with CUSTOMERS.open(newline="") as file:
            customers = list(csv.DictReader(file))
        for number, row in enumerate(customers):
            value = {"customer_id": row["customer_id"], "country": row["country"]}
            env.publish_event(f"customers-{number + 1}", value, task="customer")
        gap = env.registry.get_config("Shop.arrival.orders")
        ids = sampler.generator("tasks.order.payload.order_id")
        draw = sampler.generator("tasks.order.payload.customer_id")
        for number in itertools.count(1):
            yield env.timeout(sampler.sample(gap))
            customer = customers[int(draw.integers(len(customers)))]
            value = {
                "order_id": str(uuid.UUID(bytes=ids.bytes(16), version=4)),
                "customer_id": customer["customer_id"],
            }
            env.publish_event(f"orders-{number}", value, task="order")


    def run(sinks):
        """Runs ten seconds of the shop into `sinks`."""
        env = DynamicRealtimeEnvironment(factor=0)
        env.setup_egress(sinks)
        env.registry.register_sim_parameter(PARAMS)
        env.process(shop(env, Sampler(seed=42)))
        try:
            env.run(until=10)
        finally:
            env.teardown()


    if __name__ == "__main__":
        run([ConsoleEgress(format="json")])
    ```

```text title="docs/snippets/orchestrators/customers.csv"
time,customer_id,country
0,c-1,AU
0,c-2,NZ
0,c-3,SG
```

[Replay Recorded Arrivals](../build-a-model/inputs-from-your-data/replay-recorded-arrivals.md) explains `replay`, and [Link Orders to Customers](../generate-and-send-data/related-records/link-orders-to-customers.md) explains `lookup`.

Try it for one day:

```bash title="docs/snippets/orchestrators/commands.sh:airflow-data"
# The JSONL sink needs the parquet extra
pip install "desflow[parquet]"
python airflow_data_dag.py
```

It prints `{'orders': 1683}`, also when you run it again for the same day.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```python title="docs/snippets/orchestrators/airflow_dag.py"
        """An Airflow DAG that checks every night whether the shop still meets its target.

        Put this file, shop_check.yaml and the shop in the DAGs folder. `python airflow_dag.py`
        runs the DAG once, in this process, with no scheduler.
        """

        from datetime import datetime, timezone
        from pathlib import Path

        from airflow.sdk import dag, task

        # The folder that holds this file and shop_check.yaml
        FOLDER = Path(__file__).resolve().parent


        # Every night at 02:00 UTC. catchup=False runs no nights that have passed
        @dag(
            schedule="0 2 * * *",
            start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
            catchup=False,
        )
        def shop_check():
            @task
            def check_shop() -> dict:
                # Imported here, so parsing the DAG file does not import desflow
                from desflow import run_experiment

                # A check that fails raises CheckFailed, which fails the task
                result = run_experiment(FOLDER / "shop_check.yaml")
                return {row["measure"]: row["value"] for row in result.checks}

            check_shop()


        check = shop_check()

        if __name__ == "__main__":
            run = check.test()
            print(run.get_task_instance("check_shop").xcom_pull(task_ids="check_shop"))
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

        ```python title="docs/snippets/orchestrators/airflow_data_dag.py"
        """An Airflow DAG that writes one day of orders every night with desflow.

        Put this file and nightly_orders.yaml in the DAGs folder. `python airflow_data_dag.py`
        runs the DAG once, as on 2 January 2026, and writes the orders of 1 January.
        """

        import shutil
        from datetime import date, datetime, timedelta, timezone
        from pathlib import Path

        from airflow.sdk import dag, task

        # The folder that holds this file and nightly_orders.yaml
        FOLDER = Path(__file__).resolve().parent
        # Each night gets a folder of its own below this one
        ORDERS = FOLDER / "orders"


        @dag(
            schedule="0 2 * * *",
            start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
            catchup=False,
            max_active_runs=1,  # so no two runs write one folder at a time
        )
        def nightly_orders():
            @task
            def write_orders(ds=None) -> int:
                """Writes the orders of yesterday. Airflow fills in `ds`, the date of the run."""
                from desflow import SimulationContext

                # At 02:00 the day before is complete, and today has only begun
                day = str(date.fromisoformat(ds) - timedelta(days=1))
                out = ORDERS / day
                # A retry of the same night starts with an empty folder, so no order is there twice
                if out.exists():
                    shutil.rmtree(out)
                app = SimulationContext.from_yaml(
                    FOLDER / "nightly_orders.yaml",
                    variables={
                        "DAY": day,
                        # Another seed, so other orders each night
                        "SEED": day.replace("-", ""),
                        "OUT": str(out),
                    },
                )
                app.run()
                if app.env.lost_records:
                    raise RuntimeError(f"records are lost: {app.env.lost_records}")
                files = out.glob("*.jsonl")
                return sum(len(file.read_text("utf-8").splitlines()) for file in files)

            write_orders()


        nightly = nightly_orders()

        if __name__ == "__main__":
            run = nightly.test(logical_date=datetime(2026, 1, 2, tzinfo=timezone.utc))
            written = run.get_task_instance("write_orders").xcom_pull(task_ids="write_orders")
            print({"orders": written})
        ```

        ```yaml title="docs/snippets/orchestrators/nightly_orders.yaml"
        # One day of orders, for the nightly data DAG of the Airflow page. The DAG gives the
        # day, the seed and the folder.
        simulation:
          sim_id: Shop
          factor: 0
          random_seed: ${SEED:-1}
          logical_start_time: ${DAY:-2026-01-01}T00:00:00

        arrivals:
          orders:
            dist: exponential
            rate: 0.02
            key: {gen: uuid}
            spawn: order

        tasks:
          order:
            payload:
              amount: {gen: uniform, low: 5, high: 200, decimals: 2}

        egress:
          - type: Jsonl
            config: {default_path: "${OUT:-orders}/orders.jsonl"}

        run: {until: 24 h}
        ```

        ```yaml title="docs/snippets/orchestrators/same_customers.yaml"
        # The same customers every night: the file customers.csv holds them, and each order
        # belongs to one of them.
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        arrivals:
          # All rows of the file have the time 0, so every customer is there at the start
          customers:
            replay: {path: customers.csv, time: time, unit: s, fields: [customer_id, country]}
            spawn: customer
          orders: {dist: exponential, rate: 1, spawn: order}

        tasks:
          customer:
            attributes: [customer_id, country]
            payload:
              customer_id: {gen: attr, name: customer_id}
              country: {gen: attr, name: country}
          order:
            payload:
              order_id: {gen: uuid}
              customer_id: {gen: lookup, task: customer, path: customer_id}

        egress:
          - {type: Console}

        run: {until: 10}
        ```

        ```text title="docs/snippets/orchestrators/customers.csv"
        time,customer_id,country
        0,c-1,AU
        0,c-2,NZ
        0,c-3,SG
        ```

    === "Builder"

        ```python title="docs/snippets/orchestrators/airflow_dag.py"
        """An Airflow DAG that checks every night whether the shop still meets its target.

        Put this file, shop_check.yaml and the shop in the DAGs folder. `python airflow_dag.py`
        runs the DAG once, in this process, with no scheduler.
        """

        from datetime import datetime, timezone
        from pathlib import Path

        from airflow.sdk import dag, task

        # The folder that holds this file and shop_check.yaml
        FOLDER = Path(__file__).resolve().parent


        # Every night at 02:00 UTC. catchup=False runs no nights that have passed
        @dag(
            schedule="0 2 * * *",
            start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
            catchup=False,
        )
        def shop_check():
            @task
            def check_shop() -> dict:
                # Imported here, so parsing the DAG file does not import desflow
                from desflow import run_experiment

                # A check that fails raises CheckFailed, which fails the task
                result = run_experiment(FOLDER / "shop_check.yaml")
                return {row["measure"]: row["value"] for row in result.checks}

            check_shop()


        check = shop_check()

        if __name__ == "__main__":
            run = check.test()
            print(run.get_task_instance("check_shop").xcom_pull(task_ids="check_shop"))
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

        ```python title="docs/snippets/orchestrators/airflow_data_dag_builder.py"
        """An Airflow DAG that writes one day of orders every night with desflow.

        Put this file and nightly_orders.py in the DAGs folder. `python
        airflow_data_dag_builder.py` runs the DAG once, as on 2 January 2026, and writes the
        orders of 1 January.
        """

        import shutil
        from datetime import date, datetime, timedelta, timezone
        from pathlib import Path

        from airflow.sdk import dag, task

        # The folder that holds this file and nightly_orders.py
        FOLDER = Path(__file__).resolve().parent
        # Each night gets a folder of its own below this one
        ORDERS = FOLDER / "orders"


        @dag(
            schedule="0 2 * * *",
            start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
            catchup=False,
            max_active_runs=1,  # so no two runs write one folder at a time
        )
        def nightly_orders():
            @task
            def write_orders(ds=None) -> int:
                """Writes the orders of yesterday. Airflow fills in `ds`, the date of the run."""
                from nightly_orders import write_day

                # At 02:00 the day before is complete, and today has only begun
                day = str(date.fromisoformat(ds) - timedelta(days=1))
                out = ORDERS / day
                # A retry of the same night starts with an empty folder, so no order is there twice
                if out.exists():
                    shutil.rmtree(out)
                # Another seed, so other orders each night
                write_day(day, int(day.replace("-", "")), str(out))
                files = out.glob("*.jsonl")
                return sum(len(file.read_text("utf-8").splitlines()) for file in files)

            write_orders()


        nightly = nightly_orders()

        if __name__ == "__main__":
            run = nightly.test(logical_date=datetime(2026, 1, 2, tzinfo=timezone.utc))
            written = run.get_task_instance("write_orders").xcom_pull(task_ids="write_orders")
            print({"orders": written})
        ```

        ```python title="docs/snippets/orchestrators/nightly_orders.py"
        """One day of orders, for the nightly data DAG of the Airflow page, builder API."""

        from datetime import datetime

        from desflow import JsonlStorageEgress, SimulationContext
        from desflow.values import Template, generator


        def write_day(day: str, seed: int, out: str) -> None:
            """Writes the orders of a day, such as 2026-01-01, to files in `out`."""
            app = SimulationContext(
                sim_id="Shop",
                factor=0,
                random_seed=seed,
                logical_start_time=datetime.fromisoformat(day),
            )
            app.add_arrival(
                "orders",
                dist="exponential",
                rate=0.02,
                key=generator({"gen": "uuid"}),
                spawn="order",
            )
            app.add_egress(JsonlStorageEgress(default_path=f"{out}/orders.jsonl"))
            payload = Template(
                {"amount": {"gen": "uniform", "low": 5, "high": 200, "decimals": 2}},
                name="tasks.order",
            )

            @app.task()
            def order(task_id):
                return payload

            app.run(until="24 h")
            if app.env.lost_records:
                raise RuntimeError(f"records are lost: {app.env.lost_records}")
        ```

        ```python title="docs/snippets/orchestrators/same_customers.py"
        """The same customers every night, builder API: the file customers.csv holds them, and
        each order belongs to one of them. Run it with: python same_customers.py"""

        from pathlib import Path

        from desflow import SimulationContext
        from desflow.values import Template

        CUSTOMERS = Path(__file__).parent / "customers.csv"


        def shop() -> SimulationContext:
            """The shop, with no sink."""
            app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            # All rows of the file have the time 0, so every customer is there at the start
            app.add_arrival_replay(
                "customers",
                CUSTOMERS,
                time="time",
                unit="s",
                fields=["customer_id", "country"],
                spawn="customer",
            )
            app.add_arrival("orders", dist="exponential", rate=1, spawn="order")
            order_payload = Template(
                {
                    "order_id": {"gen": "uuid"},
                    "customer_id": {"gen": "lookup", "task": "customer", "path": "customer_id"},
                },
                name="tasks.order",
            )

            # history keeps the finished records, which the orders look up
            @app.task(history=1000)
            def customer(task_id, entity):
                return dict(entity.attributes)

            @app.task()
            def order(task_id):
                return order_payload

            return app


        if __name__ == "__main__":
            from desflow import ConsoleEgress

            shop().add_egress(ConsoleEgress(format="json")).run(until=10)
        ```

        ```text title="docs/snippets/orchestrators/customers.csv"
        time,customer_id,country
        0,c-1,AU
        0,c-2,NZ
        0,c-3,SG
        ```

    === "Low-level"

        ```python title="docs/snippets/orchestrators/airflow_dag.py"
        """An Airflow DAG that checks every night whether the shop still meets its target.

        Put this file, shop_check.yaml and the shop in the DAGs folder. `python airflow_dag.py`
        runs the DAG once, in this process, with no scheduler.
        """

        from datetime import datetime, timezone
        from pathlib import Path

        from airflow.sdk import dag, task

        # The folder that holds this file and shop_check.yaml
        FOLDER = Path(__file__).resolve().parent


        # Every night at 02:00 UTC. catchup=False runs no nights that have passed
        @dag(
            schedule="0 2 * * *",
            start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
            catchup=False,
        )
        def shop_check():
            @task
            def check_shop() -> dict:
                # Imported here, so parsing the DAG file does not import desflow
                from desflow import run_experiment

                # A check that fails raises CheckFailed, which fails the task
                result = run_experiment(FOLDER / "shop_check.yaml")
                return {row["measure"]: row["value"] for row in result.checks}

            check_shop()


        check = shop_check()

        if __name__ == "__main__":
            run = check.test()
            print(run.get_task_instance("check_shop").xcom_pull(task_ids="check_shop"))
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

        ```python title="docs/snippets/orchestrators/airflow_data_dag_low_level.py"
        """An Airflow DAG that writes one day of orders every night with desflow.

        Put this file and nightly_orders_low_level.py in the DAGs folder. `python
        airflow_data_dag_low_level.py` runs the DAG once, as on 2 January 2026, and writes the
        orders of 1 January.
        """

        import shutil
        from datetime import date, datetime, timedelta, timezone
        from pathlib import Path

        from airflow.sdk import dag, task

        # The folder that holds this file and nightly_orders_low_level.py
        FOLDER = Path(__file__).resolve().parent
        # Each night gets a folder of its own below this one
        ORDERS = FOLDER / "orders"


        @dag(
            schedule="0 2 * * *",
            start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
            catchup=False,
            max_active_runs=1,  # so no two runs write one folder at a time
        )
        def nightly_orders():
            @task
            def write_orders(ds=None) -> int:
                """Writes the orders of yesterday. Airflow fills in `ds`, the date of the run."""
                from nightly_orders_low_level import write_day

                # At 02:00 the day before is complete, and today has only begun
                day = str(date.fromisoformat(ds) - timedelta(days=1))
                out = ORDERS / day
                # A retry of the same night starts with an empty folder, so no order is there twice
                if out.exists():
                    shutil.rmtree(out)
                # Another seed, so other orders each night
                write_day(day, int(day.replace("-", "")), str(out))
                files = out.glob("*.jsonl")
                return sum(len(file.read_text("utf-8").splitlines()) for file in files)

            write_orders()


        nightly = nightly_orders()

        if __name__ == "__main__":
            run = nightly.test(logical_date=datetime(2026, 1, 2, tzinfo=timezone.utc))
            written = run.get_task_instance("write_orders").xcom_pull(task_ids="write_orders")
            print({"orders": written})
        ```

        ```python title="docs/snippets/orchestrators/nightly_orders_low_level.py"
        """One day of orders, for the nightly data DAG of the Airflow page, low-level API."""

        import itertools
        import uuid
        from datetime import datetime

        from desflow import (
            DistributionConfig,
            DynamicRealtimeEnvironment,
            JsonlStorageEgress,
            Sampler,
            SimParameter,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.02)},
        )


        def orders(env, sampler):
            """Publishes an order every 50 seconds on average."""
            gap = env.registry.get_config("Shop.arrival.orders")
            keys = sampler.generator("arrivals.orders.key")
            amounts = sampler.generator("tasks.order.payload.amount")
            for number in itertools.count():
                yield env.timeout(sampler.sample(gap))
                key = str(uuid.UUID(bytes=keys.bytes(16), version=4))
                amount = round(float(amounts.uniform(5, 200)), 2)
                env.publish_event(key, {"amount": amount}, task="order", instance=number)


        def write_day(day: str, seed: int, out: str) -> None:
            """Writes the orders of a day, such as 2026-01-01, to files in `out`."""
            env = DynamicRealtimeEnvironment(
                factor=0, logical_start_time=datetime.fromisoformat(day)
            )
            env.setup_egress([JsonlStorageEgress(default_path=f"{out}/orders.jsonl")])
            env.registry.register_sim_parameter(PARAMS)
            env.process(orders(env, Sampler(seed=seed)))
            try:
                env.run(until=24 * 3600)
            finally:
                env.teardown()
            if env.lost_records:
                raise RuntimeError(f"records are lost: {env.lost_records}")
        ```

        ```python title="docs/snippets/orchestrators/same_customers_low_level.py"
        """The same customers every night, low-level API: the file customers.csv holds them, and
        each order belongs to one of them. Run it with: python same_customers_low_level.py"""

        import csv
        import itertools
        import uuid
        from pathlib import Path

        from desflow import (
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            Sampler,
            SimParameter,
        )

        CUSTOMERS = Path(__file__).parent / "customers.csv"
        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=1)},
        )


        def shop(env, sampler):
            """Publishes every customer of the file, then the orders."""
            with CUSTOMERS.open(newline="") as file:
                customers = list(csv.DictReader(file))
            for number, row in enumerate(customers):
                value = {"customer_id": row["customer_id"], "country": row["country"]}
                env.publish_event(f"customers-{number + 1}", value, task="customer")
            gap = env.registry.get_config("Shop.arrival.orders")
            ids = sampler.generator("tasks.order.payload.order_id")
            draw = sampler.generator("tasks.order.payload.customer_id")
            for number in itertools.count(1):
                yield env.timeout(sampler.sample(gap))
                customer = customers[int(draw.integers(len(customers)))]
                value = {
                    "order_id": str(uuid.UUID(bytes=ids.bytes(16), version=4)),
                    "customer_id": customer["customer_id"],
                }
                env.publish_event(f"orders-{number}", value, task="order")


        def run(sinks):
            """Runs ten seconds of the shop into `sinks`."""
            env = DynamicRealtimeEnvironment(factor=0)
            env.setup_egress(sinks)
            env.registry.register_sim_parameter(PARAMS)
            env.process(shop(env, Sampler(seed=42)))
            try:
                env.run(until=10)
            finally:
                env.teardown()


        if __name__ == "__main__":
            run([ConsoleEgress(format="json")])
        ```

        ```text title="docs/snippets/orchestrators/customers.csv"
        time,customer_id,country
        0,c-1,AU
        0,c-2,NZ
        0,c-3,SG
        ```
