# Airflow

Run a desflow model every night as a task of an Airflow DAG, and pass its figures to later tasks. The task calls desflow in Python and returns the figures.

---

## Before You Start

- [Integrations](index.md#example-model) shows the shop and the figures each page reads.
- Install desflow beside Airflow. On Airflow 2, import `dag` and `task` from `airflow.decorators` instead of `airflow.sdk`:

    ```bash title="docs/snippets/orchestrators/commands.sh:airflow-install"
    pip install desflow apache-airflow
    ```

- Put the shop, such as `shop.yaml`, and `airflow_dag.py` in the DAGs folder, which is `~/airflow/dags` unless `AIRFLOW_HOME` names another folder for Airflow's files.

---

## Steps

### Write the DAG

The `run_shop` task loads the shop from the DAG's folder with three packers, runs one simulated hour at seed 7, and returns the three figures:

- `schedule="0 2 * * *"` starts the DAG every night at 02:00 UTC. With `schedule=None` it starts only by hand.
- Airflow keeps the returned dictionary as the task's XCom value, so a later task can take it as an argument.
- `with_stats("typical")` switches on the statistics the figures come from, because the mean wait needs the `typical` level.
- desflow is imported inside the task, so the scheduler does not import it each time it parses the DAG file.
- An error in the run raises an exception, which fails the task. A record that a sink could not write does not, so a task that writes data checks for that itself, as [Write Data Every Night](#write-data-every-night) shows.

=== "YAML"

    ```python title="docs/snippets/orchestrators/airflow_dag.py" hl_lines="24-29 31-43"
    """An Airflow DAG whose task runs the shop with desflow and returns its figures.

    Put this file and shop.yaml in the DAGs folder. `python airflow_dag.py` runs the DAG
    once, in this process, with no scheduler. In a running Airflow, the scheduler starts it
    every night at 02:00 UTC.
    """

    from datetime import datetime, timezone
    from pathlib import Path

    from airflow.sdk import dag, task

    # The folder that holds this file and shop.yaml
    FOLDER = Path(__file__).resolve().parent
    # The figures the task returns
    FIGURES = (
        "tasks.pack.finished",
        "tasks.pack.wait_mean",
        "resources.packers.utilization_avg",
    )


    # Every night at 02:00. catchup=False runs no nights that have passed
    @dag(
        schedule="0 2 * * *",
        start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
        catchup=False,
    )
    def shop_study():
        @task
        def run_shop(packers: int = 3) -> dict:
            # Imported here, so parsing the DAG file does not import desflow
            from desflow import SimulationContext

            app = SimulationContext.from_yaml(
                FOLDER / "shop.yaml", variables={"PACKERS": str(packers)}
            )
            app.random_seed = 7
            app.with_stats("typical")  # keeps the mean wait as well as the counts
            app.run(until=3600)
            readings = app.env.stats.readings()
            return {name: readings[f"Shop.stats.{name}"] for name in FIGURES}

        run_shop()


    study = shop_study()

    if __name__ == "__main__":
        run = study.test()
        print(run.get_task_instance("run_shop").xcom_pull(task_ids="run_shop"))
    ```

=== "Builder"

    The DAG is the same, and its task calls `figures()` of the builder [shop](index.md#example-model), saved beside it as `shop.py`:

    ```python title="docs/snippets/orchestrators/airflow_dag_builder.py:task"
    @task
    def run_shop(packers: int = 3) -> dict:
        # Imported here, so parsing the DAG file does not import desflow
        from shop import figures

        return figures(packers)
    ```

=== "Low-level"

    The DAG is the same, and its task calls `figures()` of the low-level [shop](index.md#example-model), saved beside it as `shop_low_level.py`:

    ```python title="docs/snippets/orchestrators/airflow_dag_low_level.py:task"
    @task
    def run_shop(packers: int = 3) -> dict:
        # Imported here, so parsing the DAG file does not import desflow
        from shop_low_level import figures

        return figures(packers)
    ```

### Run the DAG Once

`dag.test()` runs every task of one DAG run in the current process, with no scheduler or API server. It needs Airflow's metadata database, which `airflow db migrate` creates as a SQLite file in Airflow's home folder. Run these from the DAGs folder:

```bash title="docs/snippets/orchestrators/commands.sh:airflow-run"
# From the DAGs folder, ~/airflow/dags unless AIRFLOW_HOME names another home
airflow db migrate
python airflow_dag.py
```

---

## Check the Result

Airflow logs each task as it runs, with desflow's log lines inside `run_shop`'s output. The last line the script prints is the value of `run_shop`:

```text
{'resources.packers.utilization_avg': 49.47475468873524, 'tasks.pack.finished': 1775, 'tasks.pack.wait_mean': 0.25614739363776756}
```

Three packers packed 1775 orders in the hour, and an order waited 0.26 seconds for a packer on average. These are the figures that `desflow run shop.yaml --var PACKERS=3 --until 3600 --seed 7 --summary result.json` writes to `result.json` in a terminal.

In a deployed Airflow, the scheduler runs the DAG at 02:00 instead of `python airflow_dag.py`. Switch the DAG on once, in Airflow's web page or with `airflow dags unpause shop_study`, because Airflow pauses a new DAG. Each worker that runs `run_shop` needs desflow installed and the two files in its DAGs folder.

The seed is 7 each night, so the figures change only when the shop does. To test a result each night, and fail the task when it is not met, see [Study with a Check](index.md#study-with-a-check).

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

[Replay and Message Arrivals](../user-guide/model-parts/arrivals-from-data.md) explains `replay`, and [Link Orders to Customers](../how-to/generate-data/look-up-other-records.md) explains `lookup`.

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
        """An Airflow DAG whose task runs the shop with desflow and returns its figures.

        Put this file and shop.yaml in the DAGs folder. `python airflow_dag.py` runs the DAG
        once, in this process, with no scheduler. In a running Airflow, the scheduler starts it
        every night at 02:00 UTC.
        """

        from datetime import datetime, timezone
        from pathlib import Path

        from airflow.sdk import dag, task

        # The folder that holds this file and shop.yaml
        FOLDER = Path(__file__).resolve().parent
        # The figures the task returns
        FIGURES = (
            "tasks.pack.finished",
            "tasks.pack.wait_mean",
            "resources.packers.utilization_avg",
        )


        # Every night at 02:00. catchup=False runs no nights that have passed
        @dag(
            schedule="0 2 * * *",
            start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
            catchup=False,
        )
        def shop_study():
            @task
            def run_shop(packers: int = 3) -> dict:
                # Imported here, so parsing the DAG file does not import desflow
                from desflow import SimulationContext

                app = SimulationContext.from_yaml(
                    FOLDER / "shop.yaml", variables={"PACKERS": str(packers)}
                )
                app.random_seed = 7
                app.with_stats("typical")  # keeps the mean wait as well as the counts
                app.run(until=3600)
                readings = app.env.stats.readings()
                return {name: readings[f"Shop.stats.{name}"] for name in FIGURES}

            run_shop()


        study = shop_study()

        if __name__ == "__main__":
            run = study.test()
            print(run.get_task_instance("run_shop").xcom_pull(task_ids="run_shop"))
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

        ```python title="docs/snippets/orchestrators/airflow_dag_builder.py"
        """An Airflow DAG whose task runs the shop with desflow and returns its figures.

        Put this file and shop.py in the DAGs folder. `python airflow_dag_builder.py` runs the
        DAG once, in this process, with no scheduler. In a running Airflow, the scheduler starts
        it every night at 02:00 UTC.
        """

        from datetime import datetime, timezone

        from airflow.sdk import dag, task


        # Every night at 02:00. catchup=False runs no nights that have passed
        @dag(
            schedule="0 2 * * *",
            start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
            catchup=False,
        )
        def shop_study():
            @task
            def run_shop(packers: int = 3) -> dict:
                # Imported here, so parsing the DAG file does not import desflow
                from shop import figures

                return figures(packers)

            run_shop()


        study = shop_study()

        if __name__ == "__main__":
            run = study.test()
            print(run.get_task_instance("run_shop").xcom_pull(task_ids="run_shop"))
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

        ```python title="docs/snippets/orchestrators/airflow_dag_low_level.py"
        """An Airflow DAG whose task runs the shop with desflow and returns its figures.

        Put this file and shop_low_level.py in the DAGs folder. `python
        airflow_dag_low_level.py` runs the DAG once, in this process, with no scheduler. In a
        running Airflow, the scheduler starts it every night at 02:00 UTC.
        """

        from datetime import datetime, timezone

        from airflow.sdk import dag, task


        # Every night at 02:00. catchup=False runs no nights that have passed
        @dag(
            schedule="0 2 * * *",
            start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
            catchup=False,
        )
        def shop_study():
            @task
            def run_shop(packers: int = 3) -> dict:
                # Imported here, so parsing the DAG file does not import desflow
                from shop_low_level import figures

                return figures(packers)

            run_shop()


        study = shop_study()

        if __name__ == "__main__":
            run = study.test()
            print(run.get_task_instance("run_shop").xcom_pull(task_ids="run_shop"))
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

---

## Sources

A task's return value as its XCom value is described in Airflow's [TaskFlow](https://airflow.apache.org/docs/apache-airflow/3.4.0/core-concepts/taskflow.html), and imports kept inside a task in [Best Practices](https://airflow.apache.org/docs/apache-airflow/3.4.0/best-practices.html#top-level-python-code). The `schedule` text is described in [Cron & Time Intervals](https://airflow.apache.org/docs/apache-airflow/3.4.0/authoring-and-scheduling/cron.html), and the pause of a new DAG is the setting `dags_are_paused_at_creation`. `dag.test()` and the metadata database it needs are described in [Debugging Airflow DAGs](https://airflow.apache.org/docs/apache-airflow/3.4.0/core-concepts/debug.html).
