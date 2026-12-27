# Airflow

Run a desflow model every night as a task of an Airflow DAG, and pass its figures to later tasks. The task calls desflow in Python and returns the figures.

---

## Before You Start

- [Integrations](index.md#one-shop-for-every-orchestrator) shows the shop and the figures each page reads.
- Install desflow beside Airflow. On Airflow 2, import `dag` and `task` from `airflow.decorators` instead of `airflow.sdk`:

    ```bash title="docs/snippets/orchestrators/commands.sh:airflow-install"
    pip install desflow apache-airflow
    ```

- Put `shop.yaml` and `airflow_dag.py` in the DAGs folder, which is `~/airflow/dags` unless `AIRFLOW_HOME` names another folder for Airflow's files.

---

## Steps

### Write the DAG

The `run_shop` task loads `shop.yaml` from the DAG's folder with three packers, runs one simulated hour at seed 7, and returns the three figures:

- `schedule="0 2 * * *"` starts the DAG every night at 02:00 UTC. With `schedule=None` it starts only by hand.
- Airflow keeps the returned dictionary as the task's XCom value, so a later task can take it as an argument.
- `with_stats("typical")` switches on the statistics the figures come from, because the mean wait needs the `typical` level.
- desflow is imported inside the task, so the scheduler does not import it each time it parses the DAG file.
- An error in the run raises an exception, which fails the task. A record that a sink could not write does not, so a task that writes data checks for that itself, as [Write Data Every Night](#write-data-every-night) shows.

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

The seed is 7 each night, so the figures change only when the blueprint or its variables do. To test a result each night, and fail the task when it is not met, see [A Study That Can Fail](index.md#a-study-that-can-fail).

---

## Write Data Every Night

This DAG writes the orders of one day each night, for a pipeline that needs fresh test data. Put it and its blueprint in the DAGs folder:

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

```python title="docs/snippets/orchestrators/airflow_data_dag.py" hl_lines="30-32 42-43"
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
        shutil.rmtree(out, ignore_errors=True)
        app = SimulationContext.from_yaml(
            FOLDER / "nightly_orders.yaml",
            variables={
                "DAY": day,
                "SEED": day.replace(
                    "-", ""
                ),  # another seed, so other orders each night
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

Three things make it safe to run every night:

- **Each night has a folder and a seed of its own.** Airflow fills in `ds`, the date on which the DAG runs, and the DAG takes the day before, which is over. On Airflow 2, `ds` is that day already, so leave out the `timedelta`.
- **An empty folder first.** The names of the files are different each time, so without this a second try would add its orders to those of the first.
- **A failure when records are lost.** `app.env.lost_records` holds the number of lost records for each sink. It is empty when all were written.

**Each night starts with an empty shop.** It knows nothing of the night before: a `sequence` begins again at its first number, and yesterday's customers are gone. That is why the key here is a `uuid`, which is another one each night. For readable ids, put the day in front, with `{gen: format, template: "${DAY}-{n}", names: {n: {gen: sequence}}}`.

**The same customers every night?** Keep them in a file, and let it start the task that the orders look up. Each row has the time 0, so all customers are there before the first order:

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

[Replay and Message Arrivals](../user-guide/model-parts/arrivals-from-data.md) explains `replay`, and [Link Orders to Customers](../how-to/generate-data/look-up-other-records.md) explains `lookup`.

Try it for one day:

```bash title="docs/snippets/orchestrators/commands.sh:airflow-data"
# The JSONL sink needs the parquet extra
pip install "desflow[parquet]"
python airflow_data_dag.py
```

It prints `{'orders': 1683}`, also when you run it again for the same day.

---

## Sources

A task's return value as its XCom value is described in Airflow's [TaskFlow](https://airflow.apache.org/docs/apache-airflow/3.4.0/core-concepts/taskflow.html), and imports kept inside a task in [Best Practices](https://airflow.apache.org/docs/apache-airflow/3.4.0/best-practices.html#top-level-python-code). The `schedule` text is described in [Cron & Time Intervals](https://airflow.apache.org/docs/apache-airflow/3.4.0/authoring-and-scheduling/cron.html), and the pause of a new DAG is the setting `dags_are_paused_at_creation`. `dag.test()` and the metadata database it needs are described in [Debugging Airflow DAGs](https://airflow.apache.org/docs/apache-airflow/3.4.0/core-concepts/debug.html).
