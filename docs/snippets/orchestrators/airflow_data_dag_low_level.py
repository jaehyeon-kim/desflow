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
    # --8<-- [start:task]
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

    # --8<-- [end:task]
    write_orders()


nightly = nightly_orders()

if __name__ == "__main__":
    run = nightly.test(logical_date=datetime(2026, 1, 2, tzinfo=timezone.utc))
    written = run.get_task_instance("write_orders").xcom_pull(task_ids="write_orders")
    print({"orders": written})
