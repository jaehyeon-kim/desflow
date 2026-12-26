"""An Airflow DAG that writes one day of orders every night with desflow.

Put this file and nightly_orders.yaml in the DAGs folder. `python airflow_data_dag.py`
runs the DAG once, for 1 January 2026.
"""

import shutil
from datetime import datetime, timezone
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
        """Writes the orders of one day. Airflow fills in `ds`, the date of the night."""
        from desflow import SimulationContext

        out = ORDERS / ds
        # A retry of the same night starts with an empty folder, so no order is there twice
        shutil.rmtree(out, ignore_errors=True)
        app = SimulationContext.from_yaml(
            FOLDER / "nightly_orders.yaml",
            variables={
                "DAY": ds,
                "SEED": ds.replace("-", ""),  # another seed, so other orders each night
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
    run = nightly.test(logical_date=datetime(2026, 1, 1, tzinfo=timezone.utc))
    written = run.get_task_instance("write_orders").xcom_pull(task_ids="write_orders")
    print({"orders": written})
