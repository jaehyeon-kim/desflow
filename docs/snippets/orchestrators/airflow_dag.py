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
