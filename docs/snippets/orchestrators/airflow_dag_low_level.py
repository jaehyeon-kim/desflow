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
    # --8<-- [start:task]
    @task
    def run_shop(packers: int = 3) -> dict:
        # Imported here, so parsing the DAG file does not import desflow
        from shop_low_level import figures

        return figures(packers)

    # --8<-- [end:task]
    run_shop()


study = shop_study()

if __name__ == "__main__":
    run = study.test()
    print(run.get_task_instance("run_shop").xcom_pull(task_ids="run_shop"))
