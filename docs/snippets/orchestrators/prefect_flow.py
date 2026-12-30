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
