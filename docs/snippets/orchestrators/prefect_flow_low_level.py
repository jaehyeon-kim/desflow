"""A Prefect flow whose task runs the shop with desflow and returns its figures.

Keep this file beside shop_low_level.py. `python prefect_flow_low_level.py` runs the
flow once; with no Prefect server set, Prefect starts a temporary one for the run.
"""

from prefect import flow, task

# --8<-- [start:task]
from shop_low_level import figures


@task
def run_shop(packers: int) -> dict:
    return figures(packers)


# --8<-- [end:task]


@flow
def shop_study(packers: int = 3) -> dict:
    return run_shop(packers)


if __name__ == "__main__":
    print(shop_study())
