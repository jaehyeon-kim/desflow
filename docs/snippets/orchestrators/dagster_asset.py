"""A Dagster asset that checks every night whether the shop still meets its target.

Keep this file beside shop_check.yaml and the shop. `python dagster_asset.py` materializes
the asset once, in this process, with no Dagster instance.
"""

from pathlib import Path

from dagster import (
    Definitions,
    MaterializeResult,
    ScheduleDefinition,
    asset,
    materialize,
)
from desflow import run_experiment

# The folder that holds this file and shop_check.yaml
FOLDER = Path(__file__).resolve().parent


@asset
def shop_check() -> MaterializeResult:
    # A check that fails raises CheckFailed, which fails the asset
    result = run_experiment(FOLDER / "shop_check.yaml")
    return MaterializeResult(
        metadata={row["measure"]: row["value"] for row in result.checks}
    )


# Every night at 02:00 UTC, once the schedule is switched on
nightly = ScheduleDefinition(
    name="nightly", cron_schedule="0 2 * * *", target=[shop_check]
)
defs = Definitions(assets=[shop_check], schedules=[nightly])

if __name__ == "__main__":
    result = materialize([shop_check])
    metadata = result.asset_materializations_for_node("shop_check")[0].metadata
    print({name: value.value for name, value in metadata.items()})
