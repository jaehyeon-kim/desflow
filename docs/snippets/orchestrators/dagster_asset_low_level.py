"""A Dagster asset that runs the shop with desflow and keeps its figures as metadata.

Keep this file beside shop_low_level.py. `python dagster_asset_low_level.py`
materializes the asset once, in this process, with no Dagster instance.
"""

from dagster import (
    Definitions,
    MaterializeResult,
    ScheduleDefinition,
    asset,
    materialize,
)

# --8<-- [start:task]
from shop_low_level import figures


@asset
def shop_result() -> MaterializeResult:
    return MaterializeResult(metadata=figures(packers=3))


# --8<-- [end:task]

# Every night at 02:00 UTC, once the schedule is switched on
nightly = ScheduleDefinition(
    name="nightly", cron_schedule="0 2 * * *", target=[shop_result]
)
defs = Definitions(assets=[shop_result], schedules=[nightly])

if __name__ == "__main__":
    result = materialize([shop_result])
    metadata = result.asset_materializations_for_node("shop_result")[0].metadata
    print({name: value.value for name, value in metadata.items()})
