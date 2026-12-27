"""A shop with settings that change per environment, builder API.

Run it with: PACKERS=3 python environment.py
"""

import logging
import os
from datetime import datetime, timedelta, timezone

from desflow import ConsoleEgress, SimulationContext


def setting(name, default):
    """An environment variable, or the default when it is not set."""
    return os.environ.get(name, default)


SIM_ID = setting("SIM_ID", "Shop")
app = SimulationContext(
    sim_id=SIM_ID,
    factor=float(setting("SIM_FACTOR", "0")),
    random_seed=42,
    # A day of history up to now, in Sydney time
    logical_start_time=datetime.now(timezone.utc) - timedelta(days=1),
    timezone=setting("SIM_TIMEZONE", "Australia/Sydney"),
    lag_interval="10 s",
    strict=False,
)
# --8<-- [start:log-level]
# What simulation.log_level sets in a blueprint
logging.getLogger("desflow").setLevel(os.environ.get("SIM_LOG_LEVEL", "info").upper())
# --8<-- [end:log-level]
app.add_resource("packers", current_cap=int(setting("PACKERS", "2")), max_cap=5)
app.add_service("packing", dist="constant", value=90)
app.add_arrival("orders", dist="exponential", mean=60, spawn="pack")


@app.task(service_id="packing", resource_id="packers")
def pack(task_id):
    return {"event_type": "order_packed"}


if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until=setting("RUN_FOR", "1 hour"))
