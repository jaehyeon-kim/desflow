"""The date, the time zone and the speed of a run: a shop whose orders are packed for an
hour of simulated time. Run it with: python clocks.py
"""

import os
from datetime import datetime, timedelta, timezone

from desflow import ConsoleEgress, SimulationContext

app = SimulationContext(
    sim_id="Shop",
    random_seed=42,
    # --8<-- [start:logical-start]
    # A week ago
    logical_start_time=datetime.now(timezone.utc) - timedelta(days=7),
    # --8<-- [end:logical-start]
    # --8<-- [start:timezone]
    # Timestamps in Sydney time, with its offset; UTC by default
    timezone="Australia/Sydney",
    # --8<-- [end:timezone]
    # --8<-- [start:factor]
    # Real seconds that a simulated second takes; 0 is as fast as the computer can
    factor=float(os.environ.get("SIM_FACTOR", 0)),
    # --8<-- [end:factor]
    # --8<-- [start:lag]
    # How far the run is behind the real clock, every 10 simulated seconds
    lag_interval="10 s",
    # --8<-- [end:lag]
    # --8<-- [start:strict]
    # True by default for a paced run; False lets it go on when it falls behind
    strict=False,
    # --8<-- [end:strict]
)
app.add_resource("packers", current_cap=1)
app.add_arrival("orders", dist="exponential", mean="5 min", spawn="pack_order")


@app.task(resource_id="packers", service_time="4 min")
def pack_order(task_id):
    return {"event_type": "order_packed"}


if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="1 hour")
