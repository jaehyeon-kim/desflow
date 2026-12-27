"""Working hours, builder API: two packers on weekdays, one on Saturday morning.

Orders arrive day and night, and wait until the packers come.
Run it with: python opening_hours.py
"""

from datetime import datetime

from desflow import ConsoleEgress, SimulationContext

# --8<-- [start:daily]
PACKERS = "Shop.resources.packers.current_cap"
week = SimulationContext(
    sim_id="Shop",
    factor=0,
    random_seed=4,
    logical_start_time=datetime(2026, 3, 2),  # a Monday
    timezone="Australia/Sydney",
)
week.add_resource("packers", current_cap=0, max_cap=2)
week.add_step(daily="09:00", days="mon-fri", path=PACKERS, value=2)
week.add_step(daily="17:00", days="mon-fri", path=PACKERS, value=0)
week.add_step(daily="09:00", days=["sat"], path=PACKERS, value=1)
week.add_step(daily="12:00", days=["sat"], path=PACKERS, value=0)
# --8<-- [end:daily]
week.add_arrival("orders", dist="exponential", mean="30 min", spawn="pack_order")


@week.task(resource_id="packers", service_time="10 min")
def pack_order(task_id):
    return {"event_type": "order_packed"}


if __name__ == "__main__":
    week.add_egress(ConsoleEgress(format="json"))
    week.run(until="14 days")
