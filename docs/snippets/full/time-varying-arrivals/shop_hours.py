"""A shop with opening hours: orders come from 09:00 to 17:00 on weekdays, and at no other
time. The builder form of shop_hours.yaml. Run it with: python shop_hours.py
"""

from datetime import datetime

from desflow import ConsoleEgress, SimulationContext

app = SimulationContext(
    sim_id="Shop",
    factor=0,
    random_seed=4,
    logical_start_time=datetime(2026, 3, 2),  # a Monday
)
app.add_resource("packers", current_cap=2)
app.add_arrival("orders", dist="exponential", mean="4 min", spawn="pack_order")


@app.task(resource_id="packers", service_time="6 min")
def pack_order(task_id):
    return {"event_type": "order_packed"}


# --8<-- [start:hours]
app.add_step(0, deactivate="orders")  # closed at midnight, when the run starts
app.add_step(daily="09:00", days="mon-fri", activate="orders")
app.add_step(daily="17:00", days="mon-fri", deactivate="orders")
# --8<-- [end:hours]

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="7 days")
