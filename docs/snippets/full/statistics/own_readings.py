"""Readings of your own as expressions, and a reading at each change of a resource.

Run it with: python own_readings.py
"""

from desflow import ConsoleEgress, SimulationContext

app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_resource("packers", current_cap=2, max_cap=5)
app.add_service("packing", dist="gamma", shape=4, scale=0.75)
# An order every 1.67 s on average (rate 0.6)
app.add_arrival("orders", dist="exponential", rate=0.6, spawn="pack_order")


@app.task(service_id="packing", resource_id="packers")
def pack_order(task_id):
    return {"event_type": "order_packed"}


# --8<-- [start:on-change]
# The readings of level minimal, and one more set after each request and release
app.with_stats("minimal", on_change=True)
# --8<-- [end:on-change]
# --8<-- [start:readings]
# Readings of your own: two expressions, evaluated every 30 seconds
app.add_readings(
    30,
    {
        "waiting_per_packer": "queue.packers / max(registry['Shop.resources.packers.current_cap'], 1)",
        "arrival_rate": "registry['Shop.arrival.orders.rate']",
    },
)
# --8<-- [end:readings]

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="2 min")
