"""A shop with a scripted experiment, builder API: a second packer comes and goes.

Run it with: python scenario.py
"""

from desflow import ConsoleEgress, SimulationContext

app = SimulationContext(sim_id="Shop", factor=0, random_seed=1)
app.add_resource("packers", current_cap=1, max_cap=3)
app.add_service("packing", dist="normal", mean=4, std=1)
# An order every 5 s on average (rate 0.2), 2.5 s from 1 min
app.add_arrival("orders", dist="exponential", rate=0.2, spawn="pack_order")
# The packers' capacity and queue every 10 seconds, to see each change land
app.with_stats("minimal")

# --8<-- [start:steps]
app.add_step(at=30, path="Shop.resources.packers.current_cap", value=2)
app.add_step(at="1 min", path="Shop.arrival.orders.rate", value=0.4)
app.add_step(at="2 min", path="Shop.resources.packers.current_cap", value=1)
# --8<-- [end:steps]


@app.task(service_id="packing", resource_id="packers")
def pack_order(task_id):
    return {"event_type": "order_packed"}


if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="3 min")
