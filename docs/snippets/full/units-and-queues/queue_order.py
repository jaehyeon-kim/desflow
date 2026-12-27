"""Queue order: the packers serve express orders first, and the bench where each order is
checked serves the newest one first.

Run it with: python queue_order.py
"""

from desflow import ConsoleEgress, SimulationContext

# --8<-- [start:declare]
app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
# fifo (the default), lifo or priority
app.add_resource("packers", current_cap=1, max_cap=4, queue="priority")
# --8<-- [end:declare]
# --8<-- [start:queue]
# The newest order is served first
app.add_resource("benches", current_cap=1, queue="lifo")
# --8<-- [end:queue]
app.add_service("packing", dist="constant", value=1.5)
app.add_service("checking", dist="constant", value=2)
app.add_arrival(
    "orders", dist="exponential", rate=0.4, spawn="pack_order", attributes={"tier": 2}
)
app.add_arrival(
    "express", dist="exponential", rate=0.1, spawn="pack_order", attributes={"tier": 1}
)


@app.task(
    service_id="packing",
    resource_id="packers",
    priority="attr.tier",
    next="check_order",
)
def pack_order(task_id):
    return {"event_type": "order_packed"}


@app.task(service_id="checking", resource_id="benches")
def check_order(task_id):
    return {"event_type": "order_checked"}


if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="1 min")
