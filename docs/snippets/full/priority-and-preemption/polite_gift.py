"""Preemption: a gift goes to the front of the line, but never takes the packer from a
regular order.

Run it with: python polite_gift.py
"""

from desflow import ConsoleEgress, SimulationContext

app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_resource("packers", current_cap=1, queue="priority", preempt=True)
app.add_service("packing", dist="constant", value=4)
app.add_arrival("orders", dist="constant", value=3, spawn="pack_order")
app.add_arrival("gifts", dist="constant", value=10, spawn="pack_gift")


@app.task(service_id="packing", resource_id="packers", priority=1)
def pack_order(task_id):
    return {"event_type": "order_packed"}


# --8<-- [start:no-preempt]
# Served before any regular order that waits, but waits for the packer to be free
@app.task(service_id="packing", resource_id="packers", priority=0, preempt=False)
def pack_gift(task_id):
    return {"event_type": "gift_packed"}


# --8<-- [end:no-preempt]


if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="1 min")
