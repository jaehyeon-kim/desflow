"""Task priority: express orders are packed before the regular orders that wait.

Run it with: python task_priority.py
"""

from desflow import ConsoleEgress, SimulationContext

# --8<-- [start:priority]
app = (
    SimulationContext(sim_id="Shop", factor=0, random_seed=42)
    .add_resource("packers", current_cap=1, max_cap=4, queue="priority")
    .add_service("packing", dist="constant", value=1.5)
    # An order every 2 s on average (rate 0.5), and an express order every 10 s
    .add_arrival(
        "orders",
        dist="exponential",
        rate=0.5,
        spawn="pack_order",
        attributes={"tier": 2},
    )
    .add_arrival(
        "express",
        dist="exponential",
        rate=0.1,
        spawn="pack_order",
        attributes={"tier": 1},
    )
)


# Each order's own priority, from its attributes, when it joins the queue;
# a number or an expression such as "attr.tier" works too
@app.task(
    service_id="packing",
    resource_id="packers",
    priority=lambda task_id, attributes: attributes["tier"],
)
def pack_order(task_id):
    return {"event_type": "order_packed"}


# --8<-- [end:priority]


if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="1 min")
