"""Queue limit: a waiting line with a limit, and conditions that read how many units are
held and how many orders wait.

A process also prints who holds the packer every 30 seconds.

Run it with: python queue_limit.py
"""

from desflow import ConsoleEgress, SimulationContext, Wait

app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
# --8<-- [start:limits]
# No capacity: one unit. At most 3 requests wait; a fourth is refused
app.add_resource("packers", queue_limit=3)
# No limit: every request is granted at once
app.add_resource("benches", current_cap=float("inf"))
# --8<-- [end:limits]
app.add_service("packing", dist="constant", value=1.5)
app.add_service("wrapping", dist="constant", value=1)
app.add_arrival("orders", dist="exponential", rate=0.7, spawn="pack_order")
app.add_arrival("gifts", dist="exponential", rate=0.2, spawn="pack_gift")
app.add_arrival("checks", dist="constant", value=20, spawn="close_up")


# --8<-- [start:conditions]
# Turn an order away when two are waiting already
@app.task(service_id="packing", resource_id="packers", balk="queue.packers >= 2")
def pack_order(task_id):
    return {"event_type": "order_packed"}


# Wait until nobody holds a packer
@app.task(wait=Wait(condition="users.packers < 1"))
def close_up(task_id):
    return {"event_type": "packers_idle"}


# --8<-- [end:conditions]


# No balk: a gift is refused only when three are waiting already
@app.task(service_id="packing", resource_id="packers", next="wrap_gift")
def pack_gift(task_id):
    return {"event_type": "gift_packed"}


@app.task(service_id="wrapping", resource_id="benches")
def wrap_gift(task_id):
    return {"event_type": "gift_wrapped"}


# --8<-- [start:look]
def look(context):
    """A process of the model: reads the packers every 30 seconds."""
    packers = context.get_resource("packers")
    while True:
        yield context.env.timeout(30)
        # The tasks holding a unit
        held = [request.proc.name for request in packers.users]
        print(packers.count, "held,", len(packers.queue), "waiting:", held)


app.add_process(look)
# --8<-- [end:look]

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="1 min")
