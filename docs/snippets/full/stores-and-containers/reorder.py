"""Stock that is ordered again when it runs low, builder API: 80 boxes come 5 hours after
the level falls to 20.

Run it with: python reorder.py
"""

from desflow import ConsoleEgress, SimulationContext, Transfer, Wait

app = SimulationContext(sim_id="Shop", factor=0, random_seed=1)
app.add_arrival("orders", dist="exponential", mean="10 min", spawn="pack_order")
# One, which watches for the whole run
app.add_initial_arrival("keeper", 1, spawn="watch_stock")
# --8<-- [start:reorder]
app.add_container("boxes", current_cap=200, max_cap=200, level=60)


@app.task(service_time="5 min", get=Transfer(container="boxes", amount=1))
def pack_order(task_id):
    return {"event_type": "order_packed"}


@app.task(wait=Wait(condition="level.boxes <= 20"), next="delivery")
def watch_stock(task_id):
    return {"event_type": "boxes_ordered"}


@app.task(
    service_time="5 h",
    put=Transfer(container="boxes", amount=80),
    next="watch_stock",
)
def delivery(task_id):
    return {"event_type": "boxes_delivered"}


# --8<-- [end:reorder]

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="3 days")
