"""The mean time that an order spends in the shop, from its arrival to its last task.

Run it with: desflow run time_in_system.py --until 1h --replications 10 --measure tasks.visit.wait_mean
"""

from desflow import SimulationContext, Wait

app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.with_stats("typical")
app.add_resource("packers", current_cap=2, max_cap=5)
app.add_service("packing", dist="gamma", shape=4, scale=0.75)
app.add_service("labelling", dist="constant", value=1)

# --8<-- [start:visit]
app.add_arrival("orders", dist="exponential", rate=0.6, spawn="visit")


# Starts the first task, and waits until the order has finished its last one
@app.task(wait=Wait(all={"done": Wait(task="pack_order")}))
def visit(task_id):
    return None  # publishes no record of its own


# --8<-- [end:visit]


@app.task(service_id="packing", resource_id="packers", next="label_order")
def pack_order(task_id):
    return {"event_type": "order_packed"}


@app.task(service_id="labelling")
def label_order(task_id):
    return {"event_type": "order_labelled"}
