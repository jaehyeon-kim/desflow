"""Hold a unit between steps: a task takes the picker with seize, and the next task gives
it back with release. A supervisor frees the picker from the rush orders that hold it.

Run it with: python seize_release.py
"""

from desflow import ConsoleEgress, Release, Request, SimulationContext
from desflow.values import generator

app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_resource("picker", current_cap=1, max_cap=1, queue="priority")
app.add_resource("bench", current_cap=1, max_cap=1)
app.add_service("picking", dist="constant", value=2)
app.add_service("packing", dist="constant", value=3)
app.add_arrival(
    "orders",
    dist="constant",
    value=4,
    spawn="pick",
    attributes={"rush": generator({"gen": "boolean", "p": 0.3})},
)
# A supervisor who walks by every 15 s
app.add_arrival("supervisor", dist="constant", value=15, spawn="clear")


# --8<-- [start:seize]
@app.task(
    service_id="picking",
    # Asks for the picker now, with priority 1 and without taking the unit from
    # another order, and keeps it across the next task
    seize=Request(resource="picker", priority=1, preempt=False),
    next="pack",
)
def pick(task_id):
    return {"event_type": "order_picked"}


# Gives the picker back when the packing ends
@app.task(service_id="packing", resource_id="bench", release="picker")
def pack(task_id):
    return {"event_type": "order_packed"}


# Frees the picker from every rush order that still holds it
@app.task(release=Release(resource="picker", task="pick", where="attr.rush"))
def clear(task_id):
    return {"event_type": "picker_cleared"}


# --8<-- [end:seize]


if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="40 s")
