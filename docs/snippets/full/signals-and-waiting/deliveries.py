"""Wait for Work That Already Runs: each packed order starts two deliveries, waits for the
label of its box, and is closed when both deliveries have ended.

Run it with: python deliveries.py
"""

from desflow import ConsoleEgress, Running, SimulationContext, Spawn, Wait
from desflow.values import Template

app = (
    SimulationContext(sim_id="Shop", factor=0, random_seed=42)
    .add_egress(ConsoleEgress(format="json"))
    .add_resource("vans", current_cap=1, max_cap=1)
    .add_service("packing", dist="constant", value=3)
    .add_service("driving", dist="constant", value=20)
    # An order every 60 s
    .add_arrival("orders", dist="constant", value=60, spawn="pack")
)


@app.task(
    service_id="packing",
    # --8<-- [start:spawn]
    # Two deliveries start for each packed order
    spawn=Spawn(task="deliver", count=2),
    # --8<-- [end:spawn]
    next="sort",
)
def pack(task_id):
    return {"event_type": "packed"}


@app.task(service_id="driving", resource_id="vans")
def deliver(task_id):
    return {"event_type": "delivered"}


# --8<-- [start:child]
@app.task(
    # Start a child flow of label_box for this entity, with the box number as arg.box
    wait=Wait(
        any={
            "child": Wait(task="label_box", args={"box": 7}),
            "limit": Wait(timeout=30),
        }
    ),
    next="close",
)
def sort(task_id):
    return {"event_type": "sorted"}


# --8<-- [end:child]


labelled = Template(
    {"event_type": "box_labelled", "box": {"gen": "expr", "expr": "arg.box"}},
    name="tasks.label_box",
)


@app.task(service_id="packing")
def label_box(task_id):
    return labelled


# --8<-- [start:running]
@app.task(
    # Wait until every flow of the deliver task has ended, unless it has left with
    # the van
    wait=Wait(
        running=Running(
            task="deliver",
            where="process.target != 'service'",
            whole_flow=True,
        )
    ),
)
def close(task_id):
    return {"event_type": "closed"}


# --8<-- [end:running]

if __name__ == "__main__":
    app.run(until="5 min")
