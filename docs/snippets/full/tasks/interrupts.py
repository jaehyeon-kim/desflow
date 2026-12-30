"""Interrupts: a gift that loses its packer to a rush order is packed by hand, and the
label printer jams at 10 seconds and is repaired.

Run it with: python interrupts.py
"""

from desflow import ConsoleEgress, Interrupt, SimulationContext
from desflow.values import Template

app = (
    SimulationContext(sim_id="Shop", factor=0, random_seed=42)
    .add_egress(ConsoleEgress(format="json"))
    .add_resource("packers", current_cap=1, max_cap=3, queue="priority", preempt=True)
    .add_service("packing", dist="constant", value=6)
    .add_service("labelling", dist="constant", value=4)
    .add_service("repairing", dist="constant", value=1)
    .add_arrival("gifts", dist="constant", value=25, spawn="pack_gift")
    # The rush order that comes at 28 s takes the packer from a gift
    .add_arrival("rush", dist="constant", value=28, spawn="rush_pack")
    .add_arrival("labels", dist="constant", value=8, spawn="print_label")
    # Interrupts every label being printed at 10 seconds
    .add_step(at=10, interrupt=Interrupt(task="print_label", cause="jam"))
)


# --8<-- [start:abandon]
@app.task(
    service_id="packing",
    resource_id="packers",
    priority=1,
    # A gift that loses its packer gives it up and is packed by hand instead
    on_interrupt="abandon",
    on_interrupt_next="pack_by_hand",
)
def pack_gift(task_id):
    return {"event_type": "gift_packed"}


@app.task(service_id="packing")
def pack_by_hand(task_id):
    return {"event_type": "packed_by_hand"}


# --8<-- [end:abandon]


# --8<-- [start:run]
@app.task(
    service_id="labelling",
    # After an interrupt, retool runs as a child flow of the same entity, and then
    # the label goes on with the time it had left
    on_interrupt="resume",
    on_interrupt_run="retool",
)
def print_label(task_id):
    return {"event_type": "label_printed"}


retooled = Template(
    {"event_type": "retooled", "left": {"gen": "expr", "expr": "cause.left"}},
    name="tasks.retool",
)


@app.task(service_id="repairing")
def retool(task_id):
    return retooled


# --8<-- [end:run]


@app.task(service_id="packing", resource_id="packers", priority=0)
def rush_pack(task_id):
    return {"event_type": "rush_packed"}


if __name__ == "__main__":
    app.run(until="1 min")
