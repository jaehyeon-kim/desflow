"""A Task: orders are packed and labelled, and returns are logged.

Run it with: python pack_orders.py
"""

from desflow import ConsoleEgress, SimulationContext
from desflow.values import Template

app = (
    SimulationContext(sim_id="Shop", factor=0, random_seed=1)
    .add_resource("packers", current_cap=1, max_cap=3)
    .add_service("packing", dist="normal", mean=4, std=1)
    .add_service("labelling", dist="constant", value=2)
    .add_egress(ConsoleEgress(format="json"))
)


# --8<-- [start:task]
@app.task(service_id="packing", resource_id="packers", next="print_label")
def pack_order(task_id: int):
    # Runs when the order gets a packer, before the packing time.
    # The returned dict is the finished event's value.
    return {"event_type": "order_packed"}


@app.task()  # no service and no resource: publishes at once
def return_logged(task_id: int):
    return {"event_type": "return_logged"}


# --8<-- [end:task]


# --8<-- [start:timed-step]
@app.task(service_id="labelling")  # a service and no resource: starts at once
def print_label(task_id: int):
    return {"event_type": "label_printed"}


# --8<-- [end:timed-step]


# --8<-- [start:payload-mapping]
# A payload with generated fields: nine orders in ten are standard, one is express
delivery = Template(
    {
        "event_type": "order_packed",
        "delivery": {"gen": "weighted", "options": {"standard": 0.9, "express": 0.1}},
    },
    name="tasks.pack_with_delivery",
)


@app.task(service_id="packing", resource_id="packers")
def pack_with_delivery(task_id: int):
    return delivery


# --8<-- [end:payload-mapping]


# --8<-- [start:arrival]
# Each arrival starts one pack_order
# An order every 5 s on average (rate 0.2)
app.add_arrival("orders", dist="exponential", rate=0.2, spawn="pack_order")
# --8<-- [end:arrival]


# --8<-- [start:arrival-loop]
# A return every 10 s on average (rate 0.1)
app.add_arrival("returns", dist="exponential", rate=0.1)


@app.arrival_loop("returns")
def returns(context: SimulationContext):
    while True:
        # Draws the next gap, waits for it, and returns the new entity, keyed returns-1, ...
        parcel = yield context.wait_for_arrival("returns")
        task_id = context.next_instance("return_logged")  # the task's one counter
        context.spawn(return_logged(task_id, entity=parcel))  # the loop goes on at once


# --8<-- [end:arrival-loop]


# An order with a delivery every 30 s
app.add_arrival("deliveries", dist="constant", value=30, spawn="pack_with_delivery")

if __name__ == "__main__":
    app.run(until="3 min")
