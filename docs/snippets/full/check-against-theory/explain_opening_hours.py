"""A shop with opening hours, whose load desflow explain gives between scenario steps.

The builder form of explain_opening_hours.yaml. Read it with:
desflow explain explain_opening_hours.py
"""

from desflow import SimulationContext, Wait

app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_resource("packers", current_cap=0, max_cap=2)
app.add_resource("printer", current_cap=1)
app.add_service("packing", dist="exponential", mean="6 min")
app.add_service("invoicing", dist="exponential", mean="3 min")

# --8<-- [start:model]
# Closed until the scenario opens it
app.add_arrival(
    "orders",
    dist="exponential",
    mean="5 min",
    spawn="order",
    active=False,
    off_mode="restart",
)


# Goes on when the two child flows have both ended
@app.task(wait=Wait(all={"goods": Wait(task="pack"), "invoice": Wait(task="invoice")}))
def order(task_id):
    return {"event_type": "order_left"}


@app.task(service_id="packing", resource_id="packers")
def pack(task_id):
    return {"event_type": "packed"}


@app.task(service_id="invoicing", resource_id="printer")
def invoice(task_id):
    return {"event_type": "invoiced"}


PACKERS = "Shop.resources.packers.current_cap"
app.add_step("9 h", activate="orders")
app.add_step("9 h", path=PACKERS, value=1)
app.add_step("12 h", path=PACKERS, value=2)
app.add_step("14 h", path=PACKERS, value=1)
app.add_step("17 h", deactivate="orders")
app.add_step("17 h", path=PACKERS, value=0)
# --8<-- [end:model]
