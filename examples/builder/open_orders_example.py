"""Open orders: when the orders that are in the shop now will be packed, builder API.

The run starts with four orders. Ana and Ben have begun one each, and two wait for the
next free packer. Ana works faster than Ben, and Cy starts work after 25 minutes. New
orders arrive meanwhile. Each record says which packer it was.

Needs no containers. Runs unpaced and ends after one simulation hour.
"""

import logging

from desflow import ConsoleEgress, SimulationContext, StartEntity, Unit
from desflow.values import Template

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%H:%M:%S",
)

app = (
    SimulationContext(sim_id="Shop", factor=0, random_seed=42)
    .add_egress(ConsoleEgress())
    .add_arrival("orders", dist="exponential", rate=0.002, spawn="pack_order")
)

# --8<-- [start:open]
app.add_resource(
    "packers",
    units={
        "ana": Unit(speed=1.25),  # does 10 minutes of work in 8
        "ben": Unit(speed=0.8),
        "cy": Unit(on_duty=False),
    },
)
app.add_start_state(
    [
        StartEntity(key="open-1", task="pack_order", in_service="2 min", unit="ana"),
        StartEntity(key="open-2", task="pack_order", in_service="4 min", unit="ben"),
        StartEntity(key="open-3", task="pack_order", waiting="20 min"),
        StartEntity(key="open-4", task="pack_order", waiting="5 min"),
    ]
)
# Cy starts work
app.add_step(at="25 min", path="Shop.resources.packers.units.cy.on_duty", value=True)


packed = Template(
    {"event_type": "order_packed", "packer": {"gen": "expr", "expr": "unit.name"}},
    name="tasks.pack_order",
)


@app.task(resource_id="packers", service_time="10 min")
def pack_order(task_id):
    """Packs one order."""
    return packed


# --8<-- [end:open]
def run():
    """Runs one simulation hour."""
    app.run(until="1 hour")


if __name__ == "__main__":
    run()
