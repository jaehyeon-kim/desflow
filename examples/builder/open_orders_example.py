"""Open orders: when the orders that are in the shop now will be approved, builder API.

The run starts with four orders. Ana and Ben have begun one each, and two wait for the
next free clerk. Ana works faster than Ben, and Cy starts work after 25 minutes. New
orders arrive meanwhile. Each approval says which clerk gave it.

Needs no containers. Runs unpaced and ends after one simulation hour.
"""

import logging

from desflow import ConsoleEgress, SimulationContext, Unit
from desflow.values import Template

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%H:%M:%S",
)

app = (
    SimulationContext(sim_id="Shop", factor=0, random_seed=42)
    .add_egress(ConsoleEgress())
    .add_arrival("orders", dist="exponential", rate=0.002, spawn="approve")
)

# --8<-- [start:open]
app.add_resource(
    "clerks",
    units={
        "ana": Unit(speed=1.25),  # does 10 minutes of work in 8
        "ben": Unit(speed=0.8),
        "cy": Unit(on_duty=False),
    },
)
app.add_start_state(
    [
        {"key": "open-1", "task": "approve", "in_service": "2 min", "unit": "ana"},
        {"key": "open-2", "task": "approve", "in_service": "4 min", "unit": "ben"},
        {"key": "open-3", "task": "approve", "waiting": "20 min"},
        {"key": "open-4", "task": "approve", "waiting": "5 min"},
    ]
)
# Cy starts work
app.add_scenario(
    [{"at": "25 min", "path": "Shop.resources.clerks.units.cy.on_duty", "value": True}]
)


approved = Template(
    {"event_type": "order_approved", "clerk": {"gen": "expr", "expr": "unit.name"}},
    name="tasks.approve",
)


@app.task(resource_id="clerks", service_time="10 min")
def approve(task_id):
    """Approves one order."""
    return approved


# --8<-- [end:open]
def run():
    """Runs one simulation hour."""
    app.run(until="1 hour")


if __name__ == "__main__":
    run()
