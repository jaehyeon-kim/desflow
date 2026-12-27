"""Speeds and working hours: three named packers with a speed of their own. One of them
starts work after a minute, and one goes home then.

Run it with: python speeds.py
"""

from desflow import ConsoleEgress, SimulationContext, Unit
from desflow.values import Template

# --8<-- [start:units]
app = SimulationContext(sim_id="Shop", factor=0, random_seed=7)
app.add_resource(
    "packers",
    units={
        "ana": Unit(speed=1.25),  # does 60 seconds of work in 48
        "ben": Unit(speed=0.8),
        "cy": Unit(on_duty=False),  # speed 1, and takes no work yet
    },
    choose="longest_idle",  # the default; in_order takes the first free one as written
)
# Cy starts work after a minute, and Ana goes home once she has ended her order
app.add_step(
    at="1 min",
    path="Shop.resources.packers.units.cy.on_duty",
    value=True,
)
app.add_step(
    at="1 min",
    path="Shop.resources.packers.units.ana.on_duty",
    value=False,
)
# --8<-- [end:units]
app.add_arrival("orders", gap=20, first_at=0, max_events=6, spawn="pack_order")

# Who served the order, and how fast
packed = Template(
    {
        "event_type": "order_packed",
        "packer": {"gen": "expr", "expr": "unit.name"},
        "speed": {"gen": "expr", "expr": "unit.speed"},
    },
    name="tasks.pack_order",
)


@app.task(resource_id="packers", service_time=60)
def pack_order(task_id):
    return packed


if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="10 min")
