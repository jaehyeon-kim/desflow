"""Workers with skills: an order waits for a packer who can pack it, while the ones behind
it in the queue go on.

Run it with: python skills.py
"""

from desflow import ConsoleEgress, SimulationContext, Unit
from desflow.values import Template, generator

# Which kind the order was, and who packed it
packed = Template(
    {
        "event_type": "order_packed",
        "kind": {"gen": "attr", "name": "kind"},
        "packer": {"gen": "expr", "expr": "unit.name"},
    },
    name="tasks.pack_order",
)

# --8<-- [start:skills]
app = SimulationContext(sim_id="Shop", factor=0, random_seed=4)
app.add_resource(
    "packers",
    units={
        "ana": Unit(skills=["standard", "fragile"]),
        "ben": Unit(skills=["standard"]),
        "cy": Unit(),  # no skills written: does everything
    },
    choose="fewest_skills",
)


@app.task(resource_id="packers", skill="attr.kind", service_time=60)
def pack_order(task_id):
    return packed


# --8<-- [end:skills]
app.add_arrival(
    "orders",
    gap=10,
    first_at=0,
    max_events=6,
    spawn="pack_order",
    attributes={
        "kind": generator({"gen": "one_of", "choices": ["standard", "fragile"]})
    },
)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="10 min")
