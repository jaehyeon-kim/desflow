"""The Performance page, builder API: a shop that packs each order and ships those above
20. Each order makes up to six records.
"""

from desflow import SimulationContext
from desflow.values import Template, generator

app = SimulationContext("Shop", factor=0, random_seed=42).with_stats("none")
app.add_resource("packers", current_cap=4, max_cap=9)
app.add_resource("shippers", current_cap=3, max_cap=9)
app.add_service("packing", dist="exponential", rate=0.33)
app.add_service("shipping", dist="exponential", rate=0.5)
app.add_arrival(
    "orders",
    dist="exponential",
    rate=1,
    attributes={"amount": generator({"gen": "uniform", "low": 5, "high": 200})},
    spawn="pack",
)

PACKED = Template(
    {"event_type": "packed", "weight": {"gen": "uniform", "low": 1, "high": 5}},
    name="tasks.pack",
)


def after_packing(entity):
    return "ship" if entity.attributes["amount"] > 20 else "leave"


@app.task(resource_id="packers", service_id="packing", next=after_packing)
def pack(task_id):
    return PACKED


@app.task(resource_id="shippers", service_id="shipping")
def ship(task_id, entity):
    return {"event_type": "shipped", "amount": entity.attributes["amount"]}


@app.task()
def leave(task_id):
    return {"event_type": "collected"}


if __name__ == "__main__":
    app.run(until=3600)
