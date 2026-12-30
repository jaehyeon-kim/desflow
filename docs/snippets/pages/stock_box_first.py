"""stock_box_first.yaml in the builder: an order takes its box before its packer.

tests/docs checks that it publishes the same records as the blueprint.
"""

from desflow import ConsoleEgress, SimulationContext, Transfer

app = (
    SimulationContext(sim_id="Shop", factor=0, random_seed=42)
    .add_egress(ConsoleEgress())
    .with_stats("typical")
    .add_resource("packers", current_cap=1, max_cap=4)
    .add_service("packing", dist="constant", value=1.5)
    .add_container("stock", current_cap=200, max_cap=200, level=50)
    .add_arrival("orders", dist="exponential", rate=0.5, spawn="take_box")
    .add_arrival("deliveries", dist="constant", value=100, spawn="restock")
)


# --8<-- [start:box-first]
# One box per order, taken before the packer; waits while stock is 0
@app.task(get=Transfer(container="stock", amount=1), next="pack_order")
def take_box(task_id):
    return {"event_type": "box_taken"}


@app.task(service_id="packing", resource_id="packers")
def pack_order(task_id):
    return {"event_type": "order_packed"}


# --8<-- [end:box-first]


@app.task(put=Transfer(container="stock", amount=60))
def restock(task_id):
    return {"event_type": "stock_delivered"}


if __name__ == "__main__":
    app.run(until=3600)
