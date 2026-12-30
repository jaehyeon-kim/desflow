"""Boxes in a container and packed parcels in a store, builder API: each order takes two
boxes, and couriers collect the parcels.

Run it with: python stores_containers.py
"""

from desflow import ConsoleEgress, SimulationContext, Transfer

app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_resource("packers", current_cap=2, max_cap=4)
app.add_service("packing", dist="constant", value=3)
app.add_service("collecting", dist="constant", value=1)
# An order every 2 seconds on average, and a courier every 4 seconds
app.add_arrival("orders", dist="exponential", rate=0.5, spawn="take_order")
app.add_arrival("couriers", dist="constant", value=4, spawn="collect")
# capacity, level, getters_waiting and putters_waiting every 10 seconds
app.with_stats("minimal")
# --8<-- [start:builder-container]
# An amount: room for 100 boxes, 20 when the run starts
app.add_container("stock", current_cap=100, max_cap=100, level=20)
# --8<-- [end:builder-container]
# --8<-- [start:builder-store]
# Items: room for 5 parcels, empty when the run starts
app.add_store("parcels", current_cap=5, max_cap=10)
# --8<-- [end:builder-store]


@app.task(next="pack_order")
def take_order(task_id: int):
    """Takes no time; its payload says how many boxes the order needs."""
    return {"boxes": 2}


# --8<-- [start:builder-take]
# Takes the boxes the previous task's payload names, once it has a packer.
# The amount is a number, or a function of the task id and the previous task's
# payload. An expression as in YAML, "payload.boxes", works too.
@app.task(
    service_id="packing",
    resource_id="packers",
    get=Transfer(container="stock", amount=lambda task_id, payload: payload["boxes"]),
    put=Transfer(store="parcels"),  # adds the finished payload as an item
)
def pack_order(task_id: int):
    return {"event_type": "order_packed"}


# Takes the oldest parcel, waiting while the store is empty; `item` is that parcel
@app.task(service_id="collecting", get=Transfer(store="parcels"))
def collect(task_id: int, item):
    return {"event_type": "parcel_collected", "parcel": item}


# --8<-- [end:builder-take]


# --8<-- [start:builder-level]
def stock_count(context: SimulationContext):
    """A stock count at 30 seconds: the level path sets what the container holds."""
    yield context.env.timeout(30)
    context.env.registry.update("Shop.containers.stock.level", 50)


app.add_process(stock_count)
# --8<-- [end:builder-level]


if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="1 min")
