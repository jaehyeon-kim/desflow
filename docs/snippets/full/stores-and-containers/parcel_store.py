"""A shelf that starts with two parcels from yesterday, and gives out express first,
builder API.

Run it with: python parcel_store.py
"""

from desflow import ConsoleEgress, SimulationContext, Transfer

# --8<-- [start:builder-store]
app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
# A courier takes the lowest priority value first; equal priorities leave in
# SimPy's heap order.
# Left from yesterday: (priority, item) pairs, held before the first put.
app.add_store(
    "parcels",
    current_cap=10,
    max_cap=10,
    priority=True,
    items=[(2, {"order": "standard-0"}), (1, {"order": "express-0"})],
)
# --8<-- [end:builder-store]
app.add_arrival(
    "orders", dist="constant", value=1, spawn="pack", attributes={"priority": 2}
)
app.add_arrival("couriers", dist="constant", value=2, spawn="collect")


# Each parcel's priority, read when it is put in the store
@app.task(put=Transfer(store="parcels", priority="attr.priority"))
def pack(task_id):
    return {"order": "standard", "number": task_id}


@app.task(get=Transfer(store="parcels"))
def collect(task_id, item):
    return {"event_type": "parcel_collected", "parcel": item}


if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until=5)
