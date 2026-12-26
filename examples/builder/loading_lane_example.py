"""Loading lane: a lane of your own type, a bin that fills up and a put that is not waited for, builder API.

Carts of parcels wait in a narrow lane, which holds two. The lane is a store of your own
type (`Lane`) that gives back the newest cart first. A crew loads one cart into the van
every 7 seconds. A supplier pours filler into a bin and leaves without waiting; the bin
holds 100, so the third refill waits for room that never comes. A helper waits until a
cart is held outside the full lane (`putters.lane >= 1`) and then opens a second lane.

Needs no Docker service. Runs unpaced and ends after 40 simulation seconds.
"""

import logging

from desflow import ConsoleEgress, SimulationContext, StoreBase, Transfer, Wait

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%H:%M:%S",
)


# --8<-- [start:lane]
class Lane(StoreBase):
    """A store that gives back the newest item, like carts standing nose to tail."""

    def _do_get(self, event):
        if self.items:
            event.succeed(self.items.pop())


app = (
    SimulationContext(sim_id="Shop", factor=0, random_seed=42)
    .add_egress(ConsoleEgress())
    # A lane of your own type; it holds two carts
    .add_store("lane", current_cap=2, max_cap=2, type=Lane)
    # A bin of 100: two refills fill 80 of it, so the third put waits for room
    .add_container("filler", current_cap=100, max_cap=100)
    .add_arrival(
        "express_carts", dist="constant", value=3, attributes={"kind": "express"}
    )
    .add_arrival(
        "standard_carts", dist="constant", value=5, attributes={"kind": "standard"}
    )
    .add_arrival("crew", dist="constant", value=7)
    .add_arrival("suppliers", dist="constant", value=4)
    .add_arrival("helpers", dist="constant", value=15)
)


# The cart waits outside while the lane is full
@app.task(put=Transfer(store="lane"))
def park(task_id, context, entity):
    return {"event_type": "cart_parked", "kind": entity.attributes["kind"]}


# The newest cart in the lane, because of the lane's type
@app.task(get=Transfer(store="lane"))
def load(task_id, context, item):
    return {"event_type": "cart_loaded", "cart": item}


# The supplier starts to pour and leaves, without waiting for the put
@app.task(put=Transfer(container="filler", amount=40, wait=False))
def refill(task_id, context, entity):
    return {"event_type": "refill_started"}


# Waits until a cart is held outside the full lane
@app.task(wait=Wait(condition="putters.lane >= 1"))
def call_help(task_id, context, entity):
    return {"event_type": "second_lane_opened"}


# --8<-- [end:lane]
def spawn_loop(arrival, task, name):
    """Spawns `task` for every arrival of `arrival`."""

    def loop(context):
        while True:
            entity = yield context.wait_for_arrival(arrival)
            context.spawn(task(context.next_instance(name), context, entity=entity))

    return loop


for _arrival in ("express_carts", "standard_carts"):
    app.arrival_loop(_arrival)(spawn_loop(_arrival, park, "park"))
app.arrival_loop("crew")(spawn_loop("crew", load, "load"))
app.arrival_loop("suppliers")(spawn_loop("suppliers", refill, "refill"))
app.arrival_loop("helpers")(spawn_loop("helpers", call_help, "call_help"))


def run():
    """Runs 40 simulation seconds."""
    app.run(until=40)


if __name__ == "__main__":
    run()
