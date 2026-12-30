"""Do Something When a Task Ends: the shop closes at 40 seconds. That stops the work that
still runs, changes how often orders come, and tells the couriers.

Run it with: python closing_time.py
"""

from desflow import (
    ConsoleEgress,
    Fire,
    Interrupt,
    On,
    SimulationContext,
    Spawn,
    Wait,
)

app = (
    SimulationContext(sim_id="Shop", factor=0, random_seed=42)
    .add_egress(ConsoleEgress(format="json"))
    .add_resource("packers", current_cap=1, max_cap=1, queue="priority", preempt=True)
    .add_service("checking", dist="constant", value=2)
    .add_service("packing", dist="constant", value=2.5)
    .add_arrival("orders", dist="constant", value=3, spawn="check")
    # One rush order, which takes the packer from another order
    .add_arrival("rush", dist="constant", value=39, max_events=1, spawn="rush_pack")
    .add_arrival("closer", dist="constant", value=40, max_events=1, spawn="close")
    .add_initial_arrival("couriers", 1, spawn="hear_last_call")
)

# --8<-- [start:urgent]
app.add_signal(
    "closing",
    once=True,
    # Tell the couriers before anything else that happens at closing time
    on=[On(fire=Fire(signal="last_call", urgent=True))],
)
app.add_signal("last_call", once=True)
# --8<-- [end:urgent]
app.add_signal("reminder", once=True)


@app.task(service_id="checking", on_interrupt="abandon", next="pack")
def check(task_id):
    return {"event_type": "checked"}


# An order that loses its packer to a rush order is packed by hand instead
@app.task(
    service_id="packing",
    resource_id="packers",
    priority=1,
    on_interrupt="abandon",
    on_interrupt_next="pack_by_hand",
)
def pack(task_id):
    return {"event_type": "packed"}


@app.task(service_id="packing", on_interrupt="abandon")
def pack_by_hand(task_id):
    return {"event_type": "packed_by_hand"}


@app.task(service_id="packing", resource_id="packers", priority=0)
def rush_pack(task_id):
    return {"event_type": "rush_packed"}


# --8<-- [start:close]
@app.task(
    signal="closing",
    # When the shop closes: stop each order still being checked, and start a sweep
    # 2 seconds later
    interrupt=Interrupt(
        task="check",
        where="process.target == 'service'",
        cause="closing",
    ),
    spawn=Spawn(task="sweep", after=2),
    # However the task ends: stop the packing by hand, make the orders come every
    # 6 seconds, and remind the couriers 5 seconds later
    on=[
        On(interrupt=Interrupt(task="pack_by_hand", cause="closing")),
        On(path="Shop.arrival.orders.value", value=6),
        On(fire=Fire(signal="reminder", value="last parcels", after=5)),
    ],
)
def close(task_id):
    return {"event_type": "closed"}


# --8<-- [end:close]


@app.task()
def sweep(task_id):
    return {"event_type": "swept"}


# The couriers hear the last call, and then the reminder
@app.task(wait=Wait(signal="last_call"), next="hear_reminder")
def hear_last_call(task_id):
    return {"event_type": "last_call_heard"}


@app.task(wait=Wait(signal="reminder"))
def hear_reminder(task_id, wait):
    return {"event_type": "reminded", "about": wait["reminder"]["value"]}


if __name__ == "__main__":
    app.run(until="1 min")
