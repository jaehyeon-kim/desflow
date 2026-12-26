"""task_endings.yaml in the builder: what a task does when it ends or fails.

tests/docs checks that it publishes the same records as the blueprint.
"""

from desflow import ConsoleEgress, Fire, Interrupt, On, SimulationContext, Spawn

app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_egress(ConsoleEgress())
app.add_resource("packers", current_cap=1, max_cap=1, queue="priority", preempt=True)
app.add_service("checking", "constant", value=1)
app.add_service("packing", "constant", value=4)
app.add_arrival("orders", "constant", value=3, spawn="check")
app.add_arrival("rush", "constant", value=10, spawn="rush_pack")
app.add_arrival("closer", "constant", value=50, spawn="close")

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


@app.task(
    service_id="checking",
    fail="t > 30",
    fail_reason="after the cut-off",
    next="pack",
)
def check(task_id):
    return {"event_type": "checked"}


@app.task(
    service_id="packing",
    resource_id="packers",
    priority=1,
    on_interrupt="abandon",
    on_interrupt_next="pack_by_hand",
)
def pack(task_id):
    return {"event_type": "packed"}


@app.task(service_id="packing")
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


if __name__ == "__main__":
    app.run(until=60, on_unhandled_failure="continue")
