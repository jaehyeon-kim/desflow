"""A shop whose values are changed by functions while it runs, builder API.

Run it with: python changes_from_code.py
"""

import logging

from desflow import ConsoleEgress, ParamRejected, SimulationContext, Transfer

app = SimulationContext(sim_id="Shop", factor=0, random_seed=1)
app.add_resource("packers", current_cap=1, max_cap=3)
# The boxes on the shelf
app.add_container("stock", current_cap=100, max_cap=100, level=40)
app.add_service("packing", dist="normal", mean=4.0, std=1.0)
app.add_variable("conveyor_speed", 1.5)
# An order every 5 s on average (rate 0.2)
app.add_arrival("orders", dist="exponential", rate=0.2, spawn="pack_order")
# --8<-- [start:stats]
# The packers' capacity, in use, queue and utilization every 10 seconds
app.with_stats("minimal", interval=10.0)
# --8<-- [end:stats]


@app.task(
    service_id="packing",
    resource_id="packers",
    # Each order takes one box
    get=Transfer(container="stock", amount=1),
)
def pack_order(task_id):
    return {"event_type": "order_packed"}


# --8<-- [start:update]
def second_packer(context):
    """A second packer starts after 30 seconds."""
    yield context.env.timeout(30)
    context.env.registry.update("Shop.resources.packers.current_cap", 2)


app.add_process(second_packer)
# --8<-- [end:update]


# --8<-- [start:change]
def send_home(context):
    """One packer leaves after a minute; a value that is not allowed is reported."""
    yield context.env.timeout(60)
    registry = context.env.registry
    change = registry.change(
        "Shop.resources.packers.current_cap", 1, reason="one packer is ill"
    )
    print(change.old, change.new, change.changed)  # 2 1 True
    try:
        registry.change("Shop.service.packing.std", -1.0)
    except ParamRejected as exc:
        print(exc.reason)


app.add_process(send_home)
# --8<-- [end:change]


# --8<-- [start:wait]
def watch_speed(context):
    """Prints the conveyor speed every time it changes."""
    speed = context.env.registry.get("Shop.variables.conveyor_speed")
    while True:
        yield speed.wait_for_change()
        print(f"t={context.env.now}: conveyor speed is now {speed.value}")


app.add_process(watch_speed)
# --8<-- [end:wait]

app.add_step(90, "Shop.variables.conveyor_speed", 2.0)

if __name__ == "__main__":
    # The records go to the log, which Python shows only when it is set up
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    app.add_egress(ConsoleEgress())
    # --8<-- [start:compile]
    print(app.compile_parameters())
    # --8<-- [end:compile]
    # --8<-- [start:paths]
    print(app.registry_paths())
    # --8<-- [end:paths]
    # --8<-- [start:on_change]
    changes: list = []
    app.on_change.append(changes.append)  # called with every accepted change
    app.run(until=120)
    for change in changes:
        print(change.path, change.old, change.new, change.source)
    # --8<-- [end:on_change]
