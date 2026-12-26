"""The builder code of the Change Values While It Runs page: a shop whose values are
changed by functions while it runs, and the same follow-up on a blueprint's context.
"""

from desflow import (
    ConsoleEgress,
    DynamicRealtimeEnvironment,
    ParamRejected,
    SimulationContext,
)

app = (
    SimulationContext(sim_id="Shop", factor=0, random_seed=1)
    .add_egress(ConsoleEgress())
    .add_resource("packers", current_cap=1, max_cap=3)
    .add_service("packing", dist="normal", mean=4.0, std=1.0)
    .add_variable("conveyor_speed", 1.5)
    .add_arrival("orders", dist="exponential", rate=0.2, spawn="pack_order")
)


@app.task(service_id="packing", resource_id="packers")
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

# --8<-- [start:on_change]
changes: list = []
app.on_change.append(changes.append)  # called with every accepted change
app.run(until=120)
for change in changes:
    print(change.path, change.old, change.new, change.source)
# --8<-- [end:on_change]
assert [(c.path, c.new) for c in changes] == [
    ("Shop.resources.packers.current_cap", 2),
    ("Shop.resources.packers.current_cap", 1),
    ("Shop.variables.conveyor_speed", 2.0),
]

app = SimulationContext(sim_id="Shop", factor=0)
app.add_variable("prices", {"small": 3.5, "medium": 2.0, "large": 4.0})
# --8<-- [start:key]
app.add_step("1 min", "Shop.variables.prices", 2.5, key="medium")  # one entry
app.add_step("2 min", "Shop.variables.prices", key="large")  # removes the entry
# --8<-- [end:key]
app.run(until=180)
assert app.env.registry.get("Shop.variables.prices").value == {
    "small": 3.5,
    "medium": 2.5,
}

env = DynamicRealtimeEnvironment(factor=0)
# --8<-- [start:stats-low-level]
# The packers' capacity, in use, queue and utilization every 10 seconds
env.setup_stats("Shop", "minimal", interval=10.0)
# --8<-- [end:stats-low-level]
env.teardown()
