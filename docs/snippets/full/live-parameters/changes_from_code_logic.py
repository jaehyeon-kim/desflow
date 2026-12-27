"""The process functions of changes_from_code.yaml: each changes a value of the running
shop, or waits for a change."""

from desflow import ParamRejected


# --8<-- [start:update]
def second_packer(context):
    """A second packer starts after 30 seconds."""
    yield context.env.timeout(30)
    context.env.registry.update("Shop.resources.packers.current_cap", 2)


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


# --8<-- [end:change]


# --8<-- [start:wait]
def watch_speed(context):
    """Prints the conveyor speed every time it changes."""
    speed = context.env.registry.get("Shop.variables.conveyor_speed")
    while True:
        yield speed.wait_for_change()
        print(f"t={context.env.now}: conveyor speed is now {speed.value}")


# --8<-- [end:wait]
