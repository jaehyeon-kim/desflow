"""The registry calls of the Live Parameters page.

The file is a complete low-level run: tests/docs runs it unpaced, so every call shown
on the page is checked.
"""

from desflow import (
    CapacityConfig,
    ContainerConfig,
    DistributionConfig,
    DynamicRealtimeEnvironment,
    DynamicResource,
    ParamRejected,
    SimParameter,
)

# --8<-- [start:paths]
params = SimParameter(
    sim_id="Shop",
    # An order every 2 s on average (rate 0.5)
    arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
    service={"packing": DistributionConfig(dist="normal", mean=3.0, std=0.5)},
    resources={"packers": CapacityConfig(current_cap=2, max_cap=5)},
    containers={"stock": ContainerConfig(current_cap=100, max_cap=100, level=40)},
    variables={"conveyor_speed": 1.5, "prices": {"small": 3.5, "medium": 2.0}},
)
env = DynamicRealtimeEnvironment(factor=0.0)
env.registry.register_sim_parameter(params)
# Registered paths include:
#   Shop.arrival.orders.rate
#   Shop.service.packing.mean, Shop.service.packing.std
#   Shop.resources.packers.current_cap, .max_cap and .queue_limit (None: no limit)
#   Shop.containers.stock.current_cap, .max_cap and .level
#   Shop.variables.conveyor_speed and Shop.variables.prices
print(env.registry.get("Shop.resources.packers.current_cap").value)  # 2
# --8<-- [end:paths]

packers = DynamicResource(env, "Shop", "packers")

# --8<-- [start:update]
env.registry.update("Shop.resources.packers.current_cap", 3)  # applied
env.registry.update("Shop.resources.packers.current_cap", 9)  # stored as 5, the max_cap
env.registry.update("Shop.service.packing.std", -1.0)  # refused, the old 0.5 stays
env.registry.update("Shop.resources.packer.current_cap", 3)  # no such path: ignored
env.registry.update("Shop.service.packing.rate", 2.0)  # normal has no rate: ignored
env.registry.update("Shop.containers.stock.level", 150)  # stored as 100, the capacity
# --8<-- [end:update]

# --8<-- [start:rules]
# Each path checks a value by its own rule; `change` raises where `update` logs
env.registry.update("Shop.resources.packers.max_cap", "6")  # text of a whole number: 6
env.registry.update(
    "Shop.resources.packers.queue_limit", 4
)  # a limit: whole, 0 or more
env.registry.update("Shop.resources.packers.queue_limit", None)  # no limit again
env.registry.update("Shop.resources.packers.current_cap", 2.5)  # refused: not whole
env.registry.update("Shop.containers.stock.level", float("nan"))  # refused: not finite
# --8<-- [end:rules]

# --8<-- [start:change]
change = env.registry.change(
    "Shop.resources.packers.current_cap",
    4,
    source="user",
    actor="alice",
    reason="two packers are on leave",
)
print(change.old, change.new, change.changed)  # 5 4 True
try:
    env.registry.change("Shop.service.packing.std", -1.0)
except ParamRejected as exc:
    # invalid value for 'Shop.service.packing.std': normal std must be 0 or more ...
    print(exc.reason)
# --8<-- [end:change]

# --8<-- [start:on_change]
changes: list = []
env.registry.on_change.append(changes.append)  # called with every accepted change
env.registry.update("Shop.resources.packers.current_cap", 3, source="user")
# Shop.resources.packers.current_cap 4 3
print(changes[0].path, changes[0].old, changes[0].new)
# --8<-- [end:on_change]

# --8<-- [start:key]
env.registry.update("Shop.variables.prices", 2.5, key="medium")  # one entry
env.registry.update("Shop.variables.prices", None, key="small")  # removes the entry
print(env.registry.get("Shop.variables.prices").value)  # {'medium': 2.5}
# --8<-- [end:key]

# --8<-- [start:follow]
packing = env.registry.get_config("Shop.service.packing")
print(packing.mean)  # 3.0: the Sampler reads this object on its next draw
env.registry.update("Shop.service.packing.mean", 4.0)
print(packing.mean)  # 4.0: the same object, updated in place
# --8<-- [end:follow]


# --8<-- [start:wait]
def watch_speed(env):
    """Logs the conveyor speed every time it changes."""
    speed = env.registry.get("Shop.variables.conveyor_speed")
    while True:
        yield speed.wait_for_change()
        print(f"t={env.now}: conveyor speed is now {speed.value}")


env.process(watch_speed(env))
# --8<-- [end:wait]


def change_speed(env):
    yield env.timeout(5.0)
    env.registry.update("Shop.variables.conveyor_speed", 2.0)


env.process(change_speed(env))

if __name__ == "__main__":
    try:
        env.run(until=10.0)
    finally:
        env.teardown()
    assert env.registry.get("Shop.resources.packers.current_cap").value == 3
    assert env.registry.get("Shop.service.packing.std").value == 0.5
    assert env.registry.get("Shop.containers.stock.level").value == 100
    assert [(c.path, c.new, c.source) for c in changes] == [
        ("Shop.resources.packers.current_cap", 3, "user"),
        ("Shop.variables.prices", {"small": 3.5, "medium": 2.5}, None),
        ("Shop.variables.prices", {"medium": 2.5}, None),
        ("Shop.service.packing.mean", 4.0, None),
        ("Shop.variables.conveyor_speed", 2.0, None),
    ]
