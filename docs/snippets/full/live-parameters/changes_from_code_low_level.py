"""A shop whose values are changed by functions while it runs, low-level API.

After the run, it shows which values the registry takes and which it refuses.
Run it with: python changes_from_code_low_level.py
"""

import itertools
import logging

from desflow import (
    CapacityConfig,
    ConsoleEgress,
    ContainerConfig,
    DistributionConfig,
    DynamicContainer,
    DynamicRealtimeEnvironment,
    DynamicResource,
    ParamRejected,
    Sampler,
    SimParameter,
    SimulationContext,
    Step,
    run_scenario,
)

# --8<-- [start:params]
PARAMS = SimParameter(
    sim_id="Shop",
    # An order every 5 s on average (rate 0.2)
    arrival={"orders": DistributionConfig(dist="exponential", rate=0.2)},
    service={"packing": DistributionConfig(dist="normal", mean=4.0, std=1.0)},
    resources={"packers": CapacityConfig(current_cap=1, max_cap=3)},
    containers={"stock": ContainerConfig(current_cap=100, max_cap=100, level=40)},
    variables={"conveyor_speed": 1.5},
)
# --8<-- [end:params]


def pack_order(env, sampler, packers, stock, key, task_id):
    """One order: it waits for a packer, is packed, and reports each step."""
    path = "Shop.service.packing"

    def publish(value):
        env.publish_event(key, value, task="pack_order", instance=task_id)

    step = {"path_id": path, "sim_id": "Shop", "service": "packing"}
    publish({**step, "status": "queued"})
    env.stats.task_queued("pack_order", task_id)
    with packers.request() as request:
        yield request
        yield stock.get(1)  # each order takes one box
        publish({**step, "status": "started"})
        env.stats.task_started("pack_order", task_id)
        yield env.timeout(sampler.sample(env.registry.get_config(path)))
        publish({"event_type": "order_packed"})
        env.stats.task_finished("pack_order", task_id)


def orders(env, sampler, packers, stock):
    gap = env.registry.get_config("Shop.arrival.orders")
    for task_id in itertools.count():
        yield env.timeout(sampler.sample(gap))
        key = f"orders-{task_id + 1}"
        env.process(pack_order(env, sampler, packers, stock, key, task_id))


# --8<-- [start:update]
def second_packer(env):
    """A second packer starts after 30 seconds."""
    yield env.timeout(30)
    env.registry.update("Shop.resources.packers.current_cap", 2)


# --8<-- [end:update]


# --8<-- [start:change]
def send_home(env):
    """One packer leaves after a minute; a value that is not allowed is reported."""
    yield env.timeout(60)
    change = env.registry.change(
        "Shop.resources.packers.current_cap",
        1,
        source="user",
        actor="alice",
        reason="one packer is ill",
    )
    print(change.old, change.new, change.changed)  # 2 1 True
    try:
        env.registry.change("Shop.service.packing.std", -1.0)
    except ParamRejected as exc:
        # invalid value for 'Shop.service.packing.std': normal std must be 0 or more ...
        print(exc.reason)


# --8<-- [end:change]


# --8<-- [start:wait]
def watch_speed(env):
    """Prints the conveyor speed every time it changes."""
    speed = env.registry.get("Shop.variables.conveyor_speed")
    while True:
        yield speed.wait_for_change()
        print(f"t={env.now}: conveyor speed is now {speed.value}")


# --8<-- [end:wait]


def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its arrivals."""
    # --8<-- [start:paths]
    env.registry.register_sim_parameter(PARAMS)
    # Registered paths include:
    #   Shop.arrival.orders.rate
    #   Shop.service.packing.mean, Shop.service.packing.std
    #   Shop.resources.packers.current_cap, .max_cap and .queue_limit (None: no limit)
    #   Shop.containers.stock.current_cap, .max_cap and .level
    #   Shop.variables.conveyor_speed
    print(env.registry.get("Shop.resources.packers.current_cap").value)  # 1
    # --8<-- [end:paths]
    packers = DynamicResource(env, "Shop", "packers")
    stock = DynamicContainer(env, "Shop", "stock")
    # --8<-- [start:start-update]
    env.process(second_packer(env))
    # --8<-- [end:start-update]
    # --8<-- [start:start-change]
    env.process(send_home(env))
    # --8<-- [end:start-change]
    # --8<-- [start:start-wait]
    env.process(watch_speed(env))
    # --8<-- [end:start-wait]
    faster = Step(at=90, path="Shop.variables.conveyor_speed", value=2.0)
    env.process(run_scenario(env, [faster], until=120))
    return [env.process(orders(env, sampler, packers, stock))]


def try_values(env):
    # --8<-- [start:rules]
    # Each path checks a value by its own rule; `change` raises where `update` logs
    env.registry.update("Shop.resources.packers.current_cap", 2)  # applied
    env.registry.update("Shop.resources.packers.current_cap", 9)  # stored as 3, max_cap
    env.registry.update("Shop.resources.packers.max_cap", "6")  # text of a number: 6
    env.registry.update("Shop.resources.packers.queue_limit", 4)  # whole, 0 or more
    env.registry.update("Shop.resources.packers.queue_limit", None)  # no limit again
    env.registry.update("Shop.resources.packers.current_cap", 2.5)  # refused: not whole
    env.registry.update("Shop.service.packing.std", -1.0)  # refused, the old 1.0 stays
    env.registry.update("Shop.containers.stock.level", 150)  # stored as 100, capacity
    env.registry.update("Shop.containers.stock.level", float("nan"))  # refused
    env.registry.update("Shop.resources.packer.current_cap", 3)  # no such path: ignored
    env.registry.update("Shop.service.packing.rate", 2.0)  # normal has none: ignored
    # --8<-- [end:rules]


# The desflow commands run this context, which has no sink of its own
app = SimulationContext(sim_id="Shop", factor=0, random_seed=1)
app.add_low_level(model)

if __name__ == "__main__":
    # The records go to the log, which Python shows only when it is set up
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    env = DynamicRealtimeEnvironment(factor=0)
    env.setup_egress([ConsoleEgress()])
    # --8<-- [start:stats]
    # The packers' capacity, in use, queue and utilization every 10 seconds
    env.setup_stats("Shop", "minimal", interval=10.0)
    # --8<-- [end:stats]
    model(env, Sampler(seed=1))
    # --8<-- [start:on_change]
    changes: list = []
    env.registry.on_change.append(changes.append)  # called with every accepted change
    env.run(until=120)
    for change in changes:
        print(change.path, change.old, change.new, change.source)
    # --8<-- [end:on_change]
    env.teardown()
    try_values(env)
