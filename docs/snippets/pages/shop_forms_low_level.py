"""Small low-level shops: a box before the packer, and opening hours.

The script runs each and checks what it did.
"""

from datetime import datetime, timezone

from desflow import (
    CapacityConfig,
    ContainerConfig,
    DistributionConfig,
    DynamicContainer,
    DynamicRealtimeEnvironment,
    DynamicResource,
    Sampler,
    SimParameter,
    Step,
    run_scenario,
)

env = DynamicRealtimeEnvironment(factor=0)
env.registry.register_sim_parameter(
    SimParameter(
        sim_id="Shop",
        resources={"packers": CapacityConfig(current_cap=1, max_cap=4)},
        containers={"stock": ContainerConfig(current_cap=200, max_cap=200, level=1)},
    )
)
packers = DynamicResource(env, "Shop", "packers")
stock = DynamicContainer(env, "Shop", "stock")
packed: list = []


# --8<-- [start:box-first]
def order(env, key, stock, packers):
    # One box per order, taken before the packer; waits while stock is 0
    yield stock.get(1)
    env.publish_event(key, {"event_type": "box_taken"})
    with packers.request() as request:
        yield request
        yield env.timeout(1.5)
    env.publish_event(key, {"event_type": "order_packed"})
    # --8<-- [end:box-first]
    packed.append(env.now)


def restock(env):
    yield env.timeout(10)
    assert len(packers.users) == 0  # the second order waits, and holds no packer
    yield stock.put(60)


for number in (1, 2):
    env.process(order(env, f"orders-{number}", stock, packers))
env.process(restock(env))
env.run(until=20)
env.teardown()
assert packed == [1.5, 11.5]

# Monday, 5 January 2026
midnight = datetime(2026, 1, 5, tzinfo=timezone.utc)
env = DynamicRealtimeEnvironment(factor=0, logical_start_time=midnight)
env.registry.register_sim_parameter(
    SimParameter(
        sim_id="Shop",
        arrival={"orders": DistributionConfig(dist="exponential", mean=600)},
    )
)
sampler, placed = Sampler(seed=1), []


# --8<-- [start:hours]
is_open = set()  # the arrivals that are on; empty at midnight, when the run starts


def switch(names, on):
    """What an `activate` or `deactivate` step calls."""
    if on:
        is_open.update(names)
    else:
        is_open.difference_update(names)


def orders(env):
    gap = env.registry.get_config("Shop.arrival.orders")
    while True:
        yield env.timeout(sampler.sample(gap))
        if "orders" in is_open:
            placed.append(env.now)  # start the work of the order here


HOURS = [
    Step(daily="09:00", days="mon-fri", activate="orders"),
    Step(daily="17:00", days="mon-fri", deactivate="orders"),
]
WEEK = 7 * 24 * 3600
env.process(run_scenario(env, HOURS, until=WEEK, switch=switch))
env.process(orders(env))
# --8<-- [end:hours]
env.run(until=WEEK)
env.teardown()
assert placed
for now in placed:
    day, second = divmod(now, 24 * 3600)
    assert day < 5 and 9 * 3600 <= second < 17 * 3600
