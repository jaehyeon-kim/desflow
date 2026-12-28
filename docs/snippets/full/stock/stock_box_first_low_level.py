"""Each order takes its box before its packer. The low-level form of stock_box_first.yaml.

Run it with: python stock_box_first_low_level.py
"""

import itertools

from desflow import (
    CapacityConfig,
    ConsoleEgress,
    ContainerConfig,
    DistributionConfig,
    DynamicContainer,
    DynamicRealtimeEnvironment,
    DynamicResource,
    Sampler,
    SimParameter,
)

PARAMS = SimParameter(
    sim_id="Shop",
    arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
    resources={"packers": CapacityConfig(current_cap=1, max_cap=4)},
    # Boxes on the shelf: room for 200, and 50 when the run starts
    containers={"stock": ContainerConfig(current_cap=200, max_cap=200, level=50)},
)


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


def orders(env, sampler, stock, packers):
    gap = env.registry.get_config("Shop.arrival.orders")
    for number in itertools.count(1):
        yield env.timeout(sampler.sample(gap))
        env.process(order(env, f"orders-{number}", stock, packers))


def deliveries(env, stock):
    """Sixty boxes every 100 seconds."""
    for number in itertools.count(1):
        yield env.timeout(100)
        yield stock.put(60)
        env.publish_event(f"deliveries-{number}", {"event_type": "stock_delivered"})


if __name__ == "__main__":
    env = DynamicRealtimeEnvironment(factor=0)
    env.registry.register_sim_parameter(PARAMS)
    env.setup_egress([ConsoleEgress(format="json")])
    env.setup_stats("Shop", "typical")
    stock = DynamicContainer(env, "Shop", "stock")
    packers = DynamicResource(env, "Shop", "packers")
    env.process(orders(env, Sampler(seed=42), stock, packers))
    env.process(deliveries(env, stock))
    env.run(until=3600)
    env.teardown()
