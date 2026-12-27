"""A Process: a Python function takes the packers off for a break.

Run it with: python breaks_low_level.py
"""

import itertools

from desflow import (
    CapacityConfig,
    ConsoleEgress,
    DistributionConfig,
    DynamicResource,
    SimParameter,
    SimulationContext,
)

PARAMS = SimParameter(
    sim_id="Shop",
    # An order every 5 s on average (rate 0.2)
    arrival={"orders": DistributionConfig(dist="exponential", rate=0.2)},
    service={"packing": DistributionConfig(dist="normal", mean=4, std=1)},
    resources={"packers": CapacityConfig(current_cap=1, max_cap=3)},
)


def pack_order(env, sampler, packers, key):
    with packers.request() as request:
        yield request
        packing = env.registry.get_config("Shop.service.packing")
        yield env.timeout(sampler.sample(packing))
    env.publish_event(key, {"event_type": "order_packed"})


def orders(env, sampler, packers):
    gap = env.registry.get_config("Shop.arrival.orders")
    for number in itertools.count(1):
        yield env.timeout(sampler.sample(gap))
        env.process(pack_order(env, sampler, packers, f"orders-{number}"))


# --8<-- [start:process]
def breaks_process(env, resource: str, every: float, duration: float):
    """What add_process starts, by hand: a plain SimPy generator."""
    path = f"Shop.resources.{resource}.current_cap"
    while True:
        yield env.timeout(every)
        normal = env.registry.get(path).value
        env.registry.update(path, 0)
        yield env.timeout(duration)
        env.registry.update(path, normal)


# --8<-- [end:process]


def model(env, sampler):
    """Builds the shop in the environment it is given."""
    env.registry.register_sim_parameter(PARAMS)
    env.process(orders(env, sampler, DynamicResource(env, "Shop", "packers")))
    env.process(breaks_process(env, "packers", every=50, duration=5))


# The desflow commands read this context
app = SimulationContext(sim_id="Shop", factor=0, random_seed=1)
app.add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="3 min")
