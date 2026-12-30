"""The shop of the Integrations section, low-level API. An order comes every 2 seconds
on average. factor=0 runs it as fast as it can, not at wall-clock speed.
"""

import itertools

from desflow import (
    CapacityConfig,
    DistributionConfig,
    DynamicResource,
    SimParameter,
)

SERVICE = "Shop.service.packing"


def pack(env, sampler, packers, task_id):
    """One order, which reports each step to the statistics."""
    env.stats.task_queued("pack", task_id)
    with packers.request() as request:
        yield request
        env.stats.task_started("pack", task_id)
        yield env.timeout(sampler.sample(env.registry.get_config(SERVICE)))
        env.publish_event(
            f"orders-{task_id + 1}",
            {"event_type": "order_packed"},
            task="pack",
            instance=task_id,
        )
        env.stats.task_finished("pack", task_id)


def orders(env, sampler, packers):
    gap = env.registry.get_config("Shop.arrival.orders")
    for task_id in itertools.count():
        yield env.timeout(sampler.sample(gap))
        env.process(pack(env, sampler, packers, task_id))


def model(env, sampler, packers=2):
    """Builds the shop in the environment it is given."""
    env.registry.register_sim_parameter(
        SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
            service={"packing": DistributionConfig(dist="normal", mean=3, std=0.5)},
            resources={"packers": CapacityConfig(current_cap=packers, max_cap=5)},
        )
    )
    env.process(orders(env, sampler, DynamicResource(env, "Shop", "packers")))
