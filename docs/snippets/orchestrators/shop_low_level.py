"""The shop of the Integrations section, low-level API. An order comes every 2 seconds
on average. factor=0 runs it as fast as it can, not at wall-clock speed.

Run it with: python shop_low_level.py
"""

import itertools
import json
from pathlib import Path

from desflow import (
    CapacityConfig,
    DistributionConfig,
    DynamicRealtimeEnvironment,
    DynamicResource,
    Sampler,
    SimParameter,
)

SERVICE = "Shop.service.packing"
# The figures that the pages read
FIGURES = (
    "tasks.pack.finished",
    "tasks.pack.wait_mean",
    "resources.packers.utilization_avg",
)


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


def figures(packers: int, seed: int = 7) -> dict:
    """Runs one hour of the shop, and gives its figures."""
    env = DynamicRealtimeEnvironment(factor=0)
    model(env, Sampler(seed=seed), packers)
    env.setup_stats("Shop", "typical")  # keeps the mean wait as well as the counts
    try:
        env.run(until=3600)
        readings = env.stats.readings()
    finally:
        env.teardown()
    return {name: readings[f"Shop.stats.{name}"] for name in FIGURES}


if __name__ == "__main__":
    # The figures of three packers, in a file, as desflow run --summary writes them
    Path("result.json").write_text(json.dumps(figures(packers=3), indent=2))
