"""The value of each event alone, low-level API.

Run it with: python envelope_low_level.py
"""

import itertools
import logging

from desflow import (
    ConsoleEgress,
    DistributionConfig,
    DynamicRealtimeEnvironment,
    Sampler,
    SimParameter,
    SimulationContext,
)

PARAMS = SimParameter(
    sim_id="Shop",
    arrival={"orders": DistributionConfig(dist="exponential", rate=1)},
)


def orders(env, sampler):
    gap = env.registry.get_config("Shop.arrival.orders")
    for task_id in itertools.count():
        yield env.timeout(sampler.sample(gap))
        key, value = f"orders-{task_id + 1}", {"order_id": task_id}
        env.publish_event(key, value, task="place_order", instance=task_id)
        env.stats.task_finished("place_order", task_id)


def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its arrivals."""
    env.registry.register_sim_parameter(PARAMS)
    return [env.process(orders(env, sampler))]


# The desflow commands run this context, which has no sink of its own
app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_low_level(model)

if __name__ == "__main__":
    # The text goes to the log, which Python shows only when it is set up
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    env = DynamicRealtimeEnvironment(factor=0)
    # --8<-- [start:envelope]
    # Each event's value alone is written: no telemetry, and no queued or started record
    env.setup_egress([ConsoleEgress()], envelopes=[False])
    # --8<-- [end:envelope]
    model(env, Sampler(seed=42))
    try:
        env.run(until=5)
    finally:
        env.teardown()
