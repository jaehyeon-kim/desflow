"""A shop that prints its records, low-level API: as text, or as JSON.

Run it with: python console_low_level.py
Or, for JSON on stdout: python console_low_level.py json
"""

import itertools
import logging
import sys

from desflow import (
    CapacityConfig,
    ConsoleEgress,
    DistributionConfig,
    DynamicRealtimeEnvironment,
    DynamicResource,
    Sampler,
    SimParameter,
    SimulationContext,
)

PARAMS = SimParameter(
    sim_id="Shop",
    # An order every 2 seconds on average
    arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
    service={"packing": DistributionConfig(dist="constant", value=1.5)},
    resources={"packers": CapacityConfig(current_cap=1, max_cap=2)},
)


def pack_order(env, sampler, packers, key, task_id):
    """One order: it waits for a packer, is packed, and reports each step."""
    path = "Shop.service.packing"

    def publish(value):
        env.publish_event(key, value, task="pack_order", instance=task_id)

    step = {"path_id": path, "sim_id": "Shop", "service": "packing"}
    publish({**step, "status": "queued"})
    env.stats.task_queued("pack_order", task_id)
    with packers.request() as request:
        yield request
        publish({**step, "status": "started"})
        env.stats.task_started("pack_order", task_id)
        yield env.timeout(sampler.sample(env.registry.get_config(path)))
        publish({"event_type": "order_packed"})
        env.stats.task_finished("pack_order", task_id)


def orders(env, sampler, packers):
    gap = env.registry.get_config("Shop.arrival.orders")
    for task_id in itertools.count():
        yield env.timeout(sampler.sample(gap))
        env.process(pack_order(env, sampler, packers, f"orders-{task_id + 1}", task_id))


def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its arrivals."""
    env.registry.register_sim_parameter(PARAMS)
    packers = DynamicResource(env, "Shop", "packers")
    return [env.process(orders(env, sampler, packers))]


# The desflow commands run this context, which has no sink of its own
app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_low_level(model)


if __name__ == "__main__":
    # The text goes to the log, which Python shows only when it is set up
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    env = DynamicRealtimeEnvironment(factor=0)
    if "json" in sys.argv:
        # --8<-- [start:json]
        # One JSON line per record on stdout, stream_type included
        env.setup_egress([ConsoleEgress(format="json")])
        # --8<-- [end:json]
    else:
        # --8<-- [start:text]
        env.setup_egress([ConsoleEgress()])
        # --8<-- [end:text]
    env.setup_stats("Shop", "minimal", interval=10)
    model(env, Sampler(seed=42))
    try:
        env.run(until=20)
    finally:
        env.teardown()
