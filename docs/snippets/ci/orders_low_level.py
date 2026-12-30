"""The Test a Model page, low-level API: ten minutes of a shop."""

import itertools
from datetime import datetime

from desflow import (
    CapacityConfig,
    DistributionConfig,
    DynamicRealtimeEnvironment,
    DynamicResource,
    Sampler,
    SimParameter,
)

# --8<-- [start:shop]
PARAMS = SimParameter(
    sim_id="Shop",
    # An order every 2 seconds on average
    arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
    service={"packing": DistributionConfig(dist="constant", value=1.5)},
    resources={"packers": CapacityConfig(current_cap=2, max_cap=5)},
)
SERVICE = "Shop.service.packing"


def pack_order(env, packers, weights, task_id):
    """One order, with the records of its three steps."""

    def publish(value):
        key = f"orders-{task_id + 1}"
        env.publish_event(key, value, task="pack_order", instance=task_id)

    step = {"path_id": SERVICE, "sim_id": "Shop", "service": "packing"}
    publish({**step, "status": "queued"})
    with packers.request() as request:
        yield request
        publish({**step, "status": "started"})
        weight = round(float(weights.uniform(1, 5)), 2)
        yield env.timeout(env.registry.get_config(SERVICE).value)
        publish({"event_type": "order_packed", "weight": weight})


def orders(env, sampler, packers):
    gap = env.registry.get_config("Shop.arrival.orders")
    weights = sampler.generator("tasks.pack_order.payload.weight")
    for task_id in itertools.count():
        yield env.timeout(sampler.sample(gap))
        env.process(pack_order(env, packers, weights, task_id))


def model(env, sampler):
    """Builds the shop in the environment it is given."""
    env.registry.register_sim_parameter(PARAMS)
    packers = DynamicResource(env, "Shop", "packers")
    env.process(orders(env, sampler, packers))


def run(sinks) -> DynamicRealtimeEnvironment:
    """Runs ten minutes of the shop into `sinks`."""
    env = DynamicRealtimeEnvironment(
        factor=0,
        # Without this, every timestamp starts at the time of the run
        logical_start_time=datetime(2026, 1, 1, 9),
    )
    env.setup_egress(sinks)
    model(env, Sampler(seed=42))
    try:
        env.run(until=600)
    finally:
        env.teardown()
    return env


# --8<-- [end:shop]
