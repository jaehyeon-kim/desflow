"""The Keep Records in Memory guide, low-level API: the shop with an in-memory sink.

The low-level version of the shop in keep_records_in_memory.py: one packer, orders
about every 2 seconds, and readings every 30 seconds, kept in an
InMemoryEgress. python keep_records_in_memory_low_level.py prints what
keep_records_in_memory.py prints, with its `show`, so that file must be beside it.
"""

# ruff: noqa: E402

import itertools
import logging

from desflow import (
    CapacityConfig,
    DistributionConfig,
    DynamicRealtimeEnvironment,
    DynamicResource,
    Sampler,
    SimParameter,
)

logging.basicConfig(level=logging.WARNING)

PARAMS = SimParameter(
    sim_id="Shop",
    arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
    service={"packing": DistributionConfig(dist="constant", value=1.5)},
    resources={"packers": CapacityConfig(current_cap=1, max_cap=1)},
)


def pack_order(env, packers, sampler, key, task_id):
    path_id = "Shop.service.packing"
    env.publish_event(
        key,
        {
            "path_id": path_id,
            "sim_id": "Shop",
            "service": "packing",
            "status": "queued",
        },
        "pack_order",
        task_id,
    )
    with packers.request() as unit:
        yield unit
        env.publish_event(
            key,
            {
                "path_id": path_id,
                "sim_id": "Shop",
                "service": "packing",
                "status": "started",
            },
            "pack_order",
            task_id,
        )
        yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
        # The finished event is the order record
        order = {"order_id": task_id, "amount": 19.99}
        env.publish_event(key, order, "pack_order", task_id)


def orders(env, packers, sampler):
    gap = env.registry.get_config("Shop.arrival.orders")
    for number in itertools.count(1):
        yield env.timeout(sampler.sample(gap))
        env.process(pack_order(env, packers, sampler, f"orders-{number}", number - 1))


# --8<-- [start:shop]
from keep_records_in_memory import show

from desflow import InMemoryEgress


def build_shop(sink: InMemoryEgress) -> DynamicRealtimeEnvironment:
    """One packer, orders about every 2 seconds, records kept in the sink."""
    env = DynamicRealtimeEnvironment(factor=0)
    env.registry.register_sim_parameter(PARAMS)
    env.setup_egress([sink])
    # Readings every 30 seconds, as telemetry
    env.setup_stats("Shop", "minimal", interval=30)
    packers = DynamicResource(env, "Shop", "packers")
    env.process(orders(env, packers, Sampler(seed=42)))
    return env


if __name__ == "__main__":
    sink = InMemoryEgress()
    env = build_shop(sink)
    try:
        env.run(until=120)
    finally:
        env.teardown()  # hands the sink the last records
    show(sink)
# --8<-- [end:shop]
