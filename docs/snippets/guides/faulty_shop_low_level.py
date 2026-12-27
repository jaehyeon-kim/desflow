"""The Test a Data Pipeline page, low-level form: three hours of a shop, sent to two places.

Run it with: python faulty_shop_low_level.py
"""

import itertools
from datetime import datetime, timezone

from desflow import (
    CapacityConfig,
    Delay,
    DistributionConfig,
    Drop,
    DynamicRealtimeEnvironment,
    DynamicResource,
    Faults,
    JsonlStorageEgress,
    Repeat,
    Sampler,
    SimParameter,
    SinkFaults,
)

PARAMS = SimParameter(
    sim_id="Shop",
    arrival={"orders": DistributionConfig(dist="exponential", rate=0.4)},
    service={"packing": DistributionConfig(dist="constant", value=4)},
    resources={"packers": CapacityConfig(current_cap=2)},
)


# --8<-- [start:sinks]
def is_packed(record):
    """Only a finished order can be faulted."""
    return record["value"].get("event_type") == "order_packed"


def add_sinks(env, sampler):
    faults = Faults(
        where=is_packed,
        drop=Drop(rate=0.02),
        repeat=Repeat(rate=0.03),
        delay=Delay(rate=0.05, seconds="5 min"),
    )
    rng = sampler.generator("faults.pipeline")
    env.setup_egress(
        [
            # The truth: every record once, in order
            JsonlStorageEgress(default_path="data/right.jsonl"),
            # What your pipeline reads
            JsonlStorageEgress(default_path="data/faulty.jsonl"),
        ],
        batch_size=100_000,  # more than the run has, so one file holds them all
        faults=[None, SinkFaults("pipeline", faults, sim_id="Shop", rng=rng)],
    )


# --8<-- [end:sinks]


def pack_order(env, packers, sampler, weights, key, task_id):
    """Packs one order."""
    with packers.request() as unit:
        yield unit
        yield env.timeout(
            sampler.sample(env.registry.get_config("Shop.service.packing"))
        )
        value = {
            "event_type": "order_packed",
            "weight": round(float(weights.uniform(1, 5)), 2),
        }
        env.publish_event(key, value, "pack_order", task_id)


def orders(env, packers, sampler):
    gap = env.registry.get_config("Shop.arrival.orders")
    weights = sampler.generator("tasks.pack_order.payload.weight")
    for number in itertools.count(1):
        yield env.timeout(sampler.sample(gap))
        key = f"orders-{number}"
        env.process(pack_order(env, packers, sampler, weights, key, number - 1))


if __name__ == "__main__":
    start = datetime(2026, 1, 5, 9, tzinfo=timezone.utc)
    env = DynamicRealtimeEnvironment(factor=0, logical_start_time=start)
    env.registry.register_sim_parameter(PARAMS)
    sampler = Sampler(seed=42)
    add_sinks(env, sampler)
    env.process(orders(env, DynamicResource(env, "Shop", "packers"), sampler))
    try:
        env.run(until=3 * 3600)
    finally:
        env.teardown()
