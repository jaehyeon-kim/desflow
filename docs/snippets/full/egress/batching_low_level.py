"""Batch sizes, low-level API: small for the console, a large file for the folder lake.

Needs the parquet extra, which holds the file writers.
Run it with: python batching_low_level.py
"""

import itertools

from desflow import (
    CapacityConfig,
    ConsoleEgress,
    DistributionConfig,
    DynamicRealtimeEnvironment,
    DynamicResource,
    JsonlStorageEgress,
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
    stream = ConsoleEgress(format="json")
    lake = JsonlStorageEgress(default_path="lake/orders.jsonl")
    # --8<-- [start:batching]
    env = DynamicRealtimeEnvironment(factor=0.0)
    env.setup_egress(
        [stream, lake],
        batch_size=500,  # defaults for every provider
        flush_interval=1.0,
        max_queued_batches=2_000,
        drain_stall_seconds=30.0,
        batch_sizes=[50, 200_000],  # by position; None: the default
        flush_intervals=[0.5, None],
        labels=[False, False],  # True makes a provider a labels sink
        warmup=None,  # simulation seconds before which no provider gets a record
    )
    # --8<-- [end:batching]
    model(env, Sampler(seed=42))
    try:
        env.run(until=60)
    finally:
        env.teardown()
