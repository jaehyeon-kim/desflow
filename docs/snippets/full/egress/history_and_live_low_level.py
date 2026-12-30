"""Ten minutes of history, then half a minute of live orders, low-level API.

Live records go to the console, the history to the folder lake, and every record to
the folder audit. Needs the parquet extra, which holds the file writers.
Run it with: python history_and_live_low_level.py
"""

import itertools
from datetime import datetime, timedelta, timezone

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


# --8<-- [start:is-hot]
# A record's timestamp is an ISO string with its zone offset, so read it as a time
hot_from = datetime.now(timezone.utc)


def is_hot(record) -> bool:
    return datetime.fromisoformat(record["timestamp"]) >= hot_from


# --8<-- [end:is-hot]

if __name__ == "__main__":
    env = DynamicRealtimeEnvironment(
        factor=0,
        logical_start_time=hot_from - timedelta(minutes=10),
        # From here on, 1 simulated second takes 1 real second
        go_live_at=hot_from,
    )
    stream = ConsoleEgress(format="json")
    lake = JsonlStorageEgress(default_path="lake/orders.jsonl")
    audit = JsonlStorageEgress(default_path="audit/orders.jsonl")
    # --8<-- [start:when]
    env.setup_egress(
        [stream, lake, audit],
        # The hot tail, the cold history, and None: everything
        predicates=[is_hot, lambda r: not is_hot(r), None],
    )
    # --8<-- [end:when]
    model(env, Sampler(seed=42))
    try:
        env.run(until=630)
    finally:
        env.teardown()
