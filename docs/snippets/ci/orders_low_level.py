"""The Test on Every Code Change page, low-level API: ten minutes of a shop, sent to
Kafka and to a file. Run it with: python orders_low_level.py"""

import itertools
import os
import sys
from datetime import datetime

from desflow import (
    CapacityConfig,
    DistributionConfig,
    DynamicRealtimeEnvironment,
    DynamicResource,
    JsonlStorageEgress,
    KafkaEgress,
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


def run(sinks) -> DynamicRealtimeEnvironment:
    """Runs ten minutes of the shop into `sinks`."""
    env = DynamicRealtimeEnvironment(
        factor=0,
        # Without this, every timestamp starts at the time of the run
        logical_start_time=datetime(2026, 1, 1, 9),
    )
    env.setup_egress(sinks)
    env.registry.register_sim_parameter(PARAMS)
    packers = DynamicResource(env, "Shop", "packers")
    env.process(orders(env, Sampler(seed=42), packers))
    try:
        env.run(until=600)
    finally:
        env.teardown()
    return env


# --8<-- [end:shop]


if __name__ == "__main__":
    # What the shop sent: the right answer
    sent = JsonlStorageEgress(default_path="data/sent.jsonl")
    # What your pipeline reads
    kafka = KafkaEgress(
        bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
        event_topic="ci-orders",
        # An empty topic for each run. This deletes the topic with everything in it
        topic_policy="drop_and_create",
    )
    env = run([sent, kafka])
    if env.lost_records:
        # Exit code 1, so the job fails when a sink lost a record
        sys.exit(f"Records are lost: {env.lost_records}")
