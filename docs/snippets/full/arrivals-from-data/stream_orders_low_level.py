"""A shop that packs the orders another system sends, low-level API.

Each message on the Kafka topic shop-orders starts one order, and its fields become its
attributes. The run has no end: stop it with Ctrl+C.
Needs the kafka extra and a broker: odctl up kafka-lite. send_orders.py sends messages.
Run it with: python stream_orders_low_level.py
"""

import itertools
from datetime import datetime, timedelta, timezone

from desflow import (
    CapacityConfig,
    ConsoleEgress,
    DistributionConfig,
    DynamicRealtimeEnvironment,
    DynamicResource,
    KafkaIngress,
    Sampler,
    SimParameter,
    SimulationContext,
)

PARAMS = SimParameter(
    sim_id="Shop",
    service={"pack": DistributionConfig(dist="lognormal", mean=20, std=5)},
    resources={"packers": CapacityConfig(current_cap=2, max_cap=5)},
)


def pack_order(env, sampler, packers, key, task_id, fields):
    """One order: it waits for a packer, is packed, and keeps the fields of its row."""
    path = "Shop.service.pack"

    def publish(value):
        env.publish_event(key, value, task="pack_order", instance=task_id)

    step = {"path_id": path, "sim_id": "Shop", "service": "pack"}
    publish({**step, "status": "queued"})
    env.stats.task_queued("pack_order", task_id)
    with packers.request() as request:
        yield request
        publish({**step, "status": "started"})
        env.stats.task_started("pack_order", task_id)
        yield env.timeout(sampler.sample(env.registry.get_config(path)))
        publish({"event_type": "order_packed", **fields})
        env.stats.task_finished("pack_order", task_id)


# --8<-- [start:take]
def take_orders(env, sampler, packers):
    """Waits for each message of the arrival `orders`, and starts its order."""
    task_ids = itertools.count()
    while True:
        message = yield env.stream("orders")
        placed_at = datetime.fromisoformat(message["placed_at"])
        if datetime.now(timezone.utc) - placed_at > timedelta(minutes=5):
            continue  # too late: dropped
        key = message["order_id"]
        fields = {"order_id": key, "items": message["items"]}
        env.process(pack_order(env, sampler, packers, key, next(task_ids), fields))


# --8<-- [end:take]


def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its arrivals."""
    env.registry.register_sim_parameter(PARAMS)
    packers = DynamicResource(env, "Shop", "packers")
    return [env.process(take_orders(env, sampler, packers))]


# The desflow commands run this context, which has no connector of its own
app = SimulationContext(sim_id="Shop", factor=1, random_seed=42)
app.add_low_level(model)

if __name__ == "__main__":
    env = DynamicRealtimeEnvironment(factor=1)
    env.setup_egress([ConsoleEgress(format="json")])
    # --8<-- [start:connector]
    env.setup_ingress([KafkaIngress("shop-orders", "127.0.0.1:9092", arrival="orders")])
    # --8<-- [end:connector]
    model(env, Sampler(seed=42))
    try:
        env.run()
    finally:
        env.teardown()
