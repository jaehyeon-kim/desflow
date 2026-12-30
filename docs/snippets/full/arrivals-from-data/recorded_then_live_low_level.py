"""A tenth of the recorded orders, and then the messages of a Kafka topic, low-level API.

Needs the kafka extra and a broker: odctl up kafka-lite. send_orders.py sends messages.
Run it with: python recorded_then_live_low_level.py
"""

import itertools

from desflow import (
    ConsoleEgress,
    DynamicRealtimeEnvironment,
    KafkaIngress,
    Sampler,
    SimParameter,
    SimulationContext,
    read_trace,
    replay_rows,
)


def pack(env, key, task_id, fields):
    def publish(value):
        env.publish_event(key, value, task="pack", instance=task_id)

    publish({"status": "started"})
    env.stats.task_started("pack", task_id)
    yield env.timeout(3)
    publish({"event_type": "packed", "order_id": fields["order_id"]})
    env.stats.task_finished("pack", task_id)


# --8<-- [start:rows]
def orders(env, sampler):
    """A tenth of the recorded orders, and then the messages of a topic."""
    task_ids = itertools.count()
    rows = replay_rows(
        read_trace("local_replay_orders.csv", time="time", unit="s"),
        fraction=0.1,
        generator=sampler.generator("arrival.orders.fraction"),
    )
    for row in rows:
        yield env.timeout(row.time - env.now)
        task_id = next(task_ids)
        env.process(pack(env, f"orders-{task_id + 1}", task_id, row.fields))
    while True:
        message = yield env.stream("orders")
        task_id = next(task_ids)
        env.process(pack(env, f"orders-{task_id + 1}", task_id, message))


# --8<-- [end:rows]


def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its arrivals."""
    env.registry.register_sim_parameter(SimParameter(sim_id="Shop"))
    return [env.process(orders(env, sampler))]


# The desflow commands run this context, which has no connector of its own
app = SimulationContext(sim_id="Shop", factor=1, random_seed=42)
app.add_low_level(model)

if __name__ == "__main__":
    env = DynamicRealtimeEnvironment(factor=1)
    env.setup_egress([ConsoleEgress(format="json")])
    env.setup_ingress([KafkaIngress("shop-orders", "127.0.0.1:9092", arrival="orders")])
    model(env, Sampler(seed=42))
    try:
        env.run(until=120)
    finally:
        env.teardown()
