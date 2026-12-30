"""A shop that is changed by messages on a Redis channel, low-level API.

Needs the redis extra and a server: odctl up valkey. Runs for a minute in real time.

Run it with: python redis_ingress_low_level.py
"""

import itertools

from desflow import (
    CapacityConfig,
    ConsoleEgress,
    DistributionConfig,
    DynamicRealtimeEnvironment,
    DynamicResource,
    RedisIngress,
    Sampler,
    SimParameter,
    SimulationContext,
)

PARAMS = SimParameter(
    sim_id="Shop",
    # An order every 2 seconds on average
    arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
    service={
        "packing": DistributionConfig(dist="constant", value=1.5),
    },
    resources={"packers": CapacityConfig(current_cap=1, max_cap=5)},
)


def pack_order(env, sampler, packers, task_id):
    """One order: it waits for a packer, is packed, and reports each step."""
    key = f"orders-{task_id + 1}"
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
        publish({"event_type": "order_packed", "order_id": task_id + 1})
        env.stats.task_finished("pack_order", task_id)


def orders(env, sampler, packers):
    gap = env.registry.get_config("Shop.arrival.orders")
    for task_id in itertools.count():
        yield env.timeout(sampler.sample(gap))
        env.process(pack_order(env, sampler, packers, task_id))


def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its arrivals."""
    env.registry.register_sim_parameter(PARAMS)
    packers = DynamicResource(env, "Shop", "packers")
    return [env.process(orders(env, sampler, packers))]


# The desflow commands run this context, which has no connector of its own
app = SimulationContext(sim_id="Shop", factor=1, random_seed=42)
app.add_low_level(model)

if __name__ == "__main__":
    env = DynamicRealtimeEnvironment(factor=1)
    env.setup_egress([ConsoleEgress(format="json")])
    # --8<-- [start:redis-ingress]
    # Reads {"path": ..., "value": ...} messages from a Pub/Sub channel
    env.setup_ingress(
        [
            RedisIngress(
                "redis://user:password@127.0.0.1:6379/0",
                channel_name="simulation_params",
            )
        ]
    )
    # --8<-- [end:redis-ingress]
    env.setup_stats("Shop", "minimal", interval=5)
    model(env, Sampler(seed=42))
    try:
        env.run(until=60)
    finally:
        env.teardown()
