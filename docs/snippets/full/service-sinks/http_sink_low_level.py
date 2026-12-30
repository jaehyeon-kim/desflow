"""A shop that sends its events to a web service, low-level API.

Needs the http extra, and a service of your own that takes POST requests at
http://127.0.0.1:8080/orders. ORDERS_TOKEN sets the token.

Run it with: python http_sink_low_level.py
See its records first: desflow run http_sink_low_level.py --sample 5
"""

import itertools
import os

from desflow import (
    CapacityConfig,
    DistributionConfig,
    DynamicRealtimeEnvironment,
    DynamicResource,
    HttpEgress,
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


# The desflow commands run this context, which has no sink of its own
app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_low_level(model)

if __name__ == "__main__":
    env = DynamicRealtimeEnvironment(factor=0)
    # --8<-- [start:http-egress]
    # Each batch is one POST request whose body is a JSON array of records
    orders_service = HttpEgress(
        "http://127.0.0.1:8080/orders",
        headers={"Authorization": f"Bearer {os.environ.get('ORDERS_TOKEN', 'none')}"},
    )
    env.setup_egress(
        [orders_service], predicates=[lambda record: record["stream_type"] == "event"]
    )
    # --8<-- [end:http-egress]
    model(env, Sampler(seed=42))
    try:
        env.run(until=60)
    finally:
        env.teardown()
    print("Lost records:", env.lost_records)
