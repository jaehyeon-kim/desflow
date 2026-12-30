"""A shop that updates the row of an order when it is shipped, low-level API.

Needs the postgres extra, a database (odctl up postgres) and a table: CREATE TABLE
orders (order_id INT PRIMARY KEY, event_type TEXT);

Run it with: python postgres_upsert_low_level.py
See its records first: desflow run postgres_upsert_low_level.py --sample 5
"""

import itertools

from desflow import (
    CapacityConfig,
    DistributionConfig,
    DynamicRealtimeEnvironment,
    DynamicResource,
    PostgresEgress,
    Sampler,
    SimParameter,
    SimulationContext,
)

dsn = "postgresql://user:password@127.0.0.1:5432/odctl"

PARAMS = SimParameter(
    sim_id="Shop",
    # An order every 2 seconds on average
    arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
    service={
        "packing": DistributionConfig(dist="constant", value=1.5),
        "shipping": DistributionConfig(dist="constant", value=5),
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
    env.process(ship_order(env, sampler, key, task_id))


def ship_order(env, sampler, key, task_id):
    path = "Shop.service.shipping"

    def publish(value):
        env.publish_event(key, value, task="ship_order", instance=task_id)

    step = {"path_id": path, "sim_id": "Shop", "service": "shipping"}
    publish({**step, "status": "started"})
    env.stats.task_started("ship_order", task_id)
    yield env.timeout(sampler.sample(env.registry.get_config(path)))
    publish({"event_type": "order_shipped", "order_id": task_id + 1})
    env.stats.task_finished("ship_order", task_id)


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
    # --8<-- [start:postgres-upsert]
    env.setup_egress(
        [PostgresEgress(dsn, table_name="orders", upsert_keys=["order_id"])]
    )
    # --8<-- [end:postgres-upsert]
    model(env, Sampler(seed=42))
    try:
        env.run(until=60)
    finally:
        env.teardown()
    print("Lost records:", env.lost_records)
