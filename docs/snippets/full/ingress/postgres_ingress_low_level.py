"""A shop that is changed by new rows of a PostgreSQL table, low-level API.

Needs the postgres extra and a database: odctl up postgres. Runs for a minute in real
time.

Run it with: python postgres_ingress_low_level.py
"""

import itertools

from desflow import (
    CapacityConfig,
    ConsoleEgress,
    DistributionConfig,
    DynamicRealtimeEnvironment,
    DynamicResource,
    PostgresIngress,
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
    # --8<-- [start:postgres-ingress]
    # Applies new rows (path, value) of simulation_params, checking every 2 seconds
    env.setup_ingress(
        [
            PostgresIngress(
                "postgresql://user:password@127.0.0.1:5432/odctl",
                table_name="simulation_params",
                poll_interval=2.0,
            )
        ]
    )
    # --8<-- [end:postgres-ingress]
    env.setup_stats("Shop", "minimal", interval=5)
    model(env, Sampler(seed=42))
    try:
        env.run(until=60)
    finally:
        env.teardown()
