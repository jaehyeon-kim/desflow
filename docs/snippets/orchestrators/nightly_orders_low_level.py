"""One day of orders, for the nightly data DAG of the Airflow page, low-level API."""

import itertools
import uuid
from datetime import datetime

from desflow import (
    DistributionConfig,
    DynamicRealtimeEnvironment,
    JsonlStorageEgress,
    Sampler,
    SimParameter,
)

PARAMS = SimParameter(
    sim_id="Shop",
    arrival={"orders": DistributionConfig(dist="exponential", rate=0.02)},
)


def orders(env, sampler):
    """Publishes an order every 50 seconds on average."""
    gap = env.registry.get_config("Shop.arrival.orders")
    keys = sampler.generator("arrivals.orders.key")
    amounts = sampler.generator("tasks.order.payload.amount")
    for number in itertools.count():
        yield env.timeout(sampler.sample(gap))
        key = str(uuid.UUID(bytes=keys.bytes(16), version=4))
        amount = round(float(amounts.uniform(5, 200)), 2)
        env.publish_event(key, {"amount": amount}, task="order", instance=number)


def write_day(day: str, seed: int, out: str) -> None:
    """Writes the orders of a day, such as 2026-01-01, to files in `out`."""
    env = DynamicRealtimeEnvironment(
        factor=0, logical_start_time=datetime.fromisoformat(day)
    )
    env.setup_egress([JsonlStorageEgress(default_path=f"{out}/orders.jsonl")])
    env.registry.register_sim_parameter(PARAMS)
    env.process(orders(env, Sampler(seed=seed)))
    try:
        env.run(until=24 * 3600)
    finally:
        env.teardown()
    if env.lost_records:
        raise RuntimeError(f"records are lost: {env.lost_records}")
