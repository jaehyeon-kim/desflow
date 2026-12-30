"""The same customers every night, low-level API: the file customers.csv holds them, and
each order belongs to one of them. Run it with: python same_customers_low_level.py"""

import csv
import itertools
import uuid
from pathlib import Path

from desflow import (
    ConsoleEgress,
    DistributionConfig,
    DynamicRealtimeEnvironment,
    Sampler,
    SimParameter,
)

CUSTOMERS = Path(__file__).parent / "customers.csv"
PARAMS = SimParameter(
    sim_id="Shop",
    arrival={"orders": DistributionConfig(dist="exponential", rate=1)},
)


def shop(env, sampler):
    """Publishes every customer of the file, then the orders."""
    with CUSTOMERS.open(newline="") as file:
        customers = list(csv.DictReader(file))
    for number, row in enumerate(customers):
        value = {"customer_id": row["customer_id"], "country": row["country"]}
        env.publish_event(f"customers-{number + 1}", value, task="customer")
    gap = env.registry.get_config("Shop.arrival.orders")
    ids = sampler.generator("tasks.order.payload.order_id")
    draw = sampler.generator("tasks.order.payload.customer_id")
    for number in itertools.count(1):
        yield env.timeout(sampler.sample(gap))
        customer = customers[int(draw.integers(len(customers)))]
        value = {
            "order_id": str(uuid.UUID(bytes=ids.bytes(16), version=4)),
            "customer_id": customer["customer_id"],
        }
        env.publish_event(f"orders-{number}", value, task="order")


def run(sinks):
    """Runs ten seconds of the shop into `sinks`."""
    env = DynamicRealtimeEnvironment(factor=0)
    env.setup_egress(sinks)
    env.registry.register_sim_parameter(PARAMS)
    env.process(shop(env, Sampler(seed=42)))
    try:
        env.run(until=10)
    finally:
        env.teardown()


if __name__ == "__main__":
    run([ConsoleEgress(format="json")])
