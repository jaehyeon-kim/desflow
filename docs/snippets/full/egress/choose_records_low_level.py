"""A shop that takes orders, and three sinks for parts of its records, low-level API.

Run it with: python choose_records_low_level.py
"""

import itertools
import logging

from desflow import (
    ConsoleEgress,
    DistributionConfig,
    DynamicRealtimeEnvironment,
    Sampler,
    SimParameter,
    SimulationContext,
)

PARAMS = SimParameter(
    sim_id="Shop",
    # An order every 2 seconds on average
    arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
)


def orders(env, sampler):
    """Takes an order at each arrival: one record, which has an amount."""
    gap = env.registry.get_config("Shop.arrival.orders")
    # The random sequence that the blueprint draws from
    amounts = sampler.generator("tasks.take_order.payload.amount")
    for task_id in itertools.count():
        yield env.timeout(sampler.sample(gap))
        value = {"amount": round(float(amounts.uniform(5, 200)), 2)}
        key = f"orders-{task_id + 1}"
        env.publish_event(key, value, task="take_order", instance=task_id)
        env.stats.task_finished("take_order", task_id)


def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its arrivals."""
    env.registry.register_sim_parameter(PARAMS)
    return [env.process(orders(env, sampler))]


# The desflow commands run this context, which has no sink of its own
app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_low_level(model)


# --8<-- [start:is-large]
def is_large(record):
    """Only the events that carry an amount over 100."""
    return record["stream_type"] == "event" and record["value"].get("amount", 0) > 100


# --8<-- [end:is-large]

if __name__ == "__main__":
    # The text goes to the log, which Python shows only when it is set up
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    env = DynamicRealtimeEnvironment(factor=0)
    # --8<-- [start:when]
    env.setup_egress(
        [ConsoleEgress(), ConsoleEgress(), ConsoleEgress()],
        # One for each sink, by position
        predicates=[
            lambda record: record["stream_type"] == "event",
            lambda record: record["stream_type"] == "telemetry",
            is_large,
        ],
    )
    # --8<-- [end:when]
    env.setup_stats("Shop", "minimal", interval=10)
    model(env, Sampler(seed=42))
    try:
        env.run(until=20)
    finally:
        env.teardown()
