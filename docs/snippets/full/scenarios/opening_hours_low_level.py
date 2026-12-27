"""Working hours, low-level API: two packers on weekdays, one on Saturday morning.

Orders arrive day and night, and wait until the packers come.
Run it with: python opening_hours_low_level.py
"""

import itertools
from datetime import datetime

from desflow import (
    CapacityConfig,
    ConsoleEgress,
    DistributionConfig,
    DynamicResource,
    SimParameter,
    SimulationContext,
    Step,
    run_scenario,
)

DAY = 24 * 3600
PACKERS = "Shop.resources.packers.current_cap"
PARAMS = SimParameter(
    sim_id="Shop",
    arrival={"orders": DistributionConfig(dist="exponential", mean=1800)},
    # Nobody at midnight, when the run starts
    resources={"packers": CapacityConfig(current_cap=0, max_cap=2)},
)


def pack_order(env, packers, key, task_id):
    """One order: it waits for a packer, and is packed in 10 minutes."""

    def publish(value):
        env.publish_event(key, value, task="pack_order", instance=task_id)

    publish({"status": "queued"})
    env.stats.task_queued("pack_order", task_id)
    with packers.request() as request:
        yield request
        publish({"status": "started"})
        env.stats.task_started("pack_order", task_id)
        yield env.timeout(600)
        publish({"event_type": "order_packed"})
        env.stats.task_finished("pack_order", task_id)


def orders(env, sampler, packers):
    gap = env.registry.get_config("Shop.arrival.orders")
    for task_id in itertools.count():
        yield env.timeout(sampler.sample(gap))
        env.process(pack_order(env, packers, f"orders-{task_id + 1}", task_id))


def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its arrivals."""
    env.registry.register_sim_parameter(PARAMS)
    packers = DynamicResource(env, "Shop", "packers")
    # --8<-- [start:daily]
    steps = [
        Step(daily="09:00", days="mon-fri", path=PACKERS, value=2),
        Step(daily="17:00", days="mon-fri", path=PACKERS, value=0),
        Step(daily="09:00", days=["sat"], path=PACKERS, value=1),
        Step(daily="12:00", days=["sat"], path=PACKERS, value=0),
    ]
    env.process(run_scenario(env, steps, until=14 * DAY))
    # --8<-- [end:daily]
    return [env.process(orders(env, sampler, packers))]


# --8<-- [start:calendar]
app = SimulationContext(
    sim_id="Shop",
    factor=0,
    random_seed=4,
    logical_start_time=datetime(2026, 3, 2),  # a Monday
    timezone="Australia/Sydney",
)
app.add_low_level(model)
# --8<-- [end:calendar]

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="14 days")
