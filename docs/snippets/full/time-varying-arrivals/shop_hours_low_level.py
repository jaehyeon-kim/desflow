"""A shop with opening hours: orders come from 09:00 to 17:00 on weekdays, and at no other
time. The low-level form of shop_hours.yaml. Run it with: python shop_hours_low_level.py
"""

import itertools
from datetime import datetime, timezone

import simpy

from desflow import (
    ConsoleEgress,
    DistributionConfig,
    DynamicRealtimeEnvironment,
    Sampler,
    SimParameter,
    Step,
    run_scenario,
)

WEEK = 7 * 24 * 3600
PARAMS = SimParameter(
    sim_id="Shop",
    arrival={"orders": DistributionConfig(dist="exponential", mean=240)},
)


def pack_order(env, packers, key):
    with packers.request() as request:
        yield request
        yield env.timeout(360)
    env.publish_event(key, {"event_type": "order_packed"}, task="pack_order")


# --8<-- [start:hours]
is_open = set()  # the arrivals that are on; empty at midnight, when the run starts


def switch(names, on):
    """What an `activate` or `deactivate` step calls."""
    if on:
        is_open.update(names)
    else:
        is_open.difference_update(names)


def orders(env, sampler, packers):
    gap = env.registry.get_config("Shop.arrival.orders")
    for number in itertools.count(1):
        yield env.timeout(sampler.sample(gap))
        if "orders" in is_open:
            env.process(pack_order(env, packers, f"orders-{number}"))


HOURS = [
    Step(daily="09:00", days="mon-fri", activate="orders"),
    Step(daily="17:00", days="mon-fri", deactivate="orders"),
]
# --8<-- [end:hours]


def main():
    monday = datetime(2026, 3, 2, tzinfo=timezone.utc)
    env = DynamicRealtimeEnvironment(factor=0, logical_start_time=monday)
    env.registry.register_sim_parameter(PARAMS)
    env.setup_egress([ConsoleEgress(format="json")])
    # --8<-- [start:start]
    env.process(run_scenario(env, HOURS, until=WEEK, switch=switch))
    # --8<-- [end:start]
    env.process(orders(env, Sampler(seed=4), simpy.Resource(env, capacity=2)))
    env.run(until=WEEK)
    env.teardown()


if __name__ == "__main__":
    main()
