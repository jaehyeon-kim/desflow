"""The Test an Alert page, low-level form: ten minutes of a shop, with a rush of
orders from 300 to 360 seconds.

Run it with: python rush_low_level.py
"""

import itertools

from desflow import (
    CapacityConfig,
    DistributionConfig,
    DynamicRealtimeEnvironment,
    DynamicResource,
    JsonlStorageEgress,
    Sampler,
    SimParameter,
    Step,
    run_scenario,
)

PARAMS = SimParameter(
    sim_id="Shop",
    arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
    service={"packing": DistributionConfig(dist="constant", value=1.5)},
    resources={"packers": CapacityConfig(current_cap=3, max_cap=5)},
)

# --8<-- [start:rush]
STEPS = [
    # The rush: three times as many orders from 300 seconds, and a label says so
    Step(
        at=300,
        path="Shop.arrival.orders.rate",
        value=1.5,
        record={"fault": "order_surge", "phase": "start"},
    ),
    # The end of the rush, with a label too
    Step(
        at=360,
        path="Shop.arrival.orders.rate",
        value=0.5,
        record={"fault": "order_surge", "phase": "end"},
    ),
]


def add_sinks(env):
    env.setup_egress(
        [
            # What your alert reads: the events, with no label
            JsonlStorageEgress(default_path="data/events.jsonl"),
            # The truth: when the rush began and ended
            JsonlStorageEgress(default_path="labels/labels.jsonl"),
        ],
        predicates=[lambda record: record["stream_type"] == "event", None],
        labels=[False, True],
    )


def start_rush(env):
    env.process(run_scenario(env, STEPS, until=600))


# --8<-- [end:rush]


def pack_order(env, packers, sampler, key, task_id):
    """Packs one order."""
    with packers.request() as unit:
        yield unit
        yield env.timeout(
            sampler.sample(env.registry.get_config("Shop.service.packing"))
        )
        env.publish_event(key, {"event_type": "order_packed"}, "pack_order", task_id)


def orders(env, packers, sampler):
    gap = env.registry.get_config("Shop.arrival.orders")
    for number in itertools.count(1):
        yield env.timeout(sampler.sample(gap))
        env.process(pack_order(env, packers, sampler, f"orders-{number}", number - 1))


if __name__ == "__main__":
    env = DynamicRealtimeEnvironment(factor=0)
    env.registry.register_sim_parameter(PARAMS)
    sampler = Sampler(seed=7)
    add_sinks(env)
    start_rush(env)
    env.process(orders(env, DynamicResource(env, "Shop", "packers"), sampler))
    try:
        env.run(until=600)
    finally:
        env.teardown()
