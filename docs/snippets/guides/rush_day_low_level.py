"""The Test an Alert page, low-level form: a day of the shop with many rushes of
orders, at random times.

Run it with: python rush_day_low_level.py
"""

import itertools

from desflow import (
    CapacityConfig,
    DistributionConfig,
    DynamicRealtimeEnvironment,
    DynamicResource,
    IncidentConfig,
    JsonlStorageEgress,
    Sampler,
    SimParameter,
    run_incident,
)

# --8<-- [start:incident]
SURGE = IncidentConfig(
    targets=["Shop.arrival.orders"],
    factor=0.333,  # a third of the time between two orders, so three times as many
    every=DistributionConfig(dist="exponential", rate=1 / 3600),
    lasts=DistributionConfig(dist="constant", value=60),
    record={"fault": "order_surge"},
)


def start_rushes(env, sampler):
    # Its timer alone does not keep a run going
    env.start_internal(run_incident(env, "Shop", "order_surge", SURGE, sampler))


# --8<-- [end:incident]

PARAMS = SimParameter(
    sim_id="Shop",
    arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
    service={"packing": DistributionConfig(dist="constant", value=1.5)},
    resources={"packers": CapacityConfig(current_cap=3, max_cap=5)},
    incidents={"order_surge": SURGE},
)


def add_sinks(env):
    env.setup_egress(
        [
            # What your alert reads: the events, with no label
            JsonlStorageEgress(default_path="data/events.jsonl"),
            # The truth: when each rush began and ended
            JsonlStorageEgress(default_path="labels/labels.jsonl"),
        ],
        predicates=[lambda record: record["stream_type"] == "event", None],
        labels=[False, True],
    )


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
    start_rushes(env, sampler)
    env.process(orders(env, DynamicResource(env, "Shop", "packers"), sampler))
    try:
        env.run(until=86400)
    finally:
        env.teardown()
