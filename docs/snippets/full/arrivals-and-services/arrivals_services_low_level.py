"""A shop with one arrival or service for each kind of distribution, low-level API.

The task uses the service packing; the others show how to write a family. After the run,
it shows a sampler without a seed, and which numbers a distribution refuses.
Run it with: python arrivals_services_low_level.py
"""

import itertools
import logging

from desflow import (
    CapacityConfig,
    ConsoleEgress,
    DistributionConfig,
    DynamicRealtimeEnvironment,
    DynamicResource,
    Sampler,
    SimParameter,
    SimulationContext,
)

# --8<-- [start:low-level-exponential]
gap = DistributionConfig(dist="exponential", rate=0.5)  # an order every 2 s on average
# --8<-- [end:low-level-exponential]

# --8<-- [start:low-level-exponential-mean]
# A phone order every 6 min (360 s) on average: the config keeps rate, 1 / 360
phone_gap = DistributionConfig(dist="exponential", mean=360)
# --8<-- [end:low-level-exponential-mean]

# --8<-- [start:weighted-gap]
# A gap of 1 s three times in four, and 5 s otherwise
batches = DistributionConfig(dist="empirical", values=[1, 5], weights=[3, 1])
# --8<-- [end:weighted-gap]

# 3 s, give or take 0.5 s
packing = DistributionConfig(dist="normal", mean=3.0, std=0.5)

# --8<-- [start:durations]
# Seconds only: 5 minutes, and 3 minutes
gift_wrapping = DistributionConfig(dist="lognormal", mean=300, std=180)
# --8<-- [end:durations]

# --8<-- [start:families]
# A hard minimum, a time to failure, a histogram of data, and weighted values
labelling = DistributionConfig(dist="truncated_normal", mean=1.0, std=1.0, low=0.2)
station_failure = DistributionConfig(dist="weibull", shape=1.5, scale=600)
measured_packing = DistributionConfig(
    dist="empirical", edges=[1, 2, 3, 4], counts=[5, 3, 2]
)
scanning = DistributionConfig(dist="empirical", values=[0.5, 2], weights=[4, 1])
# --8<-- [end:families]

PARAMS = SimParameter(
    sim_id="Shop",
    arrival={"orders": gap, "phone_orders": phone_gap, "batches": batches},
    service={
        "packing": packing,
        "gift_wrapping": gift_wrapping,
        "labelling": labelling,
        "station_failure": station_failure,
        "measured_packing": measured_packing,
        "scanning": scanning,
    },
    resources={"packers": CapacityConfig(current_cap=2, max_cap=5)},
)


def pack(env, sampler, packers, key, task_id):
    """One order: it waits for a packer, is packed, and reports each step."""
    path = "Shop.service.packing"
    packing = env.registry.get_config(path)

    def publish(value):
        env.publish_event(key, value, task="pack", instance=task_id)

    step = {"path_id": path, "sim_id": "Shop", "service": "packing"}
    publish({**step, "status": "queued"})
    env.stats.task_queued("pack", task_id)
    with packers.request() as request:
        yield request
        publish({**step, "status": "started"})
        env.stats.task_started("pack", task_id)
        # --8<-- [start:low-level-draw]
        seconds = sampler.sample(
            packing
        )  # one draw, in seconds, from the current values
        # --8<-- [end:low-level-draw]
        yield env.timeout(seconds)
        publish({"event_type": "order_packed"})
        env.stats.task_finished("pack", task_id)


def arrivals(env, sampler, packers, name, task_ids):
    """Starts a task at each arrival of `name`. Each arrival draws from its own stream."""
    gap = env.registry.get_config(f"Shop.arrival.{name}")
    for number in itertools.count(1):
        yield env.timeout(sampler.sample(gap))
        env.process(pack(env, sampler, packers, f"{name}-{number}", next(task_ids)))


# --8<-- [start:stream]
def visitors(env, sampler):
    """Draws from a random stream of its own, named visitors."""
    stream = sampler.generator("visitors")
    while True:
        yield env.timeout(stream.exponential(10))
        env.publish_event("door", {"event_type": "visitor_came"})


# --8<-- [end:stream]


def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its arrivals."""
    env.registry.register_sim_parameter(PARAMS)
    packers = DynamicResource(env, "Shop", "packers")
    task_ids = itertools.count()  # one count for the orders of all arrivals
    env.process(visitors(env, sampler))
    return [
        env.process(arrivals(env, sampler, packers, name, task_ids))
        for name in PARAMS.arrival
    ]


# The desflow commands run this context, which has no sink of its own
app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_low_level(model)

if __name__ == "__main__":
    # The refused change goes to the log, which Python shows only when it is set up
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    env = DynamicRealtimeEnvironment(factor=0)
    env.setup_egress([ConsoleEgress(format="json")])
    # --8<-- [start:low-level-seed]
    sampler = Sampler(seed=42)  # the same draws on every run
    # --8<-- [end:low-level-seed]
    model(env, sampler)
    try:
        env.run(until=60)
    finally:
        env.teardown()

    # --8<-- [start:no-generator]
    fixed = Sampler()  # no random generator: every draw is the mean, or the value
    print(fixed.sample(packing), fixed.sample(gap))  # 3.0 2.0
    # --8<-- [end:no-generator]

    # --8<-- [start:refused]
    path = "Shop.service.packing.std"
    env.registry.update(path, -1.0)  # refused with an error log line
    print(env.registry.get(path).value)  # 0.5: the old value stays
    # --8<-- [end:refused]

    # --8<-- [start:invalid]
    refused = [
        {"dist": "normal", "mean": 3.0, "std": -1.0},  # out of range
        {
            "dist": "normal",
            "mean": 3.0,
            "rate": 2.0,
        },  # a parameter normal does not take
        {"dist": "triangular", "low": 1.0, "mode": 3.0, "high": 2.0},  # mode above high
    ]
    for parameters in refused:
        try:
            DistributionConfig(**parameters)
        except ValueError as error:
            print(error)
    # --8<-- [end:invalid]
