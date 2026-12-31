"""Runs That Share Data, low-level API: four runs, each a warehouse with two packers of its own.

All of them see when an order of a customer was last packed. OUT is the folder of the files.
Run it with `desflow run own_packers_low_level.py --until "1 day"`.
"""

import os

from desflow import (
    CapacityConfig,
    DynamicResource,
    JsonlStorageEgress,
    LowLevelModel,
    SimParameter,
    Split,
    part,
)

OUT = os.getenv("OUT", "warehouses")
CUSTOMERS = ["ann", "bob", "cat"]
LAST_PACKED = "Shop.variables.last_packed"


# --8<-- [start:pack]
def warehouse(env, sampler):
    """The warehouse of one run, with its own packers."""
    registry, rng = env.registry, sampler.rng
    registry.register_sim_parameter(
        SimParameter(
            sim_id="Shop",
            variables={"last_packed": dict.fromkeys(CUSTOMERS, 0)},
            resources={"packers": CapacityConfig(current_cap=2, max_cap=2)},
        )
    )
    env.setup_egress(
        [JsonlStorageEgress(default_path=f"{OUT}/packed.jsonl")], batch_size=10000
    )
    packers = DynamicResource(env, "Shop", "packers")

    def pack(number):
        customer = CUSTOMERS[rng.integers(3)]
        with packers.request() as request:
            yield request
            yield env.timeout(60)
        since = env.now - registry.get(LAST_PACKED).value[customer]
        order = {"customer": customer, "seconds_since_last": since}
        env.publish_event(f"orders-{number + 1}", order, "pack", number)
        # Changes the time of this customer and leaves the others as they are
        registry.change(LAST_PACKED, env.now, key=customer)

    def orders():
        number, runs = part()
        while True:
            yield env.timeout(rng.exponential(10 * runs))
            env.process(pack(number))
            number += runs

    return [env.process(orders())]


# --8<-- [end:pack]


# --8<-- [start:split]
model = LowLevelModel(
    warehouse,
    sim_id="Shop",
    split=Split(
        runs=4,
        window="10 min",
        # Each run has two packers and a queue of its own
        own=["resources.packers"],
        # The last time of each customer, whichever run packed the order
        share=["variables.last_packed"],
    ),
)
# --8<-- [end:split]
