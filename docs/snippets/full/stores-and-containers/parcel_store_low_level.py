"""A shelf that starts with two parcels from yesterday, and gives out express first,
low-level API.

Run it with: python parcel_store_low_level.py
"""

import itertools

from desflow import (
    CapacityConfig,
    ConsoleEgress,
    DistributionConfig,
    DynamicStore,
    SimParameter,
    SimulationContext,
)

PARAMS = SimParameter(
    sim_id="Shop",
    arrival={
        "orders": DistributionConfig(dist="constant", value=1),
        "couriers": DistributionConfig(dist="constant", value=2),
    },
    stores={"parcels": CapacityConfig(current_cap=10, max_cap=10)},
)


# --8<-- [start:tasks]
def pack(env, parcels, key, task_id):
    parcel = {"order": "standard", "number": task_id}
    # wrap gives the parcel its priority, 2 for a standard one
    yield parcels.put(parcels.wrap(parcel, 2))
    env.publish_event(key, parcel, task="pack", instance=task_id)
    env.stats.task_finished("pack", task_id)


def collect(env, parcels, key, task_id):
    def publish(value):
        env.publish_event(key, value, task="collect", instance=task_id)

    publish({"status": "queued"})
    env.stats.task_queued("collect", task_id)
    first = yield parcels.get()  # a PriorityItem; .item is the parcel
    publish({"status": "started"})
    env.stats.task_started("collect", task_id)
    publish({"event_type": "parcel_collected", "parcel": first.item})
    env.stats.task_finished("collect", task_id)


# --8<-- [end:tasks]


def arrivals(env, sampler, parcels, name, task):
    gap = env.registry.get_config(f"Shop.arrival.{name}")
    for task_id in itertools.count():
        yield env.timeout(sampler.sample(gap))
        env.process(task(env, parcels, f"{name}-{task_id + 1}", task_id))


def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its arrivals."""
    env.registry.register_sim_parameter(PARAMS)
    # --8<-- [start:store]
    parcels = DynamicStore(
        env,
        "Shop",
        "parcels",
        priority=True,
        # Each pair is held as a PriorityItem
        items=[(2, {"order": "standard-0"}), (1, {"order": "express-0"})],
    )
    # --8<-- [end:store]
    return [
        env.process(arrivals(env, sampler, parcels, "orders", pack)),
        env.process(arrivals(env, sampler, parcels, "couriers", collect)),
    ]


app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until=5)
