"""Boxes in a container and packed parcels in a store, low-level API: each order takes two
boxes, and couriers collect the parcels.

Run it with: python stores_containers_low_level.py
"""

import itertools

from desflow import (
    CapacityConfig,
    ConsoleEgress,
    ContainerConfig,
    DistributionConfig,
    DynamicContainer,
    DynamicResource,
    DynamicStore,
    SimParameter,
    SimulationContext,
)

# --8<-- [start:params]
PARAMS = SimParameter(
    sim_id="Shop",
    # An order every 2 seconds on average, and a courier every 4 seconds
    arrival={
        "orders": DistributionConfig(dist="exponential", rate=0.5),
        "couriers": DistributionConfig(dist="constant", value=4),
    },
    service={
        "packing": DistributionConfig(dist="constant", value=3),
        "collecting": DistributionConfig(dist="constant", value=1),
    },
    resources={"packers": CapacityConfig(current_cap=2, max_cap=4)},
    # An amount: room for 100 boxes, 20 when the run starts
    containers={"stock": ContainerConfig(current_cap=100, max_cap=100, level=20)},
    # Items: room for 5 parcels, empty when the run starts
    stores={"parcels": CapacityConfig(current_cap=5, max_cap=10)},
)


def build(env):
    env.registry.register_sim_parameter(PARAMS)
    return {
        "packers": DynamicResource(env, "Shop", "packers"),
        "parcels": DynamicStore(env, "Shop", "parcels"),
        "stock": DynamicContainer(env, "Shop", "stock"),  # starts at 20, as above
    }


# --8<-- [end:params]


def step(service, status):
    """What a task with a service reports when it waits and when it starts."""
    path = f"Shop.service.{service}"
    return {"path_id": path, "sim_id": "Shop", "service": service, "status": status}


# --8<-- [start:take]
def pack_order(env, sampler, shop, key, task_id, boxes):
    def publish(value):
        env.publish_event(key, value, task="pack_order", instance=task_id)

    publish(step("packing", "queued"))
    env.stats.task_queued("pack_order", task_id)
    with shop["packers"].request() as request:
        yield request
        yield shop["stock"].get(boxes)  # waits while fewer boxes are left
        publish(step("packing", "started"))
        env.stats.task_started("pack_order", task_id)
        packing = env.registry.get_config("Shop.service.packing")
        yield env.timeout(sampler.sample(packing))
        parcel = {"event_type": "order_packed"}
        yield shop["parcels"].put(parcel)  # waits while the store is full
        publish(parcel)
        env.stats.task_finished("pack_order", task_id)


def collect(env, sampler, shop, key, task_id):
    def publish(value):
        env.publish_event(key, value, task="collect", instance=task_id)

    publish(step("collecting", "queued"))
    env.stats.task_queued("collect", task_id)
    parcel = yield shop["parcels"].get()  # the oldest; waits while there is none
    publish(step("collecting", "started"))
    env.stats.task_started("collect", task_id)
    collecting = env.registry.get_config("Shop.service.collecting")
    yield env.timeout(sampler.sample(collecting))
    publish({"event_type": "parcel_collected", "parcel": parcel})
    env.stats.task_finished("collect", task_id)


# --8<-- [end:take]


def orders(env, sampler, shop):
    """Takes each order, which takes no time, and has it packed in two boxes."""
    gap = env.registry.get_config("Shop.arrival.orders")
    for task_id in itertools.count():
        yield env.timeout(sampler.sample(gap))
        key, order = f"orders-{task_id + 1}", {"boxes": 2}
        env.publish_event(key, order, task="take_order", instance=task_id)
        env.stats.task_finished("take_order", task_id)
        env.process(pack_order(env, sampler, shop, key, task_id, order["boxes"]))


def couriers(env, sampler, shop):
    gap = env.registry.get_config("Shop.arrival.couriers")
    for task_id in itertools.count():
        yield env.timeout(sampler.sample(gap))
        env.process(collect(env, sampler, shop, f"couriers-{task_id + 1}", task_id))


# --8<-- [start:level]
def stock_count(env):
    """A stock count: sets the level; waiting gets and puts are woken."""
    yield env.timeout(30)
    env.registry.update("Shop.containers.stock.level", 50)


# --8<-- [end:level]


def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its arrivals."""
    shop = build(env)
    env.process(stock_count(env))
    return [
        env.process(orders(env, sampler, shop)),
        env.process(couriers(env, sampler, shop)),
    ]


app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_low_level(model)
# capacity, level, getters_waiting and putters_waiting every 10 seconds
app.with_stats("minimal")

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="1 min")
