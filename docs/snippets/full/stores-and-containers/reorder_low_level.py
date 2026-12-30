"""Stock that is ordered again when it runs low, low-level API: 80 boxes come 5 hours after
the level falls to 20.

Run it with: python reorder_low_level.py
"""

import itertools

from desflow import (
    ConsoleEgress,
    ContainerConfig,
    DistributionConfig,
    DynamicContainer,
    SimParameter,
    SimulationContext,
)

PARAMS = SimParameter(
    sim_id="Shop",
    arrival={"orders": DistributionConfig(dist="exponential", mean=600)},
    containers={"boxes": ContainerConfig(current_cap=200, max_cap=200, level=60)},
)


# --8<-- [start:reorder]
def pack_order(env, shop, key, task_id):
    def publish(value):
        env.publish_event(key, value, task="pack_order", instance=task_id)

    publish({"status": "queued"})
    env.stats.task_queued("pack_order", task_id)
    yield shop["boxes"].get(1)
    if shop["boxes"].level <= 20 and not shop["low"].triggered:
        shop["low"].succeed()  # wakes watch_stock
    publish({"status": "started"})
    env.stats.task_started("pack_order", task_id)
    yield env.timeout(300)
    publish({"event_type": "order_packed"})
    env.stats.task_finished("pack_order", task_id)


def watch_stock(env, shop):
    def report(task, task_id, value):
        env.publish_event("keeper-1", value, task=task, instance=task_id)

    for task_id in itertools.count():
        report("watch_stock", task_id, {"status": "queued"})
        env.stats.task_queued("watch_stock", task_id)
        if shop["boxes"].level > 20:
            yield shop["low"]
        report("watch_stock", task_id, {"status": "started"})
        env.stats.task_started("watch_stock", task_id)
        report("watch_stock", task_id, {"event_type": "boxes_ordered"})
        env.stats.task_finished("watch_stock", task_id)

        report("delivery", task_id, {"status": "started"})
        env.stats.task_started("delivery", task_id)
        yield env.timeout(5 * 3600)
        shop["low"] = env.event()  # for the next time
        yield shop["boxes"].put(80)
        report("delivery", task_id, {"event_type": "boxes_delivered"})
        env.stats.task_finished("delivery", task_id)


# --8<-- [end:reorder]


def orders(env, sampler, shop):
    gap = env.registry.get_config("Shop.arrival.orders")
    for task_id in itertools.count():
        yield env.timeout(sampler.sample(gap))
        env.process(pack_order(env, shop, f"orders-{task_id + 1}", task_id))


def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its arrivals."""
    env.registry.register_sim_parameter(PARAMS)
    # `low` is the event that the stock has fallen to 20
    shop = {"boxes": DynamicContainer(env, "Shop", "boxes"), "low": env.event()}
    env.process(watch_stock(env, shop))
    return [env.process(orders(env, sampler, shop))]


app = SimulationContext(sim_id="Shop", factor=0, random_seed=1)
app.add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="3 days")
