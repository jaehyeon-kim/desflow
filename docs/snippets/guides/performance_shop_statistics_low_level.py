"""The Performance page, low-level API with statistics: the shop of
`performance_shop_low_level.py`, which also reports each step to `env.stats`. A blueprint
and the builder API do this by themselves.
"""

import itertools

from desflow import (
    CapacityConfig,
    DistributionConfig,
    DynamicResource,
    SimParameter,
    SimulationContext,
)

PARAMS = SimParameter(
    sim_id="Shop",
    arrival={"orders": DistributionConfig(dist="exponential", rate=1)},
    service={
        "packing": DistributionConfig(dist="exponential", rate=0.33),
        "shipping": DistributionConfig(dist="exponential", rate=0.5),
    },
    resources={
        "packers": CapacityConfig(current_cap=4, max_cap=9),
        "shippers": CapacityConfig(current_cap=3, max_cap=9),
    },
)
PACK = {"path_id": "Shop.service.packing", "sim_id": "Shop", "service": "packing"}
SHIP = {"path_id": "Shop.service.shipping", "sim_id": "Shop", "service": "shipping"}


def shop(env, sampler):
    env.registry.register_sim_parameter(PARAMS)
    config, publish = env.registry.get_config, env.publish_event
    stats = env.stats
    packers = DynamicResource(env, "Shop", "packers")
    shippers = DynamicResource(env, "Shop", "shippers")
    # The random sequences the blueprint draws from
    amounts = sampler.generator("arrivals.orders.attributes.amount")
    weights = sampler.generator("tasks.pack.payload.weight")
    ships, leaves = itertools.count(), itertools.count()

    def order(number, amount):
        key = f"orders-{number + 1}"
        stats.flow_started("orders")
        publish(key, {**PACK, "status": "queued"}, "pack", number)
        stats.task_queued("pack", number)
        with packers.request() as unit:
            yield unit
            publish(key, {**PACK, "status": "started"}, "pack", number)
            stats.task_started("pack", number)
            yield env.timeout(sampler.sample(config("Shop.service.packing")))
            weight = 1 + 4 * weights.random()
            publish(key, {"event_type": "packed", "weight": weight}, "pack", number)
            stats.task_finished("pack", number)
        if amount <= 20:
            leave = next(leaves)
            publish(key, {"event_type": "collected"}, "leave", leave)
            stats.task_finished("leave", leave)
            stats.flow_finished("orders")
            return
        ship = next(ships)
        publish(key, {**SHIP, "status": "queued"}, "ship", ship)
        stats.task_queued("ship", ship)
        with shippers.request() as unit:
            yield unit
            publish(key, {**SHIP, "status": "started"}, "ship", ship)
            stats.task_started("ship", ship)
            yield env.timeout(sampler.sample(config("Shop.service.shipping")))
            publish(key, {"event_type": "shipped", "amount": amount}, "ship", ship)
            stats.task_finished("ship", ship)
        stats.flow_finished("orders")

    def orders():
        for number in itertools.count():
            yield env.timeout(sampler.sample(config("Shop.arrival.orders")))
            env.process(order(number, 5 + 195 * amounts.random()))

    return [env.process(orders())]


app = SimulationContext("Shop", factor=0, random_seed=42).add_low_level(shop)
app.with_stats("basic")

if __name__ == "__main__":
    app.run(until=3600)
