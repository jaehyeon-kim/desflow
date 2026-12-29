"""The Performance page, low-level API: a shop that packs each order and ships those above
20. Each order makes up to six records.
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
    packers = DynamicResource(env, "Shop", "packers")
    shippers = DynamicResource(env, "Shop", "shippers")
    # The random sequences the blueprint draws from
    amounts = sampler.generator("arrivals.orders.attributes.amount")
    weights = sampler.generator("tasks.pack.payload.weight")
    ships, leaves = itertools.count(), itertools.count()

    # `made=True`: each payload is made for its record alone, so it is not copied
    def order(number, amount):
        key = f"orders-{number + 1}"
        publish(key, {**PACK, "status": "queued"}, "pack", number, made=True)
        with packers.request() as unit:
            yield unit
            publish(key, {**PACK, "status": "started"}, "pack", number, made=True)
            yield env.timeout(sampler.sample(config("Shop.service.packing")))
            weight = 1 + 4 * weights.random()
            publish(
                key,
                {"event_type": "packed", "weight": weight},
                "pack",
                number,
                made=True,
            )
        if amount <= 20:
            publish(key, {"event_type": "collected"}, "leave", next(leaves), made=True)
            return
        ship = next(ships)
        publish(key, {**SHIP, "status": "queued"}, "ship", ship, made=True)
        with shippers.request() as unit:
            yield unit
            publish(key, {**SHIP, "status": "started"}, "ship", ship, made=True)
            yield env.timeout(sampler.sample(config("Shop.service.shipping")))
            publish(
                key,
                {"event_type": "shipped", "amount": amount},
                "ship",
                ship,
                made=True,
            )

    def orders():
        for number in itertools.count():
            yield env.timeout(sampler.sample(config("Shop.arrival.orders")))
            env.process(order(number, 5 + 195 * amounts.random()))

    return [env.process(orders())]


app = SimulationContext("Shop", factor=0, random_seed=42).add_low_level(shop)
app.with_stats("none")

if __name__ == "__main__":
    app.run(until=3600)
