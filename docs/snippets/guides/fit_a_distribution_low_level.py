"""A shop written by hand, with a packing time that is fitted to its log: the low-level
API.

fit_a_distribution.py has to be in the same folder, because its function fits the times.
Run it beside shop_log.csv with: python fit_a_distribution_low_level.py
"""

import itertools

from desflow import (
    CapacityConfig,
    DistributionConfig,
    DynamicResource,
    SimParameter,
    SimulationContext,
)
from fit_a_distribution import fit


# --8<-- [start:service]
def params(packing) -> SimParameter:
    """The shop, with the fitted packing time."""
    return SimParameter(
        sim_id="Shop",
        arrival={"orders": DistributionConfig(dist="exponential", mean=360)},
        service={
            "pick": DistributionConfig(dist="gamma", shape=4, scale=120),
            # The settings of the best family
            "pack": DistributionConfig(**packing.settings()),
        },
        resources={
            "pickers": CapacityConfig(current_cap=2, max_cap=2),
            "packers": CapacityConfig(current_cap=2, max_cap=2),
        },
    )


# --8<-- [end:service]


def step(env, sampler, name, pool, number, key):
    """One step: wait for somebody of the pool, and work."""
    env.stats.task_queued(name, number)
    with pool.request() as request:
        yield request
        env.stats.task_started(name, number)
        time = env.registry.get_config(f"Shop.service.{name}")
        yield env.timeout(sampler.sample(time))
    env.stats.task_finished(name, number)
    env.publish_event(key, {"activity": name}, name, number)


def order(env, sampler, pools, number):
    key = f"orders-{number + 1}"
    yield from step(env, sampler, "pick", pools["pickers"], number, key)
    yield from step(env, sampler, "pack", pools["packers"], number, key)


def arrivals(env, sampler, pools):
    gap = env.registry.get_config("Shop.arrival.orders")
    for number in itertools.count():
        yield env.timeout(sampler.sample(gap))
        env.process(order(env, sampler, pools, number))


def shop(packing) -> SimulationContext:
    def model(env, sampler):
        env.registry.register_sim_parameter(params(packing))
        pools = {
            name: DynamicResource(env, "Shop", name) for name in ("pickers", "packers")
        }
        return [env.process(arrivals(env, sampler, pools))]

    app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
    return app.add_low_level(model).with_stats("typical", interval="1 hour")


if __name__ == "__main__":
    app = shop(fit("shop_log.csv", "pack"))
    # The 20 working days of the log, each 8 hours long
    app.run(until="160 hours")
    found = app.env.stats.readings()
    print(f"mean packing time: {found['Shop.stats.tasks.pack.service_mean']:.0f} s")
    print(f"mean wait to pack: {found['Shop.stats.tasks.pack.wait_mean']:.0f} s")
