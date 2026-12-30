"""The packing line, written by hand, with the packing time and the arrivals fitted to
its log: the low-level API.

It fits pack_times.csv and gaps.csv as fit_a_distribution.py does, which has to be in the same folder.
Run it with: python fit_a_distribution_low_level.py
"""

import itertools
from collections import defaultdict

from desflow import (
    CapacityConfig,
    DistributionConfig,
    DynamicResource,
    Next,
    Router,
    SimParameter,
    SimulationContext,
    Upstream,
)
from fit_a_distribution import fit


# --8<-- [start:load]
def params(packing, gaps) -> SimParameter:
    """The packing line with the two fitted distributions."""
    return SimParameter(
        sim_id="Shop",
        # The fitted gaps between orders
        arrival={"orders": DistributionConfig(**gaps.settings())},
        service={
            "pick": DistributionConfig(dist="exponential", mean=120),
            "sort": DistributionConfig(dist="gamma", shape=4, scale=80),
            # The fitted packing time: the settings of the best candidate
            "pack": DistributionConfig(**packing.settings()),
            "check": DistributionConfig(dist="exponential", mean=200),
            "send": DistributionConfig(dist="exponential", mean=100),
        },
        resources={
            "pickers": CapacityConfig(current_cap=1, max_cap=1),
            "packers": CapacityConfig(current_cap=3, max_cap=3),
        },
    )


# --8<-- [end:load]


class Line:
    """The steps of an order, from the shelves to the van."""

    def __init__(self, env, sampler):
        self.env, self.sampler = env, sampler
        self.pools = {
            name: DynamicResource(env, "Shop", name) for name in ("pickers", "packers")
        }
        self.numbers = defaultdict(itertools.count)  # one count for each step
        # Three orders in ten need no box, and one packed order in eight is packed again
        self.after_sorting = Router(Next(weights={"pack": 7, "send": 3}))
        self.after_sorting.rng = sampler.generator("route.sort")
        self.after_checking = Router(Next(weights={"send": 7, "pack": 1}))
        self.after_checking.rng = sampler.generator("route.check")

    def step(self, name, pool, key):
        """One step: wait for somebody of the pool, and work."""
        number, stats = next(self.numbers[name]), self.env.stats
        stats.task_queued(name, number)
        with self.pools[pool].request() as request:
            yield request
            stats.task_started(name, number)
            time = self.env.registry.get_config(f"Shop.service.{name}")
            yield self.env.timeout(self.sampler.sample(time))
        stats.task_finished(name, number)
        self.env.publish_event(key, {"activity": name.capitalize()}, name, number)
        return Upstream(number, key, {}, {})

    def order(self, key):
        yield from self.step("pick", "pickers", key)
        done = yield from self.step("sort", "packers", key)
        after = self.after_sorting.choose(done)
        while after == "pack":
            yield from self.step("pack", "packers", key)
            done = yield from self.step("check", "packers", key)
            after = self.after_checking.choose(done)
        yield from self.step("send", "pickers", key)


def arrivals(env, sampler, line):
    gap = env.registry.get_config("Shop.arrival.orders")
    for number in itertools.count(1):
        yield env.timeout(sampler.sample(gap))
        env.process(line.order(f"orders-{number}"))


def shop(packing, gaps) -> SimulationContext:
    def model(env, sampler):
        env.registry.register_sim_parameter(params(packing, gaps))
        return [env.process(arrivals(env, sampler, Line(env, sampler)))]

    app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
    return app.add_low_level(model).with_stats("typical", interval="1 hour")


if __name__ == "__main__":
    app = shop(fit("pack_times.csv", "pack_seconds"), fit("gaps.csv", "gap_seconds"))
    app.run(until="10 days")
    found = app.env.stats.readings()
    print(f"mean packing time: {found['Shop.stats.tasks.pack.service_mean']:.0f} s")
    print(f"mean wait to sort: {found['Shop.stats.tasks.sort.wait_mean']:.0f} s")
