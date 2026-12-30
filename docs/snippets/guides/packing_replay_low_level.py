"""The packing line, written by hand, with the orders that really came: the low-level API.

It replays orders.csv, which log_columns.py takes out of the log, with three packers and
with two. Run it with: python packing_replay_low_level.py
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
    read_trace,
)


def params(packers) -> SimParameter:
    return SimParameter(
        sim_id="Shop",
        service={
            "pick": DistributionConfig(dist="exponential", mean=120),
            "sort": DistributionConfig(dist="gamma", shape=4, scale=80),
            "pack": DistributionConfig(dist="lognormal", mean=900, std=500),
            "check": DistributionConfig(dist="exponential", mean=200),
            "send": DistributionConfig(dist="exponential", mean=100),
        },
        resources={
            "pickers": CapacityConfig(current_cap=1, max_cap=1),
            "packers": CapacityConfig(current_cap=packers, max_cap=3),
        },
    )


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


# --8<-- [start:replay]
def replay(env, line):
    """Starts each order at the time when it really came."""
    for row in read_trace("orders.csv", time="time", unit="s", fields=["order_id"]):
        yield env.timeout(row.time - env.now)
        env.process(line.order(row.fields["order_id"]))


# --8<-- [end:replay]


def shop(packers) -> SimulationContext:
    def model(env, sampler):
        env.registry.register_sim_parameter(params(packers))
        return [env.process(replay(env, Line(env, sampler)))]

    app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
    return app.add_low_level(model).with_stats("typical", interval="1 hour")


if __name__ == "__main__":
    for packers in (3, 2):
        app = shop(packers)
        app.run(until="10 days")
        wait = app.env.stats.readings()["Shop.stats.tasks.sort.wait_mean"]
        print(f"{packers} packers: an order waits {wait / 60:.1f} minutes to be sorted")
