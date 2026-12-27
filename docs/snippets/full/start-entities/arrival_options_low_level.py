"""When and how many entities an arrival starts, low-level API.

A run of orders every 10 s from 5 s, parties of a few orders, three scanners that start
two seconds apart, and a rush that a bell turns on at 60 s.
Run it with: python arrival_options_low_level.py
"""

import itertools

from desflow import (
    CapacityConfig,
    ConsoleEgress,
    DistributionConfig,
    DynamicResource,
    SimParameter,
    SimulationContext,
)

PARAMS = SimParameter(
    sim_id="Shop",
    arrival={
        "parties": DistributionConfig(dist="exponential", rate=0.05),
        "rush": DistributionConfig(dist="exponential", rate=0.5),
        # A gap of whole seconds, 4 on average
        "app_orders": DistributionConfig(dist="geometric", p=0.25),
    },
    service={
        "packing": DistributionConfig(dist="constant", value=1.5),
        # Whole seconds with a fixed chance of 0.5 of ending at each: 2 s on average
        "checking": DistributionConfig(dist="geometric", p=0.5),
    },
    resources={"packers": CapacityConfig(current_cap=3, max_cap=3)},
)


def report(env, task, task_id, key, status):
    """The record of a task that waits or starts, and its statistics."""
    service = {"pack": "packing", "scan": "checking"}[task]
    step = {"path_id": f"Shop.service.{service}", "sim_id": "Shop", "service": service}
    env.publish_event(key, {**step, "status": status}, task=task, instance=task_id)
    counted = {"queued": env.stats.task_queued, "started": env.stats.task_started}
    counted[status](task, task_id)


def finish(env, task, task_id, key, value):
    """The record of a task that has finished, and its statistics."""
    env.publish_event(key, value, task=task, instance=task_id)
    env.stats.task_finished(task, task_id)


class Shop:
    """The tasks of the shop, and the sources that start them."""

    def __init__(self, env, sampler):
        self.env = env
        self.sampler = sampler
        self.packers = DynamicResource(env, "Shop", "packers")
        self.pack_ids = itertools.count()
        self.scan_ids = itertools.count()
        self.rush_on = False

    def draw(self, path):
        return self.sampler.sample(self.env.registry.get_config(f"Shop.{path}"))

    def pack(self, key):
        env, task_id = self.env, next(self.pack_ids)
        report(env, "pack", task_id, key, "queued")
        with self.packers.request() as request:
            yield request
            report(env, "pack", task_id, key, "started")
            yield env.timeout(self.draw("service.packing"))
            finish(env, "pack", task_id, key, {"event_type": "order_packed"})

    def scan(self, key):
        env, task_id = self.env, next(self.scan_ids)
        report(env, "scan", task_id, key, "started")
        yield env.timeout(self.draw("service.checking"))
        finish(env, "scan", task_id, key, {"event_type": "scanned"})

    # --8<-- [start:options]
    def orders(self):
        """A fixed gap, a first order at 5 s, and a number of orders drawn once."""
        sequence = self.sampler.generator("arrivals.orders.max_events")
        yield self.env.timeout(5)
        for number in range(1, sequence.geometric(0.25) + 1):
            self.env.process(self.pack(f"orders-{number}"))
            yield self.env.timeout(10)

    def parties(self):
        """Several orders at a time: 0 starts nobody."""
        sizes = self.sampler.generator("arrivals.parties.group")
        numbers = itertools.count(1)
        while True:
            yield self.env.timeout(self.draw("arrival.parties"))
            for _ in range(sizes.poisson(2)):
                self.env.process(self.pack(f"parties-{next(numbers)}"))

    def scanner(self, number):
        """One of three scanners, which start 2 s apart."""
        yield self.env.timeout(2 * number)
        while True:
            yield self.env.timeout(20)
            self.env.process(self.scan(f"scanner-{number}"))

    def rush(self):
        """A source that starts off, and starts a whole new gap when it is turned on."""
        yield self.env.timeout(60)
        self.rush_on = True
        finish(self.env, "open_rush", 0, "bell-1", {"event_type": "rush_opened"})
        for number in itertools.count(1):
            yield self.env.timeout(self.draw("arrival.rush"))
            if not self.rush_on:
                return
            self.env.process(self.pack(f"rush-{number}"))

    def lull(self):
        """Turns the source of rush off again at 80 s."""
        yield self.env.timeout(80)
        self.rush_on = False
        finish(self.env, "close_rush", 0, "lull-1", {"event_type": "rush_closed"})

    # --8<-- [end:options]

    def app_orders(self):
        for number in itertools.count(1):
            yield self.env.timeout(self.draw("arrival.app_orders"))
            self.env.process(self.pack(f"app_orders-{number}"))


def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its sources."""
    env.registry.register_sim_parameter(PARAMS)
    shop = Shop(env, sampler)
    # --8<-- [start:start]
    # Two orders that exist when the run starts
    for number in (1, 2):
        env.process(shop.pack(f"regulars-{number}"))
    sources = [shop.orders(), shop.parties(), *(shop.scanner(n) for n in range(3))]
    sources += [shop.rush(), shop.lull(), shop.app_orders()]
    return [env.process(source) for source in sources]
    # --8<-- [end:start]


app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until=100)
