"""Values that belong together, low-level API.

Customers sign up and place orders. Each order is packed, and one in ten is packed again.
The shop closes at 100 seconds, and night sign-ups start.
Run it with: python task_values_low_level.py
"""

import itertools
from collections import defaultdict, deque

from desflow import (
    CapacityConfig,
    ConsoleEgress,
    DistributionConfig,
    DynamicResource,
    Next,
    Router,
    SimParameter,
    SimulationContext,
    Upstream,
)

PARAMS = SimParameter(
    sim_id="Shop",
    arrival={
        # A sign-up every 10 s on average, and an order every 2 s on average
        "signups": DistributionConfig(dist="exponential", rate=0.1),
        "orders": DistributionConfig(dist="exponential", rate=0.5),
        # Sign-ups after closing
        "night": DistributionConfig(dist="exponential", rate=0.05),
    },
    service={"packing": DistributionConfig(dist="constant", value=1.5)},
    resources={"packers": CapacityConfig(current_cap=2, max_cap=4)},
)


class Shop:
    """The tasks of the shop, and what they remember."""

    def __init__(self, env, sampler):
        self.env = env
        self.sampler = sampler
        self.packers = DynamicResource(env, "Shop", "packers")
        self.numbers = defaultdict(itertools.count)  # one count for each task
        # One packing in ten is done again
        self.route = Router(Next(weights={"pack": 1, "finish": 9}))
        self.route.rng = sampler.generator("route.pack")
        self.customers = []  # each sign-up adds one
        self.totals = deque(maxlen=10)  # the last ten
        self.running = 0.0
        self.is_open = {"night": False}  # an arrival that is off starts nobody

    def finish(self, task, task_id, key, value):
        """The record of a task that has finished, and its statistics."""
        self.env.publish_event(key, value, task=task, instance=task_id)
        self.env.stats.task_finished(task, task_id)

    # --8<-- [start:key]
    def sign_up(self):
        task_id = next(self.numbers["sign_up"])
        customer_id = f"c-{task_id}"
        self.customers.append(customer_id)
        # The record carries the customer id as its key
        self.finish("sign_up", task_id, customer_id, {"customer_id": customer_id})

    # --8<-- [end:key]

    # --8<-- [start:earlier]
    def place_order(self, key):
        task_id = next(self.numbers["place_order"])
        if not self.customers:
            return  # nobody has signed up yet, so there is no order
        draws = self.sampler.generator("tasks.place_order.vars.total")
        total = round(draws.uniform(5, 200), 2)
        self.totals.append(total)
        self.running += total
        draws = self.sampler.generator("tasks.place_order.payload.customer_id")
        customer_id = self.customers[draws.integers(len(self.customers))]
        value = {"customer_id": customer_id, "total": total}
        value["running_total"] = self.running
        self.finish("place_order", task_id, key, value)
        self.env.process(self.pack(key, total))

    # --8<-- [end:earlier]

    # --8<-- [start:draws]
    def pack(self, key, total):
        # Drawn once for each order, so a second packing keeps the box
        boxes = self.sampler.generator("tasks.pack.vars_once.box")
        box = ["small", "large"][boxes.integers(2)]
        following = "pack"
        while following == "pack":
            task_id = next(self.numbers["pack"])
            self.report(task_id, key, "queued")
            with self.packers.request() as request:
                yield request
                self.report(task_id, key, "started")
                # Drawn for each packing, and published when it starts
                weights = self.sampler.generator("tasks.pack.vars.weight")
                weight = round(weights.uniform(0.5, 5), 1)
                self.publish(task_id, key, {"weight": weight})
                service = self.env.registry.get_config("Shop.service.packing")
                yield self.env.timeout(self.sampler.sample(service))
                fee = round(weight * 0.4, 2)
                value = {"box": box, "weight": weight, "fee": fee, "total": total}
                self.finish("pack", task_id, key, value)
            following = self.route.choose(Upstream(task_id, key, {}, value))
        self.finish("finish", next(self.numbers["finish"]), key, DONE)

    # --8<-- [end:draws]

    def publish(self, task_id, key, value):
        self.env.publish_event(key, value, task="pack", instance=task_id)

    def report(self, task_id, key, status):
        """The record of a packing that waits or starts, and its statistics."""
        step = {"path_id": "Shop.service.packing", "sim_id": "Shop"}
        self.publish(task_id, key, {**step, "service": "packing", "status": status})
        stats = self.env.stats
        if status == "queued":
            stats.task_queued("pack", task_id)
        else:
            stats.task_started("pack", task_id)

    # --8<-- [start:carry]
    def close_shop(self):
        yield self.env.timeout(100.0)
        self.finish("close_shop", 0, "closing-1", {"event_type": "shop_closed"})
        self.is_open["night"] = True
        self.day_report(closed_at=self.env.now)

    def day_report(self, closed_at):
        mean_total = sum(self.totals) / len(self.totals)
        value = {"closed_at": closed_at, "mean_total": mean_total}
        self.finish("day_report", 0, "closing-1", value)

    # --8<-- [end:carry]

    def gap(self, arrival):
        config = self.env.registry.get_config(f"Shop.arrival.{arrival}")
        return self.env.timeout(self.sampler.sample(config))

    def signups(self):
        while True:
            yield self.gap("signups")
            self.sign_up()

    def orders(self):
        for number in itertools.count(1):
            yield self.gap("orders")
            self.place_order(f"orders-{number}")

    def night_signups(self):
        while True:
            yield self.gap("night")
            if self.is_open["night"]:
                self.sign_up()


DONE = {"event_type": "order_done"}


def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its arrivals."""
    env.registry.register_sim_parameter(PARAMS)
    shop = Shop(env, sampler)
    sources = [shop.signups(), shop.orders(), shop.close_shop(), shop.night_signups()]
    return [env.process(source) for source in sources]


app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until=150)
