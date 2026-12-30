"""An order that is checked, wrapped, packed and shipped, low-level API.

Gifts are wrapped, one order in ten is packed again, and orders wait for a delivery when
the stock is empty. Returns are inspected.
Run it with: python task_flow_low_level.py
"""

import itertools
from collections import defaultdict

from desflow import (
    CapacityConfig,
    ConsoleEgress,
    ContainerConfig,
    DistributionConfig,
    DynamicContainer,
    DynamicResource,
    Entity,
    Next,
    Router,
    Rule,
    SimParameter,
    SimulationContext,
    Upstream,
)

PARAMS = SimParameter(
    sim_id="Shop",
    arrival={
        "orders": DistributionConfig(dist="exponential", rate=0.5),
        "gifts": DistributionConfig(dist="exponential", rate=0.1),
        "deliveries": DistributionConfig(dist="constant", value=30),
        "returns": DistributionConfig(dist="exponential", rate=0.05),
    },
    service={
        "packing": DistributionConfig(dist="constant", value=1.5),
        "wrapping": DistributionConfig(dist="constant", value=3),
        "supplying": DistributionConfig(dist="constant", value=30),
    },
    resources={"packers": CapacityConfig(current_cap=2, max_cap=4)},
    containers={"stock": ContainerConfig(current_cap=100, max_cap=100, level=10)},
)


class Shop:
    """The tasks. Each takes the order, and returns the name of the next task."""

    def __init__(self, env, sampler):
        self.env = env
        self.sampler = sampler
        self.packers = DynamicResource(env, "Shop", "packers")
        self.stock = DynamicContainer(env, "Shop", "stock")
        self.numbers = defaultdict(itertools.count)  # one count for each task
        # --8<-- [start:weights]
        # Weights draw from a generator: the routing task's own stream, as the builder's do
        self.after_packing = Router(Next(weights={"ship_order": 9, "pack_order": 1}))
        self.after_packing.rng = sampler.generator("route.pack_order")
        # --8<-- [end:weights]

    def flow(self, task, order):
        """Takes an order from task to task, until there is no next one."""
        while task is not None:
            task = yield from getattr(self, task)(order, next(self.numbers[task]))

    def start(self, task, task_id, order, service, status="started"):
        """The record of a task that waits or starts, and its statistics."""
        step = {"path_id": f"Shop.service.{service}", "sim_id": "Shop"}
        value = {**step, "service": service, "status": status}
        self.env.publish_event(order.key, value, task=task, instance=task_id)
        stats = self.env.stats
        (stats.task_queued if status == "queued" else stats.task_started)(task, task_id)

    def finish(self, task, task_id, order, value):
        """The record of a task that has finished, and its statistics."""
        self.env.publish_event(order.key, value, task=task, instance=task_id)
        self.env.stats.task_finished(task, task_id)

    def work(self, service):
        """The time that a service takes."""
        config = self.env.registry.get_config(f"Shop.service.{service}")
        return self.env.timeout(self.sampler.sample(config))

    # --8<-- [start:condition]
    # The same rules as next, as a Router; choose() returns the next task's name
    route = Router(
        Next(
            when=[
                Rule(condition="level.stock == 0", task="backorder"),
                Rule(
                    condition="payload.total >= 100 or attr.gift == 1", task="wrap_gift"
                ),
            ],
            default="pack_order",
        )
    )

    def check_order(self, order, task_id):
        yield self.env.timeout(0)
        value = {"total": 80}
        self.finish("check_order", task_id, order, value)
        finished = Upstream(task_id, order.key, order.attributes, value)
        return self.route.choose(finished, self.env, levels={"stock": self.stock})

    # --8<-- [end:condition]

    # --8<-- [start:set]
    def backorder(self, order, task_id):
        self.start("backorder", task_id, order, "supplying")
        yield self.work("supplying")
        self.finish("backorder", task_id, order, {"event_type": "order_backordered"})
        order.attributes["backordered"] = 1  # changed when the task finishes
        return "check_order"

    # --8<-- [end:set]

    def wrap_gift(self, order, task_id):
        self.start("wrap_gift", task_id, order, "wrapping")
        yield self.work("wrapping")
        self.finish("wrap_gift", task_id, order, {"event_type": "gift_wrapped"})
        return "pack_order"

    # --8<-- [start:pack]
    def pack_order(self, order, task_id):
        self.start("pack_order", task_id, order, "packing", "queued")
        with self.packers.request() as request:
            yield request
            yield self.stock.get(1)
            self.start("pack_order", task_id, order, "packing")
            yield self.work("packing")
            value = {"event_type": "order_packed"}
            self.finish("pack_order", task_id, order, value)
        finished = Upstream(task_id, order.key, order.attributes, value)
        return self.after_packing.choose(finished)

    # --8<-- [end:pack]

    def ship_order(self, order, task_id):
        yield self.env.timeout(0)
        value = {
            "event_type": "order_shipped",
            "gift": order.attributes.get("gift"),
            "backordered": order.attributes.get("backordered"),
        }
        self.finish("ship_order", task_id, order, value)

    def restock(self, delivery, task_id):
        yield self.stock.put(20)
        self.finish("restock", task_id, delivery, {"event_type": "stock_delivered"})

    # --8<-- [start:upstream]
    def inspect_return(self, order, task_id):
        """Inspects a return, and then hands what was paid to the refund."""
        yield self.env.timeout(0)
        found = {"ok": False, "paid": 80}
        self.finish("inspect_return", task_id, order, found)
        if not found["ok"]:
            self.refund(order, next(self.numbers["refund"]), amount=found["paid"])

    def refund(self, order, task_id, amount):
        value = {"event_type": "refunded", "amount": amount}
        self.finish("refund", task_id, order, value)

    # --8<-- [end:upstream]


# --8<-- [start:attributes]
# Each order starts with these attributes
ATTRIBUTES = {"orders": {"gift": 0}, "gifts": {"gift": 1}}


def arrivals(env, sampler, shop, name, task):
    """Starts an entity at each arrival of `name`, with a copy of its attributes."""
    gap = env.registry.get_config(f"Shop.arrival.{name}")
    for number in itertools.count(1):
        yield env.timeout(sampler.sample(gap))
        order = Entity(f"{name}-{number}", name, dict(ATTRIBUTES.get(name, {})))
        env.process(shop.flow(task, order))


# --8<-- [end:attributes]


# --8<-- [start:keys]
def returns(env, sampler, shop):
    gap = env.registry.get_config("Shop.arrival.returns")
    for number in itertools.count(1):
        yield env.timeout(sampler.sample(gap))
        # ret-00001, ret-00002 instead of returns-1
        order = Entity(f"ret-{number:05d}", "returns")
        env.process(shop.flow("inspect_return", order))


# --8<-- [end:keys]


def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its arrivals."""
    env.registry.register_sim_parameter(PARAMS)
    shop = Shop(env, sampler)
    return [
        env.process(arrivals(env, sampler, shop, "orders", "check_order")),
        env.process(arrivals(env, sampler, shop, "gifts", "check_order")),
        env.process(arrivals(env, sampler, shop, "deliveries", "restock")),
        env.process(returns(env, sampler, shop)),
    ]


app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="2 min")
