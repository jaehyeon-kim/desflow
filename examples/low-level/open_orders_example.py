"""Open orders: when the orders in the shop now will be approved, low-level API.

The low-level version of `builder/open_orders_example.py`. The run starts with four
orders. Ana and Ben have begun one each, and two wait for the next free clerk. Ana works
faster than Ben, and Cy starts work after 25 minutes. New orders arrive meanwhile. Each
approval says which clerk gave it.

Needs no containers. Runs unpaced and ends after one simulation hour.
"""

import itertools
import logging

from desflow import (
    ConsoleEgress,
    DistributionConfig,
    DynamicRealtimeEnvironment,
    Sampler,
    SimParameter,
    Unit,
    UnitResource,
)

logging.basicConfig(
    level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
)

PARAMS = SimParameter(
    sim_id="Shop",
    arrival={"orders": DistributionConfig(dist="exponential", rate=0.002)},
)
WORK = 600


# --8<-- [start:open]
UNITS = {
    "ana": Unit(speed=1.25),  # does 10 minutes of work in 8
    "ben": Unit(speed=0.8),
    "cy": Unit(on_duty=False),
}
# The orders in service come first, so Ana and Ben take them. The others wait in the
# order of their arrival.
IN_SERVICE = {"open-1": 120, "open-2": 240}
WAITING = ["open-3", "open-4"]


def approve(env, clerks, key, task_id, passed=0, new=True):
    """Approves one order, whose service has gone on for `passed` seconds."""

    def publish(value):
        env.publish_event(key, value, task="approve", instance=task_id)

    if new:
        publish({"status": "queued"})
    with clerks.request() as request:
        yield request
        publish({"status": "started"})
        yield env.timeout(WORK / request.unit.speed - passed)
        publish({"event_type": "order_approved", "clerk": request.unit.name})


def start_cy(env):
    """Cy starts work after 25 minutes."""
    yield env.timeout(1500)
    env.registry.update("Shop.resources.clerks.units.cy.on_duty", True)


def processes(env, sampler, clerks):
    """The open orders, then the arrivals and the change."""
    numbers = itertools.count()
    in_service = [
        approve(env, clerks, key, next(numbers), passed, new=False)
        for key, passed in IN_SERVICE.items()
    ]
    waiting = [approve(env, clerks, key, next(numbers), new=False) for key in WAITING]
    arrivals = order_generator(env, sampler, clerks, numbers)
    return [*in_service, *waiting, arrivals, start_cy(env)]


# --8<-- [end:open]
def order_generator(env, sampler, clerks, numbers):
    """Starts an order for each arrival, keyed orders-1, orders-2 and so on."""
    gap = env.registry.get_config("Shop.arrival.orders")
    for number in itertools.count(1):
        yield env.timeout(sampler.sample(gap))
        env.process(approve(env, clerks, f"orders-{number}", next(numbers)))


def build(env):
    """Builds the clerks."""
    return UnitResource(env, "Shop", "clerks", units=UNITS)


def run():
    env = DynamicRealtimeEnvironment(factor=0)
    env.registry.register_sim_parameter(PARAMS)
    env.setup_egress([ConsoleEgress()])
    sampler = Sampler(seed=42)
    clerks = build(env)
    for process in processes(env, sampler, clerks):
        env.process(process)
    try:
        env.run(until=3600)
    finally:
        env.teardown()


if __name__ == "__main__":
    run()
