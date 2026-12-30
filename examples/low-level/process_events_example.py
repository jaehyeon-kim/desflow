"""Process events: a one-shot signal, a spawn after a delay, a subscribe and an on: action, low-level API.

The low-level version of `builder/process_events_example.py`. A packer prepares
parcels while the van is out and is told when it is back; a packed order fires the `ready` signal from its own
payload, which a shipper waiting for it reads; and closing time starts a sweep one
second later, as a new entity. In the low-level API each of these is plain SimPy:
`Signal`, an interrupt handled by `env.any_of`, and `simpy.util.start_delayed`.

Needs no containers. Runs unpaced and ends after 12 simulation seconds.
"""

import itertools
import logging

import simpy.util

from desflow import (
    ConsoleEgress,
    DistributionConfig,
    DynamicRealtimeEnvironment,
    Sampler,
    SimParameter,
    Signal,
)

logging.basicConfig(
    level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
)

PARAMS = SimParameter(
    sim_id="Shop",
    arrival={
        "orders": DistributionConfig(dist="constant", value=6),
        "shippers": DistributionConfig(dist="constant", value=7),
        "closers": DistributionConfig(dist="constant", value=9),
        "packers": DistributionConfig(dist="constant", value=8),
    },
    service={
        "packing": DistributionConfig(dist="constant", value=2),
        "driving": DistributionConfig(dist="constant", value=2),
        "sweeping": DistributionConfig(dist="constant", value=1),
        "preparing": DistributionConfig(dist="constant", value=100),
    },
)


class Shop:
    """The shop's signal and counters, shared by its processes."""

    def __init__(self, env, sampler):
        self.env, self.sampler = env, sampler
        self.ready = Signal(env, "ready", once=False)
        self.ids = {}

    def next_id(self, task):
        return next(self.ids.setdefault(task, itertools.count()))

    def publish(self, key, task, task_id, value):
        self.env.publish_event(key, value, task=task, instance=task_id)

    def service(self, name):
        return self.sampler.sample(self.env.registry.get_config(f"Shop.service.{name}"))


# --8<-- [start:ready]
def pack(shop, key):
    """Packs an order, then fires ready with its finished payload."""
    env, task_id = shop.env, shop.next_id("pack")
    shop.publish(
        key,
        "pack",
        task_id,
        {
            "path_id": "Shop.service.packing",
            "sim_id": "Shop",
            "service": "packing",
            "status": "started",
        },
    )
    yield env.timeout(shop.service("packing"))
    payload = {"event_type": "order_packed"}
    shop.publish(key, "pack", task_id, payload)
    shop.ready.fire(payload)


def ship(shop, key):
    """Waits for the ready signal, then ships."""
    task_id = shop.next_id("ship")
    shop.publish(key, "ship", task_id, {"status": "queued"})
    yield shop.ready.wait()
    shop.publish(key, "ship", task_id, {"status": "started"})
    shop.publish(key, "ship", task_id, {"event_type": "order_shipped"})


# --8<-- [end:ready]


def sweep(shop, key):
    """Sweeps the floor, a timed step started after the shop closes."""
    env, task_id = shop.env, shop.next_id("sweep")
    shop.publish(
        key,
        "sweep",
        task_id,
        {
            "path_id": "Shop.service.sweeping",
            "sim_id": "Shop",
            "service": "sweeping",
            "status": "started",
        },
    )
    yield env.timeout(shop.service("sweeping"))
    shop.publish(key, "sweep", task_id, {"event_type": "floor_swept"})


# --8<-- [start:close]
def close(shop, key):
    """Closes the shop and starts a sweep one second later, as a new entity."""
    env, task_id = shop.env, shop.next_id("close")
    shop.publish(key, "close", task_id, {"event_type": "shop_closed"})
    simpy.util.start_delayed(env, sweep(shop, "sweep-1"), 1)
    yield env.timeout(0)


# --8<-- [end:close]


def van_round(shop, key):
    """The van's round: a timed step that ends with its payload."""
    env, task_id = shop.env, shop.next_id("van_round")
    shop.publish(
        key,
        "van_round",
        task_id,
        {
            "path_id": "Shop.service.driving",
            "sim_id": "Shop",
            "service": "driving",
            "status": "started",
        },
    )
    yield env.timeout(shop.service("driving"))
    payload = {"event_type": "van_back"}
    shop.publish(key, "van_round", task_id, payload)
    return payload


# --8<-- [start:prepare]
def prepare(shop, key):
    """Sends the van out, prepares parcels, and is interrupted when the van is back."""
    env, task_id = shop.env, shop.next_id("prepare")
    shop.publish(
        key,
        "prepare",
        task_id,
        {
            "path_id": "Shop.service.preparing",
            "sim_id": "Shop",
            "service": "preparing",
            "status": "started",
        },
    )
    trip = env.process(van_round(shop, key))
    done = yield env.any_of([trip, env.timeout(100)])
    if trip in done:
        cause = {"event": "van_round", "value": trip.value}
        shop.publish(
            key,
            "prepare",
            task_id,
            {
                "path_id": "Shop.service.preparing",
                "sim_id": "Shop",
                "service": "preparing",
                "status": "interrupted",
                "cause": cause,
            },
        )


# --8<-- [end:prepare]

TASKS = {"orders": pack, "shippers": ship, "closers": close, "packers": prepare}


def generator(shop, arrival):
    """Starts the arrival's task for every arrival, keyed orders-1 and so on."""
    env = shop.env
    gap = env.registry.get_config(f"Shop.arrival.{arrival}")
    task = TASKS[arrival]
    for number in itertools.count(1):
        yield env.timeout(shop.sampler.sample(gap))
        env.process(task(shop, f"{arrival}-{number}"))


def build(env, sampler):
    """Builds the shop's signal and counters."""
    return Shop(env, sampler)


def processes(env, sampler, shop):
    """The four arrivals, in the builder's order."""
    return [generator(shop, a) for a in ("orders", "shippers", "closers", "packers")]


def run():
    env = DynamicRealtimeEnvironment(factor=0)
    env.registry.register_sim_parameter(PARAMS)
    env.setup_egress([ConsoleEgress()])
    sampler = Sampler(seed=42)
    shop = build(env, sampler)
    for process in processes(env, sampler, shop):
        env.process(process)
    try:
        env.run(until=12)
    finally:
        env.teardown()


if __name__ == "__main__":
    run()
