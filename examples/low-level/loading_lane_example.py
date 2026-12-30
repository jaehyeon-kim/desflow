"""Loading lane: a lane of your own type, a bin that fills up and a put that is not waited for, low-level API.

The low-level version of `builder/loading_lane_example.py`. Carts of parcels wait in a
narrow lane, which holds two. The lane is a store of your own type (`Lane`) that gives
back the newest cart first. A crew loads one cart into the van every 7 seconds. A
supplier pours filler into a bin and leaves without waiting; the bin holds 100, so the
third refill waits for room that never comes. A helper waits until a cart is held outside
the full lane (`putters_waiting` is above 0) and then opens a second lane.

Needs no Docker service. Runs unpaced and ends after 40 simulation seconds.
"""

import itertools
import logging

from desflow import (
    CapacityConfig,
    ConsoleEgress,
    ContainerConfig,
    DistributionConfig,
    DynamicContainer,
    DynamicRealtimeEnvironment,
    DynamicStore,
    Sampler,
    SimParameter,
    StoreBase,
)

logging.basicConfig(
    level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
)

PARAMS = SimParameter(
    sim_id="Shop",
    arrival={
        "express_carts": DistributionConfig(dist="constant", value=3),
        "standard_carts": DistributionConfig(dist="constant", value=5),
        "crew": DistributionConfig(dist="constant", value=7),
        "suppliers": DistributionConfig(dist="constant", value=4),
        "helpers": DistributionConfig(dist="constant", value=15),
    },
    stores={"lane": CapacityConfig(current_cap=2, max_cap=2)},
    # A bin of 100: two refills fill 80 of it, so the third put waits for room
    containers={"filler": ContainerConfig(current_cap=100, max_cap=100)},
)
KIND = {"express_carts": "express", "standard_carts": "standard"}


# --8<-- [start:lane]
class Lane(StoreBase):
    """A store that gives back the newest item, like carts standing nose to tail."""

    def _do_get(self, event):
        if self.items:
            event.succeed(self.items.pop())


def build(env):
    """Builds the lane and the filler, in the builder's order."""
    return {
        # A lane of your own type; it holds two carts
        "lane": DynamicStore(env, "Shop", "lane", type=Lane),
        # The filler holds 100, the capacity in the parameters
        "filler": DynamicContainer(env, "Shop", "filler"),
    }


# --8<-- [end:lane]
def park(env, dock, key, kind, task_id):
    """The cart waits outside while the lane is full, then publishes."""
    payload = {"event_type": "cart_parked", "kind": kind}
    yield dock["lane"].put(payload)
    env.publish_event(key, payload, task="park", instance=task_id)


def load(env, dock, key, task_id):
    """Takes the newest cart in the lane, because of the lane's type."""

    def publish(value):
        env.publish_event(key, value, task="load", instance=task_id)

    publish({"status": "queued"})
    cart = yield dock["lane"].get()
    publish({"status": "started"})
    publish({"event_type": "cart_loaded", "cart": cart})


def refill(env, dock, key, task_id):
    """Starts the refill and leaves; the put is not yielded, so nothing waits for it."""
    dock["filler"].put(40)
    env.publish_event(
        key, {"event_type": "refill_started"}, task="refill", instance=task_id
    )
    yield env.timeout(0)


def call_help(env, dock, key, task_id):
    """Waits until a cart is held outside the full lane, then opens a second lane."""

    def publish(value):
        env.publish_event(key, value, task="call_help", instance=task_id)

    publish({"status": "queued"})
    held = env.event()

    def check():
        if dock["lane"].putters_waiting >= 1 and not held.triggered:
            held.succeed()

    check()
    if not held.triggered:
        # queues=True: the length of the put queue is what the check reads
        env.watch_changes(check, queues=True)
        yield held
        env.unwatch_changes(check)
    publish({"status": "started"})
    publish({"event_type": "second_lane_opened"})


def generator(env, sampler, dock, arrival, task, ids):
    """Spawns `task` for every arrival, keyed express_carts-1 and so on."""
    gap = env.registry.get_config(f"Shop.arrival.{arrival}")
    for number in itertools.count(1):
        yield env.timeout(sampler.sample(gap))
        key = f"{arrival}-{number}"
        extra = (KIND[arrival],) if arrival in KIND else ()
        env.process(task(env, dock, key, *extra, next(ids)))


def processes(env, sampler, dock):
    """The five arrivals, in the builder's order."""
    parks = itertools.count()
    return [
        generator(env, sampler, dock, "express_carts", park, parks),
        generator(env, sampler, dock, "standard_carts", park, parks),
        generator(env, sampler, dock, "crew", load, itertools.count()),
        generator(env, sampler, dock, "suppliers", refill, itertools.count()),
        generator(env, sampler, dock, "helpers", call_help, itertools.count()),
    ]


def run():
    env = DynamicRealtimeEnvironment(factor=0)
    env.registry.register_sim_parameter(PARAMS)
    env.setup_egress([ConsoleEgress()])
    sampler = Sampler(seed=42)
    dock = build(env)
    for process in processes(env, sampler, dock):
        env.process(process)
    try:
        env.run(until=40)
    finally:
        env.teardown()


if __name__ == "__main__":
    run()
