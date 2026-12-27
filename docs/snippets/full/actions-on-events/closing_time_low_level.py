"""Do Something When a Task Ends: the shop closes at 40 seconds. That stops the work that
still runs, changes how often orders come, and tells the couriers.

Run it with: python closing_time_low_level.py
"""

import itertools

import simpy
from simpy.events import URGENT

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
    arrival={"orders": DistributionConfig(dist="constant", value=3)},
    resources={"packers": CapacityConfig(current_cap=1, max_cap=1)},
)


def model(env, sampler):
    """Builds the shop in the environment it is given."""
    env.registry.register_sim_parameter(PARAMS)
    packers = DynamicResource(env, "Shop", "packers", queue="priority", preempt=True)
    by_hand = []  # the packing by hand that was started
    checks = []  # the checks that were started

    def pack(env, key):
        try:
            with packers.request(priority=1) as request:
                yield request
                yield env.timeout(2.5)
            env.publish_event(key, {"event_type": "packed"})
        except simpy.Interrupt:
            # The rush order took the packer
            by_hand.append(env.process(pack_by_hand(env, key)))

    def rush_pack(env):
        yield env.timeout(39)
        with packers.request(priority=0) as request:
            yield request
            yield env.timeout(2.5)
        env.publish_event("rush-1", {"event_type": "rush_packed"})

    # --8<-- [start:on-end]
    def pack_by_hand(env, key):
        """Packs by hand, until it is done or somebody stops it."""
        try:
            yield env.timeout(2.5)
            env.publish_event(key, {"event_type": "packed_by_hand"})
        except simpy.Interrupt as stop:
            stopped = {"status": "interrupted", "cause": stop.cause}
            env.publish_event(key, stopped)

    def close(env):
        yield env.timeout(40)
        env.publish_event("closer-1", {"event_type": "closed"})

    def remind(env):
        yield env.timeout(5)
        reminder.succeed("last parcels")

    def when_closed(event):
        """Runs at the moment the task ends: stop the packing by hand, make the orders
        come every 6 seconds, and remind the couriers 5 seconds later."""
        for packing in by_hand:
            if packing.is_alive:
                packing.interrupt("closing")
        env.registry.update("Shop.arrival.orders.value", 6)
        env.process(remind(env))

    reminder = env.event()
    closing = env.process(close(env))
    closing.callbacks.append(when_closed)
    # --8<-- [end:on-end]

    # --8<-- [start:urgent]
    last_call = env.event()

    def tell_couriers(event):
        """Runs before anything else that happens at closing time."""
        last_call._ok, last_call._value = True, None
        env.schedule(last_call, URGENT)

    closing.callbacks.append(tell_couriers)
    # --8<-- [end:urgent]

    # --8<-- [start:stop-work]
    def check(env, key):
        """Checks one order, and stops when the shop closes."""
        try:
            yield env.timeout(2)
            env.publish_event(key, {"event_type": "checked"})
            env.process(pack(env, key))
        except simpy.Interrupt as stop:
            stopped = {"status": "interrupted", "cause": stop.cause}
            env.publish_event(key, stopped)

    def sweep(env):
        yield env.timeout(2)
        env.publish_event("sweep-1", {"event_type": "swept"})

    def close_shop(env):
        """Stop each order still being checked, and start a sweep 2 seconds later."""
        yield closing
        for one in checks:
            if one.is_alive:
                one.interrupt("closing")
        env.process(sweep(env))

    env.process(close_shop(env))
    # --8<-- [end:stop-work]

    def orders(env):
        gap = env.registry.get_config("Shop.arrival.orders")
        for number in itertools.count(1):
            yield env.timeout(sampler.sample(gap))
            checks.append(env.process(check(env, f"orders-{number}")))

    def couriers(env):
        """The couriers hear the last call, and then the reminder."""
        yield last_call
        env.publish_event("couriers-1", {"event_type": "last_call_heard"})
        about = yield reminder
        env.publish_event("couriers-1", {"event_type": "reminded", "about": about})

    env.process(orders(env))
    env.process(rush_pack(env))
    env.process(couriers(env))


# The desflow commands read this context
app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="1 min")
