"""The Actions on Events page, low-level: what happens at the moment an event fires.

Runs one closing time and checks what each part did.
"""

import simpy
from simpy.events import URGENT

from desflow import (
    DistributionConfig,
    DynamicRealtimeEnvironment,
    SimParameter,
)

env = DynamicRealtimeEnvironment(factor=0)
env.registry.register_sim_parameter(
    SimParameter(
        sim_id="Shop",
        arrival={"orders": DistributionConfig(dist="constant", value=3)},
    )
)
seen: list = []


# --8<-- [start:on-end]
def by_hand(env):
    """Packs by hand until somebody stops it."""
    try:
        yield env.timeout(100)
    except simpy.Interrupt as stop:
        seen.append((env.now, "packing stopped", stop.cause))


def close(env):
    yield env.timeout(10)
    return {"event_type": "closed"}


def remind(env, reminder):
    yield env.timeout(5)
    reminder.succeed("last parcels")


def when_closed(event):
    """Runs at the moment the task ends: stop the packing by hand, make the orders come
    every 6 seconds, and remind the couriers 5 seconds later."""
    if packing.is_alive:
        packing.interrupt("closing")
    env.registry.update("Shop.arrival.orders.value", 6)
    env.process(remind(env, reminder))


packing = env.process(by_hand(env))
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
        yield env.timeout(60)
    except simpy.Interrupt as stop:
        seen.append((env.now, f"{key} stopped", stop.cause))


def sweep(env):
    yield env.timeout(2)
    seen.append((env.now, "swept", None))


def close_shop(env, checks):
    """Stop each order still being checked, and start a sweep 2 seconds later."""
    yield closing
    for one in checks:
        if one.is_alive:
            one.interrupt("closing")
    env.process(sweep(env))


checks = [env.process(check(env, key)) for key in ("orders-1", "orders-2")]
env.process(close_shop(env, checks))
# --8<-- [end:stop-work]

# --8<-- [start:listen]
logged = env.event()


def log_it(event):
    logged.succeed("closing seen")


closing.callbacks.append(log_it)  # called once, when closing fires
# --8<-- [end:listen]

# --8<-- [start:fail]
stock_count = env.event()


def count_stock(env):
    yield env.timeout(12)
    # Whoever waits for stock_count receives this error
    stock_count.fail(RuntimeError("5 boxes missing"))
    stock_count.defused = True  # it does not stop the run when nobody waits


env.process(count_stock(env))
# One event for each lane, as a family of three signals
lanes = {number: env.event() for number in range(3)}
# --8<-- [end:fail]

if __name__ == "__main__":
    try:
        env.run(until=30)
    finally:
        env.teardown()
    assert seen == [
        (10, "packing stopped", "closing"),
        (10, "orders-1 stopped", "closing"),
        (10, "orders-2 stopped", "closing"),
        (12, "swept", None),
    ]
    assert last_call.processed and logged.value == "closing seen"
    assert reminder.value == "last parcels"
    assert env.registry.get("Shop.arrival.orders.value").value == 6
