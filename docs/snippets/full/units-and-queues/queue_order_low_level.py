"""Queue order: the packers serve express orders first, and the bench where each order is
checked serves the newest one first.

After the run it prints the order in which each kind of queue serves the same four orders.

Run it with: python queue_order_low_level.py
"""

import itertools

from desflow import (
    CapacityConfig,
    ConsoleEgress,
    DistributionConfig,
    DynamicRealtimeEnvironment,
    DynamicResource,
    SimParameter,
    SimulationContext,
)

PARAMS = SimParameter(
    sim_id="Shop",
    arrival={
        "orders": DistributionConfig(dist="exponential", rate=0.4),
        "express": DistributionConfig(dist="exponential", rate=0.1),
    },
    resources={
        "packers": CapacityConfig(current_cap=1, max_cap=4),
        "benches": CapacityConfig(current_cap=1, max_cap=1),
    },
)


def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its arrivals."""
    env.registry.register_sim_parameter(PARAMS)

    # --8<-- [start:resource]
    # Capacity from the registry: 1. The queue is fifo (the default), lifo or priority
    packers = DynamicResource(env, "Shop", "packers", queue="priority")

    def pack_order(env, key, tier):
        with packers.request(priority=tier) as request:
            yield request  # waits until a unit is free
            yield env.timeout(1.5)  # holds the unit for 1.5 s
        # leaving the with block releases the unit
        env.publish_event(key, {"event_type": "order_packed"})
        env.process(check_order(env, key))

    # --8<-- [end:resource]

    # --8<-- [start:queue]
    # The newest order is served first
    benches = DynamicResource(env, "Shop", "benches", queue="lifo")
    # --8<-- [end:queue]

    def check_order(env, key):
        with benches.request() as request:
            yield request
            yield env.timeout(2)
        env.publish_event(key, {"event_type": "order_checked"})

    def arrivals(env, name, tier):
        gap = env.registry.get_config(f"Shop.arrival.{name}")
        for number in itertools.count(1):
            yield env.timeout(sampler.sample(gap))
            env.process(pack_order(env, f"{name}-{number}", tier))

    cancel_and_release(packers)
    return [
        env.process(arrivals(env, "orders", tier=2)),
        env.process(arrivals(env, "express", tier=1)),
    ]


def cancel_and_release(packers):
    """Takes the packer and gives it back by hand, before the first order comes."""
    # --8<-- [start:cancel]
    held = packers.request()  # granted at once: the packer was free
    waiting = packers.request()  # waits behind it

    waiting.cancel()  # leaves the queue at once; it is never granted
    held.cancel()  # granted already, so this releases nothing, as in SimPy
    assert packers.in_use == 1 and packers.queue == []

    released = packers.release(held)  # gives the packer back
    assert released.request is held  # the release is an event that holds its request
    packers.release(held)  # a second release does nothing
    # --8<-- [end:cancel]


# --8<-- [start:served-order]
def served_order(queue):
    """Four requests join while the only bench is busy; returns who is served when."""
    env = DynamicRealtimeEnvironment(factor=0.0)
    env.registry.register_sim_parameter(
        SimParameter(
            sim_id="Shop",
            resources={"benches": CapacityConfig(current_cap=1, max_cap=1)},
        )
    )
    bench = DynamicResource(env, "Shop", "benches", queue=queue)
    served = []

    def use(name, priority, after=0.0):
        yield env.timeout(after)
        # The priority counts only under the priority order
        with bench.request(priority=priority) as request:
            yield request
            served.append(name)
            yield env.timeout(1.0)

    env.process(use("first", 1))  # takes the bench at once
    for name, priority in [
        ("orders-1", 1),
        ("express-1", 0),
        ("orders-2", 1),
        ("express-2", 0),
    ]:
        env.process(use(name, priority, after=0.1))  # all join while it is busy
    env.run(until=10)
    return served[1:]


def print_served_orders():
    for queue in ("fifo", "lifo", "priority"):
        print(f"{queue:<8} {', '.join(served_order(queue))}")


# --8<-- [end:served-order]

# The desflow commands read this context
app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="1 min")
    print_served_orders()
