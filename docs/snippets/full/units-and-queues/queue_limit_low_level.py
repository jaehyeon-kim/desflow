"""Queue limit: a waiting line with a limit, and code that reads how many units are held
and how many orders wait.

A process also prints who holds the packer every 30 seconds.

Run it with: python queue_limit_low_level.py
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
from desflow.resources import QueueFull

PARAMS = SimParameter(
    sim_id="Shop",
    arrival={
        "orders": DistributionConfig(dist="exponential", rate=0.7),
        "gifts": DistributionConfig(dist="exponential", rate=0.2),
        "checks": DistributionConfig(dist="constant", value=20),
    },
    resources={"packers": CapacityConfig(current_cap=1, max_cap=1)},
)


def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its processes."""
    env.registry.register_sim_parameter(PARAMS)

    # --8<-- [start:limits]
    # At most 3 requests wait; a fourth is refused
    packers = DynamicResource(env, "Shop", "packers", queue_limit=3)
    # --8<-- [end:limits]

    # --8<-- [start:conditions]
    def pack_order(env, key):
        # Turn an order away when two are waiting already
        if len(packers.queue) >= 2:
            env.publish_event(key, {"status": "balked"})
            return
        with packers.request() as request:
            yield request
            yield env.timeout(1.5)
        env.publish_event(key, {"event_type": "order_packed"})

    def close_up(env, key):
        # Wait until nobody holds a packer
        if packers.users:
            yield packers.when_idle()
        env.publish_event(key, {"event_type": "packers_idle"})

    # --8<-- [end:conditions]

    def pack_gift(env, key):
        try:
            request = packers.request()
        except QueueFull:  # three are waiting already
            env.publish_event(key, {"status": "balked"})
            return
        with request:
            yield request
            yield env.timeout(1.5)
        env.publish_event(key, {"event_type": "gift_packed"})
        # There is always a free bench, so wrapping needs no resource
        yield env.timeout(1)
        env.publish_event(key, {"event_type": "gift_wrapped"})

    def arrivals(env, name, task):
        gap = env.registry.get_config(f"Shop.arrival.{name}")
        for number in itertools.count(1):
            yield env.timeout(sampler.sample(gap))
            env.process(task(env, f"{name}-{number}"))

    # --8<-- [start:look]
    def look(env):
        """Reads the packers every 30 seconds."""
        while True:
            yield env.timeout(30)
            # The processes holding a unit
            held = [request.proc.name for request in packers.users]
            print(packers.count, "held,", len(packers.queue), "waiting:", held)

    # --8<-- [end:look]

    return [
        env.process(arrivals(env, "orders", pack_order)),
        env.process(arrivals(env, "gifts", pack_gift)),
        env.process(arrivals(env, "checks", close_up)),
        env.process(look(env)),
    ]


# The desflow commands read this context
app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="1 min")
