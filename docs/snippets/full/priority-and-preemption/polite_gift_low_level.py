"""Preemption: a gift goes to the front of the line, but never takes the packer from a
regular order.

Run it with: python polite_gift_low_level.py
"""

import itertools

from desflow import (
    CapacityConfig,
    ConsoleEgress,
    DynamicResource,
    SimParameter,
    SimulationContext,
)

PARAMS = SimParameter(
    sim_id="Shop",
    resources={"packers": CapacityConfig(current_cap=1, max_cap=1)},
)


def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its arrivals."""
    env.registry.register_sim_parameter(PARAMS)
    packers = DynamicResource(env, "Shop", "packers", queue="priority", preempt=True)

    def pack_order(env, key):
        with packers.request(priority=1) as request:
            yield request
            yield env.timeout(4)
        env.publish_event(key, {"event_type": "order_packed"})

    # --8<-- [start:no-preempt]
    def pack_gift(env, key):
        # Served before any regular order that waits, but waits for the packer to be free
        with packers.request(priority=0, preempt=False) as request:
            yield request
            yield env.timeout(4)
        env.publish_event(key, {"event_type": "gift_packed"})

    # --8<-- [end:no-preempt]

    def arrivals(env, name, gap, task):
        for number in itertools.count(1):
            yield env.timeout(gap)
            env.process(task(env, f"{name}-{number}"))

    return [
        env.process(arrivals(env, "orders", 3, pack_order)),
        env.process(arrivals(env, "gifts", 10, pack_gift)),
    ]


# The desflow commands read this context
app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="1 min")
