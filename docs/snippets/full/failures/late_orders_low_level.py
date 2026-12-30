"""Let a Task Fail: an order packed after 12 seconds is refunded, and a check whose
inspection fails is held.

Run it with: python late_orders_low_level.py
"""

import itertools

from desflow import (
    CapacityConfig,
    ConsoleEgress,
    DynamicResource,
    SimParameter,
    SimulationContext,
    TaskFailed,
)

PARAMS = SimParameter(
    sim_id="Shop", resources={"packers": CapacityConfig(current_cap=1, max_cap=1)}
)


def model(env, sampler):
    """Builds the shop in the environment it is given."""
    env.registry.register_sim_parameter(PARAMS)
    packers = DynamicResource(env, "Shop", "packers")

    # --8<-- [start:fail]
    def pack(env, key):
        with packers.request() as request:
            yield request
            yield env.timeout(2)
        if env.now > 12:
            failed = {"status": "failed", "reason": "after the cut-off"}
            env.publish_event(key, failed)
            raise TaskFailed("pack", "after the cut-off")
        env.publish_event(key, {"event_type": "packed"})

    def order(env, key):
        try:
            yield env.process(pack(env, key))
        except TaskFailed as failure:
            # What on_fail would start
            why = {"event_type": "refunded", "why": failure.reason}
            env.publish_event(key, why)

    # --8<-- [end:fail]

    def inspect(env, key):
        yield env.timeout(2)
        if env.now > 12:
            failed = {"status": "failed", "reason": "failed inspection"}
            env.publish_event(key, failed)
            raise TaskFailed("inspect", "failed inspection")
        env.publish_event(key, {"event_type": "inspected"})

    def check(env, key):
        try:
            yield env.process(inspect(env, key))
        except TaskFailed as failure:
            failed = {"status": "failed", "reason": failure.reason}
            env.publish_event(key, failed)
            env.publish_event(key, {"event_type": "held", "why": failure.reason})
        else:
            env.publish_event(key, {"event_type": "checked"})

    def every(env, seconds, task, name):
        for number in itertools.count(1):
            yield env.timeout(seconds)
            env.process(task(env, f"{name}-{number}"))

    env.process(every(env, 5, order, "orders"))
    env.process(every(env, 7, check, "checks"))


# The desflow commands read this context
app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="40 s")
