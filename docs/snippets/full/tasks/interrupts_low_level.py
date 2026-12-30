"""Interrupts: a gift that loses its packer to a rush order is packed by hand, and the
label printer jams at 10 seconds and is repaired.

Run it with: python interrupts_low_level.py
"""

import itertools

import simpy

from desflow import (
    CapacityConfig,
    ConsoleEgress,
    DynamicResource,
    SimParameter,
    SimulationContext,
)

PARAMS = SimParameter(
    sim_id="Shop", resources={"packers": CapacityConfig(current_cap=1, max_cap=3)}
)


def model(env, sampler):
    """Builds the shop in the environment it is given."""
    env.registry.register_sim_parameter(PARAMS)
    packers = DynamicResource(env, "Shop", "packers", queue="priority", preempt=True)

    # --8<-- [start:abandon]
    def pack_gift(env, key):
        try:
            with packers.request(priority=1) as request:
                yield request
                yield env.timeout(6)
            env.publish_event(key, {"event_type": "gift_packed"})
        except simpy.Interrupt:
            # Another order took the packer, so the gift is packed by hand instead
            yield env.timeout(6)
            env.publish_event(key, {"event_type": "packed_by_hand"})

    # --8<-- [end:abandon]

    # --8<-- [start:run]
    def print_label(env, key):
        left = 4.0
        while left > 0:
            start = env.now
            try:
                yield env.timeout(left)
                left = 0
            except simpy.Interrupt:
                left -= env.now - start
                yield env.process(retool(env, key, left))  # then the time it had left
        env.publish_event(key, {"event_type": "label_printed"})

    def retool(env, key, left):
        yield env.timeout(1)
        env.publish_event(key, {"event_type": "retooled", "left": left})

    # --8<-- [end:run]

    def rush_pack(env, key):
        with packers.request(priority=0) as request:
            yield request
            yield env.timeout(6)
        env.publish_event(key, {"event_type": "rush_packed"})

    printing = []

    def jam(env):
        """Interrupts every label being printed at 10 seconds."""
        yield env.timeout(10)
        for label in printing:
            if label.is_alive:
                label.interrupt("jam")

    def every(env, seconds, task, name, started):
        for number in itertools.count(1):
            yield env.timeout(seconds)
            started.append(env.process(task(env, f"{name}-{number}")))

    env.process(every(env, 25, pack_gift, "gifts", []))
    env.process(every(env, 28, rush_pack, "rush", []))
    env.process(every(env, 8, print_label, "labels", printing))
    env.process(jam(env))


# The desflow commands read this context
app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="1 min")
