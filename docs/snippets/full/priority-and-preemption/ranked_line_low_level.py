"""A line ranked by a rule of your own, a rule that decides who may take the packer away,
and a record that says how many orders are served and how many wait.

Run it with: python ranked_line_low_level.py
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
    sim_id="Shop",
    resources={"packers": CapacityConfig(current_cap=1, max_cap=3)},
)


def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its arrivals."""
    env.registry.register_sim_parameter(PARAMS)
    keys = {}  # the key of the order that each process packs

    # --8<-- [start:rank]
    packers = DynamicResource(env, "Shop", "packers", queue="priority", preempt=True)

    def ask_for_packer(env, tier):
        # The lowest tier is served first, and equal tiers are served the latest first
        rank = (tier, -env.now)
        # Takes a unit only from a holder whose tier is 2 or more above its own
        urgent = any(holder.priority[0] - tier >= 2 for holder in packers.users)
        return packers.request(priority=rank, preempt=urgent)

    # --8<-- [end:rank]

    def pack(env, key, tier):
        keys[env.active_process] = key
        try:
            with ask_for_packer(env, tier) as request:
                yield request
                yield env.timeout(4)
                # --8<-- [start:read]
                # users lists the requests that hold a unit, and queue the ones that
                # wait, each with its priority, its process and its times
                value = {
                    "event_type": "packed",
                    "in_use": len(packers.users),
                    "waiting": len(packers.queue),
                }
                # --8<-- [end:read]
                env.publish_event(key, value)
        except simpy.Interrupt as interrupt:
            # Another order took the packer
            value = {
                "status": "preempted",
                "resource": "packers",
                "preempted_by": keys[interrupt.cause.by],
                "usage_since": interrupt.cause.usage_since,
            }
            env.publish_event(key, value)
            env.publish_event(key, {"event_type": "apologised"})

    def arrivals(env, name, gap, tier):
        for number in itertools.count(1):
            yield env.timeout(gap)
            env.process(pack(env, f"{name}-{number}", tier))

    return [
        env.process(arrivals(env, "orders", 3, tier=3)),
        env.process(arrivals(env, "rush", 15, tier=1)),
    ]


# The desflow commands read this context
app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="1 min")
