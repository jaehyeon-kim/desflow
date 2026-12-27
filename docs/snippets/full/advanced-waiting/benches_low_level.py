"""Pick a Member of a Family: an order goes to the bench with the shortest line, and each
order has a reply signal of its own.

Run it with: python benches_low_level.py
"""

import itertools

from desflow import (
    CapacityConfig,
    ConsoleEgress,
    DynamicResource,
    SimParameter,
    SimulationContext,
)

ONE = CapacityConfig(current_cap=1, max_cap=1)
PARAMS = SimParameter(
    sim_id="Shop", resources={f"bench[{number}]": ONE for number in range(3)}
)


def model(env, sampler):
    """Builds the shop in the environment it is given."""
    env.registry.register_sim_parameter(PARAMS)

    # --8<-- [start:family]
    # Three benches, each an ordinary resource of one unit with its own line
    benches = {n: DynamicResource(env, "Shop", f"bench[{n}]") for n in range(3)}
    replies = {}  # one event for each order, made at its first use

    def pack(env, number):
        # The bench with the fewest users and waiting requests
        bench = min(benches.values(), key=lambda one: one.in_use + len(one.queue))
        with bench.request() as request:
            yield request
            yield env.timeout(4)
        env.publish_event(f"orders-{number}", {"event_type": "packed"})
        replies.setdefault(number, env.event()).succeed("thanks")
        env.publish_event(f"orders-{number}", {"event_type": "thanked"})

    def customer(env, number):
        yield replies.setdefault(number, env.event())
        env.publish_event(f"customers-{number}", {"event_type": "reply_heard"})

    # --8<-- [end:family]

    def orders(env):
        for number in itertools.count(1):
            yield env.timeout(2)
            env.process(pack(env, number))
            env.process(customer(env, number))

    env.process(orders(env))


# The desflow commands read this context
app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="30 s")
