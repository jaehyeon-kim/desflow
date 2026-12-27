"""Task priority: express orders are packed before the regular orders that wait.

Run it with: python task_priority_low_level.py
"""

import itertools

from desflow import (
    CapacityConfig,
    ConsoleEgress,
    DistributionConfig,
    DynamicResource,
    Entity,
    SimParameter,
    SimulationContext,
)

PARAMS = SimParameter(
    sim_id="Shop",
    # An order every 2 s on average (rate 0.5), and an express order every 10 s
    arrival={
        "orders": DistributionConfig(dist="exponential", rate=0.5),
        "express": DistributionConfig(dist="exponential", rate=0.1),
    },
    resources={"packers": CapacityConfig(current_cap=1, max_cap=4)},
)


def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its arrivals."""
    env.registry.register_sim_parameter(PARAMS)
    packers = DynamicResource(env, "Shop", "packers", queue="priority")

    # --8<-- [start:priority]
    def pack_order(env, entity):
        # The order's own number when it joins the queue; without one it is 0
        with packers.request(priority=entity.attributes["tier"]) as request:
            yield request
            yield env.timeout(1.5)
        env.publish_event(entity.key, {"event_type": "order_packed"})

    # --8<-- [end:priority]

    def arrivals(env, name, tier):
        gap = env.registry.get_config(f"Shop.arrival.{name}")
        for number in itertools.count(1):
            yield env.timeout(sampler.sample(gap))
            order = Entity(f"{name}-{number}", name, {"tier": tier})
            env.process(pack_order(env, order))

    return [
        env.process(arrivals(env, "orders", tier=2)),
        env.process(arrivals(env, "express", tier=1)),
    ]


# The desflow commands read this context
app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="1 min")
