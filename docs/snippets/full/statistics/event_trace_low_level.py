"""The event trace: one record for each event the environment processes.

Run it with: python event_trace_low_level.py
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

PARAMS = SimParameter(
    sim_id="Shop",
    # An order every 1.67 s on average (rate 0.6)
    arrival={"orders": DistributionConfig(dist="exponential", rate=0.6)},
    service={"packing": DistributionConfig(dist="gamma", shape=4, scale=0.75)},
    resources={"packers": CapacityConfig(current_cap=2, max_cap=5)},
)


def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its processes."""
    env.registry.register_sim_parameter(PARAMS)
    packers = DynamicResource(env, "Shop", "packers")

    def pack_order(env, key):
        with packers.request() as request:
            yield request
            time = env.registry.get_config("Shop.service.packing")
            yield env.timeout(sampler.sample(time))
        env.publish_event(key, {"event_type": "order_packed"})

    def orders(env):
        gap = env.registry.get_config("Shop.arrival.orders")
        for number in itertools.count(1):
            yield env.timeout(sampler.sample(gap))
            env.process(pack_order(env, f"orders-{number}"))

    return [env.process(orders(env))]


# The desflow commands read this context
app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_low_level(model)

# --8<-- [start:trace]
# Only a sink with when="trace" receives the trace records
app.add_egress(ConsoleEgress(format="json"), when="trace")
app.with_stats("none", trace=True)
# --8<-- [end:trace]

if __name__ == "__main__":
    app.run(until=10)
