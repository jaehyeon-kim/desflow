"""Readings of your own from a process, and a reading at each change of a resource.

Run it with: python own_readings_low_level.py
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
    env.setup_stats("Shop", "minimal")
    # --8<-- [start:on-change]
    env.stats.on_change = True  # a reading after each request and release
    # --8<-- [end:on-change]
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

    # --8<-- [start:readings]
    def packers_report(env):
        """Orders waiting per packer, and the live arrival rate, every 30 seconds."""
        while True:
            waiting = len(packers.queue) / max(packers.capacity, 1)
            env.publish_telemetry("Shop.waiting_per_packer", waiting)
            rate = env.registry.get("Shop.arrival.orders.rate").value
            env.publish_telemetry("Shop.arrival_rate", rate)
            yield env.timeout(30)

    # --8<-- [end:readings]

    return [env.process(orders(env)), env.process(packers_report(env))]


# The desflow commands read this context
app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="2 min")
