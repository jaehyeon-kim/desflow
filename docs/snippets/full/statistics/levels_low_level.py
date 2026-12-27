"""Statistics of level typical every minute, and a process that publishes two readings of
its own every 30 seconds.

Run it with: python levels_low_level.py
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
    # --8<-- [start:levels]
    env.setup_stats("Shop", "typical", interval=60)  # before or after the resources
    # --8<-- [end:levels]
    packers = DynamicResource(env, "Shop", "packers")  # adds itself to env.stats

    def pack_order(env, key, task_id):
        path_id = "Shop.service.packing"
        # --8<-- [start:report]
        # A low-level task reports its own steps to the statistics
        env.stats.task_queued("pack_order", task_id)
        with packers.request() as request:
            yield request
            env.stats.task_started("pack_order", task_id)
            yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
        env.stats.task_finished("pack_order", task_id)
        env.stats.flow_finished("orders")  # the order leaves the shop
        # --8<-- [end:report]
        env.publish_event(key, {"event_type": "order_packed"})

    def orders(env):
        gap = env.registry.get_config("Shop.arrival.orders")
        for task_id in itertools.count():
            yield env.timeout(sampler.sample(gap))
            env.stats.flow_started("orders")  # the order enters the shop
            env.process(pack_order(env, f"orders-{task_id + 1}", task_id))

    # --8<-- [start:custom]
    def packers_report(env):
        """Orders waiting per packer, and the live arrival rate, every 30 seconds."""
        while True:
            waiting = len(packers.queue) / max(packers.capacity, 1)
            env.publish_telemetry("Shop.waiting_per_packer", waiting)
            rate = env.registry.get("Shop.arrival.orders.rate").value
            env.publish_telemetry("Shop.arrival_rate", rate)
            yield env.timeout(30)

    # --8<-- [end:custom]

    return [env.process(orders(env)), env.process(packers_report(env))]


# The desflow commands read this context
app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="2 min")
    # --8<-- [start:read]
    # Every statistic the level publishes, by its published name
    readings = app.env.stats.readings()
    print(f"mean wait {readings['Shop.stats.tasks.pack_order.wait_mean']:.2f} s")
    # --8<-- [end:read]
