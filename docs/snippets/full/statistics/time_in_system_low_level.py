"""The mean time that an order spends in the shop, from its arrival to its last task.

Run it with: desflow run time_in_system_low_level.py --until 1h --replications 10 --measure tasks.visit.wait_mean
"""

import itertools

from desflow import (
    CapacityConfig,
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
    env.setup_stats("Shop", "typical")
    packers = DynamicResource(env, "Shop", "packers")

    # --8<-- [start:visit]
    def visit(env, key, task_id):
        # The wait of the task "visit" is the whole time from arrival to last step
        env.stats.task_queued("visit", task_id)
        with packers.request() as request:
            yield request
            packing = env.registry.get_config("Shop.service.packing")
            yield env.timeout(sampler.sample(packing))
        env.publish_event(key, {"event_type": "order_packed"})
        yield env.timeout(1)  # the label
        env.publish_event(key, {"event_type": "order_labelled"})
        env.stats.task_started("visit", task_id)
        env.stats.task_finished("visit", task_id)

    # --8<-- [end:visit]

    def orders(env):
        gap = env.registry.get_config("Shop.arrival.orders")
        for task_id in itertools.count():
            yield env.timeout(sampler.sample(gap))
            env.process(visit(env, f"orders-{task_id + 1}", task_id))

    return env.process(orders(env))


# The desflow commands read this context
app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_low_level(model)
