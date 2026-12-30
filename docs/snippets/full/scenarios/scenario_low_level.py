"""A shop with a scripted experiment, low-level API: a second packer comes and goes.

Run it with: python scenario_low_level.py
"""

import itertools

from desflow import (
    CapacityConfig,
    ConsoleEgress,
    DistributionConfig,
    DynamicResource,
    SimParameter,
    SimulationContext,
    Step,
    run_scenario,
)

PARAMS = SimParameter(
    sim_id="Shop",
    # An order every 5 s on average (rate 0.2), 2.5 s from 1 min
    arrival={"orders": DistributionConfig(dist="exponential", rate=0.2)},
    service={"packing": DistributionConfig(dist="normal", mean=4, std=1)},
    resources={"packers": CapacityConfig(current_cap=1, max_cap=3)},
)


def pack_order(env, sampler, packers, key, task_id):
    """One order: it waits for a packer, is packed, and reports each step."""
    path = "Shop.service.packing"

    def publish(value):
        env.publish_event(key, value, task="pack_order", instance=task_id)

    step = {"path_id": path, "sim_id": "Shop", "service": "packing"}
    publish({**step, "status": "queued"})
    env.stats.task_queued("pack_order", task_id)
    with packers.request() as request:
        yield request
        publish({**step, "status": "started"})
        env.stats.task_started("pack_order", task_id)
        yield env.timeout(sampler.sample(env.registry.get_config(path)))
        publish({"event_type": "order_packed"})
        env.stats.task_finished("pack_order", task_id)


def orders(env, sampler, packers):
    gap = env.registry.get_config("Shop.arrival.orders")
    for task_id in itertools.count():
        yield env.timeout(sampler.sample(gap))
        env.process(pack_order(env, sampler, packers, f"orders-{task_id + 1}", task_id))


def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its arrivals."""
    env.registry.register_sim_parameter(PARAMS)
    packers = DynamicResource(env, "Shop", "packers")
    # --8<-- [start:steps]
    STEPS = [
        Step(at=30, path="Shop.resources.packers.current_cap", value=2),
        Step(at="1 min", path="Shop.arrival.orders.rate", value=0.4),
        Step(at="2 min", path="Shop.resources.packers.current_cap", value=1),
    ]
    env.process(run_scenario(env, STEPS, until=180))
    # --8<-- [end:steps]
    return [env.process(orders(env, sampler, packers))]


app = SimulationContext(sim_id="Shop", factor=0, random_seed=1)
app.add_low_level(model)
# The packers' capacity and queue every 10 seconds, to see each change land
app.with_stats("minimal")

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="3 min")
