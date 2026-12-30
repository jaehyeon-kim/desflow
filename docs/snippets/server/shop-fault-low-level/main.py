"""The shop that the Server pages upload, low-level API, with a planned fault. An order comes every 2
seconds on average, and two packers take 3 seconds on average to pack one. factor=1
runs it in real time, so there is time to watch it and change it."""

import itertools

from desflow import (
    CapacityConfig,
    DistributionConfig,
    DynamicResource,
    JsonlStorageEgress,
    SimParameter,
    SimulationContext,
)

PARAMS = SimParameter(
    sim_id="Shop",
    arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
    service={"packing": DistributionConfig(dist="normal", mean=3, std=0.5)},
    resources={"packers": CapacityConfig(current_cap=2, max_cap=5)},
)


def pack(env, sampler, packers, task_id):
    """One order: it waits for a packer, is packed, and leaves its record."""
    env.stats.flow_started("orders")
    env.stats.task_queued("pack", task_id)
    with packers.request() as request:
        yield request
        env.stats.task_started("pack", task_id)
        service = env.registry.get_config("Shop.service.packing")
        yield env.timeout(sampler.sample(service))
    env.publish_event(f"orders-{task_id + 1}", {"event_type": "order_packed"})
    env.stats.task_finished("pack", task_id)
    env.stats.flow_finished("orders")


def orders(env, sampler, packers):
    gap = env.registry.get_config("Shop.arrival.orders")
    for task_id in itertools.count():
        yield env.timeout(sampler.sample(gap))
        env.process(pack(env, sampler, packers, task_id))


def model(env, sampler):
    env.registry.register_sim_parameter(PARAMS)
    packers = DynamicResource(env, "Shop", "packers")
    return [env.process(orders(env, sampler, packers))]


app = (
    SimulationContext(sim_id="Shop", factor=1)
    .add_low_level(model)
    # A file in the run's working folder, which the server stores with the run
    .add_egress(JsonlStorageEgress(default_path="out/events.jsonl"))
)

# --8<-- [start:fault]
app.add_step(at="5 min", path="Shop.resources.packers.current_cap", value=1)
app.add_step(at="15 min", path="Shop.resources.packers.current_cap", value=2)
# --8<-- [end:fault]
