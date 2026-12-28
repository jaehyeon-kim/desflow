"""A sink whose events and statistics can both arrive three times or not at all,
low-level API.

Run it with: python fault_streams_low_level.py
"""

import itertools
import logging

from desflow import (
    CapacityConfig,
    ConsoleEgress,
    DistributionConfig,
    Drop,
    DynamicRealtimeEnvironment,
    DynamicResource,
    Faults,
    Repeat,
    Sampler,
    SimParameter,
    SimulationContext,
    SinkFaults,
)

PARAMS = SimParameter(
    sim_id="Shop",
    arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
    service={"packing": DistributionConfig(dist="constant", value=1.5)},
    resources={"packers": CapacityConfig(current_cap=1)},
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
    return [env.process(orders(env, sampler, packers))]


# The desflow commands run this context, which has no sink of its own
app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_low_level(model)

if __name__ == "__main__":
    # The text goes to the log, which Python shows only when it is set up
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    env = DynamicRealtimeEnvironment(factor=0)
    sampler = Sampler(seed=42)
    # --8<-- [start:faults]
    faults = Faults(
        streams=["event", "telemetry"],
        drop=Drop(rate=0.05),
        # Three in all: the record and two copies
        repeat=Repeat(rate=0.05, times=2),
        report_interval="10 min",
    )
    rng = sampler.generator("faults.monitor")
    env.setup_egress(
        [ConsoleEgress()],
        faults=[SinkFaults("monitor", faults, sim_id="Shop", rng=rng)],
    )
    # --8<-- [end:faults]
    env.setup_stats("Shop", "basic")
    model(env, sampler)
    try:
        env.run(until=3600)
    finally:
        env.teardown()
