"""Labels, low-level API: what a scenario changed, and why, in a file of their own.

Needs the parquet extra, which holds the file writers.
Run it with: python ground_truth_low_level.py
"""

import itertools

from desflow import (
    CapacityConfig,
    ConsoleEgress,
    DistributionConfig,
    DynamicRealtimeEnvironment,
    DynamicResource,
    JsonlStorageEgress,
    Sampler,
    SimParameter,
    SimulationContext,
    Step,
    run_scenario,
)

PARAMS = SimParameter(
    sim_id="Shop",
    arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
    service={"packing": DistributionConfig(dist="constant", value=1.5)},
    resources={"packers": CapacityConfig(current_cap=2, max_cap=5)},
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
    # --8<-- [start:record]
    STEPS = [
        # Changes the rate and publishes a ground-truth record of the change
        Step(
            at=30,
            path="Shop.arrival.orders.rate",
            value=1.5,
            record={"fault": "order_surge", "cause": "flash sale"},
        ),
        # A record with no change, such as a fault planted outside the model
        Step(at=45, record={"fault": "label_printer_offline"}),
    ]
    env.process(run_scenario(env, STEPS, until=60))
    # --8<-- [end:record]
    return [env.process(orders(env, sampler, packers))]


# The desflow commands run this context, which has no sink of its own
app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_low_level(model)

if __name__ == "__main__":
    env = DynamicRealtimeEnvironment(factor=0)
    # --8<-- [start:sinks]
    env.setup_egress(
        [
            # The data under test: events and telemetry, and no label
            ConsoleEgress(format="json"),
            # The labels only, for a scorer that checks what a detector found
            JsonlStorageEgress(default_path="labels/labels.jsonl"),
        ],
        labels=[False, True],
    )
    # --8<-- [end:sinks]
    model(env, Sampler(seed=42))
    try:
        env.run(until=60)
    finally:
        env.teardown()
