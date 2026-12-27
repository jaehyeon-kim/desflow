"""Delivery faults: records that arrive late, twice, damaged or not at all, low-level API.

The low-level version of `builder/faults_example.py`. Two sinks receive the orders a
shop packs in one hour. The files sent_*.jsonl hold every record once and in order.
received_*.jsonl hold what a pipeline would get: of the finished orders, some are
missing, repeated, corrected later or lack their weight, and some have a wrong
timestamp. From 20 to 30 minutes three in ten also arrive up to 5 minutes late.
labels_*.jsonl say when each fault began and ended.

Needs no containers. Runs unpaced and ends after 1 simulation hour.
"""

import itertools
import logging
from datetime import datetime, timezone

from desflow import (
    CapacityConfig,
    ChangeValue,
    Delay,
    DistributionConfig,
    Drop,
    DynamicRealtimeEnvironment,
    DynamicResource,
    Faults,
    JsonlStorageEgress,
    NullField,
    Repeat,
    Sampler,
    ShiftTime,
    SimParameter,
    SinkFaults,
    Step,
    run_scenario,
)

logging.basicConfig(
    level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
)

START = datetime(2026, 1, 5, 9, tzinfo=timezone.utc)
PARAMS = SimParameter(
    sim_id="Shop",
    arrival={"orders": DistributionConfig(dist="exponential", rate=0.4)},
    service={"packing": DistributionConfig(dist="gamma", shape=4, scale=1)},
    resources={"packers": CapacityConfig(current_cap=2)},
)


# --8<-- [start:faults]
def is_packed(record):
    """Only a finished order can be faulted."""
    return record["value"].get("event_type") == "order_packed"


def pipeline_faults(sampler):
    """The faults of the second sink. A setting that is drawn is a function."""
    late = sampler.generator("egress.1.faults.delay.seconds")
    weight = sampler.generator("egress.1.faults.change_value.fields.weight")
    return SinkFaults(
        "pipeline",
        Faults(
            where=is_packed,
            drop=Drop(rate=0.02),
            repeat=Repeat(rate=0.03),
            # No record is late until the scenario raises the rate
            delay=Delay(rate=0, seconds=lambda rng: late.uniform(60, 300)),
            null_field=NullField(rate=0.02, fields=["weight"]),
            shift_time=ShiftTime(rate=0.01, seconds="-1 h"),
            # A second record with the same key and another weight, as a correction
            change_value=ChangeValue(
                rate=0.02, fields={"weight": lambda rng: float(weight.uniform(1, 5))}
            ),
        ),
        sim_id="Shop",
        rng=sampler.generator("faults.pipeline"),
    )


def add_sinks(env, sampler):
    env.setup_egress(
        [
            # What the shop sent: every record once, in order
            JsonlStorageEgress(default_path="data/faults/sent.jsonl"),
            # What the pipeline receives
            JsonlStorageEgress(default_path="data/faults/received.jsonl"),
            # When each fault began and ended
            JsonlStorageEgress(default_path="data/faults/labels.jsonl"),
        ],
        labels=[False, False, True],
        faults=[None, pipeline_faults(sampler), None],
    )


# --8<-- [end:faults]

# --8<-- [start:schedule]
# The network is slow for ten minutes
SCHEDULE = [
    Step(at=1200, path="Shop.faults.pipeline.delay.rate", value=0.3),
    Step(at=1800, path="Shop.faults.pipeline.delay.rate", value=0),
]
# --8<-- [end:schedule]


def pack(env, sampler, packers, weights, key, task_id):
    """Packs one order."""
    path_id = "Shop.service.packing"

    def publish(value):
        env.publish_event(key, value, task="pack", instance=task_id)

    publish(
        {"path_id": path_id, "sim_id": "Shop", "service": "packing", "status": "queued"}
    )
    with packers.request() as request:
        yield request
        publish(
            {
                "path_id": path_id,
                "sim_id": "Shop",
                "service": "packing",
                "status": "started",
            }
        )
        yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
        publish({"event_type": "order_packed", "weight": float(weights.uniform(1, 5))})


def order_generator(env, sampler, packers):
    gap = env.registry.get_config("Shop.arrival.orders")
    weights = sampler.generator("tasks.pack.payload.weight")
    for number in itertools.count(1):
        yield env.timeout(sampler.sample(gap))
        key = f"orders-{number}"
        env.process(pack(env, sampler, packers, weights, key, number - 1))


def build(env):
    return DynamicResource(env, "Shop", "packers")


def processes(env, sampler, packers):
    """The arrivals and the schedule, in the builder's order."""
    return [
        order_generator(env, sampler, packers),
        run_scenario(env, SCHEDULE, until=3600),
    ]


def run():
    """Runs one simulation hour."""
    env = DynamicRealtimeEnvironment(factor=0, logical_start_time=START)
    env.registry.register_sim_parameter(PARAMS)
    sampler = Sampler(seed=42)
    add_sinks(env, sampler)
    packers = build(env)
    for process in processes(env, sampler, packers):
        env.process(process)
    try:
        env.run(until=3600)
    finally:
        env.teardown()


if __name__ == "__main__":
    run()
