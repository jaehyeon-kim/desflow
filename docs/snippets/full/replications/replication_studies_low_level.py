"""Replications: the shop run with many seeds, until the answer is precise, and from empty
to find its warm-up.

Run it with: python replication_studies_low_level.py
"""

import itertools
import json
from pathlib import Path

from desflow import (
    CapacityConfig,
    DistributionConfig,
    DynamicResource,
    LowLevelModel,
    SimParameter,
    replicate,
)
from desflow.analysis import find_warmup

MEASURES = ["tasks.pack.wait_mean", "resources.packers.utilization_avg"]
PARAMS = SimParameter(
    sim_id="Shop",
    arrival={"orders": DistributionConfig(dist="exponential", rate=0.4)},
    # A mean of 4 seconds (shape times scale)
    service={"packing": DistributionConfig(dist="gamma", shape=4, scale=1)},
    resources={"packers": CapacityConfig(current_cap=2, max_cap=4)},
)


def pack(env, sampler, packers, task_id):
    """One order. It reports each step to the statistics."""
    env.stats.task_queued("pack", task_id)
    with packers.request() as request:
        yield request
        env.stats.task_started("pack", task_id)
        time = env.registry.get_config("Shop.service.packing")
        yield env.timeout(sampler.sample(time))
    env.publish_event(f"orders-{task_id + 1}", {"event_type": "order_packed"})
    env.stats.task_finished("pack", task_id)


def orders(env, sampler, packers):
    gap = env.registry.get_config("Shop.arrival.orders")
    for task_id in itertools.count():
        yield env.timeout(sampler.sample(gap))
        env.process(pack(env, sampler, packers, task_id))


# --8<-- [start:replicate]
def model(env, sampler):
    """Builds the shop in the environment it is given, drawing from sampler."""
    env.registry.register_sim_parameter(PARAMS)
    env.process(orders(env, sampler, DynamicResource(env, "Shop", "packers")))


def low_level():
    shop = LowLevelModel(model, sim_id="Shop")
    return replicate(shop, 3, seed=42, until=3600, warmup=180, measures=MEASURES)


# --8<-- [end:replicate]

if __name__ == "__main__":
    result = low_level()
    print(result.summary_text())
    # --8<-- [start:summary]
    # result is what replicate returned; summary has a row for each measure
    Path("summary.json").write_text(json.dumps(result.summary, indent=2))
    # --8<-- [end:summary]

    # --8<-- [start:precision]
    # 10 replications, then more until each half-width is within 10% of its mean
    result = replicate(
        LowLevelModel(model, sim_id="Shop"), 10, seed=42, until=3600, warmup=180,
        measures=MEASURES, precision=0.1, max_n=200,
    )  # fmt: skip
    print(result.precision["replications"], result.precision["reached"])
    # --8<-- [end:precision]

    # --8<-- [start:warmup]
    # 10 runs of 2 hours from an empty shop, each cut into 100 windows
    found = find_warmup(
        LowLevelModel(model, sim_id="Shop"), MEASURES, seed=42, until=7200
    )
    print(found.text())
    print(found.warmup)  # seconds, or None when a measure has not settled
    # --8<-- [end:warmup]
