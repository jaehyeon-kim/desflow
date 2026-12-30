"""An experiment run from Python: it compares two and three packers, and prints which
check failed. It writes its files to results/packers.

Run it with: python check_two_packers_low_level.py
"""

import itertools

from desflow import (
    CapacityConfig,
    Check,
    CheckFailed,
    Compare,
    DistributionConfig,
    DynamicResource,
    ExperimentSpec,
    LowLevelModel,
    SimParameter,
    run_experiment,
)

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


def model(env, sampler):
    """Builds the shop in the environment it is given, drawing from sampler."""
    env.registry.register_sim_parameter(PARAMS)
    env.process(orders(env, sampler, DynamicResource(env, "Shop", "packers")))


# --8<-- [start:run]
EXPERIMENT = ExperimentSpec(
    experiment="packers",
    # model is a function that builds the shop from an environment and a sampler
    model=LowLevelModel(model, sim_id="Shop"),
    until=3600,
    warmup=180,
    replications=10,
    seed=42,
    measures=["tasks.pack.wait_mean"],
    variants={"two": {}, "three": {"Shop.resources.packers.current_cap": 3}},
    compare=[Compare(baseline="two", variant="three")],
    checks=[Check(measure="tasks.pack.wait_mean", variant="two", max=2)],
)
try:
    result = run_experiment(EXPERIMENT)  # writes results/packers, then checks
except CheckFailed as failed:
    result = failed.result  # every file is written before it is raised
    print(failed)
# --8<-- [end:run]

for row in result.summary:  # one row per design and statistic, counts included
    print(row["design"], row["statistic"], row["mean"], row["half_width"])
for row in result.comparisons:  # the variant minus the baseline, seed by seed
    print(row["measure"], row["difference"], row["half_width"])
print([row["design"] for row in result.failed])  # the failed checks
print(result.output / "report.md")
