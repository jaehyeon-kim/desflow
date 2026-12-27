"""Two experiments on the busy hour: replications until the answer is precise, and an
arrival rate that is known only roughly. It prints the two reports.

Run it with: python precise_and_uncertain_low_level.py
"""

import itertools

from desflow import (
    CapacityConfig,
    DistributionConfig,
    DynamicResource,
    ExperimentSpec,
    LowLevelModel,
    Precision,
    Range,
    SimParameter,
    run_experiment,
)

MEASURES = ["tasks.pack_order.wait_mean", "resources.packers.utilization_avg"]
# The 40 packing times measured at the bench, in seconds
MEASURED = [
    1.5, 2.5, 2.4, 1.2, 1.3, 1.2, 1.8, 1.4, 2.0, 0.7,
    2.7, 1.4, 1.9, 1.4, 1.3, 1.8, 2.0, 1.4, 1.4, 1.9,
    1.1, 0.8, 1.7, 1.1, 0.7, 1.1, 1.2, 0.9, 0.8, 1.5,
    2.1, 1.3, 1.1, 1.7, 1.9, 1.3, 1.8, 2.2, 1.4, 1.1,
]  # fmt: skip

PARAMS = SimParameter(
    sim_id="Shop",
    arrival={"orders": DistributionConfig(dist="exponential", rate=1.8)},
    service={"packing": DistributionConfig(dist="empirical", values=MEASURED)},
    resources={"packers": CapacityConfig(current_cap=3, max_cap=10)},
)


def pack_order(env, sampler, packers, task_id):
    """One order. It reports each step to the statistics."""
    env.stats.task_queued("pack_order", task_id)
    with packers.request() as request:
        yield request
        env.stats.task_started("pack_order", task_id)
        time = env.registry.get_config("Shop.service.packing")
        yield env.timeout(sampler.sample(time))
    env.publish_event(f"orders-{task_id + 1}", {"event_type": "order_packed"})
    env.stats.task_finished("pack_order", task_id)


def orders(env, sampler, packers):
    gap = env.registry.get_config("Shop.arrival.orders")
    for task_id in itertools.count():
        yield env.timeout(sampler.sample(gap))
        env.process(pack_order(env, sampler, packers, task_id))


def model(env, sampler):
    """Builds the shop in the environment it is given, drawing from sampler."""
    env.registry.register_sim_parameter(PARAMS)
    env.process(orders(env, sampler, DynamicResource(env, "Shop", "packers")))


# --8<-- [start:precision]
PRECISE = ExperimentSpec(
    experiment="precise-waits",
    model=LowLevelModel(model, sim_id="Shop"),
    until=3600,
    warmup=120,
    replications=10,  # to begin with; 10 or more with a precision
    precision=Precision(
        relative=0.1,  # every half-width is at most 10% of its mean
        max_replications=100,
        # Leave this out to ask for every measure
        measures=["tasks.pack_order.wait_mean"],
    ),
    seed=42,
    measures=MEASURES,
    variants={"three": {}, "four": {"Shop.resources.packers.current_cap": 4}},
)
# --8<-- [end:precision]

# --8<-- [start:range]
UNCERTAIN = ExperimentSpec(
    experiment="uncertain-rate",
    model=LowLevelModel(model, sim_id="Shop"),
    until=3600,
    warmup=120,
    replications=20,  # 10 or more
    seed=42,
    measures=["tasks.pack_order.wait_mean"],
    # Each replication draws its own value
    inputs_range={"Shop.arrival.orders.rate": Range(low=1.7, high=1.9)},
    # Two values each, so the report has the effect of the change
    sweep={"Shop.resources.packers.current_cap": [3, 4]},
)
# --8<-- [end:range]

if __name__ == "__main__":
    for experiment in (PRECISE, UNCERTAIN):
        result = run_experiment(experiment)
        print((result.output / "report.md").read_text())
