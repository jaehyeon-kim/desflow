"""A search for the fewest packers, and a calibration of the arrival rate, on the busy
hour. It prints the two reports. Keep checking_a_model_observed.csv in the same folder.

Run it with: python search_and_calibrate_low_level.py
"""

import itertools
from pathlib import Path

from desflow import (
    CapacityConfig,
    Check,
    Control,
    DistributionConfig,
    DynamicResource,
    ExperimentSpec,
    LowLevelModel,
    Observed,
    Search,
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


# --8<-- [start:search]
PACKERS = "Shop.resources.packers.current_cap"
CHEAPEST = ExperimentSpec(
    experiment="cheapest-shop",
    model=LowLevelModel(model, sim_id="Shop"),
    until=3600,
    warmup=120,
    replications=5,
    seed=42,
    measures=MEASURES,
    search=Search(
        # A measure, or measures and controls with a weight each
        minimize={PACKERS: 1},
        # Limits every setting has to keep, in the form of checks
        keep=[Check(measure="tasks.pack_order.wait_mean", max=2)],
        controls={PACKERS: Control(low=2, high=8, step=1)},
        trials=20,
    ),
)
# --8<-- [end:search]

# --8<-- [start:match]
OBSERVED = Path(__file__).parent / "checking_a_model_observed.csv"
FITTED = ExperimentSpec(
    experiment="fitted-rate",
    model=LowLevelModel(model, sim_id="Shop"),
    until=3600,
    warmup=120,
    replications=5,
    seed=42,
    measures=MEASURES,
    observed=Observed(file=str(OBSERVED)),
    search=Search(
        # Measures of the observed file, with how much each counts
        match={
            "tasks.pack_order.wait_mean": 1,
            "resources.packers.utilization_avg": 1,
        },
        controls={"Shop.arrival.orders.rate": Control(low=1.5, high=2.1)},
        trials=20,
    ),
)
# --8<-- [end:match]

if __name__ == "__main__":
    for experiment in (CHEAPEST, FITTED):
        result = run_experiment(experiment)
        print((result.output / "report.md").read_text())
