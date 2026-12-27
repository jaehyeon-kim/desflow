"""Replications: one shop run with many seeds, in the builder and the low-level API."""

import logging

from desflow import (
    CapacityConfig,
    Check,
    CheckFailed,
    Compare,
    ConsoleEgress,
    DistributionConfig,
    DynamicResource,
    ExperimentSpec,
    LowLevelModel,
    SimParameter,
    SimulationContext,
    replicate,
    run_experiment,
)
from desflow.analysis import find_warmup

logging.basicConfig(
    level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
)
# Each replication would log its build and teardown; the sink still logs
for name in ("desflow.builder", "desflow.core"):
    logging.getLogger(name).setLevel(logging.WARNING)

MEASURES = ["tasks.pack.wait_mean", "resources.packers.utilization_avg"]


def shop() -> SimulationContext:
    """A new shop each time it is called, with a Console sink."""
    app = (
        SimulationContext(sim_id="Shop", factor=0)
        .add_egress(ConsoleEgress())
        .add_resource("packers", current_cap=2, max_cap=4)
        .add_service("packing", dist="gamma", shape=4, scale=1)
        .add_arrival("orders", dist="exponential", rate=0.4)
    )

    @app.task(service_id="packing", resource_id="packers")
    def pack(task_id):
        return {"event_type": "order_packed"}

    @app.arrival_loop("orders")
    def order_loop(context):
        task_id = 0
        while True:
            entity = yield context.wait_for_arrival("orders")
            context.spawn(pack(task_id, entity=entity))
            task_id += 1

    return app


def builder():
    # --8<-- [start:builder]
    # shop is a function returning a new SimulationContext, called once per run
    result = replicate(shop, 3, seed=42, until="1 h", warmup="3 min", measures=MEASURES)
    # --8<-- [end:builder]
    return result


def precise():
    # --8<-- [start:precision]
    # 10 replications, then more until each half-width is within 10% of its mean
    result = replicate(
        shop, 10, seed=42, until="1 h", warmup="3 min", measures=MEASURES,
        precision=0.1, max_n=200,
    )  # fmt: skip
    print(result.precision["replications"], result.precision["reached"])
    # --8<-- [end:precision]
    return result


def settled():
    # --8<-- [start:warmup]
    # 10 runs of 2 hours from an empty shop, each cut into 100 windows
    found = find_warmup(shop, MEASURES, seed=42, until="2 h")
    print(found.text())
    print(found.warmup)  # seconds, or None when a measure has not settled
    # --8<-- [end:warmup]
    return found


def pack(env, sampler, packers, task_id):
    config = env.registry.get_config("Shop.service.packing")
    env.stats.task_queued("pack", task_id)
    with packers.request() as request:
        yield request
        env.stats.task_started("pack", task_id)
        yield env.timeout(sampler.sample(config))
    env.stats.task_finished("pack", task_id)


def orders(env, sampler, packers):
    gap = env.registry.get_config("Shop.arrival.orders")
    task_id = 0
    while True:
        yield env.timeout(sampler.sample(gap))
        env.process(pack(env, sampler, packers, task_id))
        task_id += 1


PARAMS = SimParameter(
    sim_id="Shop",
    arrival={"orders": DistributionConfig(dist="exponential", rate=0.4)},
    service={"packing": DistributionConfig(dist="gamma", shape=4, scale=1)},
    resources={"packers": CapacityConfig(current_cap=2, max_cap=4)},
)


# --8<-- [start:low-level]
def model(env, sampler):
    """Builds the shop in the environment it is given, drawing from sampler."""
    env.registry.register_sim_parameter(PARAMS)
    env.process(orders(env, sampler, DynamicResource(env, "Shop", "packers")))


def low_level():
    shop = LowLevelModel(model, sim_id="Shop")
    return replicate(shop, 3, seed=42, until=3600, warmup=180, measures=MEASURES)


# --8<-- [end:low-level]


def low_level_studies():
    # --8<-- [start:low-level-precision]
    # 10 replications, then more until each half-width is within 10% of its mean
    result = replicate(
        LowLevelModel(model, sim_id="Shop"), 10, seed=42, until=3600, warmup=180,
        measures=MEASURES, precision=0.1, max_n=200,
    )  # fmt: skip
    print(result.precision["replications"], result.precision["reached"])
    # --8<-- [end:low-level-precision]
    # --8<-- [start:low-level-warmup]
    # 10 runs of 2 hours from an empty shop, each cut into 100 windows
    found = find_warmup(
        LowLevelModel(model, sim_id="Shop"), MEASURES, seed=42, until=7200
    )
    print(found.text())
    print(found.warmup)  # seconds, or None when a measure has not settled
    # --8<-- [end:low-level-warmup]
    # --8<-- [start:low-level-experiment]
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
        study = run_experiment(EXPERIMENT)  # writes results/packers, then checks
    except CheckFailed as failed:
        study = failed.result  # every file is written before it is raised
        print(failed)
    # --8<-- [end:low-level-experiment]
    return result, found, study


if __name__ == "__main__":
    result = builder()
    # --8<-- [start:read]
    print(result.summary_text())  # each measure's n, mean and half-width
    for row in result.summary:  # measure, n, mean, half_width and level
        low, high = row["mean"] - row["half_width"], row["mean"] + row["half_width"]
        print(f"{row['measure']}: {low:.2f} to {high:.2f} ({row['level']:.0%})")
    print(result.seeds)  # replication i ran with seeds[i - 1]
    for row in result.table:  # one row per replication and measure
        print(row["replication"], row["seed"], row["measure"], row["value"])
    # --8<-- [end:read]
    assert low_level().values == result.values  # the two forms are one model
    assert precise().precision["reached"]
    assert settled().warmup
    result, found, study = low_level_studies()
    assert result.values == precise().values and found.warmup and study.summary
