"""An experiment run from Python: it compares two and three packers, and prints which
check failed. It writes its files to results/packers.

Run it with: python check_two_packers.py
"""

from desflow import (
    Check,
    CheckFailed,
    Compare,
    ExperimentSpec,
    SimulationContext,
    run_experiment,
)


def shop() -> SimulationContext:
    """A new shop each time it is called: two packers, 4 seconds an order."""
    app = (
        SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        .add_resource("packers", current_cap=2, max_cap=4)
        # A mean of 4 seconds (shape times scale)
        .add_service("packing", dist="gamma", shape=4, scale=1)
        .add_arrival("orders", dist="exponential", rate=0.4, spawn="pack")
    )

    @app.task(service_id="packing", resource_id="packers")
    def pack(task_id):
        return {"event_type": "order_packed"}

    return app


# --8<-- [start:run]
EXPERIMENT = ExperimentSpec(
    experiment="packers",
    model=shop,  # a blueprint path, a builder factory or a LowLevelModel
    until="1 h",
    warmup="3 min",
    replications=10,
    seed=42,
    measures=["tasks.pack.wait_mean"],
    variants={"two": {}, "three": {"Shop.resources.packers.current_cap": 3}},
    # A sweep would run every variant at each rate, an order every 2.86, 2.5 or
    # 2.22 seconds on average: 6 designs
    # sweep={"Shop.arrival.orders.rate": [0.35, 0.4, 0.45]},
    compare=[Compare(baseline="two", variant="three")],
    checks=[Check(measure="tasks.pack.wait_mean", variant="two", max=2)],
)
try:
    result = run_experiment(EXPERIMENT)  # writes results/packers, then checks
except CheckFailed as failed:
    result = failed.result  # every file is written before it is raised
    print(failed)
# --8<-- [end:run]

# --8<-- [start:read]
for row in result.summary:  # one row per design and statistic, counts included
    print(row["design"], row["statistic"], row["mean"], row["half_width"])
for row in result.comparisons:  # the variant minus the baseline, seed by seed
    print(row["measure"], row["difference"], row["half_width"])
print([row["design"] for row in result.failed])  # the failed checks
print(result.output / "report.md")
# --8<-- [end:read]
