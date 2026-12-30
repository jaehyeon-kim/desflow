"""Two experiments on the busy hour: replications until the answer is precise, and an
arrival rate that is known only roughly. It prints the two reports.

Run it with: python precise_and_uncertain.py
"""

from desflow import (
    ExperimentSpec,
    Precision,
    Range,
    SimulationContext,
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


def shop() -> SimulationContext:
    """The busy hour, a new one each time: three packers, 1.8 orders a second."""
    app = (
        # Statistics start after the first 2 minutes
        SimulationContext(sim_id="Shop", factor=0, random_seed=42, warmup="2 min")
        .add_resource("packers", current_cap=3, max_cap=10)
        .add_service("packing", dist="empirical", values=MEASURED)
        .add_arrival("orders", dist="exponential", rate=1.8, spawn="pack_order")
    )

    @app.task(service_id="packing", resource_id="packers")
    def pack_order(task_id):
        return {"event_type": "order_packed"}

    return app


# --8<-- [start:precision]
PRECISE = ExperimentSpec(
    experiment="precise-waits",
    model=shop,
    until="1 h",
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
    model=shop,
    until="1 h",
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
