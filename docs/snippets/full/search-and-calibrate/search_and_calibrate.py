"""A search for the fewest packers, and a calibration of the arrival rate, on the busy
hour. It prints the two reports. Keep checking_a_model_observed.csv in the same folder.

Run it with: python search_and_calibrate.py
"""

from pathlib import Path

from desflow import (
    Check,
    Control,
    ExperimentSpec,
    Observed,
    Search,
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


# --8<-- [start:search]
PACKERS = "Shop.resources.packers.current_cap"
CHEAPEST = ExperimentSpec(
    experiment="cheapest-shop",
    model=shop,  # a function that returns a new shop
    until="1 h",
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
    model=shop,
    until="1 h",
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
