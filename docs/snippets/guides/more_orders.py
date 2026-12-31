"""How long would the orders of the shop wait if 20% more of them came?

The Python form of more_orders.yaml: the model is shop.yaml, which desflow discover wrote
from the log of the shop. Run it with: python more_orders.py
"""

from desflow import Compare, ExperimentSpec, run_experiment

EXPERIMENT = ExperimentSpec(
    experiment="more-orders",
    question="How long do orders wait when 20% more of them come?",
    model="shop.yaml",
    until="28 days",
    replications=10,
    seed=42,
    measures=["tasks.pick.wait_mean", "tasks.pack.wait_mean"],
    # An order every 346.8 seconds, which is the mean in shop.yaml, and 1.2 times as many
    variants={"today": {}, "more": {"Discovered.arrival.cases.rate": 0.00346}},
    compare=[Compare(baseline="today", variant="more")],
)

if __name__ == "__main__":
    run_experiment(EXPERIMENT)
