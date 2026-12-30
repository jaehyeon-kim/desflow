"""Replications: the shop run with many seeds, until the answer is precise, and from empty
to find its warm-up.

Run it with: python replication_studies.py
"""

import json
from pathlib import Path

from desflow import SimulationContext, replicate
from desflow.analysis import find_warmup

MEASURES = ["tasks.pack.wait_mean", "resources.packers.utilization_avg"]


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


if __name__ == "__main__":
    # --8<-- [start:replicate]
    # shop is a function returning a new SimulationContext, called once per run
    result = replicate(shop, 3, seed=42, until="1 h", warmup="3 min", measures=MEASURES)
    # --8<-- [end:replicate]
    # --8<-- [start:read]
    print(result.summary_text())  # each measure's n, mean and half-width
    for row in result.summary:  # measure, n, mean, half_width and level
        low, high = row["mean"] - row["half_width"], row["mean"] + row["half_width"]
        print(f"{row['measure']}: {low:.2f} to {high:.2f} ({row['level']:.0%})")
    print(result.seeds)  # replication i ran with seeds[i - 1]
    for row in result.table:  # one row per replication and measure
        print(row["replication"], row["seed"], row["measure"], row["value"])
    # --8<-- [end:read]
    # --8<-- [start:summary]
    # result is what replicate returned; summary has a row for each measure
    Path("summary.json").write_text(json.dumps(result.summary, indent=2))
    # --8<-- [end:summary]

    # --8<-- [start:precision]
    # 10 replications, then more until each half-width is within 10% of its mean
    result = replicate(
        shop, 10, seed=42, until="1 h", warmup="3 min", measures=MEASURES,
        precision=0.1, max_n=200,
    )  # fmt: skip
    print(result.precision["replications"], result.precision["reached"])
    # --8<-- [end:precision]

    # --8<-- [start:warmup]
    # 10 runs of 2 hours from an empty shop, each cut into 100 windows
    found = find_warmup(shop, MEASURES, seed=42, until="2 h")
    print(found.text())
    print(found.warmup)  # seconds, or None when a measure has not settled
    # --8<-- [end:warmup]
