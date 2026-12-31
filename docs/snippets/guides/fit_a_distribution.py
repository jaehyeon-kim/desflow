"""A shop written by hand, with a packing time that is fitted to its log.

Run it beside shop_log.csv with: python fit_a_distribution.py
"""

import csv
from datetime import datetime

from desflow import SimulationContext, fit_column


# --8<-- [start:fit]
def fit(file, step):
    """Fits every family to the times of one step of a log, and prints the table."""
    with open(file, newline="", encoding="utf-8") as log:
        rows = [row for row in csv.DictReader(log) if row["activity"] == step]
    times = [
        (
            datetime.fromisoformat(row["end_time"])
            - datetime.fromisoformat(row["start_time"])
        ).total_seconds()
        for row in rows
    ]
    result = fit_column(times, unit="s", lower=0)
    print(result.text())
    return result


# --8<-- [end:fit]


def shop(packing) -> SimulationContext:
    """The shop, with the fitted packing time."""
    app = (
        SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        .add_resource("pickers", current_cap=2)
        .add_resource("packers", current_cap=2)
        # --8<-- [start:service]
        .add_service("pick", dist="gamma", shape=4, scale=120)
        # The settings of the best family
        .add_service("pack", **packing.settings())
        # --8<-- [end:service]
        .add_arrival("orders", spawn="pick", dist="exponential", mean="6 min")
        .with_stats("typical", interval="1 hour")
    )

    @app.task(service_id="pick", resource_id="pickers", next="pack")
    def pick(task_id):
        return {"activity": "pick"}

    @app.task(service_id="pack", resource_id="packers")
    def pack(task_id):
        return {"activity": "pack"}

    return app


def empirical(times):
    """The histogram of the times, for when no family fits."""
    # --8<-- [start:empirical]
    result = fit_column(times, unit="s", candidates=["empirical"], bins=20)
    # --8<-- [end:empirical]
    return result


if __name__ == "__main__":
    app = shop(fit("shop_log.csv", "pack"))
    # The 20 working days of the log, each 8 hours long
    app.run(until="160 hours")
    found = app.env.stats.readings()
    print(f"mean packing time: {found['Shop.stats.tasks.pack.service_mean']:.0f} s")
    print(f"mean wait to pack: {found['Shop.stats.tasks.pack.wait_mean']:.0f} s")
