"""The packing line, written by hand, with the packing time and the arrivals fitted to
its log.

The script fits pack_times.csv and gaps.csv, which log_columns.py writes, prints the
tables of candidates and runs the line for ten days with the best ones.
Run it with: python fit_a_distribution.py
"""

from desflow import Next, SimulationContext, fit_column
from desflow.analysis import read_column


# --8<-- [start:fit]
def fit(file, column):
    """Fits every family to a column of times, and prints the table."""
    result = fit_column(read_column(file, column), unit="s", lower=0)
    print(result.text())
    return result


# --8<-- [end:fit]


def histogram():
    """The packing times themselves, as a histogram of 10 bins."""
    times = read_column("pack_times.csv", "pack_seconds")
    # --8<-- [start:empirical]
    result = fit_column(times, unit="s", candidates=["empirical"], bins=10)
    # --8<-- [end:empirical]
    return result


def line(packing, gaps) -> SimulationContext:
    """The packing line with the two fitted distributions."""
    app = (
        SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        .add_resource("pickers", current_cap=1)
        .add_resource("packers", current_cap=3)
        # --8<-- [start:load]
        .add_service("pick", dist="exponential", mean="2 min")
        .add_service("sort", dist="gamma", shape=4, scale=80)
        # The fitted packing time: the settings of the best candidate
        .add_service("pack", **packing.settings())
        .add_service("check", dist="exponential", mean=200)
        .add_service("send", dist="exponential", mean=100)
        # The fitted gaps between orders
        .add_arrival("orders", spawn="pick", **gaps.settings())
        # --8<-- [end:load]
        .with_stats("typical", interval="1 hour")
    )

    @app.task(service_id="pick", resource_id="pickers", next="sort")
    def pick(task_id):
        return {"activity": "Pick"}

    # Three orders in ten need no box
    @app.task(
        service_id="sort",
        resource_id="packers",
        next=Next(weights={"pack": 7, "send": 3}),
    )
    def sort(task_id):
        return {"activity": "Sort"}

    @app.task(service_id="pack", resource_id="packers", next="check")
    def pack(task_id):
        return {"activity": "Pack"}

    # One packed order in eight is packed again
    @app.task(
        service_id="check",
        resource_id="packers",
        next=Next(weights={"send": 7, "pack": 1}),
    )
    def check(task_id):
        return {"activity": "Check"}

    @app.task(service_id="send", resource_id="pickers")
    def send(task_id):
        return {"activity": "Send"}

    return app


if __name__ == "__main__":
    app = line(fit("pack_times.csv", "pack_seconds"), fit("gaps.csv", "gap_seconds"))
    app.run(until="10 days")
    found = app.env.stats.readings()
    print(f"mean packing time: {found['Shop.stats.tasks.pack.service_mean']:.0f} s")
    print(f"mean wait to sort: {found['Shop.stats.tasks.sort.wait_mean']:.0f} s")
