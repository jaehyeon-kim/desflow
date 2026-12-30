"""The packing line, written by hand, with the orders that really came.

It replays orders.csv, which log_columns.py takes out of the log, with three packers and
with two. Run it with: python packing_replay.py
"""

from desflow import Next, SimulationContext


def line(packers) -> SimulationContext:
    """The packing line, with the orders of the log."""
    app = (
        SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        .add_resource("pickers", current_cap=1)
        .add_resource("packers", current_cap=packers)
        .add_service("pick", dist="exponential", mean="2 min")
        .add_service("sort", dist="gamma", shape=4, scale=80)
        .add_service("pack", dist="lognormal", mean=900, std=500)
        .add_service("check", dist="exponential", mean=200)
        .add_service("send", dist="exponential", mean=100)
        # --8<-- [start:replay]
        # A CSV or Parquet file, or a list of dicts
        .add_arrival_replay(
            "orders",
            "orders.csv",
            time="time",
            unit="s",
            fields=["order_id", "size"],
            spawn="pick",
        )
        # --8<-- [end:replay]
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
    for packers in (3, 2):
        app = line(packers)
        app.run(until="10 days")
        wait = app.env.stats.readings()["Shop.stats.tasks.sort.wait_mean"]
        print(f"{packers} packers: an order waits {wait / 60:.1f} minutes to be sorted")
