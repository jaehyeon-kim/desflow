"""One day of orders, for the nightly data DAG of the Airflow page, builder API."""

from datetime import datetime

from desflow import JsonlStorageEgress, SimulationContext
from desflow.values import Template, generator


def write_day(day: str, seed: int, out: str) -> None:
    """Writes the orders of a day, such as 2026-01-01, to files in `out`."""
    app = SimulationContext(
        sim_id="Shop",
        factor=0,
        random_seed=seed,
        logical_start_time=datetime.fromisoformat(day),
    )
    app.add_arrival(
        "orders",
        dist="exponential",
        rate=0.02,
        key=generator({"gen": "uuid"}),
        spawn="order",
    )
    app.add_egress(JsonlStorageEgress(default_path=f"{out}/orders.jsonl"))
    payload = Template(
        {"amount": {"gen": "uniform", "low": 5, "high": 200, "decimals": 2}},
        name="tasks.order",
    )

    @app.task()
    def order(task_id):
        return payload

    app.run(until="24 h")
    if app.env.lost_records:
        raise RuntimeError(f"records are lost: {app.env.lost_records}")
