"""Runs That Share Data, builder API: four runs of one shop.

A review gives a customer a status, each order reads the newest status of its customer and
takes one item from the stock, and every run sees the statuses and the stock of all runs.
DAYS is the length and OUT the folder of the files. Run it with `python runs_in_step.py`.
"""

import logging
import os
from datetime import datetime, timezone

from desflow import On, ParquetStorageEgress, SimulationContext
from desflow.values import Template, generator

DAYS = os.getenv("DAYS", "10")
OUT = os.getenv("OUT", "step_output")

# --8<-- [start:split]
app = SimulationContext(
    sim_id="Shop",
    factor=0,
    random_seed=42,
    timezone="UTC",
    logical_start_time=datetime(2026, 1, 1, tzinfo=timezone.utc),
)
app.split(
    runs=4,
    # A run sees the changes of the others after each simulated hour
    window="1 hour",
    # The newest review of a customer holds, whichever run made it
    share=["tasks.review"],
    # The orders of all runs are taken from one stock
    add=["variables.stock"],
)
# --8<-- [end:split]

# --8<-- [start:model]
app.add_variable("stock", 1_000_000)
app.add_arrival("reviews", "exponential", rate=0.05, spawn="review")
app.add_arrival("orders", "exponential", rate=0.95, spawn="place_order")

REVIEW = Template(
    {
        "customer_id": {"gen": "integer", "bounds": [1, 1000]},
        "status": {"gen": "one_of", "choices": ["bronze", "silver", "gold"]},
    },
    name="tasks.review",
)
# The newest review of one customer, chosen at random
CUSTOMER = {"gen": "lookup", "task": "review", "latest_by": "customer_id"}
ORDER = Template(
    {
        "order_id": {"gen": "sequence", "start": 1},
        "customer_id": {"gen": "expr", "expr": "customer['customer_id']"},
        "status": {"gen": "expr", "expr": "customer['status']"},
    },
    name="tasks.place_order",
)


@app.task(name="review", history=1_000_000)
def review(task_id):
    return REVIEW


@app.task(
    name="place_order",
    vars={"customer": CUSTOMER},
    on=[
        On(
            path="Shop.variables.stock",
            value=generator(
                {"gen": "expr", "expr": "registry['Shop.variables.stock'] - 1"}
            ),
        )
    ],
)
def place_order(task_id):
    return ORDER


# --8<-- [end:model]

app.add_egress(
    ParquetStorageEgress(default_path=f"{OUT}/records.parquet"), batch_size=10000
)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    app.run(until=f"{DAYS} days")
