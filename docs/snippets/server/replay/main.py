"""Replays the orders of a CSV file that is uploaded beside this one."""

import csv
from pathlib import Path

from desflow import SimulationContext

ORDERS = Path(__file__).parent / "data" / "orders.csv"

app = SimulationContext("Replay", factor=1.0)


@app.add_process
def replay(context):
    """Publishes each order at its second of the file.

    Args:
        context: The simulation that runs the process.
    """
    with ORDERS.open(newline="") as file:
        for order in csv.DictReader(file):
            yield context.env.timeout(float(order["second"]) - context.env.now)
            context.env.publish_event(order["order_id"], {"items": int(order["items"])})
