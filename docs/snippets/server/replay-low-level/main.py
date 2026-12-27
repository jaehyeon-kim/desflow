"""Replays the orders of a CSV file that is uploaded beside this one."""

import csv
from pathlib import Path

from desflow import SimulationContext

ORDERS = Path(__file__).parent / "data" / "orders.csv"


def replay(env):
    """Publishes each order at its second of the file."""
    with ORDERS.open(newline="") as file:
        for order in csv.DictReader(file):
            yield env.timeout(float(order["second"]) - env.now)
            env.publish_event(order["order_id"], {"items": int(order["items"])})


def model(env, sampler):
    return [env.process(replay(env))]


app = SimulationContext("Replay", factor=1.0).add_low_level(model)
