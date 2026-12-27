"""Sample: a draw from a distribution family, builder API.

The builder version of `sample.yaml`: the same task, written with `Template`, which
gives the payload's generators their place and so their random streams.

Run it with: python examples/generators/sample_builder.py
"""

import logging
from datetime import datetime, timezone

from desflow import ConsoleEgress, SimulationContext
from desflow.values import Template

UNTIL = 200


def build() -> SimulationContext:
    """Builds the model: an order every 60 seconds."""
    app = SimulationContext(
        sim_id="Gen",
        factor=0,
        random_seed=42,
        logical_start_time=datetime(2026, 1, 1, tzinfo=timezone.utc),
    )
    app.add_egress(ConsoleEgress())
    # --8<-- [start:model]
    app.add_arrival("orders", "constant", value=60, spawn="order")
    payload = Template(
        {
            "wait_s": {
                "gen": "sample",
                "dist": "exponential",
                "rate": 0.5,
                "decimals": 2,
            },
            "distance_km": {
                "gen": "sample",
                "dist": "normal",
                "mean": 12,
                "std": 15,
                "clip": [1, 30],
                "decimals": 1,
            },
        },
        name="tasks.order",
    )

    @app.task(name="order")
    def order(task_id):
        """Gives one order."""
        return payload

    # --8<-- [end:model]
    return app


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    build().run(until=UNTIL)
