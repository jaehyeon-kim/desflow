"""Row: one row of a CSV file, builder API.

The builder version of `row.yaml`. A builder script reads the file from the working
directory, so run it from the repository root.

Run it with: python examples/generators/row_builder.py
"""

import logging
from datetime import datetime, timezone

from desflow import ConsoleEgress, SimulationContext
from desflow.values import Template

UNTIL = 200


def build() -> SimulationContext:
    """Builds the model."""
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
            "product": {
                "gen": "row",
                "file": "examples/generators/products.csv",
                "order": "shuffle",
            }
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
