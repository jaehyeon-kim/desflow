"""Previous: a value from the last finished record of the same task, builder API.

The builder version of `previous.yaml`. The task keeps its last payload because its
template holds a `previous`.

Run it with: python examples/generators/previous_builder.py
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
            "reading": {"gen": "integer", "bounds": [10, 20]},
            "before": {"gen": "previous", "path": "reading", "default": 0},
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
