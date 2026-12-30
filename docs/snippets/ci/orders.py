"""The Test a Model page, builder API: ten minutes of a shop."""

from datetime import datetime

from desflow import SimulationContext
from desflow.values import Template


# --8<-- [start:shop]
def shop() -> SimulationContext:
    """The shop, with no sink."""
    app = (
        SimulationContext(
            sim_id="Shop",
            factor=0,
            random_seed=42,
            # Without this, every timestamp starts at the time of the run
            logical_start_time=datetime(2026, 1, 1, 9),
        )
        .add_resource("packers", current_cap=2, max_cap=5)
        .add_service("packing", dist="constant", value=1.5)
        # An order every 2 seconds on average
        .add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")
    )
    payload = Template(
        {
            "event_type": "order_packed",
            "weight": {"gen": "uniform", "low": 1, "high": 5, "decimals": 2},
        },
        name="tasks.pack_order",
    )

    @app.task(service_id="packing", resource_id="packers")
    def pack_order(task_id):
        return payload

    return app


# --8<-- [end:shop]
