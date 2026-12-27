"""The shop of the Integrations section, builder API. An order comes every 2 seconds on
average. factor=0 runs it as fast as it can, not at wall-clock speed.

Run it with: python shop.py
"""

import json
from pathlib import Path

from desflow import SimulationContext

# The figures that the pages read
FIGURES = (
    "tasks.pack.finished",
    "tasks.pack.wait_mean",
    "resources.packers.utilization_avg",
)


def shop(packers: int = 2) -> SimulationContext:
    """The shop with this many packers."""
    app = (
        SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        .add_resource("packers", current_cap=packers, max_cap=5)
        .add_service("packing", dist="normal", mean=3, std=0.5)
        .add_arrival("orders", dist="exponential", rate=0.5, spawn="pack")
    )

    @app.task(service_id="packing", resource_id="packers")
    def pack(task_id):
        return {"event_type": "order_packed"}

    return app


def figures(packers: int, seed: int = 7) -> dict:
    """Runs one hour of the shop, and gives its figures."""
    app = shop(packers)
    app.random_seed = seed
    app.with_stats("typical")  # keeps the mean wait as well as the counts
    app.run(until="1 h")
    readings = app.env.stats.readings()
    return {name: readings[f"Shop.stats.{name}"] for name in FIGURES}


if __name__ == "__main__":
    # The figures of three packers, in a file, as desflow run --summary writes them
    Path("result.json").write_text(json.dumps(figures(packers=3), indent=2))
