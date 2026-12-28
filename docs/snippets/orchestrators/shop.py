"""The shop of the Integrations section, builder API. An order comes every 2 seconds on
average. factor=0 runs it as fast as it can, not at wall-clock speed.
"""

from desflow import SimulationContext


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
