"""GD-M3: Record the queue length before each request and release.

Builder form of `model.yaml`.
"""

from desflow import SimulationContext


def build(size: int = 2) -> SimulationContext:
    app = SimulationContext(sim_id="M", factor=0, random_seed=42)
    # The interval is above the longest run, so only a call publishes
    app.with_stats(level="basic", interval=100, on_change=True)
    app.add_resource("res", current_cap=1)
    app.add_initial_arrival("a", size, spawn="use")

    @app.task(name="use", resource_id="res", service_time=1)
    def use(task_id):
        return {"event_type": "used"}

    return app


def run(app: SimulationContext):
    """Runs the model to the end its `run` section sets."""
    return app.run()
