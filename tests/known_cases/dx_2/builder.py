"""DX-2: A lane that gives back the newest cart.

Builder form of `model.yaml`.
"""

from desflow import SimulationContext


def build() -> SimulationContext:
    app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
    app.add_store("lane", current_cap=2, max_cap=2, priority=True)
    app.add_container("filler", current_cap=100, max_cap=100)
    app.add_arrival(
        "express_carts",
        "constant",
        value=3,
        attributes={"kind": "express"},
        spawn="park",
    )
    app.add_arrival(
        "standard_carts",
        "constant",
        value=5,
        attributes={"kind": "standard"},
        spawn="park",
    )
    app.add_arrival("crew", "constant", value=7, spawn="load")
    app.add_arrival("suppliers", "constant", value=4, spawn="refill")
    app.add_arrival("helpers", "constant", value=15, spawn="call_help")

    @app.task(name="park", put={"store": "lane", "priority": "-t"})
    def park(task_id, entity):
        return {"event_type": "cart_parked", "kind": entity.attributes.get("kind")}

    @app.task(name="load", get={"store": "lane"})
    def load(task_id, item):
        return {"event_type": "cart_loaded", "cart": item}

    @app.task(name="refill", put={"container": "filler", "amount": 40, "wait": False})
    def refill(task_id):
        return {"event_type": "refill_started"}

    @app.task(name="call_help", wait={"condition": "putters.lane >= 1"})
    def call_help(task_id):
        return {"event_type": "second_lane_opened"}

    return app


def run(app: SimulationContext):
    """Runs the model to the end its `run` section sets."""
    return app.run(until=40)
