"""Opening hours and a stock that is ordered again, with the builder.

The same models as docs/snippets/yaml/shop_hours.yaml and reorder.yaml. Run it, and it
checks that customers come only in the opening hours, and that boxes are ordered.
"""

from datetime import datetime

from desflow import InMemoryEgress, SimulationContext


def shop_hours() -> SimulationContext:
    """Customers from 09:00 to 17:00 on weekdays."""
    app = SimulationContext(
        "Shop", factor=0, random_seed=4, logical_start_time=datetime(2026, 3, 2)
    )
    app.add_resource("clerks", current_cap=2)
    app.add_arrival("customers", dist="exponential", mean="4 min", spawn="serve")

    @app.task(resource_id="clerks", service_time="6 min")
    def serve(task_id):
        return {"event_type": "served"}

    # --8<-- [start:hours]
    app.add_step(0, deactivate="customers")  # closed at midnight, when the run starts
    app.add_step(daily="09:00", days="mon-fri", activate="customers")
    app.add_step(daily="17:00", days="mon-fri", deactivate="customers")
    # --8<-- [end:hours]
    return app


def reorder() -> SimulationContext:
    """80 boxes come 5 hours after the level falls to 20."""
    app = SimulationContext("Shop", factor=0, random_seed=1)
    app.add_arrival("orders", dist="exponential", mean="10 min", spawn="pack_order")
    app.add_initial_arrival("keeper", 1, spawn="watch_stock")
    # --8<-- [start:reorder]
    app.add_container("boxes", current_cap=200, max_cap=200, level=60)

    @app.task(service_time="5 min", get={"container": "boxes", "amount": 1})
    def pack_order(task_id):
        return {"event_type": "order_packed"}

    @app.task(wait={"condition": "level.boxes <= 20"}, next="delivery")
    def watch_stock(task_id):
        return {"event_type": "boxes_ordered"}

    @app.task(
        service_time="5 h", put={"container": "boxes", "amount": 80}, next="watch_stock"
    )
    def delivery(task_id):
        return {"event_type": "boxes_delivered"}

    # --8<-- [end:reorder]
    return app


if __name__ == "__main__":
    DAY = 86400
    for build, until in ((shop_hours, 7 * DAY), (reorder, 3 * DAY)):
        sink = InMemoryEgress()
        app = build()
        app.add_egress(sink)
        app.run(until=until)
        names: dict[str, list[float]] = {}
        for event in sink.table("events").to_pylist():
            name = event.get("event_type")
            if name:
                names.setdefault(name, []).append(event["sim_ts"])
        print({name: len(times) for name, times in names.items()})
        if build is shop_hours:
            hours = [t % DAY / 3600 for t in names["served"]]
            assert min(hours) > 9 and max(hours) < 18
            assert max(names["served"]) < 5 * DAY  # nobody comes at the weekend
        else:
            assert len(names["boxes_ordered"]) >= 2
