"""A resource type of your own, which keeps how long each request waited.

Run it with: python logged_packers.py
"""

from desflow import ConsoleEgress, ResourceBase, SimulationContext


class LoggedPackers(ResourceBase):
    """A resource that keeps how long each request waited before it was granted."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.waits = []

    def _do_put(self, request):
        super()._do_put(request)
        if request.triggered:  # the request was granted just now
            self.waits.append(self.env.now - request.time)


# --8<-- [start:declare]
app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_resource("packers", current_cap=1, max_cap=4, type=LoggedPackers)
# --8<-- [end:declare]
app.add_service("packing", dist="constant", value=1.5)
app.add_arrival("orders", dist="exponential", rate=0.4, spawn="pack_order")


@app.task(service_id="packing", resource_id="packers")
def pack_order(task_id, context):
    # The wait that the class kept last
    waits = context.get_resource("packers").waits
    return {"event_type": "order_packed", "waited": waits[-1]}


if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="1 min")
