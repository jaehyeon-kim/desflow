"""Run segments: the shop is read where each segment ends. The builder form of
run_segments.yaml. Run it with: python run_segments.py
"""

from desflow import ConsoleEgress, Segment, SimulationContext, Stop

# --8<-- [start:segments]
app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_resource("packers", current_cap=1)
app.add_service("packing", dist="constant", value=40)
app.add_arrival("orders", dist="exponential", rate=0.05, spawn="pack_order")


@app.task(service_id="packing", resource_id="packers")
def pack_order(task_id):
    return {"event_type": "order_packed"}


@app.task()
def look(task_id):
    """An order of this task reads the model where a segment stops."""
    waiting = len(app.get_resource("packers").queue)
    return {"event_type": "queue_read", "waiting": waiting}


SEGMENTS = [
    Segment(until="1 min", look="look"),
    Segment(stop=Stop(condition="queue.packers >= 4"), look="look", sync=True),
    Segment(),  # no end of its own: runs to the end of the run
]
# --8<-- [end:segments]

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    # --8<-- [start:run]
    app.run(until="3 min", segments=SEGMENTS)
    # --8<-- [end:run]
