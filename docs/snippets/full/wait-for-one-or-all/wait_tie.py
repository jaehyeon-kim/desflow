"""Two signals fire at the same instant, 5 seconds after an order starts to wait.

wait_tie.yaml in the builder. Run it with: python wait_tie.py
"""

from desflow import ConsoleEgress, SimulationContext, Wait

app = SimulationContext("Shop", factor=0).add_signal("boxes").add_signal("labels")
app.add_arrival("orders", gap=float("inf"), initial=1, spawn="order")
# Both come at 5 seconds
app.add_arrival(
    "box_deliveries", gap=1, first_at=5, max_events=1, spawn="deliver_boxes"
)
app.add_arrival(
    "label_deliveries", gap=1, first_at=5, max_events=1, spawn="deliver_labels"
)


# --8<-- [start:tie]
@app.task(
    wait=Wait(any={"boxes": Wait(signal="boxes"), "labels": Wait(signal="labels")})
)
def order(task_id, wait):
    done = {name: branch["done"] for name, branch in wait.items()}
    return {"event_type": "resumed", "done": done}


@app.task(signal="boxes")
def deliver_boxes(task_id):
    return {"item": "boxes"}


@app.task(signal="labels")
def deliver_labels(task_id):
    return {"item": "labels"}


# --8<-- [end:tie]

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until=10)
