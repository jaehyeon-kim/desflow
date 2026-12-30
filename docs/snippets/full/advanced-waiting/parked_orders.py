"""Park a Task: three orders are put aside, and one truck takes the two oldest.

Run it with: python parked_orders.py
"""

from desflow import ConsoleEgress, Resume, SimulationContext, Wait

# --8<-- [start:suspend]
app = SimulationContext(sim_id="Shop", factor=0)
app.add_arrival("orders", dist="constant", value=1, max_events=3, spawn="hold")
app.add_arrival(
    "trucks", dist="constant", value=5, first_at=5, max_events=1, spawn="unload"
)


# Parks until a resume wakes it
@app.task(wait=Wait(suspend=True))
def hold(task_id, wait):
    # wait["suspend"]["value"] is the value of the resume that woke the order
    return {"event_type": "released", "by": wait["suspend"]["value"]}


# Wakes the two oldest parked orders; the third stays parked
@app.task(resume=Resume(task="hold", limit=2, value="truck-1"))
def unload(task_id):
    return {"event_type": "unloaded"}


# --8<-- [end:suspend]

app.add_egress(ConsoleEgress(format="json"))


if __name__ == "__main__":
    app.run(until=10)
