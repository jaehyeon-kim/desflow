"""Runs a shop one event at a time.

Run it with: python step.py
"""

from desflow import SimulationContext

app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_resource("packers", current_cap=1)
app.add_arrival("orders", dist="constant", value=20, spawn="pack_order")


@app.task(resource_id="packers", service_time=5)
def pack_order(task_id):
    return {"event_type": "order_packed"}


# --8<-- [start:step]
app.start()  # builds everything run() builds; the clock is still at 0
while app.peek() < 30:  # the time of the next event
    app.step()  # processes the next model event
print(f"stopped before {app.peek():.1f} at {app.env.now:.1f}")
app.close()  # the teardown run() does at its end
# --8<-- [end:step]
