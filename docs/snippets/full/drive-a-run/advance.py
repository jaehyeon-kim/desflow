"""Runs a shop in parts, and prints the records of each part.

Run it with: python advance.py
"""

from desflow import ConsoleEgress, SimulationContext

app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_resource("packers", current_cap=1)
app.add_arrival("orders", dist="constant", value=20, spawn="pack_order")


@app.task(resource_id="packers", service_time=5)
def pack_order(task_id):
    return {"event_type": "order_packed"}


app.add_egress(ConsoleEgress(format="json"))
# --8<-- [start:advance]
app.start(until=60)
try:
    app.advance(25)  # to 25; the events at 25 wait for the next call
    app.advance("40 s")  # a duration is seconds from the start, not from now
    app.flush()  # waits until every sink has written the records so far
    print(f"paused at {app.env.now}")
    app.finish()  # on to start()'s until, 60, and closes
finally:
    app.close()  # after an error the sinks are still open; else it does nothing
# --8<-- [end:advance]
