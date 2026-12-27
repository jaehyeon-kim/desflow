"""Goes on after a pause without catching up the time that the pause took.

Run it with: python resume.py
"""

import time

from desflow import SimulationContext

# A hundred times faster than real time: a minute takes 0.6 seconds
app = SimulationContext(sim_id="Shop", factor=0.01, strict=False, random_seed=42)
app.add_resource("packers", current_cap=1)
app.add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")


@app.task(resource_id="packers", service_time=4)
def pack_order(task_id):
    return {"event_type": "order_packed"}


# --8<-- [start:resume]
app.start(until=60)
app.advance(30)
time.sleep(1)  # a pause, such as a stop in a debugger
app.env.resume_pacing()  # from here, factor real seconds per simulated second
app.finish()
# --8<-- [end:resume]
print(f"ended at {app.env.now}")
