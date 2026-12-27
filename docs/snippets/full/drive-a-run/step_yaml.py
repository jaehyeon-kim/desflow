"""Runs a blueprint one event at a time.

Needs shop.yaml beside it. Run it with: python step_yaml.py
"""

from desflow import SimulationContext

# --8<-- [start:step]
app = SimulationContext.from_yaml("shop.yaml")
app.start()  # builds everything run() builds; the clock is still at 0
while app.peek() < 30:  # the time of the next event
    app.step()  # processes the next model event
print(f"stopped before {app.peek():.1f} at {app.env.now:.1f}")
app.close()  # the teardown run() does at its end
# --8<-- [end:step]
