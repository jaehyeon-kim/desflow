"""Goes on after a pause without catching up the time that the pause took.

Needs shop.yaml beside it. Run it with: python resume_yaml.py
"""

import time

from desflow import SimulationContext

# --8<-- [start:resume]
app = SimulationContext.from_yaml("shop.yaml")
app.start(until=60)
app.advance(30)
time.sleep(1)  # a pause, such as a stop in a debugger
app.env.resume_pacing()  # from here, factor real seconds per simulated second
app.finish()
# --8<-- [end:resume]
print(f"ended at {app.env.now}")
