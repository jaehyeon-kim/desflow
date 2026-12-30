"""Runs the blueprint local.yaml from Python.

Needs local.yaml beside it. The run takes 30 seconds.
Run it with: python run_local.py
"""

# --8<-- [start:from-yaml]
from desflow import SimulationContext

app = SimulationContext.from_yaml("local.yaml")
app.run()  # calls run.before, then runs until run.until
# --8<-- [end:from-yaml]
