"""Loads a blueprint with a mistake, and prints what is wrong with it.

Needs blueprint_error.yaml beside it.
Run it with: python blueprint_errors.py
"""

from desflow import SimulationContext
from desflow.blueprint import BlueprintError

# --8<-- [start:load]
try:
    SimulationContext.from_yaml("blueprint_error.yaml")
except BlueprintError as error:
    print(f"Error: {error}")  # what desflow run prints, before exiting with code 1
# --8<-- [end:load]
