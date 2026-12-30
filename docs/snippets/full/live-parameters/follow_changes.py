"""Loads changes_from_code.yaml in Python: lists its paths, runs it and prints each change
of its values.

Run it with: python follow_changes.py
"""

from desflow import SimulationContext

# --8<-- [start:paths]
app = SimulationContext.from_yaml("changes_from_code.yaml")
print(app.registry_paths())  # every path, with its starting value
# --8<-- [end:paths]

# --8<-- [start:on_change]
app = SimulationContext.from_yaml("changes_from_code.yaml")
changes: list = []
app.on_change.append(changes.append)  # called with every accepted change
app.run()
for change in changes:
    print(change.path, change.old, change.new, change.source)
# --8<-- [end:on_change]
