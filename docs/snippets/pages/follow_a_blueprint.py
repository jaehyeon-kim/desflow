"""Runs a blueprint from Python and prints each change of its values."""

from pathlib import Path

from desflow import SimulationContext

FILE = Path(__file__).resolve().parents[1] / "yaml" / "scenario.yaml"

# --8<-- [start:on_change]
context = SimulationContext.from_yaml(FILE)
changes: list = []
context.on_change.append(changes.append)  # called with every accepted change
context.run()
for change in changes:
    print(change.path, change.old, change.new, change.source)
# --8<-- [end:on_change]
assert [change.new for change in changes] == [2, 0.4, 1]
