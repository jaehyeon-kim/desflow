"""The Keep Records in Memory guide, YAML: the blueprint run with an in-memory sink.

A blueprint cannot name InMemoryEgress, so this script loads
keep_records_in_memory.yaml with SimulationContext.from_yaml() and adds the sink with
add_egress(). python keep_records_in_memory_yaml.py runs the blueprint and prints what
keep_records_in_memory.py prints. Both files must be beside it.
"""

# ruff: noqa: E402

import logging

logging.basicConfig(level=logging.WARNING)

# --8<-- [start:run]
from keep_records_in_memory import show

from desflow import InMemoryEgress, SimulationContext

sink = InMemoryEgress()
app = SimulationContext.from_yaml("keep_records_in_memory.yaml")
app.add_egress(sink)

if __name__ == "__main__":
    app.run()  # until 120, from the blueprint
    show(sink)
# --8<-- [end:run]
