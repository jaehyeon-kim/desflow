"""Runs the discovered model with a sink, to compare its events with the log again.

Run it beside found.yaml with: python changed_log.py
"""

from desflow import JsonlStorageEgress, SimulationContext

app = SimulationContext.from_yaml("found.yaml")
app.add_egress(JsonlStorageEgress(default_path="changed_log/events.jsonl"))
app.run()
