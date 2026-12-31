"""Runs the discovered model with a sink, to compare its events with the log.

Run it beside shop.yaml with: python changed_log.py
"""

from desflow import JsonlStorageEgress, SimulationContext

app = SimulationContext.from_yaml("shop.yaml")
app.add_egress(JsonlStorageEgress(default_path="changed_log/events.jsonl"))
app.run()
