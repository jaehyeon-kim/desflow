"""Checks the JSON lines that a shop prints, one Pydantic model for each stream type.

Run it with: desflow run console.yaml | python check_records.py
"""

import json
import sys

from desflow import EventPayload, LabelPayload, TelemetryPayload

checked = 0
# --8<-- [start:validate]
# The model of each stream type; a record with a missing or mistyped field raises
SCHEMAS = {"event": EventPayload, "telemetry": TelemetryPayload, "label": LabelPayload}
for line in sys.stdin:
    record = json.loads(line)
    SCHEMAS[record["stream_type"]].model_validate(record)
    # --8<-- [end:validate]
    checked += 1
print(checked, "records checked")
