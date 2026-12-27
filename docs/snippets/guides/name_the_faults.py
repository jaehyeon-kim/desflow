"""The Test a Data Pipeline page: says what was done to each packed order.

Run it in the folder where you ran the shop: python name_the_faults.py
"""

import json
from collections import Counter
from pathlib import Path


def packed(name):
    """The packed orders of a sink, in the order in which they arrived."""
    [file] = Path("data").glob(f"{name}_*.jsonl")  # each sink writes one file
    records = [json.loads(line) for line in file.read_text("utf-8").splitlines()]
    return [r for r in records if r.get("event_type") == "order_packed"]


right = {record["key"]: record for record in packed("right")}
faults = {}
newest = 0.0
for record in packed("faulty"):
    key, sent = record["key"], right[record["key"]]
    if key in faults:
        # The second record of an order: a copy, or a correction with another value
        faults[key] = "repeated" if record == sent else "corrected"
    elif record["sim_ts"] < newest:
        faults[key] = "late"
    elif record["timestamp"] != sent["timestamp"]:
        faults[key] = "wrong time"
    elif record != sent:
        faults[key] = "field emptied"
    else:
        faults[key] = "none"
    newest = max(newest, record["sim_ts"])

for key in right:
    faults.setdefault(key, "lost")
print(dict(Counter(faults.values()).most_common()))
print([(key, fault) for key, fault in faults.items() if fault != "none"][:3])
