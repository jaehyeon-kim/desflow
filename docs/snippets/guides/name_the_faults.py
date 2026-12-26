"""Test a Data Pipeline: says for each received record which fault it has.

It compares the files that the Delivery Faults example writes to data/faults/.
Run it with: python name_the_faults.py
"""

import json
from collections import Counter
from pathlib import Path


# --8<-- [start:name]
def packed(pattern, folder="data/faults"):
    """The packed orders of the files, in the order the sink wrote them."""
    records = []
    for path in sorted(Path(folder).glob(pattern), key=lambda p: p.stat().st_mtime_ns):
        records += [json.loads(line) for line in path.read_text("utf-8").splitlines()]
    return [r for r in records if r.get("event_type") == "order_packed"]


def name_faults(sent, received):
    """The key of each faulty record, with its fault."""
    right = {record["key"]: record for record in sent}
    faults, seen, newest = [], set(), 0
    for record in received:
        key, truth = record["key"], right[record["key"]]
        if key in seen:
            same = record["weight"] == truth["weight"]
            faults.append((key, "repeated" if same else "corrected"))
        elif record["weight"] is None:
            faults.append((key, "null field"))
        elif record["timestamp"] != truth["timestamp"]:
            faults.append((key, "wrong time"))
        elif record["sim_ts"] < newest:
            faults.append((key, "late"))
        seen.add(key)
        newest = max(newest, record["sim_ts"])
    return faults + [(key, "lost") for key in right if key not in seen]


# --8<-- [end:name]

if __name__ == "__main__":
    faults = name_faults(packed("sent_*.jsonl"), packed("received_*.jsonl"))
    for fault, count in sorted(Counter(fault for _, fault in faults).items()):
        print(fault, count)
