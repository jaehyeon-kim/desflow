"""The Test an Alert page: compares the times of your alerts with the planted rushes.

Run it in the folder where you ran the shop: python score_the_alert.py
"""

import json
from pathlib import Path

# --8<-- [start:alerts]
# When your alert fired, in seconds from the start of the simulation
alerts = [330, 340, 350]
# --8<-- [end:alerts]
GRACE = 30  # an alert up to 30 seconds after the end of a rush still counts

lines = [
    line
    for file in Path("labels").glob("*.jsonl")
    for line in file.read_text("utf-8").splitlines()
]
times = sorted(json.loads(line)["sim_ts"] for line in lines)
rushes = list(zip(times[::2], times[1::2]))  # a start, then its end

hits = [[a for a in alerts if start <= a <= end + GRACE] for start, end in rushes]
first = [found[0] - start for found, (start, _) in zip(hits, rushes) if found]
right = sum(any(a in found for found in hits) for a in alerts)
print("rushes found:", len(first), "of", len(rushes))
print("false alerts:", len(alerts) - right)
print(f"recall: {len(first) / len(rushes):.2f}")
print(f"precision: {right / len(alerts):.2f}" if alerts else "precision: none")
print("seconds to the first alert:", sum(first) / len(first) if first else "none")
