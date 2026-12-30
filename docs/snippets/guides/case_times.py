"""How long does a whole case take? Reads the records of a run, a folder of JSON Lines,
and prints the time from the first to the last record of each case.

Run it with: python case_times.py packing_log
"""

import json
import sys
from pathlib import Path
from statistics import mean, quantiles

moments: dict[str, list[float]] = {}
for file in Path(sys.argv[1]).glob("*.jsonl"):
    for line in file.read_text("utf-8").splitlines():
        record = json.loads(line)
        moments.setdefault(record["key"], []).append(record["sim_ts"])

minutes = [(max(times) - min(times)) / 60 for times in moments.values()]
print("cases:", len(minutes))
print("mean, minutes:", round(mean(minutes), 1))
print("nine in ten take less than, minutes:", round(quantiles(minutes, n=10)[-1], 1))
