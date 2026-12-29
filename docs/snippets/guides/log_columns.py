"""Takes the inputs of a model out of the log of the packing line.

pack_times.csv holds how long each packing took, gaps.csv the time between one order and
the next, and orders.csv when each order came and its size.
Run it beside packing_log with: python log_columns.py
"""

import csv
import json
from pathlib import Path

records = [
    json.loads(line)
    for file in Path("packing_log").glob("*.jsonl")
    for line in file.read_text("utf-8").splitlines()
]
records.sort(key=lambda record: record["sim_ts"])

started, sizes = {}, {}
pack_times, orders = [], []
for record in records:
    key, task, now = record["key"], record["task"], record["sim_ts"]
    if task == "pick" and record.get("status") == "queued":
        orders.append((round(now, 1), key))  # the order came
    if task == "pack" and record.get("status") == "started":
        started[key] = now
    if task == "pack" and "activity" in record:
        pack_times.append(round(now - started[key], 1))  # it is packed
    if "size" in record:
        sizes[key] = record["size"]

with open("pack_times.csv", "w", newline="", encoding="utf-8") as file:
    csv.writer(file).writerows([["pack_seconds"], *([time] for time in pack_times)])
with open("gaps.csv", "w", newline="", encoding="utf-8") as file:
    times = [time for time, _ in orders]
    gaps = ([round(b - a, 1)] for a, b in zip(times, times[1:]))
    csv.writer(file).writerows([["gap_seconds"], *gaps])
with open("orders.csv", "w", newline="", encoding="utf-8") as file:
    rows = ((time, key, sizes[key]) for time, key in orders)
    csv.writer(file).writerows([["time", "order_id", "size"], *rows])
print(f"{len(pack_times)} packing times and {len(orders)} orders")
