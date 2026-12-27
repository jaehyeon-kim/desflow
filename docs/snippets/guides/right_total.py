"""The Test a Data Pipeline page: the numbers to compare your pipeline with.

Run it in the folder where you ran the shop: python right_total.py
"""

import json
from collections import Counter
from pathlib import Path


def orders(name):
    """The key and the hour of each packed order in the files of a sink."""
    files = Path("data").glob(f"{name}_*.jsonl")
    lines = [line for file in files for line in file.read_text("utf-8").splitlines()]
    records = [json.loads(line) for line in lines]
    packed = [r for r in records if r.get("event_type") == "order_packed"]
    return [(r["key"], r["timestamp"][11:13] + ":00") for r in packed]


right, faulty = orders("right"), orders("faulty")
print("packed:", len(right))
print("lost on the way:", len(set(right) - set(faulty)))
print("records that arrived:", len(faulty))
print("your pipeline should count:", len(set(faulty)))
print("in each hour:", dict(sorted(Counter(hour for _, hour in set(faulty)).items())))
