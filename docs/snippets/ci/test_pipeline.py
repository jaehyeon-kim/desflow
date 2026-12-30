"""The Data Pipeline Tests page: fails when the pipeline counts another number of orders
than reached it. Run it after the pipeline: pytest test_pipeline.py"""

import json
from pathlib import Path


def test_the_pipeline_counts_each_order_once():
    [file] = Path("data").glob("faulty_*.jsonl")
    records = [json.loads(line) for line in file.read_text("utf-8").splitlines()]
    orders = {r["key"] for r in records if r.get("event_type") == "order_packed"}
    assert int(Path("data/count.txt").read_text("utf-8")) == len(orders)
