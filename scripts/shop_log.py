"""Makes docs/assets/data/shop_log.csv, the event log of the pages on Build from Your Data.

The log is made without desflow, so its numbers are known apart from what desflow finds in
it. Orders arrive every 6 minutes on average, on weekdays from 9:00 to 17:00. Each is
picked (gamma, mean 8 min), packed (lognormal, mean 9 min, standard deviation 4 min) and
sent (2 min). One order in ten is checked before it is packed (normal, mean 5 min,
standard deviation 1 min). No page shows this script: a reader gets the finished file.

Run it with: uv run --all-extras python scripts/shop_log.py
"""

import csv
import heapq
import io
import math
import random
from datetime import datetime, timedelta
from pathlib import Path
from typing import List

FILE = Path(__file__).parents[1] / "docs/assets/data/shop_log.csv"
DAYS, SEED = 28, 7
STAFF = {
    "pick": ["ann", "bob"],
    "check": ["cat"],
    "pack": ["dan", "eve"],
    "send": ["fay"],
}
COLUMNS = ["case_id", "activity", "resource", "enabled_time", "start_time", "end_time"]


def _minutes(draw: random.Random, step: str) -> float:
    if step == "pick":
        return draw.gammavariate(4, 2)
    if step == "check":
        return max(draw.gauss(5, 1), 1)
    if step == "pack":
        spread = math.log(1 + (4 / 9) ** 2)
        return draw.lognormvariate(math.log(9) - spread / 2, math.sqrt(spread))
    return 2.0


def shop_log() -> str:
    """The log as the text of a CSV file."""
    draw = random.Random(SEED)
    rows, number = [], 0
    for day in range(DAYS):
        date = datetime(2026, 9, 7, 9) + timedelta(days=day)
        if date.weekday() > 4:
            continue
        free = {name: 0.0 for group in STAFF.values() for name in group}
        waiting: list[tuple[float, int, list[str]]] = []
        at = 0.0
        while (at := at + draw.expovariate(1 / 6)) < 480:
            number += 1
            checked = ["check"] if draw.random() < 0.1 else []
            heapq.heappush(waiting, (at, number, ["pick", *checked, "pack", "send"]))
        # The step that has waited longest is done by the person who is free first
        while waiting:
            ready, order, (step, *rest) = heapq.heappop(waiting)
            who = min(STAFF[step], key=lambda name: free[name])
            start = max(ready, free[who])
            free[who] = end = start + _minutes(draw, step)
            rows.append((date, start, order, step, who, ready, end))
            if rest:
                heapq.heappush(waiting, (end, order, rest))

    def moment(date: datetime, at: float) -> str:
        return (date + timedelta(seconds=round(at * 60))).isoformat()

    rows.sort(key=lambda row: row[:3])
    lines: List[List[str]] = [COLUMNS]
    for date, start, order, step, who, ready, end in rows:
        times = [moment(date, each) for each in (ready, start, end)]
        lines.append([f"order-{order}", step, who, *times])
    text = io.StringIO()
    csv.writer(text, lineterminator="\n").writerows(lines)
    return text.getvalue()


if __name__ == "__main__":
    FILE.parent.mkdir(parents=True, exist_ok=True)
    FILE.write_text(shop_log(), encoding="utf-8", newline="\n")
    print(f"Wrote {FILE}")
