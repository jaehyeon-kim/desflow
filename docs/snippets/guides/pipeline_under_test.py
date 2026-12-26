"""The pipeline under test and its scorer, for the Score Alerts with True Labels page.

The pipeline reads the events of a run and flags the windows with unusually many orders.
The scorer compares what it flagged with the labels of the faults the run planted.
"""

import glob
import json
import statistics
from collections import Counter
from itertools import zip_longest


def read_lines(folder: str) -> list[dict]:
    """Every JSON line of every file under `folder`, in time order."""
    lines = []
    for path in glob.glob(f"{folder}/*.jsonl"):
        with open(path) as file:
            lines += [json.loads(line) for line in file]
    return sorted(lines, key=lambda line: line["sim_ts"])


# --8<-- [start:pipeline]
def count_orders(events: list[dict], window: int) -> list[int]:
    """Returns the number of finished orders in each window, from the first window."""
    packed: Counter = Counter()
    for event in events:
        if "event_type" in event:
            packed[int(event["sim_ts"] // window)] += 1
    return [packed[number] for number in range(max(packed) + 1)]


def find_surges(
    events: list[dict], window: int = 10, factor: float = 2.5, before: int = 12
) -> list[int]:
    """Returns the time of each alert: the end of a window with more than `factor` times
    the usual orders of the `before` windows ahead of it."""
    counts = count_orders(events, window)
    alerts = []
    for number in range(before, len(counts)):
        usual = statistics.median(counts[number - before : number])
        if counts[number] > factor * usual:
            alerts.append((number + 1) * window)
    return alerts


# --8<-- [end:pipeline]


# --8<-- [start:score]
def score(alerts: list[int], labels: list[dict], grace: int = 30) -> dict:
    """Compares the alerts with the planted faults. An alert belongs to a fault when it
    comes between its start and `grace` seconds after its end."""
    starts = [each["sim_ts"] for each in labels if each["label"]["phase"] == "start"]
    ends = [each["sim_ts"] for each in labels if each["label"]["phase"] == "end"]
    delays, right = [], set()
    # A fault that is still going on when the run stops has no end
    for start, end in zip_longest(starts, ends, fillvalue=float("inf")):
        hits = [alert for alert in alerts if start <= alert <= end + grace]
        right.update(hits)
        if hits:
            delays.append(hits[0] - start)
    return {
        "caught": len(delays),
        "missed": len(starts) - len(delays),
        "false": len(alerts) - len(right),
        # The share of the alerts that are right, and of the faults that are caught
        "precision": len(right) / len(alerts) if alerts else None,
        "recall": len(delays) / len(starts),
        # Seconds from the start of a fault to its first alert, on average
        "delay": statistics.mean(delays) if delays else None,
    }


# --8<-- [end:score]
