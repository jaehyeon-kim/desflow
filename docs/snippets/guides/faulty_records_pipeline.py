"""Test on Faulty Records: a pipeline that counts packed orders in windows of five minutes,
in a first version and in one that copes with the faults, and the count to compare with.

It reads the files that the Delivery Faults example writes to data/faults/.
"""

import json
from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path

WINDOW = timedelta(minutes=5)


# --8<-- [start:read]
def read(pattern, folder="data/faults"):
    """The packed orders of the files, in the order the sink got them."""
    for path in sorted(Path(folder).glob(pattern), key=lambda p: p.stat().st_mtime_ns):
        for line in path.read_text(encoding="utf-8").splitlines():
            record = json.loads(line)
            if record.get("event_type") == "order_packed":
                yield record["key"], datetime.fromisoformat(record["timestamp"])


def window(time):
    """The start of the window that holds a time."""
    return time - (time - datetime.min.replace(tzinfo=time.tzinfo)) % WINDOW


# --8<-- [end:read]


# --8<-- [start:first]
def count_first(records):
    """Counts every record in the window of its timestamp."""
    return Counter(window(time) for _, time in records)


# --8<-- [end:first]


# --8<-- [start:better]
def count_better(records):
    """Counts each order once, and does not trust a clock that is far behind."""
    seen, counts, newest = set(), Counter(), None
    for key, time in records:
        if newest and newest - time > timedelta(minutes=10):
            time = newest  # a wrong clock: a late record is never this late
        newest = max(newest or time, time)
        if key not in seen:
            seen.add(key)
            counts[window(time)] += 1
    return counts


# --8<-- [end:better]


# --8<-- [start:compare]
def compare(result, truth):
    """The orders that are missing from a result, and those that it has too many of."""
    return {"missing": (truth - result).total(), "extra": (result - truth).total()}


# --8<-- [end:compare]


# --8<-- [start:main]
if __name__ == "__main__":
    truth = count_first(read("sent*.jsonl"))
    print("orders sent:", truth.total())
    for count in (count_first, count_better):
        print(count.__name__, compare(count(read("received*.jsonl")), truth))
# --8<-- [end:main]
