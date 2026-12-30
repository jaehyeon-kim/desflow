"""The Test a Model page: a test of all records of the
low-level shop, with no Kafka and no files.

Run it with: pytest test_records_low_level.py
Save the records that are right with: python test_records_low_level.py
"""

import json
from pathlib import Path

from orders_low_level import run

from desflow import InMemoryEgress

SAVED = Path(__file__).parent / "saved_records.json"


# --8<-- [start:records]
def records():
    """Every event of the run, in order."""
    memory = InMemoryEgress()
    run([memory])
    return memory.table("events").to_pylist()


def test_the_records_did_not_change():
    assert records() == json.loads(SAVED.read_text(encoding="utf-8"))


# --8<-- [end:records]


def test_every_order_that_started_was_packed_or_is_still_open():
    status = {}
    for record in records():
        status[record["key"]] = record["status"] or record["event_type"]
    last = list(status.values())
    assert set(last) <= {"queued", "started", "order_packed"}
    # Two packers have at most two orders on the table when the run ends
    assert last.count("started") <= 2


if __name__ == "__main__":
    SAVED.write_text(json.dumps(records(), indent=1), encoding="utf-8")
