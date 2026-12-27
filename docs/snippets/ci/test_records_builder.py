"""The Test on Every Code Change page: a test of all records of the
builder shop, with no Kafka and no files.

Run it with: pytest test_records_builder.py
Save the records that are right with: python test_records_builder.py
"""

import json
from pathlib import Path

from orders import shop

from desflow import InMemoryEgress

SAVED = Path(__file__).parent / "saved_records.json"


def records():
    """Every event of the run, in order."""
    memory = InMemoryEgress()
    shop().add_egress(memory).run(until="10 min")
    return memory.table("events").to_pylist()


def test_the_records_did_not_change():
    assert records() == json.loads(SAVED.read_text(encoding="utf-8"))


def test_every_order_that_started_was_packed_or_is_still_open():
    status = {}
    for record in records():
        status[record["key"]] = record["status"] or record["event_type"]
    assert set(status.values()) <= {"queued", "started", "order_packed"}


if __name__ == "__main__":
    SAVED.write_text(json.dumps(records(), indent=1), encoding="utf-8")
