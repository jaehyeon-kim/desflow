"""The Test a Model page: a test of all records of a blueprint,
with no Kafka and no files.

Run it with: pytest test_records.py
Save the records that are right with: python test_records.py
"""

import json
from pathlib import Path

from desflow import InMemoryEgress, SimulationContext

HERE = Path(__file__).parent
SAVED = HERE / "saved_records.json"


# --8<-- [start:records]
def records():
    """Every event of the run, in order."""
    memory = InMemoryEgress()
    app = SimulationContext.from_yaml(HERE / "shop_records.yaml").add_egress(memory)
    app.run()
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
