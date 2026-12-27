"""Delivery faults: records that arrive late, twice, damaged or not at all, builder API.

The builder version of `yaml/faults.yaml`. Two sinks receive the orders a shop packs
in one hour. The files sent_*.jsonl hold every record once and in order.
received_*.jsonl hold what a pipeline would get: of the finished orders, some are
missing, repeated, corrected later or lack their weight, and some have a wrong
timestamp. From 20 to 30 minutes three in ten also arrive up to 5 minutes late.
labels_*.jsonl say when each fault began and ended.

Needs no containers. Runs unpaced and ends after 1 simulation hour.
"""

import logging
from datetime import datetime, timezone

from desflow import (
    ChangeValue,
    Delay,
    Drop,
    Faults,
    JsonlStorageEgress,
    NullField,
    Repeat,
    ShiftTime,
    SimulationContext,
)
from desflow.values import Template, generator

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%H:%M:%S",
)


# --8<-- [start:faults]
def is_packed(record):
    """Only a finished order can be faulted."""
    return record["value"].get("event_type") == "order_packed"


FAULTS = Faults(
    where=is_packed,
    drop=Drop(rate=0.02),
    repeat=Repeat(rate=0.03),
    # No record is late until the scenario raises the rate
    delay=Delay(rate=0, seconds=generator({"gen": "uniform", "low": 60, "high": 300})),
    null_field=NullField(rate=0.02, fields=["weight"]),
    shift_time=ShiftTime(rate=0.01, seconds="-1 h"),
    # A second record with the same key and another weight, as a correction
    change_value=ChangeValue(
        rate=0.02,
        fields={"weight": generator({"gen": "uniform", "low": 1, "high": 5})},
    ),
)

app = (
    SimulationContext(
        sim_id="Shop",
        factor=0,
        random_seed=42,
        logical_start_time=datetime(2026, 1, 5, 9, tzinfo=timezone.utc),
    )
    # What the shop sent: every record once, in order
    .add_egress(JsonlStorageEgress(default_path="data/faults/sent.jsonl"))
    # What the pipeline receives
    .add_egress(
        JsonlStorageEgress(default_path="data/faults/received.jsonl"),
        name="pipeline",
        faults=FAULTS,
    )
    # When each fault began and ended
    .add_egress(
        JsonlStorageEgress(default_path="data/faults/labels.jsonl"), when="labels"
    )
    # --8<-- [end:faults]
    .add_resource("packers", current_cap=2)
    .add_service("packing", dist="gamma", shape=4, scale=1)
    .add_arrival("orders", dist="exponential", rate=0.4)
)

# --8<-- [start:schedule]
# The network is slow for ten minutes
app.add_step(at="20 min", path="Shop.faults.pipeline.delay.rate", value=0.3)
app.add_step(at="30 min", path="Shop.faults.pipeline.delay.rate", value=0)
# --8<-- [end:schedule]


packed = Template(
    {
        "event_type": "order_packed",
        "weight": {"gen": "uniform", "low": 1, "high": 5},
    },
    name="tasks.pack",
)


@app.task(service_id="packing", resource_id="packers")
def pack(task_id, context):
    """Packs one order."""
    return packed


@app.arrival_loop("orders")
def order_loop(context):
    while True:
        entity = yield context.wait_for_arrival("orders")
        context.spawn(pack(context.next_instance("pack"), context, entity=entity))


def run():
    """Runs one simulation hour."""
    app.run(until="1 h")


if __name__ == "__main__":
    run()
