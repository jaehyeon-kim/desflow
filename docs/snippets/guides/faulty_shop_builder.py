"""The Test a Data Pipeline page, builder form: three hours of a shop, sent to two places.

Run it with: python faulty_shop_builder.py
"""

from datetime import datetime, timezone

from desflow import Delay, Drop, Faults, JsonlStorageEgress, Repeat, SimulationContext
from desflow.values import Template

app = (
    SimulationContext(
        sim_id="Shop",
        factor=0,
        random_seed=42,
        logical_start_time=datetime(2026, 1, 5, 9, tzinfo=timezone.utc),
    )
    .add_resource("packers", current_cap=2)
    .add_service("packing", dist="constant", value=4)
    .add_arrival("orders", dist="exponential", rate=0.4, spawn="pack_order")
)


# --8<-- [start:sinks]
def is_packed(record):
    """Only a finished order can be faulted."""
    return record["value"].get("event_type") == "order_packed"


# The truth: every record once, in order
app.add_egress(
    JsonlStorageEgress(default_path="data/right.jsonl"),
    batch_size=100_000,  # more than the run has, so one file holds them all
)
# What your pipeline reads
app.add_egress(
    JsonlStorageEgress(default_path="data/faulty.jsonl"),
    name="pipeline",
    batch_size=100_000,
    faults=Faults(
        where=is_packed,
        drop=Drop(rate=0.02),
        repeat=Repeat(rate=0.03),
        delay=Delay(rate=0.05, seconds="5 min"),
    ),
)
# --8<-- [end:sinks]

PACKED = Template(
    {
        "event_type": "order_packed",
        "weight": {"gen": "uniform", "low": 1, "high": 5, "decimals": 2},
    },
    name="tasks.pack_order",
)


@app.task(service_id="packing", resource_id="packers")
def pack_order(task_id):
    """Packs one order."""
    return PACKED


if __name__ == "__main__":
    app.run(until="3 h")
