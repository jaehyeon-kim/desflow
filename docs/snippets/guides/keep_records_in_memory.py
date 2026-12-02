"""The Keep Records in Memory guide, builder API: a run's records as pyarrow tables.

The shop runs for two minutes with one packer and keeps its records in an
InMemoryEgress. After the run, the script reads the events and the telemetry as
pyarrow tables and converts the events to pandas, which must be installed
(pip install pandas). python keep_records_in_memory.py prints the tables and the
column types. keep_records_in_memory_yaml.py and keep_records_in_memory_low_level.py
are the same shop from the YAML blueprint and in the low-level API; each imports
`show` from this file, which must be beside it.
"""

# ruff: noqa: E402

import logging

logging.basicConfig(level=logging.WARNING)

# --8<-- [start:show]
import pandas as pd

from desflow import InMemoryEgress


def show(sink: InMemoryEgress) -> None:
    """Prints each table the run filled, and the type of `order_id` in pandas."""
    for name, table in sink.tables().items():
        print(f"{name}: {table.num_rows} rows, {table.num_columns} columns")
    events = sink.table("events")
    # The queued and started events have no order_id, so the column holds nulls
    print("to_pandas():", events.to_pandas()["order_id"].dtype)
    arrow = events.to_pandas(types_mapper=pd.ArrowDtype)
    print("types_mapper=pd.ArrowDtype:", arrow["order_id"].dtype)


# --8<-- [end:show]


# --8<-- [start:shop]
from desflow import InMemoryEgress, SimulationContext


def build_shop(sink: InMemoryEgress) -> SimulationContext:
    """One packer, orders about every 2 seconds, records kept in the sink."""
    app = (
        SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        .add_resource("packers", current_cap=1, max_cap=1)
        .add_service("packing", dist="constant", value=1.5)
        .add_arrival("orders", dist="exponential", rate=0.5)
        # Readings every 30 seconds, as telemetry
        .with_stats("minimal", interval=30)
        .add_egress(sink)
    )

    @app.task(service_id="packing", resource_id="packers")
    def pack_order(task_id: int, entity):
        # The finished event is the order record
        return {"order_id": task_id, "amount": 19.99}

    @app.arrival_loop("orders")
    def orders(context: SimulationContext):
        while True:
            order = yield context.wait_for_arrival("orders")
            context.spawn(pack_order(context.next_instance("pack_order"), entity=order))

    return app


sink = InMemoryEgress()
app = build_shop(sink)

if __name__ == "__main__":
    app.run(until=120)
    show(sink)
# --8<-- [end:shop]
