"""Batch sizes, builder API: small for the console, one large file for the folder lake.

Needs the parquet extra, which holds the file writers.
Run it with: python batching.py
"""

from desflow import ConsoleEgress, JsonlStorageEgress, SimulationContext

app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_resource("packers", current_cap=1, max_cap=2)
app.add_service("packing", dist="constant", value=1.5)
# An order every 2 seconds on average
app.add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")


@app.task(service_id="packing", resource_id="packers")
def pack_order(task_id):
    return {"event_type": "order_packed"}


if __name__ == "__main__":
    stream = ConsoleEgress(format="json")
    lake = JsonlStorageEgress(default_path="lake/orders.jsonl")
    # --8<-- [start:defaults]
    # The defaults for every sink
    app.with_batching(
        batch_size=500,  # records per batch
        flush_interval=1.0,  # simulation seconds; not used at factor=0
        max_queued_batches=2_000,  # a full queue makes the simulation wait
        drain_stall_seconds=30.0,  # how long teardown waits for a queue that stopped
    )
    # --8<-- [end:defaults]
    # --8<-- [start:per-sink]
    app.add_egress(stream, batch_size=50, flush_interval=0.5)  # small and often
    app.add_egress(lake, batch_size=200_000)  # large files, the default interval
    # --8<-- [end:per-sink]
    app.run(until=60)
