"""Orders to Parquet files on the local disk and to JSON Lines files on SeaweedFS.

Needs SeaweedFS: odctl up storage. Run it with: python seaweedfs.py
"""

from pyarrow import fs

from desflow import JsonlStorageEgress, ParquetStorageEgress, SimulationContext

app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_arrival("orders", dist="exponential", rate=0.5, spawn="take_order")


@app.task()
def take_order(task_id):
    return {"event_type": "order_taken"}


if __name__ == "__main__":
    # --8<-- [start:storage-egress]
    # Parquet files on the local disk, output/events_<8 hex digits>.parquet
    app.add_egress(ParquetStorageEgress(default_path="output/events.parquet"))

    # JSON Lines files on S3-compatible storage, here SeaweedFS from odctl
    seaweedfs = fs.S3FileSystem(
        access_key="user",
        secret_key="password",
        endpoint_override="127.0.0.1:8333",
        scheme="http",
    )
    app.add_egress(
        JsonlStorageEgress(default_path="warehouse/events.jsonl", filesystem=seaweedfs)
    )
    # --8<-- [end:storage-egress]
    app.run(until="10 min")
