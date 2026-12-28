"""Orders to Parquet files in a bucket of Amazon S3.

Needs a bucket and the standard AWS credentials. Run it with: python s3.py
"""

from pyarrow import fs

from desflow import ParquetStorageEgress, SimulationContext

app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_arrival("orders", dist="exponential", rate=0.5, spawn="take_order")


@app.task()
def take_order(task_id):
    return {"event_type": "order_taken"}


if __name__ == "__main__":
    # --8<-- [start:sink]
    app.add_egress(
        ParquetStorageEgress(
            # The bucket, then the folder and the start of the file names
            default_path="my-bucket/shop/events.parquet",
            filesystem=fs.S3FileSystem(region="us-east-1"),
        )
    )
    # --8<-- [end:sink]
    app.run(until="10 min")
