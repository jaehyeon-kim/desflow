"""Orders to Parquet files on the local disk and to JSON Lines files on SeaweedFS.

Needs SeaweedFS: odctl up storage. Run it with: python seaweedfs_low_level.py
"""

import itertools

from pyarrow import fs

from desflow import (
    DistributionConfig,
    DynamicRealtimeEnvironment,
    JsonlStorageEgress,
    ParquetStorageEgress,
    Sampler,
)


def orders(env, sampler):
    gap = DistributionConfig(dist="exponential", rate=0.5)
    for number in itertools.count(1):
        yield env.timeout(sampler.sample(gap))
        value = {"event_type": "order_taken"}
        env.publish_event(f"orders-{number}", value, task="take_order")


if __name__ == "__main__":
    env = DynamicRealtimeEnvironment(factor=0)
    # --8<-- [start:storage-egress]
    # JSON Lines files on S3-compatible storage, here SeaweedFS from odctl
    seaweedfs = fs.S3FileSystem(
        access_key="user",
        secret_key="password",
        endpoint_override="127.0.0.1:8333",
        scheme="http",
    )
    files = "warehouse/events.jsonl"
    env.setup_egress(
        [
            # Parquet files on the local disk, output/events_<8 hex digits>.parquet
            ParquetStorageEgress(default_path="output/events.parquet"),
            JsonlStorageEgress(default_path=files, filesystem=seaweedfs),
        ]
    )
    # --8<-- [end:storage-egress]
    env.process(orders(env, Sampler(seed=42)))
    try:
        env.run(until=600)
    finally:
        env.teardown()
