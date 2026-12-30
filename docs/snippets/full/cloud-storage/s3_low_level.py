"""Orders to Parquet files in a bucket of Amazon S3.

Needs a bucket and the standard AWS credentials. Run it with: python s3_low_level.py
"""

import itertools

from pyarrow import fs

from desflow import (
    DistributionConfig,
    DynamicRealtimeEnvironment,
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
    # --8<-- [start:sink]
    env.setup_egress(
        [
            ParquetStorageEgress(
                # The bucket, then the folder and the start of the file names
                default_path="my-bucket/shop/events.parquet",
                filesystem=fs.S3FileSystem(region="us-east-1"),
            )
        ]
    )
    # --8<-- [end:sink]
    env.process(orders(env, Sampler(seed=42)))
    try:
        env.run(until=600)
    finally:
        env.teardown()
