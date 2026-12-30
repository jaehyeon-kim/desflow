"""Orders to one Iceberg table, with the catalog and the files on this computer.

Make the folder of the catalog first: mkdir iceberg
Run it with: python one_table_low_level.py
"""

import itertools

from desflow import (
    DistributionConfig,
    DynamicRealtimeEnvironment,
    IcebergStorageEgress,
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
            IcebergStorageEgress(
                default_table="shop.events",
                catalog={
                    "name": "local",
                    "type": "sql",
                    "uri": "sqlite:///iceberg/catalog.db",
                    "warehouse": "iceberg/warehouse",
                },
            )
        ]
    )
    # --8<-- [end:sink]
    env.process(orders(env, Sampler(seed=42)))
    try:
        env.run(until=600)
    finally:
        env.teardown()
