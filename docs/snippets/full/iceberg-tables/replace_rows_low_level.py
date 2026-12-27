"""Two Iceberg tables: sim.orders, where a second run replaces the rows of the first, and
sim.events, which each run empties.

Needs a REST catalog and its storage: odctl up catalog.
Run it with: python replace_rows_low_level.py
"""

import itertools

from pyiceberg.catalog.rest import RestCatalog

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
        value = {"order_id": number, "amount": 19.99}
        env.publish_event(f"orders-{number}", value, task="take_order")


def main():
    catalog = RestCatalog(
        "odctl",
        uri="http://127.0.0.1:8181",
        warehouse="s3://warehouse/",
        **{
            "s3.endpoint": "http://127.0.0.1:8333",
            "s3.access-key-id": "user",
            "s3.secret-access-key": "password",
            "s3.region": "us-east-1",
        },
    )
    # --8<-- [start:iceberg-upsert]
    orders_table = IcebergStorageEgress(
        catalog=catalog,
        default_table="sim.orders",
        upsert_keys={"sim.orders": ["order_id"]},
    )
    # --8<-- [end:iceberg-upsert]
    # --8<-- [start:table-policy]
    # Each run starts with an empty table: dropped and created again at the first write
    events_table = IcebergStorageEgress(
        catalog=catalog, default_table="sim.events", table_policy="drop_and_create"
    )
    # --8<-- [end:table-policy]
    env = DynamicRealtimeEnvironment(factor=0)
    env.setup_egress([orders_table, events_table], batch_sizes=[200_000, 200_000])
    env.process(orders(env, Sampler(seed=42)))
    try:
        env.run(until=600)
    finally:
        env.teardown()


if __name__ == "__main__":
    main()
