"""Two Iceberg tables: sim.orders, where a second run replaces the rows of the first, and
sim.events, which each run empties.

Needs a REST catalog and its storage: odctl up catalog.
Run it with: python replace_rows.py
"""

import itertools

from pyiceberg.catalog.rest import RestCatalog

from desflow import IcebergStorageEgress, SimulationContext

app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_arrival("orders", dist="exponential", rate=0.5, spawn="take_order")
order_ids = itertools.count(1)


@app.task()
def take_order(task_id):
    return {"order_id": next(order_ids), "amount": 19.99}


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
    app.add_egress(
        IcebergStorageEgress(
            catalog=catalog,
            default_table="sim.orders",
            upsert_keys={"sim.orders": ["order_id"]},
        ),
        batch_size=200_000,
    )
    # --8<-- [end:iceberg-upsert]
    # --8<-- [start:table-policy]
    # Each run starts with an empty table: dropped and created again at the first write
    app.add_egress(
        IcebergStorageEgress(
            catalog=catalog, default_table="sim.events", table_policy="drop_and_create"
        ),
        batch_size=200_000,
    )
    # --8<-- [end:table-policy]
    app.run(until="10 min")


if __name__ == "__main__":
    main()
