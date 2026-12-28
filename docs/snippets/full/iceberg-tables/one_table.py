"""Orders to one Iceberg table, with the catalog and the files on this computer.

Make the folder of the catalog first: mkdir iceberg
Run it with: python one_table.py
"""

from desflow import IcebergStorageEgress, SimulationContext

app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_arrival("orders", dist="exponential", rate=0.5, spawn="take_order")


@app.task()
def take_order(task_id):
    return {"event_type": "order_taken"}


if __name__ == "__main__":
    # --8<-- [start:sink]
    app.add_egress(
        IcebergStorageEgress(
            default_table="shop.events",
            catalog={
                "name": "local",
                "type": "sql",
                "uri": "sqlite:///iceberg/catalog.db",
                "warehouse": "iceberg/warehouse",
            },
        )
    )
    # --8<-- [end:sink]
    app.run(until="10 min")
