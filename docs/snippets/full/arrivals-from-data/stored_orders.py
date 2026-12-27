"""The recorded orders of a Parquet file on object storage, builder API.

Needs the parquet extra, SeaweedFS (odctl up seaweedfs), and the file that
orders_to_storage.py writes.
Run it with: python stored_orders.py
"""

from desflow import ConsoleEgress, SimulationContext

app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_resource("packers", current_cap=1, max_cap=2)
app.add_service("packing", dist="triangular", low=1, mode=2, high=3)

# --8<-- [start:cloud]
# A Parquet file on S3-compatible storage, here SeaweedFS from odctl
app.add_arrival_replay(
    "stored",
    "warehouse/orders.parquet",
    filesystem={
        "type": "s3",
        "access_key": "user",
        "secret_key": "password",
        "endpoint_override": "127.0.0.1:8333",
        "scheme": "http",
    },
    spawn="pack",
)
# --8<-- [end:cloud]


@app.task(service_id="packing", resource_id="packers")
def pack(task_id, context, entity):
    # The recorded fields, carried by each order
    order = entity.attributes
    return {
        "event_type": "order_packed",
        "order_id": order["order_id"],
        "items": order["items"],
    }


if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until=120)
