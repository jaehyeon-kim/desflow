"""A shop that sends its events to a web service, builder API.

Needs the http extra, and a service of your own that takes POST requests at
http://127.0.0.1:8080/orders. ORDERS_TOKEN sets the token.

Run it with: python http_sink.py
See its records first: desflow run http_sink.py --sample 5
"""

import os

from desflow import HttpEgress, SimulationContext

app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_resource("packers", current_cap=1, max_cap=5)
app.add_service("packing", dist="constant", value=1.5)
# An order every 2 seconds on average
app.add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")

# --8<-- [start:http-egress]
# Each batch is one POST request whose body is a JSON array of records
app.add_egress(
    HttpEgress(
        "http://127.0.0.1:8080/orders",
        headers={"Authorization": f"Bearer {os.environ.get('ORDERS_TOKEN', 'none')}"},
    ),
    when=lambda record: record["stream_type"] == "event",
)
# --8<-- [end:http-egress]


@app.task(service_id="packing", resource_id="packers")
def pack_order(task_id):
    return {"event_type": "order_packed", "order_id": task_id + 1}


if __name__ == "__main__":
    app.run(until=60)
    print("Lost records:", app.env.lost_records)
