"""A shop that packs the orders another system sends, builder API.

Each message on the Kafka topic shop-orders starts one order, and its fields become its
attributes. The run has no end: stop it with Ctrl+C.
Needs the kafka extra and a broker: odctl up kafka-lite. send_orders.py sends messages.
Run it with: python stream_orders.py
"""

from desflow import ConsoleEgress, KafkaIngress, SimulationContext
from desflow.values import generator

app = SimulationContext(sim_id="Shop", factor=1, random_seed=42)
app.add_resource("packers", current_cap=2, max_cap=5)
app.add_service("pack", dist="lognormal", mean=20, std=5)

# --8<-- [start:stream]
app.add_ingress(KafkaIngress("shop-orders", "127.0.0.1:9092", arrival="orders"))
app.add_arrival_stream(
    "orders",
    fields=["order_id", "items"],
    time="placed_at",
    max_lateness="5 min",
    on_late="drop",
    key=generator({"gen": "attr", "name": "order_id"}),
    spawn="pack_order",
)
# --8<-- [end:stream]


@app.task(service_id="pack", resource_id="packers")
def pack_order(task_id, context, entity):
    return {"event_type": "order_packed", **entity.attributes}


if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run()
