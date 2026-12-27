"""A tenth of the recorded orders, and then the messages of a Kafka topic, builder API.

Needs the kafka extra and a broker: odctl up kafka-lite. send_orders.py sends messages.
Run it with: python recorded_then_live.py
"""

from desflow import ConsoleEgress, KafkaIngress, SimulationContext

app = SimulationContext(sim_id="Shop", factor=1, random_seed=42)
app.add_ingress(KafkaIngress("shop-orders", "127.0.0.1:9092", arrival="orders"))
# --8<-- [start:switch]
# A tenth of the recorded orders, and after the last one the messages of a topic
app.add_arrival_replay(
    "orders",
    "local_replay_orders.csv",
    fraction=0.1,
    on_end="switch",
    stream={},
    spawn="pack",
)
# --8<-- [end:switch]


@app.task(service_time=3)
def pack(task_id, context, entity):
    return {"event_type": "packed", "order_id": entity.attributes["order_id"]}


if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until=120)
