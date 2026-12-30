"""A shop that is changed by messages on a Kafka topic, builder API.

Needs the kafka extra and a broker: odctl up kafka-lite. Runs for a minute in real
time.

Run it with: python kafka_ingress.py
"""

from desflow import ConsoleEgress, KafkaIngress, SimulationContext

app = SimulationContext(sim_id="Shop", factor=1, random_seed=42)
app.add_resource("packers", current_cap=1, max_cap=5)
app.add_service("packing", dist="constant", value=1.5)
# An order every 2 seconds on average
app.add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")
app.with_stats("minimal", interval=5)
app.add_egress(ConsoleEgress(format="json"))

# --8<-- [start:kafka-ingress]
# Reads {"path": ..., "value": ...} messages from the sim-config topic
app.add_ingress(KafkaIngress(topic="sim-config", bootstrap_servers="127.0.0.1:9092"))
# --8<-- [end:kafka-ingress]


@app.task(service_id="packing", resource_id="packers")
def pack_order(task_id):
    return {"event_type": "order_packed", "order_id": task_id + 1}


if __name__ == "__main__":
    app.run(until=60)
