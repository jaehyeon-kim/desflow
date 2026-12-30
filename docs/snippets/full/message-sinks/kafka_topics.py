"""A shop that creates its Kafka topics with settings of their own, builder API.

Needs the kafka extra and a broker: odctl up kafka-lite.

Run it with: python kafka_topics.py
See its records first: desflow run kafka_topics.py --sample 5
"""

from desflow import KafkaEgress, SimulationContext

app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_resource("packers", current_cap=1, max_cap=5)
app.add_service("packing", dist="constant", value=1.5)
# An order every 2 seconds on average
app.add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")
app.with_stats("basic", interval=10)

# --8<-- [start:kafka-topics]
# The policy covers the event and telemetry topics: three partitions each, with a
# retention setting. sim-audit is created too, with one partition of its own
app.add_egress(
    KafkaEgress(
        bootstrap_servers="127.0.0.1:9092",
        event_topic="sim-events",
        telemetry_topic="sim-telemetry",
        topic_policy={
            "mode": "create",
            "partitions": 3,
            "topic_configs": {"retention.ms": 3600000},
        },
        topics={"sim-audit": {"partitions": 1}},
    )
)
# --8<-- [end:kafka-topics]


@app.task(service_id="packing", resource_id="packers")
def pack_order(task_id):
    return {"event_type": "order_packed", "order_id": task_id + 1}


if __name__ == "__main__":
    app.run(until=60)
    print("Lost records:", app.env.lost_records)
