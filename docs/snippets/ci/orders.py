"""The Test on Every Code Change page, builder API: ten minutes of a shop, sent to Kafka
and to a file. Run it with: python orders.py"""

import os
import sys
from datetime import datetime

from desflow import JsonlStorageEgress, KafkaEgress, SimulationContext
from desflow.values import Template


# --8<-- [start:shop]
def shop() -> SimulationContext:
    """The shop, with no sink."""
    app = (
        SimulationContext(
            sim_id="Shop",
            factor=0,
            random_seed=42,
            # Without this, every timestamp starts at the time of the run
            logical_start_time=datetime(2026, 1, 1, 9),
        )
        .add_resource("packers", current_cap=2, max_cap=5)
        .add_service("packing", dist="constant", value=1.5)
        # An order every 2 seconds on average
        .add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")
    )
    payload = Template(
        {
            "event_type": "order_packed",
            "weight": {"gen": "uniform", "low": 1, "high": 5, "decimals": 2},
        },
        name="tasks.pack_order",
    )

    @app.task(service_id="packing", resource_id="packers")
    def pack_order(task_id):
        return payload

    return app


# --8<-- [end:shop]


# desflow check reads this context
app = shop()

if __name__ == "__main__":
    # What the shop sent: the right answer
    app.add_egress(JsonlStorageEgress(default_path="data/sent.jsonl"), when="events")
    # What your pipeline reads
    kafka = KafkaEgress(
        bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
        event_topic="ci-orders",
        # An empty topic for each run. This deletes the topic with everything in it
        topic_policy="drop_and_create",
    )
    app.add_egress(kafka, when="events")
    app.run(until="10 min")
    if app.env.lost_records:
        # Exit code 1, so the job fails when a sink lost a record
        sys.exit(f"Records are lost: {app.env.lost_records}")
