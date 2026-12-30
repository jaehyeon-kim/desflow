"""Ten minutes of history to Parquet and ten live seconds to Kafka, each sink with batches
of its own. Needs a broker: odctl up kafka-lite. Run it with: python own_batches.py
"""

from datetime import datetime, timedelta, timezone

from desflow import KafkaEgress, ParquetStorageEgress, SimulationContext

GO_LIVE_AT = datetime.now(timezone.utc)
# Cut to milliseconds, as timestamps are
GO_LIVE_AT = GO_LIVE_AT.replace(microsecond=GO_LIVE_AT.microsecond // 1000 * 1000)


def is_history(record: dict) -> bool:
    return datetime.fromisoformat(record["timestamp"]) < GO_LIVE_AT


def is_live(record: dict) -> bool:
    return datetime.fromisoformat(record["timestamp"]) >= GO_LIVE_AT


parquet = ParquetStorageEgress(default_path="data/backfill/events.parquet")
kafka = KafkaEgress(bootstrap_servers="127.0.0.1:9092")

app = SimulationContext(
    sim_id="Shop",
    factor=0,
    random_seed=42,
    logical_start_time=GO_LIVE_AT - timedelta(minutes=10),
    go_live_at=GO_LIVE_AT,
)
app.add_arrival("orders", dist="exponential", rate=0.5, spawn="take_order")


@app.task()
def take_order(task_id):
    return {"event_type": "order_taken"}


if __name__ == "__main__":
    # --8<-- [start:per-sink]
    app.add_egress(parquet, when=is_history, batch_size=200_000)
    app.add_egress(kafka, when=is_live, batch_size=500, flush_interval=1.0)
    # --8<-- [end:per-sink]
    app.run(until=610)
