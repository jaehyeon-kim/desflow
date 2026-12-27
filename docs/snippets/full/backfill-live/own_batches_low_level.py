"""Ten minutes of history to Parquet and ten live seconds to Kafka, each sink with batches
of its own. Needs a broker: odctl up kafka-lite. Run it with: python own_batches_low_level.py
"""

import itertools
from datetime import datetime, timedelta, timezone

from desflow import (
    DistributionConfig,
    DynamicRealtimeEnvironment,
    KafkaEgress,
    ParquetStorageEgress,
    Sampler,
)

GO_LIVE_AT = datetime.now(timezone.utc)
# Cut to milliseconds, as timestamps are
GO_LIVE_AT = GO_LIVE_AT.replace(microsecond=GO_LIVE_AT.microsecond // 1000 * 1000)


def is_history(record: dict) -> bool:
    return datetime.fromisoformat(record["timestamp"]) < GO_LIVE_AT


def is_live(record: dict) -> bool:
    return datetime.fromisoformat(record["timestamp"]) >= GO_LIVE_AT


parquet = ParquetStorageEgress(default_path="data/backfill/events.parquet")
kafka = KafkaEgress(bootstrap_servers="127.0.0.1:9092")


def orders(env, sampler):
    gap = DistributionConfig(dist="exponential", rate=0.5)
    for number in itertools.count(1):
        yield env.timeout(sampler.sample(gap))
        value = {"event_type": "order_taken"}
        env.publish_event(f"orders-{number}", value, task="take_order")


if __name__ == "__main__":
    env = DynamicRealtimeEnvironment(
        factor=0,
        logical_start_time=GO_LIVE_AT - timedelta(minutes=10),
        go_live_at=GO_LIVE_AT,
    )
    # --8<-- [start:per-sink]
    env.setup_egress(
        [parquet, kafka],
        predicates=[is_history, is_live],
        batch_sizes=[200_000, 500],
        flush_intervals=[None, 1.0],  # None: the flush_interval of setup_egress
    )
    # --8<-- [end:per-sink]
    env.process(orders(env, Sampler(seed=42)))
    try:
        env.run(until=610)
    finally:
        env.teardown()
