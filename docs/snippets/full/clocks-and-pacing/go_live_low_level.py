"""A week of history as fast as the computer can, then live for 10 seconds.

Run it with: python go_live_low_level.py
"""

import itertools
from datetime import datetime, timedelta, timezone

from desflow import (
    ConsoleEgress,
    DistributionConfig,
    DynamicRealtimeEnvironment,
    JsonlStorageEgress,
    Sampler,
)

# --8<-- [start:go-live]
go_live_at = datetime.now(timezone.utc)
env = DynamicRealtimeEnvironment(
    factor=0,  # until go_live_at
    logical_start_time=go_live_at - timedelta(days=7),
    go_live_at=go_live_at,  # from here, 1 simulated second per real second
)
# --8<-- [end:go-live]


def orders(env, sampler):
    gap = DistributionConfig(dist="exponential", mean=2)
    for number in itertools.count(1):
        yield env.timeout(sampler.sample(gap))
        env.publish_event(f"orders-{number}", {"event_type": "order_taken"})


def is_live(record):
    return datetime.fromisoformat(record["timestamp"]) >= go_live_at


def is_history(record):
    return not is_live(record)


if __name__ == "__main__":
    env.setup_egress(
        [
            JsonlStorageEgress(default_path="history/orders.jsonl"),
            ConsoleEgress(format="json"),
        ],
        predicates=[is_history, is_live],
    )
    env.process(orders(env, Sampler(seed=42)))
    try:
        env.run(until=7 * 86_400 + 10)
    finally:
        env.teardown()
