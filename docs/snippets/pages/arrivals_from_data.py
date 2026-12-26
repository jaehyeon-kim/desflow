"""The Arrivals from Data page: recorded rows from storage and a database, and messages.

Adding an arrival or a connector opens no connection, so tests/docs run this file
without any service. The low-level part reads messages from a connector of its own.
"""

import asyncio
import queue

import numpy as np

from desflow import (
    DynamicRealtimeEnvironment,
    KafkaIngress,
    Sampler,
    SimulationContext,
    read_trace,
    replay_rows,
)
from desflow.connectors.ingress.base import BaseIngress
from desflow.values import generator

app = SimulationContext(sim_id="Shop", factor=1)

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

# --8<-- [start:query]
# The orders of one day, by the time they were placed
app.add_arrival_replay(
    "queried",
    dsn="postgresql://user:password@127.0.0.1:5432/odctl",
    query=(
        "SELECT placed_at, order_id, items FROM orders "
        "WHERE placed_at::date = '2027-01-04' ORDER BY placed_at"
    ),
    time="placed_at",
    unit="timestamp",
    spawn="pack",
)
# --8<-- [end:query]

# --8<-- [start:switch]
# A tenth of the recorded orders, and after the last one the messages of a topic
app.add_arrival_replay(
    "recorded",
    "local_replay_orders.csv",
    fraction=0.1,
    on_end="switch",
    stream={},
    spawn="pack",
)
# --8<-- [end:switch]

# --8<-- [start:stream]
app.add_ingress(KafkaIngress("shop-orders", "127.0.0.1:9092", arrival="orders"))
app.add_arrival_stream(
    "orders",
    fields=["order_id", "items"],
    time="placed_at",
    max_lateness="5 min",
    on_late="drop",
    key=generator({"gen": "attr", "name": "order_id"}),
    spawn="pack",
)
# --8<-- [end:stream]


ORDERS = [
    {"time": 5, "order_id": "A-1"},
    {"time": 12, "order_id": "A-2"},
    {"time": 30, "order_id": "A-3"},
]


# --8<-- [start:rows]
def replay(env, sampler):
    """Half of the recorded orders, day after day."""
    rows = replay_rows(
        read_trace(ORDERS, time="time", unit="s"),
        fraction=0.5,
        generator=sampler.generator("orders.fraction"),
        loop=True,
    )
    for row in rows:
        yield env.timeout(row.time - env.now)
        print(env.now, row.fields["order_id"])


# --8<-- [end:rows]

replayed = DynamicRealtimeEnvironment(factor=0)
replayed.process(replay(replayed, Sampler(np.random.default_rng(42))))
replayed.run(until=200)


class Orders(BaseIngress):
    """Three orders, in place of a Kafka topic."""

    stream_arrival = "orders"

    async def run(self, ingress_queue: queue.Queue) -> None:
        for number in range(1, 4):
            ingress_queue.put(self.queue_item({"order_id": f"A-{number}"}))
            await asyncio.sleep(0.05)


env = DynamicRealtimeEnvironment(factor=0.01, strict=False)


# --8<-- [start:low-level]
def take_orders(env, count):
    """Waits for each message of the arrival `orders`."""
    for _ in range(count):
        order = yield env.stream("orders")
        print(order["order_id"])


env.setup_ingress([Orders()])  # or KafkaIngress(..., arrival="orders")
env.run(until=env.process(take_orders(env, count=3)))
env.teardown()
# --8<-- [end:low-level]
