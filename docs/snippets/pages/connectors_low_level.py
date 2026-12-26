"""Each connector attached to a low-level environment, as the pages on sinks and on
ingress show them in their Low-level tabs, beside connectors.py.

`setup_egress` and `setup_ingress` start the threads that connect, so a stand-in with the
same signatures takes the calls here, and no service is needed. The sinks that print are
then run for real.
"""

import os
from unittest.mock import create_autospec

from pyarrow import fs
from pyiceberg.catalog.rest import RestCatalog

from desflow import (
    ConsoleEgress,
    DynamicRealtimeEnvironment,
    FileIngress,
    HttpEgress,
    IcebergStorageEgress,
    JsonlStorageEgress,
    KafkaEgress,
    KafkaIngress,
    LocalIngress,
    OtlpEgress,
    ParquetStorageEgress,
    PostgresEgress,
    PostgresIngress,
    RedisEgress,
    RedisIngress,
)

env = create_autospec(DynamicRealtimeEnvironment, instance=True)

# --8<-- [start:console-egress]
env.setup_egress([ConsoleEgress()])
# --8<-- [end:console-egress]

# --8<-- [start:console-json]
# One JSON line per record on stdout, stream_type included
env.setup_egress([ConsoleEgress(format="json")])
# --8<-- [end:console-json]


# --8<-- [start:when-forms]
def is_large(record):
    """Only the events that carry an amount over 100."""
    return record["stream_type"] == "event" and record["value"].get("amount", 0) > 100


env.setup_egress(
    [ConsoleEgress(), ConsoleEgress(), ConsoleEgress()],
    # One for each sink, by position
    predicates=[
        lambda record: record["stream_type"] == "event",
        lambda record: record["stream_type"] == "telemetry",
        is_large,
    ],
)
# --8<-- [end:when-forms]

# --8<-- [start:labels]
env.setup_egress(
    [
        # The data under test: events and telemetry, and no label
        ConsoleEgress(),
        # The labels only, for a scorer that checks what a detector found
        JsonlStorageEgress(default_path="labels/labels.jsonl"),
    ],
    labels=[False, True],
)
# --8<-- [end:labels]

# --8<-- [start:envelope]
# Each event's value alone is written: no telemetry, and no queued or started record
env.setup_egress([ConsoleEgress()], envelopes=[False])
# --8<-- [end:envelope]

PRINTING = env.setup_egress.call_args_list[:]

# --8<-- [start:local-ingress]
# 10 wall-clock seconds after the start, set the packers capacity to 3
env.setup_ingress(
    [LocalIngress(schedule=[(10.0, "Shop.resources.packers.current_cap", 3)])]
)
# --8<-- [end:local-ingress]

# --8<-- [start:file-ingress]
# Applies an entry of params.yaml when it first appears or its value changes
env.setup_ingress([FileIngress("params.yaml", poll=1.0)])
# --8<-- [end:file-ingress]

# --8<-- [start:kafka-ingress]
# Reads {"path": ..., "value": ...} messages from the sim-config topic
env.setup_ingress(
    [KafkaIngress(topic="sim-config", bootstrap_servers="127.0.0.1:9092")]
)
# --8<-- [end:kafka-ingress]

# --8<-- [start:redis-ingress]
# Reads {"path": ..., "value": ...} messages from a Pub/Sub channel
env.setup_ingress(
    [
        RedisIngress(
            "redis://user:password@127.0.0.1:6379/0", channel_name="simulation_params"
        )
    ]
)
# --8<-- [end:redis-ingress]

# --8<-- [start:postgres-ingress]
# Applies new rows (path, value) of simulation_params, checking every 2 seconds
env.setup_ingress(
    [
        PostgresIngress(
            "postgresql://user:password@127.0.0.1:5432/odctl",
            table_name="simulation_params",
            poll_interval=2.0,
        )
    ]
)
# --8<-- [end:postgres-ingress]

# --8<-- [start:kafka-egress]
env.setup_egress(
    [
        KafkaEgress(
            bootstrap_servers="127.0.0.1:9092",
            event_topic="sim-events",
            telemetry_topic="sim-telemetry",
        )
    ]
)
# --8<-- [end:kafka-egress]

# --8<-- [start:kafka-topics]
# The policy covers the event and telemetry topics: three partitions each, with a
# retention setting. sim-audit is created too, with one partition of its own
kafka = KafkaEgress(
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
env.setup_egress([kafka])
# --8<-- [end:kafka-topics]

# --8<-- [start:redis-egress]
# XADD to the events stream, unless a record's value names another in __stream__
env.setup_egress(
    [RedisEgress("redis://user:password@127.0.0.1:6379/0", stream_name="events")]
)
# --8<-- [end:redis-egress]

# --8<-- [start:postgres-egress]
dsn = "postgresql://user:password@127.0.0.1:5432/odctl"
env.setup_egress([PostgresEgress(dsn, table_name="orders")])
# --8<-- [end:postgres-egress]

# --8<-- [start:postgres-upsert]
env.setup_egress([PostgresEgress(dsn, table_name="orders", upsert_keys=["order_id"])])
# --8<-- [end:postgres-upsert]

# --8<-- [start:http-egress]
# Each batch is one POST request whose body is a JSON array of records
orders_service = HttpEgress(
    "http://127.0.0.1:8080/orders",
    headers={"Authorization": f"Bearer {os.environ.get('ORDERS_TOKEN', 'none')}"},
)
env.setup_egress(
    [orders_service], predicates=[lambda record: record["stream_type"] == "event"]
)
# --8<-- [end:http-egress]

# --8<-- [start:otlp-egress]
# Metrics of the statistics, to an OpenTelemetry receiver
env.setup_egress([OtlpEgress("http://127.0.0.1:4318", run_id="shop-1")])
# --8<-- [end:otlp-egress]

# --8<-- [start:storage-egress]
# JSON Lines files on S3-compatible storage, here SeaweedFS from odctl
seaweedfs = fs.S3FileSystem(
    access_key="user",
    secret_key="password",
    endpoint_override="127.0.0.1:8333",
    scheme="http",
)
env.setup_egress(
    [
        # Parquet files on the local disk, output/events_<8 hex digits>.parquet
        ParquetStorageEgress(default_path="output/events.parquet"),
        JsonlStorageEgress(default_path="warehouse/events.jsonl", filesystem=seaweedfs),
    ]
)
# --8<-- [end:storage-egress]

catalog = RestCatalog("odctl", uri="http://127.0.0.1:8181", warehouse="s3://warehouse/")

# --8<-- [start:iceberg-upsert]
orders_table = IcebergStorageEgress(
    catalog=catalog,
    default_table="sim.orders",
    upsert_keys={"sim.orders": ["order_id"]},
)
env.setup_egress([orders_table], batch_sizes=[200_000])
# --8<-- [end:iceberg-upsert]

# --8<-- [start:table-policy]
# Each run starts with an empty table: dropped and created again at the first write
events_table = IcebergStorageEgress(
    catalog=catalog, default_table="sim.events", table_policy="drop_and_create"
)
env.setup_egress([events_table], batch_sizes=[200_000])
# --8<-- [end:table-policy]

if __name__ == "__main__":
    for call in PRINTING:
        real = DynamicRealtimeEnvironment(factor=0)
        real.setup_egress(*call.args, **call.kwargs)
        real.publish_event("order-1", {"event_type": "order_packed", "amount": 120})
        try:
            real.run(until=3)
        finally:
            real.teardown()
