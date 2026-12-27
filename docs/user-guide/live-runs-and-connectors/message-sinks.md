# Kafka, Redis and PostgreSQL

These [sinks](egress.md) send records to a service that is already running: a Kafka topic, a Redis Stream or a PostgreSQL table.

---

## Kafka

=== "YAML"

    ```yaml title="docs/snippets/yaml_build/connectors.yaml:kafka-egress"
    - type: Kafka
      config:
        bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}
        event_topic: sim-events
        telemetry_topic: sim-telemetry
    ```

=== "Builder"

    ```python title="docs/snippets/pages/connectors.py:kafka-egress"
    app.add_egress(
        KafkaEgress(
            bootstrap_servers="127.0.0.1:9092",
            event_topic="sim-events",
            telemetry_topic="sim-telemetry",
        )
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/connectors_low_level.py:kafka-egress"
    env.setup_egress(
        [
            KafkaEgress(
                bootstrap_servers="127.0.0.1:9092",
                event_topic="sim-events",
                telemetry_topic="sim-telemetry",
            )
        ]
    )
    ```

Events go to one topic and telemetry to another. All records with the same key go to the same partition, so the events of one order stay in the right order.

**A record can arrive twice.** After an error of the broker, the sink connects again and sends the records that were not confirmed. One of them may have arrived already. So let your consumer ignore a record it has seen: one with the same `task`, `instance` and `value.status`. The key alone is not enough. An order writes a `queued`, a `started` and a finished record with one key and one `instance`, and only the first two have a `status`. Your payload has an id of its own, such as `order_id`? Then take that for the finished records. A new run counts `instance` from 0 again.

### Create and Empty Topics

`topic_policy` says what happens to the topics at the start:

| Mode | What it does |
|---|---|
| `create` | creates a missing topic, with one partition. This is the default |
| `drop_and_create` | deletes the topic first, **with everything in it** |
| `manual` | nothing. You create the topics |

It can also set the partitions and other settings, for all topics or for one:

=== "YAML"

    ```yaml title="docs/snippets/yaml_build/connectors.yaml:kafka-topics"
    # The policy covers the event and telemetry topics: three partitions each, with a
    # retention setting. sim-audit is created too, with one partition of its own
    - type: Kafka
      config:
        bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}
        event_topic: sim-events
        telemetry_topic: sim-telemetry
        topic_policy:
          mode: create
          partitions: 3
          topic_configs: {retention.ms: 3600000}
        topics:
          sim-audit: {partitions: 1}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/connectors.py:kafka-topics"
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
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/connectors_low_level.py:kafka-topics"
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
    ```

### Choose the Topic of a Record

- Put `__topic__` with the name into the payload. It is taken out before the record is sent.
- Or give the sink a `topic_router`, a function that gets the record. It wins over `__topic__`. With a router, only the topics named under `topics` are created.

[Route Records to Topics](../../how-to/records-and-kafka/complex-routing.md) shows both.

### Avro, Protobuf and Passwords

`serializer` has a `type` such as `confluent_avro`, `confluent_json_schema`, `confluent_protobuf`, `glue_avro`, `glue_json_schema` or `glue_protobuf`, for all topics or for one. [Avro and Schema Registry](../../how-to/records-and-kafka/avro-and-pydantic.md) and [JSON Schema, Protobuf, Glue](../../how-to/records-and-kafka/json-schema-and-protobuf.md) show them. `ssl` and `sasl_oauth_token_provider` are for a cluster with a login, as in [Connect to Secure Kafka](../../how-to/records-and-kafka/kafka-security.md).

Files named in a blueprint, such as a schema or a certificate, are looked for beside the blueprint. In the builder, they are looked for where you start the script.

---

## Redis

Each record is added to a Redis Stream, as JSON in the field `payload`:

=== "YAML"

    ```yaml title="docs/snippets/yaml_build/connectors.yaml:redis-egress"
    # XADD to the events stream, unless a record's value names another in __stream__
    - type: Redis
      config: {url: redis://user:password@127.0.0.1:6379/0, stream_name: events}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/connectors.py:redis-egress"
    # XADD to the events stream, unless a record's value names another in __stream__
    app.add_egress(
        RedisEgress("redis://user:password@127.0.0.1:6379/0", stream_name="events")
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/connectors_low_level.py:redis-egress"
    # XADD to the events stream, unless a record's value names another in __stream__
    env.setup_egress(
        [RedisEgress("redis://user:password@127.0.0.1:6379/0", stream_name="events")]
    )
    ```

To choose the stream for a record, put `__stream__` into the payload. It is taken out before writing.

---

## PostgreSQL

=== "YAML"

    ```yaml title="docs/snippets/yaml_build/connectors.yaml:postgres-egress"
    - type: Postgres
      config:
        connection_dsn: postgresql://user:password@127.0.0.1:5432/odctl
        table_name: orders
    ```

=== "Builder"

    ```python title="docs/snippets/pages/connectors.py:postgres-egress"
    dsn = "postgresql://user:password@127.0.0.1:5432/odctl"
    app.add_egress(PostgresEgress(dsn, table_name="orders"))
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/connectors_low_level.py:postgres-egress"
    dsn = "postgresql://user:password@127.0.0.1:5432/odctl"
    env.setup_egress([PostgresEgress(dsn, table_name="orders")])
    ```

A field of the payload goes into the column of the same name, and fields without a column are left out. `sim_ts`, `timestamp`, `event_id` (the key of the record), `path_id`, `task` and `instance` are filled if the table has them. Only events whose value is a mapping are written, and labels on a labels sink.

- **Tables:** describe them under `tables`, with `columns` and `primary_key`, and they are created. `table_policy` is as for [Iceberg](../../how-to/storage-and-tables/iceberg-tables.md#create-and-empty-tables).
- **Several tables:** put `__table__` into the payload. Only the sink with this `table_name` writes it.
- **Names with capitals** are read in lower case, as PostgreSQL does.

If a row with the same key exists, the record is skipped. When an order changes from packed to shipped, you want to update the row instead:

=== "YAML"

    ```yaml title="docs/snippets/yaml_build/connectors.yaml:postgres-upsert"
    - type: Postgres
      config:
        connection_dsn: postgresql://user:password@127.0.0.1:5432/odctl
        table_name: orders
        upsert_keys: [order_id]
    ```

=== "Builder"

    ```python title="docs/snippets/pages/connectors.py:postgres-upsert"
    app.add_egress(PostgresEgress(dsn, table_name="orders", upsert_keys=["order_id"]))
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/connectors_low_level.py:postgres-upsert"
    env.setup_egress([PostgresEgress(dsn, table_name="orders", upsert_keys=["order_id"])])
    ```

The key needs a unique index. Only the columns that the record has are changed. A record without the key is skipped, with a warning.
