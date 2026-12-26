# Message and Service Sinks

These [sinks](egress.md) send records to something that listens: Kafka, Redis, a web service or an OpenTelemetry receiver.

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

    The low-level API passes the same `KafkaEgress` to `env.setup_egress`, in its list of sinks, as [Low-level API](../writing-a-model/low-level-api.md#attach-the-connectors) shows.

Events go to one topic and telemetry to another. All records with the same key go to the same partition, so the events of one order stay in the right order.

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

    `KafkaEgress` takes the same `topic_policy` and `topics` as arguments.

=== "Low-level"

    The low-level API passes the same `KafkaEgress(topic_policy=..., topics=...)` to `env.setup_egress`.

### Choose the Topic of a Record

- Put `__topic__` with the name into the payload. It is taken out before the record is sent.
- Or give the sink a `topic_router`, a function that gets the record. It wins over `__topic__`. With a router, only the topics named under `topics` are created.

[Route Records to Topics](../../how-to/records-and-kafka/complex-routing.md) shows both.

### Avro, Protobuf and Passwords

`serializer` has a `type` such as `confluent_avro`, `confluent_json_schema`, `confluent_protobuf`, `glue_avro`, `glue_json_schema` or `glue_protobuf`, for all topics or for one. [Use Avro](../../how-to/records-and-kafka/avro-and-pydantic.md) and [Use JSON Schema and Protobuf](../../how-to/records-and-kafka/json-schema-and-protobuf.md) show them. `ssl` and `sasl_oauth_token_provider` are for a cluster with a login, as in [Connect to Secure Kafka](../../how-to/records-and-kafka/kafka-security.md).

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

    The low-level API passes the same `RedisEgress` to `env.setup_egress`, in its list of sinks, as [Low-level API](../writing-a-model/low-level-api.md#attach-the-connectors) shows.

To choose the stream for a record, put `__stream__` into the payload. It is taken out before writing.

---

## HTTP

Your service gets the records as it would from a real system. Install the extra with `pip install "desflow[http]"`:

=== "YAML"

    ```yaml title="docs/snippets/yaml_build/connectors.yaml:http-egress"
    # Each batch is one POST request whose body is a JSON array of records
    - type: Http
      config:
        url: http://127.0.0.1:8080/orders
        headers: {Authorization: "Bearer ${ORDERS_TOKEN:-none}"}
      when: events
    ```

=== "Builder"

    ```python title="docs/snippets/pages/connectors.py:http-egress"
    # Each batch is one POST request whose body is a JSON array of records
    app.add_egress(
        HttpEgress(
            "http://127.0.0.1:8080/orders",
            headers={"Authorization": f"Bearer {os.environ.get('ORDERS_TOKEN', 'none')}"},
        ),
        when=lambda record: record["stream_type"] == "event",
    )
    ```

=== "Low-level"

    The low-level API passes the same `HttpEgress` to `env.setup_egress`, in its list of sinks, as [Low-level API](../writing-a-model/low-level-api.md#attach-the-connectors) shows.

One request holds a whole group of records as a JSON list. With `batch: false`, each record is a request of its own, up to 8 at the same time (`max_in_flight`).

**What if the service answers with an error?**

| Answer | What happens |
|---|---|
| 429, 500 and above, no answer, or no connection | it is sent again, after 1 second, then 2, 4 and so on up to a minute. A `Retry-After` is followed, up to 30 seconds |
| a redirect, or any other 400 and above | it is not sent again. The log says how many records were lost |

At the end of the run, a busy service is tried for 25 more seconds. One that cannot be reached gets one more try.

- **A record can arrive twice.** The service may have got it although the answer was lost.
- **Records can arrive in another order** when several requests run at once. Use groups, or `max_in_flight: 1`.

---

## OpenTelemetry

See the run in the tools that you use for real systems. The receiver can be an OpenTelemetry Collector or Grafana Alloy. Install the extra with `pip install "desflow[otel]"`:

=== "YAML"

    ```yaml title="docs/snippets/yaml_build/connectors.yaml:otlp-egress"
    # Traces of the entities and metrics of the statistics, to an OpenTelemetry receiver
    - type: Otlp
      config: {endpoint: http://127.0.0.1:4318, run_id: shop-1}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/connectors.py:otlp-egress"
    # Traces of the entities and metrics of the statistics, to an OpenTelemetry receiver
    app.add_egress(OtlpEgress("http://127.0.0.1:4318", run_id="shop-1"))
    ```

=== "Low-level"

    The low-level API passes the same `OtlpEgress` to `env.setup_egress`, in its list of sinks, as [Low-level API](../writing-a-model/low-level-api.md#attach-the-connectors) shows.

It gets two things:

- **A trace for each order.** You see where its time went: here it waited, there it was packed. The trace is complete when the order has left. One that is still in the shop at the end is marked `unfinished`.
- **A metric for each statistic**, such as `desflow.task.wait_mean`, with the labels `simulation`, `run_id` and `name`. Your own readings are `desflow.telemetry`, with the label `path`.

Events are not sent. A low-level model has no entities, so it sends only metrics.

**Set `run_id` to tell runs apart.** Two runs with the same one write the same traces. Without it, each run gets a random one, which is in the log.

**Prometheus refuses old times.** The times are those of the simulation. For metrics, start the run now and use `factor: 1`. Traces in Grafana Tempo have no such limit.

A receiver that is down does not stop the run. The sink drops what it cannot send, and the log counts it. To watch the desflow server itself, see [Monitoring](../../server/monitoring.md).
