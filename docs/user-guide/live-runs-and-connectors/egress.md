# Egress

Everything that happens in the shop becomes a record. A **sink** takes the records and writes them somewhere: on the screen, to Kafka, into files or a database. Egress means "the way out". A run can have several sinks at the same time.

[Streaming Out](../../learn/running-live/streaming-out.md) in the tutorial shows the first steps.

---

## Which Sink?

| `type` | Good for | Class | Extra |
|---|---|---|---|
| `Console` | [seeing the records](#console), or passing them to another command | `ConsoleEgress` | none |
| `Kafka` | [a stream](message-sinks.md#kafka) | `KafkaEgress` | `kafka` |
| `Redis` | [a stream](message-sinks.md#redis) in Redis | `RedisEgress` | `redis` |
| `Http` | [a web service](message-sinks.md#http) | `HttpEgress` | `http` |
| `Otlp` | [traces and metrics](message-sinks.md#opentelemetry), in Grafana or similar | `OtlpEgress` | `otel` |
| `Parquet` | [files](table-sinks.md#parquet-and-json-lines) for analysis, here or in the cloud | `ParquetStorageEgress` | `parquet` |
| `Jsonl` | [files](table-sinks.md#parquet-and-json-lines) that you can read as text | `JsonlStorageEgress` | `parquet` |
| `Iceberg` | [a data lake](table-sinks.md#iceberg) | `IcebergStorageEgress` | `iceberg` |
| `Postgres` | [a database](table-sinks.md#postgresql) | `PostgresEgress` | `postgres` |
| `InMemory` | [tables in your Python program](table-sinks.md#in-memory) | `InMemoryEgress` | `parquet` |

Install an extra with, for example, `pip install "desflow[kafka]"`. If you forget it, the error says so.

In YAML you list the sinks under `egress`, in the builder you call `add_egress` for each, and in the low-level API you give a list to `env.setup_egress`. [YAML Keys](../../reference/yaml-keys.md#egress) lists all settings.

---

## Console

This prints each record on a line:

=== "YAML"

    ```yaml title="docs/snippets/yaml_build/connectors.yaml:console-egress"
    - {type: Console}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/connectors.py:console-egress"
    app.add_egress(ConsoleEgress())
    ```

=== "Low-level"

    The low-level API passes the same `ConsoleEgress()` to `env.setup_egress`, in its list of sinks, as [Low-level API](../writing-a-model/low-level-api.md#attach-the-connectors) shows.

`[EVT]` is an event, such as a packed order. `[TEL]` is a measured value (telemetry), and `[LBL]` a label. [Records and Telemetry](../../reference/records-and-telemetry.md) explains every field.

If another program should read them, print JSON:

=== "YAML"

    ```yaml title="docs/snippets/yaml_build/connectors.yaml:console-json"
    # One JSON line per record on stdout, stream_type included
    - type: Console
      config: {format: json}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/connectors.py:console-json"
    # One JSON line per record on stdout, stream_type included
    app.add_egress(ConsoleEgress(format="json"))
    ```

=== "Low-level"

    The low-level API passes the same `ConsoleEgress(format="json")` to `env.setup_egress`, in its list of sinks, as [Low-level API](../writing-a-model/low-level-api.md#attach-the-connectors) shows.

The records go to stdout and the log to stderr, so `desflow run shop.yaml | jq .key` gets only records. To check them in Python:

```python title="docs/snippets/pages/record_schemas.py:validate"
# The model of each stream type; a record with a missing or mistyped field raises
SCHEMAS = {"event": EventPayload, "telemetry": TelemetryPayload, "label": LabelPayload}
for line in printed.getvalue().splitlines():
    record = json.loads(line)
    SCHEMAS[record["stream_type"]].model_validate(record)
```

---

## Choose What Each Sink Gets

Normally each sink gets all events and all telemetry. `when` gives it less:

| `when` | The sink gets |
|---|---|
| `events` or `telemetry` | only these |
| `{expr: ...}` | the records for which the expression is true |
| a function | the same in Python: it gets the record and returns True or False |
| `history` or `live` | what is before or after [going live](../time-and-pacing/clocks-and-pacing.md#go-live) |
| `labels` | the [labels](scenarios.md#record-what-a-change-was-for), and nothing else |
| `trace` | the [trace](../results/statistics.md#trace-the-events), and nothing else |

=== "YAML"

    ```yaml title="docs/snippets/yaml_build/connectors.yaml:when-forms"
    # Only the event records
    - {type: Console, when: events}
    # Only the telemetry records
    - {type: Console, when: telemetry}
    # Only the events that carry an amount over 100
    - type: Console
      when: {expr: "record.stream_type == 'event' and record.value.amount > 100"}
    ```

=== "Builder"

    `add_egress(sink, when=...)` takes a function, as above. A function can test `record["stream_type"]` and `record["value"]` for the same result.

=== "Low-level"

    `predicates` in `setup_egress` takes the same functions.

**A field may be missing.** Telemetry has no `amount`, and `null > 100` is an error that stops the run. So ask first for `record.stream_type == 'event'`, as above, and make sure that all events have the field.

History into one sink, and live records into another:

=== "YAML"

    ```yaml title="docs/snippets/yaml/batching.yaml:egress"
    egress:
      # Small and often for this sink; the other uses the defaults
      - {type: Console, batch_size: 50, flush_interval: 0.5}
      # Only the records stamped before go_live_at
      - {type: Console, when: history}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/batching.py:every-sink"
    app.add_egress(stream).add_egress(lake)  # both receive every record
    ```

    ```python title="docs/snippets/pages/batching.py:when"
    # A record's timestamp is an ISO string with its zone offset, so read it as a time
    hot_from = datetime.now(timezone.utc)


    def is_hot(record) -> bool:
        return datetime.fromisoformat(record["timestamp"]) >= hot_from


    app.add_egress(stream, when=is_hot)  # hot tail
    app.add_egress(lake, when=lambda r: not is_hot(r))  # cold history
    app.add_egress(audit)  # no predicate: everything
    ```

=== "Low-level"

    `setup_egress` takes the functions in `predicates`, one for each sink by position, as [Batch Size and Flush Interval](#batch-size-and-flush-interval) shows.

The labels go to a sink of their own, so that the system you test never sees them:

=== "YAML"

    ```yaml title="docs/snippets/yaml/ground_truth.yaml:sinks"
    egress:
      # The data under test: events and telemetry, and no label
      - {type: Console}
      # The labels only, for a scorer that checks what a detector found
      - type: Jsonl
        config: {default_path: labels/labels.jsonl}
        when: labels
    ```

=== "Builder"

    ```python title="docs/snippets/pages/batching.py:labels"
    app.add_egress(stream)  # events and telemetry, never a label
    app.add_egress(audit, when="labels")  # ground-truth labels, and nothing else
    ```

=== "Low-level"

    `labels` in `setup_egress` marks each labels sink with True, by position, as [Batch Size and Flush Interval](#batch-size-and-flush-interval) shows.

A [`warmup`](../time-and-pacing/run-length.md#warm-up) holds for all sinks.

---

## Write the Value Alone

A record has an envelope around your data: `sim_ts`, `timestamp`, `key`, `task` and so on. If your consumer wants only the data, write `envelope: false`:

=== "YAML"

    ```yaml title="docs/snippets/yaml/egress_envelope.yaml:envelope"
    egress:
      # Each event's value alone is written: no telemetry, and no queued or started record
      - {type: Console, envelope: false}
    ```

    A Kafka sink takes the key in the same way. The value alone is the message, and a null value is sent as a tombstone:

    ```yaml title="docs/snippets/yaml_build/connectors.yaml:envelope-false"
    # The value of each event alone is the message: no telemetry, no queued or started
    # record, and a null value is sent as a tombstone
    - type: Kafka
      config:
        bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}
        event_topic: sim-orders
      envelope: false
    ```

=== "Builder"

    `app.add_egress(sink, envelope=False)` does the same.

=== "Low-level"

    `setup_egress` takes `envelopes`, a list with True or False for each sink, by position.

The sink then gets no telemetry and no `queued` or `started` records.

- **Kafka** still has the key of the record. If the value is null, the message is a tombstone, which deletes the key in a compacted topic. To choose the key, see [`key_field`](../model-parts/values-and-records.md#give-a-record-its-own-key).
- **Files and tables** need a mapping. Any other value is skipped with a warning.

---

## Batch Size and Flush Interval

Writing each record alone would be slow, so a sink gets them in groups. A group is written when it has `batch_size` records, or when `flush_interval` seconds of simulation have passed.

| Setting | Default | Set with |
|---|---|---|
| `batch_size` | 500 | `with_batching`, or per sink on `add_egress` |
| `flush_interval` | 1.0 simulation seconds | `with_batching`, or per sink on `add_egress` |
| `max_queued_batches` | 2000 | `with_batching` |
| `drain_stall_seconds` | 30.0 seconds | `with_batching` |

**Small groups for streams, large ones for files.** Each group becomes one file, and in Iceberg one commit. Ten thousand tiny files make every query slow.

=== "YAML"

    ```yaml title="docs/snippets/yaml/batching.yaml"
    # The delivery settings of the Egress page, as a blueprint.
    # Run it with: desflow run batching.yaml
    simulation:
      sim_id: Shop
      factor: 0
      # A day of history at factor 0, then 1 simulated second per real second from now;
      # when: history and when: live split the records at this instant
      logical_start_time: -1d
      go_live_at: now

    # Defaults for every egress, the arguments of with_batching
    batching:
      batch_size: 500
      flush_interval: 1.0
      max_queued_batches: 2000
      drain_stall_seconds: 30

    egress:
      # Small and often for this sink; the other uses the defaults
      - {type: Console, batch_size: 50, flush_interval: 0.5}
      # Only the records stamped before go_live_at
      - {type: Console, when: history}

    resources:
      packers: {current_cap: 1, max_cap: 1}

    run: {until: 60}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/batching.py:defaults"
    app.with_batching(
        batch_size=5_000,  # records per batch
        flush_interval=1.0,  # simulation seconds; not used at factor=0
        max_queued_batches=2_000,  # a full queue makes the simulation wait
        drain_stall_seconds=30.0,  # how long teardown waits for a queue that stopped
    )
    ```

    ```python title="docs/snippets/pages/batching.py:per-sink"
    app.with_batching(batch_size=500, flush_interval=1.0)  # the default for every sink
    app.add_egress(stream, batch_size=50, flush_interval=0.5)  # small and often
    app.add_egress(lake, batch_size=200_000)  # large files, the default interval
    ```

=== "Low-level"

    The lists are matched to the sinks by position, and `None` means the default:

    ```python title="docs/snippets/pages/batching.py:low-level"
    env = DynamicRealtimeEnvironment(factor=0.0)
    env.setup_egress(
        [stream, lake],
        batch_size=500,  # defaults for every provider
        flush_interval=1.0,
        predicates=[None, lambda r: r["stream_type"] == "event"],  # by position
        batch_sizes=[50, None],  # None: the default
        flush_intervals=[0.5, None],
        labels=[False, False],  # True makes a provider a labels sink
        warmup=None,  # simulation seconds before which no provider gets a record
    )
    ```

At `factor: 0`, only the size counts, and the rest is written at the end.

---

## When a Sink Is Slow

Each sink has a line of groups that wait to be written:

![A record from publish_event, publish_telemetry or publish_label is offered to every egress. Each checks whether it takes it: events and telemetry for the data sinks and labels only for a labels sink, after the warm-up, and its when. A record it takes goes into its buffer until batch_size or flush_interval, then into its queue of at most max_queued_batches, and the egress thread writes it](../../assets/diagrams/egress-path.png)

**A slow sink slows the run.** When its line is full, the simulation waits. That is on purpose: nothing is lost, and the memory does not fill up.

**A sink that has stopped ends the run** with an error, after `drain_stall_seconds` without any progress. At the end of a run, desflow waits for the last records in the same way. If it has to give up, a warning names the sink that lost records.

Your target is not in the table? A sink is one class with one method: [Write a Connector](../../how-to/records-and-kafka/write-a-connector.md). To make records late, double or broken on purpose, see [Delivery Faults](delivery-faults.md).
