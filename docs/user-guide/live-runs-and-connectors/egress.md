# Choose a Sink (Egress)

Everything that happens in the shop becomes a record. A **sink** takes the records and writes them somewhere: on the screen, to Kafka, into files or a database. Egress means "the way out". A run can have several sinks at the same time.

[Streaming Out](../../learn/running-live/streaming-out.md) in the tutorial shows the first steps.

---

## Which Sink?

| `type` | Good for | Class | Extra |
|---|---|---|---|
| `Console` | [seeing the records](#console), or passing them to another command | `ConsoleEgress` | none |
| `Kafka` | [a stream](message-sinks.md#kafka) | `KafkaEgress` | `kafka` |
| `Redis` | [a stream](message-sinks.md#redis) in Redis | `RedisEgress` | `redis` |
| `Http` | [a web service](service-sinks.md#http) | `HttpEgress` | `http` |
| `Otlp` | [traces and metrics](service-sinks.md#opentelemetry), in Grafana or similar | `OtlpEgress` | `otel` |
| `Parquet` | [files](../../how-to/storage-and-tables/cloud-storage.md) for analysis, here or in the cloud | `ParquetStorageEgress` | `parquet` |
| `Jsonl` | [files](../../how-to/storage-and-tables/cloud-storage.md) that you can read as text | `JsonlStorageEgress` | `parquet` |
| `Iceberg` | [a data lake](../../how-to/storage-and-tables/iceberg-tables.md) | `IcebergStorageEgress` | `iceberg` |
| `Postgres` | [a database](message-sinks.md#postgresql) | `PostgresEgress` | `postgres` |
| Python only | [tables in your Python program](../../how-to/storage-and-tables/keep-records-in-memory.md) | `InMemoryEgress` | `parquet` |

Install an extra with, for example, `pip install "desflow[kafka]"`. If you forget it, the error says so.

In YAML you list the sinks under `egress`, in the builder you call `add_egress` for each, and in the low-level API you give a list to `env.setup_egress`. A blueprint cannot name the last sink of the table, because it hands its tables to a Python program. [YAML Keys](../../reference/yaml-keys.md#egress) lists all settings.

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

    ```python title="docs/snippets/pages/connectors_low_level.py:console-egress"
    env.setup_egress([ConsoleEgress()])
    ```

`[EVT]` is an event, such as a packed order. `[TEL]` is a measured value (telemetry), and `[LBL]` a label. [Record Fields and Telemetry](../../reference/records-and-telemetry.md) explains every field.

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

    ```python title="docs/snippets/pages/connectors_low_level.py:console-json"
    # One JSON line per record on stdout, stream_type included
    env.setup_egress([ConsoleEgress(format="json")])
    ```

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
| `{expr: ...}`, in YAML | the records for which the expression is true. It can read `record.stream_type`, `record.key`, `record.task` and `record.value.<field>` |
| a function | the same in Python: it gets the record and returns True or False |
| `history` or `live`, in YAML | what is before or after [going live](../time-and-pacing/clocks-and-pacing.md#go-live) |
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

    ```python title="docs/snippets/pages/connectors.py:when-forms"
    def is_large(record):
        """Only the events that carry an amount over 100."""
        return record["stream_type"] == "event" and record["value"].get("amount", 0) > 100


    # Only the event records
    app.add_egress(ConsoleEgress(), when="events")
    # Only the telemetry records
    app.add_egress(ConsoleEgress(), when="telemetry")
    app.add_egress(ConsoleEgress(), when=is_large)
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/connectors_low_level.py:when-forms"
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
    ```

**A field may be missing.** Telemetry has no `amount`, and `null > 100` is an error that stops the run. So ask first for `record.stream_type == 'event'`, as above, and make sure that all events have the field.

**An expression cannot read the time of a record.** For the history of one task, such as the orders of the first week, give `when` a function that returns `record.get("task") == "order" and record["sim_ts"] < 604800`. In YAML that is `when: !python filters.old_orders`, with the function in `filters.py` beside the file.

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

    `is_hot` is the function of the Builder tab:

    ```python title="docs/snippets/pages/batching.py:when-low-level"
    env.setup_egress(
        [stream, lake, audit],
        # The hot tail, the cold history, and None: everything
        predicates=[is_hot, lambda r: not is_hot(r), None],
    )
    ```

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

    ```python title="docs/snippets/pages/connectors_low_level.py:labels"
    env.setup_egress(
        [
            # The data under test: events and telemetry, and no label
            ConsoleEgress(),
            # The labels only, for a scorer that checks what a detector found
            JsonlStorageEgress(default_path="labels/labels.jsonl"),
        ],
        labels=[False, True],
    )
    ```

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

    ```python title="docs/snippets/pages/connectors.py:envelope"
    # Each event's value alone is written: no telemetry, and no queued or started record
    app.add_egress(ConsoleEgress(), envelope=False)
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/connectors_low_level.py:envelope"
    # Each event's value alone is written: no telemetry, and no queued or started record
    env.setup_egress([ConsoleEgress()], envelopes=[False])
    ```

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

In YAML, `batching` needs both `batch_size` and `flush_interval`. To set only one, put it beside the `type` of a sink.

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

## When a Sink Is Slow or Breaks

Each sink has a line of groups that wait to be written:

![A record from publish_event, publish_telemetry or publish_label is offered to every egress. Each checks whether it takes it: events and telemetry for the data sinks and labels only for a labels sink, after the warm-up, and its when. A record it takes goes into its buffer until batch_size or flush_interval, then into its queue of at most max_queued_batches, and the egress thread writes it](../../assets/diagrams/egress-path.png)

**A slow sink slows the run.** When its line is full, the simulation waits. That is on purpose: nothing is lost, and the memory does not fill up.

**A run in real time stops instead.** With `factor: 1`, the default, a run that falls behind ends with `RuntimeError: Simulation too slow for real time`. [Strict Pacing](../time-and-pacing/clocks-and-pacing.md#strict-pacing) lets it go on late, and [Tune Performance](../../how-to/tools/performance-tuning.md) makes the sink faster.

**A sink that has stopped ends the run.** When its line is full and it takes nothing for `drain_stall_seconds`, 30 unless you change it, the run stops with `RuntimeError: Egress queue full: the sink stopped consuming events`. At the end of a run, desflow waits for the last records in the same way, and then gives up. A sink that ended with an error is not waited for: nothing will read its line again.

**Lost records make the run fail.** A sink loses records when its target cannot be reached, refuses them or breaks. The log says why. Then:

- `desflow run` ends with exit code 1 and names the sink: `Error: Records of this run are lost: KafkaEgress did not write 1021 records. The log says why`.
- A run on the [server](../../server/runs.md) is marked as failed.
- In Python, `app.run()` returns as usual. Read `app.env.lost_records` after it: a dictionary with the number of lost records by sink, empty when all were written.

A record that a sink leaves out by a rule, such as one that no `when` or router accepts, is not lost.

### What Is Lost or Arrives Twice

| Sink | After an error | When you run the model again |
|---|---|---|
| `Kafka` | sends the records again, so one can arrive twice | adds them again |
| `Redis` | the batch is lost | adds them again |
| `Http` | sends the request again when the server is busy or does not answer | sends them again |
| `Otlp` | sends the batch again | sends them again |
| `Postgres` | the batch is lost | skips a row whose key exists, or updates it with [`upsert_keys`](message-sinks.md#postgresql) |
| `Iceberg` | the batch is lost | adds the rows, or replaces them with [`upsert_keys`](../../how-to/storage-and-tables/iceberg-tables.md#replace-rows-instead-of-adding) |
| `Parquet`, `Jsonl` | the batch is lost | adds new files beside the old ones, so empty the folder first |

Your target is not in the table? A sink is one class with one method: [Write Your Own Sink or Source](../../how-to/records-and-kafka/write-a-connector.md). To make records late, double or broken on purpose, see [Delivery Fault Settings](delivery-faults.md).

---

## Example: One Shop, Four Sinks

This shop makes the same orders each time, and writes them to the console, a Kafka topic, a PostgreSQL table or a file. Only the sink changes. The console needs nothing. For the others, install the extra and start the service:

| Sink | Install | Start |
|---|---|---|
| Kafka | `pip install "desflow[kafka]"` | `odctl up kafka-lite` |
| PostgreSQL | `pip install "desflow[postgres]"` | `odctl up postgres` |
| File | `pip install "desflow[parquet]"` | nothing |

Copy the files of your form from the end of this section. Print the first 5 orders, then run the sink you want:

=== "YAML"

    ```bash
    desflow run send_data_to_a_sink.yaml --sample 5
    desflow run send_data_to_kafka.yaml
    desflow run send_data_to_postgres.yaml
    desflow run send_data_to_a_file.yaml
    ```

    Only the first command prints records.

=== "Builder"

    ```bash
    python send_data_to_a_sink_builder.py
    SINK=kafka python send_data_to_a_sink_builder.py
    SINK=postgres python send_data_to_a_sink_builder.py
    SINK=file python send_data_to_a_sink_builder.py
    ```

    `SINK` chooses the sink. Without it, the records are printed.

=== "Low-level"

    ```bash
    python send_data_to_a_sink_low_level.py
    SINK=kafka python send_data_to_a_sink_low_level.py
    SINK=postgres python send_data_to_a_sink_low_level.py
    SINK=file python send_data_to_a_sink_low_level.py
    ```

    `SINK` chooses the sink. Without it, the records are printed.

<!-- records: gd-send-data-to-a-sink -->
```text
{"stream_type":"event","sim_ts":0.3141556656469718,"timestamp":"...","key":"orders-1","task":"order","instance":0,"value":{"order_id":1,"customer_id":95,"total":161.55}}
{"stream_type":"event","sim_ts":2.4671694506095694,"timestamp":"...","key":"orders-2","task":"order","instance":1,"value":{"order_id":2,"customer_id":67,"total":177.63}}
{"stream_type":"event","sim_ts":2.5122243094067938,"timestamp":"...","key":"orders-3","task":"order","instance":2,"value":{"order_id":3,"customer_id":26,"total":59.25}}
{"stream_type":"event","sim_ts":3.124962891934927,"timestamp":"...","key":"orders-4","task":"order","instance":3,"value":{"order_id":4,"customer_id":67,"total":141.25}}
{"stream_type":"event","sim_ts":4.773803932004462,"timestamp":"...","key":"orders-5","task":"order","instance":4,"value":{"order_id":5,"customer_id":84,"total":15.19}}
```

The other sinks get the same records. In a file, `order_id`, `customer_id` and `total` stand beside `sim_ts` and `key`, not under `value`. A file holds up to 500 records, so a longer run writes several, unless you set a larger [`batch_size`](#batch-size-and-flush-interval). Look at them, with the service still running:

```bash
# Kafka: the first three records of the topic orders
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic orders --from-beginning --max-messages 3

# PostgreSQL: the number of rows of the table orders
docker exec postgres psql -U user -d odctl -c "SELECT count(*) FROM orders;"

# File: the number of records in the files of the folder data
cat data/orders_*.jsonl | wc -l
```

There are 7 orders in 10 simulated seconds, so the table has 7 rows and the files 7 lines. If you run it again, the topic and the folder get 7 more. The table does not, because an order number that is already there is skipped.

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/generate-data/send_data_to_a_sink.yaml"
        # Send data to a sink: one arrival, one generated payload, written to the console.
        #
        # An order arrives about once a second. Its record holds an order number, a customer
        # and a total. The Console egress prints each record. The files send_data_to_kafka.yaml,
        # send_data_to_postgres.yaml and send_data_to_a_file.yaml are this file with another
        # egress.
        #
        # Needs: nothing.
        # Run it with: desflow run docs/snippets/generate-data/send_data_to_a_sink.yaml

        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        egress:
          - {type: Console}

        arrivals:
          orders: {dist: exponential, rate: 1, spawn: order}

        tasks:
          order:
            payload:
              order_id: {gen: sequence, start: 1}
              customer_id: {gen: integer, bounds: [1, 100]}
              total: {gen: uniform, low: 5, high: 200, decimals: 2}

        run: {until: 10}
        ```

        ```yaml title="docs/snippets/generate-data/send_data_to_kafka.yaml"
        # Send data to a sink: the orders of send_data_to_a_sink.yaml, written to a Kafka topic.
        #
        # Only the egress differs from that file.
        #
        # Needs: a broker, with odctl up kafka-lite, and the kafka extra.
        # KAFKA_BOOTSTRAP_SERVERS sets the broker address.
        # Run it with: desflow run docs/snippets/generate-data/send_data_to_kafka.yaml

        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        egress:
          - type: Kafka
            config:
              bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}
              event_topic: orders

        arrivals:
          orders: {dist: exponential, rate: 1, spawn: order}

        tasks:
          order:
            payload:
              order_id: {gen: sequence, start: 1}
              customer_id: {gen: integer, bounds: [1, 100]}
              total: {gen: uniform, low: 5, high: 200, decimals: 2}

        run: {until: 10}
        ```

        ```yaml title="docs/snippets/generate-data/send_data_to_postgres.yaml"
        # Send data to a sink: the orders of send_data_to_a_sink.yaml, written to a PostgreSQL
        # table.
        #
        # Only the egress differs from that file.
        #
        # Needs: a database, with odctl up postgres, and the postgres extra.
        # Run it with: desflow run docs/snippets/generate-data/send_data_to_postgres.yaml

        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        egress:
          - type: Postgres
            config:
              connection_dsn: postgresql://user:password@127.0.0.1:5432/odctl
              tables:
                orders:
                  columns: {order_id: INT, customer_id: INT, total: REAL}
                  primary_key: order_id

        arrivals:
          orders: {dist: exponential, rate: 1, spawn: order}

        tasks:
          order:
            payload:
              order_id: {gen: sequence, start: 1}
              customer_id: {gen: integer, bounds: [1, 100]}
              total: {gen: uniform, low: 5, high: 200, decimals: 2}

        run: {until: 10}
        ```

        ```yaml title="docs/snippets/generate-data/send_data_to_a_file.yaml"
        # Send data to a sink: the orders of send_data_to_a_sink.yaml, written to a JSON
        # Lines file.
        #
        # Only the egress differs from that file.
        #
        # Needs: the parquet extra, which holds the file writers. DEST_PATH sets the folder
        # (data by default).
        # Run it with: desflow run docs/snippets/generate-data/send_data_to_a_file.yaml

        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        egress:
          - type: Jsonl
            config:
              default_path: ${DEST_PATH:-data}/orders.jsonl

        arrivals:
          orders: {dist: exponential, rate: 1, spawn: order}

        tasks:
          order:
            payload:
              order_id: {gen: sequence, start: 1}
              customer_id: {gen: integer, bounds: [1, 100]}
              total: {gen: uniform, low: 5, high: 200, decimals: 2}

        run: {until: 10}
        ```

    === "Builder"

        ```python title="docs/snippets/generate-data/send_data_to_a_sink_builder.py"
        """Send data to a sink: one arrival, one generated payload, builder API.

        The builder version of `send_data_to_a_sink.yaml`: an order about every second,
        written to the console, and to Kafka, PostgreSQL or a JSON Lines file when `sink` is
        another function of the file.

        Needs: nothing for the console. The Kafka sink needs the kafka extra and a broker (odctl
        up kafka-lite), the PostgreSQL sink the postgres extra and a database (odctl up postgres),
        and the file sink the parquet extra.
        Run it with: python docs/snippets/generate-data/send_data_to_a_sink_builder.py
        SINK sets the sink: console (the default), kafka, postgres or file.
        """

        import logging
        import os
        from datetime import datetime, timezone

        from desflow import (
            ConsoleEgress,
            SimulationContext,
        )
        from desflow.values import Template

        UNTIL = 10
        DSN = "postgresql://user:password@127.0.0.1:5432/odctl"


        def console_sink() -> ConsoleEgress:
            """Prints each record."""
            return ConsoleEgress()


        def kafka_sink():
            """Writes the records to the topic `orders`."""
            from desflow import KafkaEgress

            return KafkaEgress(
                bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
                event_topic="orders",
            )


        def postgres_sink():
            """Writes each record as a row of the table `orders`."""
            from desflow import PostgresEgress

            return PostgresEgress(
                DSN,
                tables={
                    "orders": {
                        "columns": {"order_id": "INT", "customer_id": "INT", "total": "REAL"},
                        "primary_key": "order_id",
                    }
                },
            )


        def file_sink():
            """Writes the records to a JSON Lines file."""
            from desflow import JsonlStorageEgress

            return JsonlStorageEgress(
                default_path=f"{os.environ.get('DEST_PATH', 'data')}/orders.jsonl"
            )


        SINKS = {
            "console": console_sink,
            "kafka": kafka_sink,
            "postgres": postgres_sink,
            "file": file_sink,
        }


        def build(sink=console_sink) -> SimulationContext:
            """Builds the model, with the egress that `sink` makes."""
            app = SimulationContext(
                sim_id="Shop",
                factor=0,
                random_seed=42,
                logical_start_time=datetime(2026, 1, 1, tzinfo=timezone.utc),
            )
            app.add_egress(sink())
            app.add_arrival("orders", "exponential", rate=1, spawn="order")
            order_payload = Template(
                {
                    "order_id": {"gen": "sequence", "start": 1},
                    "customer_id": {"gen": "integer", "bounds": [1, 100]},
                    "total": {"gen": "uniform", "low": 5, "high": 200, "decimals": 2},
                },
                name="tasks.order",
            )

            @app.task(name="order")
            def order(task_id):
                """Gives one order record."""
                return order_payload


            return app


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            build(SINKS[os.environ.get("SINK", "console")]).run(until=UNTIL)
        ```

    === "Low-level"

        ```python title="docs/snippets/generate-data/send_data_to_a_sink_low_level.py"
        """Send data to a sink: one arrival, one generated payload, low-level API.

        The low-level version of `send_data_to_a_sink.yaml`: plain SimPy on a
        `DynamicRealtimeEnvironment`, which publishes each record with `publish_event`. Each
        draw is made with `Sampler`, from the random sequence the blueprint's generator at that
        place uses, so the draws are the blueprint's. The four sinks are functions, and `run`
        takes one of them.

        Needs: nothing for the console. The Kafka sink needs the kafka extra and a broker (odctl
        up kafka-lite), the PostgreSQL sink the postgres extra and a database (odctl up postgres),
        and the file sink the parquet extra.
        Run it with: python docs/snippets/generate-data/send_data_to_a_sink_low_level.py
        SINK sets the sink: console (the default), kafka, postgres or file.
        """

        import logging
        import os
        from datetime import datetime, timezone

        from desflow import (
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            Sampler,
        )

        UNTIL = 10
        DSN = "postgresql://user:password@127.0.0.1:5432/odctl"


        def console_sink() -> ConsoleEgress:
            """Prints each record."""
            return ConsoleEgress()


        def kafka_sink():
            """Writes the records to the topic `orders`."""
            from desflow import KafkaEgress

            return KafkaEgress(
                bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
                event_topic="orders",
            )


        def postgres_sink():
            """Writes each record as a row of the table `orders`."""
            from desflow import PostgresEgress

            return PostgresEgress(
                DSN,
                tables={
                    "orders": {
                        "columns": {"order_id": "INT", "customer_id": "INT", "total": "REAL"},
                        "primary_key": "order_id",
                    }
                },
            )


        def file_sink():
            """Writes the records to a JSON Lines file."""
            from desflow import JsonlStorageEgress

            return JsonlStorageEgress(
                default_path=f"{os.environ.get('DEST_PATH', 'data')}/orders.jsonl"
            )


        START = datetime(2026, 1, 1, tzinfo=timezone.utc)
        ENVIRONMENT: dict = {"logical_start_time": START, "timezone": "UTC"}


        def build(env: DynamicRealtimeEnvironment) -> None:
            """Starts the arrivals on `env`."""
            sampler = Sampler(seed=42)
            customer = sampler.generator("tasks.order.payload.customer_id")
            total = sampler.generator("tasks.order.payload.total")
            orders_gap = DistributionConfig(dist="exponential", rate=1)
            # The random sequence the blueprint's draw uses
            orders_gap.stream = "arrival.orders"

            def orders_source():
                number = 0
                while True:
                    yield env.timeout(sampler.sample(orders_gap))
                    number += 1
                    payload = {
                        "order_id": number,
                        "customer_id": int(customer.integers(1, 100 + 1)),
                        "total": round(float(total.uniform(5, 200)), 2),
                    }
                    env.publish_event(
                        f"orders-{number}", payload, task="order", instance=number - 1
                    )

            env.process(orders_source())


        SINKS = {
            "console": console_sink,
            "kafka": kafka_sink,
            "postgres": postgres_sink,
            "file": file_sink,
        }


        def run(sink=console_sink) -> None:
            """Runs the model unpaced into the egress that `sink` makes."""
            env = DynamicRealtimeEnvironment(factor=0, **ENVIRONMENT)
            env.setup_egress([sink()])
            build(env)
            try:
                env.run(until=UNTIL)
            finally:
                env.teardown()


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            run(SINKS[os.environ.get("SINK", "console")])
        ```
