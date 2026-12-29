# Choose a Sink (Egress)

A **sink**, also called an egress connector, writes the records of a run to a target: the console, Kafka, files or a database. A run can have several sinks at the same time.

[Send Records to Two Sinks](../../learn/running-live/streaming-out.md) shows the first steps.

---

## Sink Types

| `type` | Good for | Class | Extra |
|---|---|---|---|
| `Console` | [seeing the records](#console), or passing them to another command | `ConsoleEgress` | none |
| `Kafka` | [a stream](../kafka/write-to-kafka.md) | `KafkaEgress` | `kafka` |
| `Redis` | [a stream](redis-and-postgresql.md#redis) in Redis | `RedisEgress` | `redis` |
| `Http` | [a web service](http-and-opentelemetry.md#http) | `HttpEgress` | `http` |
| `Otlp` | [traces and metrics](http-and-opentelemetry.md#opentelemetry), in Grafana or similar | `OtlpEgress` | `otel` |
| `Parquet` | [files](files-s3-and-cloud-storage.md) for analysis, here or in the cloud | `ParquetStorageEgress` | `parquet` |
| `Jsonl` | [files](files-s3-and-cloud-storage.md) that you can read as text | `JsonlStorageEgress` | `parquet` |
| `Iceberg` | [a data lake](write-to-iceberg-tables.md) | `IcebergStorageEgress` | `iceberg` |
| `Postgres` | [a database](redis-and-postgresql.md#postgresql) | `PostgresEgress` | `postgres` |
| Python only | [tables in your Python program](keep-records-in-memory.md) | `InMemoryEgress` | `parquet` |

Install an extra with, for example, `pip install "desflow[kafka]"`. Without it, the error names the extra.

In YAML you list the sinks under `egress`, in the builder you call `add_egress` for each, and in the low-level API you give a list to `env.setup_egress`. A blueprint cannot name the last sink of the table, because it hands its tables to a Python program. [YAML Keys](../../reference/yaml-keys.md#egress) lists all settings.

---

## Example: One Shop, Four Sinks

This shop makes the same orders each time, and writes them to the console, a Kafka topic, a PostgreSQL table or a file. Only the sink changes. The console needs nothing. For the others, install the extra and start the service:

| Sink | Install | Start |
|---|---|---|
| Kafka | `pip install "desflow[kafka]"` | `odctl up kafka-lite` |
| PostgreSQL | `pip install "desflow[postgres]"` | `odctl up postgres` |
| File | `pip install "desflow[parquet]"` | nothing |

Copy the files of your form from [Full Files](#full-files). Print the first 5 orders, then run the sink you want:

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

---

## Console

This prints each record on a line:

=== "YAML"

    ```yaml title="docs/snippets/full/egress/console.yaml:text"
    - {type: Console}
    ```

=== "Builder"

    ```python title="docs/snippets/full/egress/console.py:text"
    app.add_egress(ConsoleEgress())
    ```

=== "Low-level"

    ```python title="docs/snippets/full/egress/console_low_level.py:text"
    env.setup_egress([ConsoleEgress()])
    ```

`[EVT]` is an event, such as a packed order. `[TEL]` is a measured value (telemetry), and `[LBL]` a label. [Record Format](record-format.md) explains every field.

If another program should read them, print JSON:

=== "YAML"

    ```yaml title="docs/snippets/full/egress/console.yaml:json"
    # One JSON line per record on stdout, stream_type included
    - type: Console
      config: {format: json}
    ```

=== "Builder"

    ```python title="docs/snippets/full/egress/console.py:json"
    # One JSON line per record on stdout, stream_type included
    app.add_egress(ConsoleEgress(format="json"))
    ```

=== "Low-level"

    ```python title="docs/snippets/full/egress/console_low_level.py:json"
    # One JSON line per record on stdout, stream_type included
    env.setup_egress([ConsoleEgress(format="json")])
    ```

The records go to stdout and the log to stderr, so `desflow run console.yaml | jq .key` gets only records. To check them in Python, `desflow run console.yaml | python check_records.py`:

```python title="docs/snippets/full/egress/check_records.py:validate"
# The model of each stream type; a record with a missing or mistyped field raises
SCHEMAS = {"event": EventPayload, "telemetry": TelemetryPayload, "label": LabelPayload}
for line in sys.stdin:
    record = json.loads(line)
    SCHEMAS[record["stream_type"]].model_validate(record)
```

---

## Filter Records by Sink

Normally each sink gets all events and all telemetry. `when` gives it less:

| `when` | The sink gets |
|---|---|
| `events` or `telemetry` | only these |
| `{expr: ...}`, in YAML | the records for which the expression is true. It can read `record.stream_type`, `record.key`, `record.task` and `record.value.<field>` |
| a function | the same in Python: it gets the record and returns True or False |
| `history` or `live`, in YAML | what is before or after [going live](../../run-live/speed-and-pacing.md#go-live) |
| `labels` | the [labels](../../build-a-model/when-things-happen/scenarios-and-incidents.md#labels-of-a-change), and nothing else |
| `trace` | the [trace](../../run-a-study/measure-one-run/built-in-statistics.md#trace-the-events), and nothing else |

=== "YAML"

    ```yaml title="docs/snippets/full/egress/choose_records.yaml:when"
    # Only the event records
    - {type: Console, when: events}
    # Only the telemetry records
    - {type: Console, when: telemetry}
    # Only the events that carry an amount over 100
    - type: Console
      when: {expr: "record.stream_type == 'event' and record.value.amount > 100"}
    ```

=== "Builder"

    ```python title="docs/snippets/full/egress/choose_records.py:when"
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

    ```python title="docs/snippets/full/egress/choose_records_low_level.py:is-large"
    def is_large(record):
        """Only the events that carry an amount over 100."""
        return record["stream_type"] == "event" and record["value"].get("amount", 0) > 100
    ```

    ```python title="docs/snippets/full/egress/choose_records_low_level.py:when"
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

    ```yaml title="docs/snippets/full/egress/history_and_live.yaml:egress"
    egress:
      # Only the records stamped at go_live_at or later
      - {type: Console, when: live}
      # Only the records stamped before go_live_at
      - type: Jsonl
        config: {default_path: lake/orders.jsonl}
        when: history
      # No when: everything
      - type: Jsonl
        config: {default_path: audit/orders.jsonl}
    ```

=== "Builder"

    ```python title="docs/snippets/full/egress/history_and_live.py:is-hot"
    # A record's timestamp is an ISO string with its zone offset, so read it as a time
    hot_from = datetime.now(timezone.utc)


    def is_hot(record) -> bool:
        return datetime.fromisoformat(record["timestamp"]) >= hot_from
    ```

    ```python title="docs/snippets/full/egress/history_and_live.py:when"
    app.add_egress(stream, when=is_hot)  # hot tail
    app.add_egress(lake, when=lambda r: not is_hot(r))  # cold history
    app.add_egress(audit)  # no predicate: everything
    ```

=== "Low-level"

    `is_hot` is the function of the Builder tab:

    ```python title="docs/snippets/full/egress/history_and_live_low_level.py:when"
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

    ```python title="docs/snippets/full/scenarios/ground_truth.py:sinks"
    # The data under test: events and telemetry, and no label
    app.add_egress(ConsoleEgress(format="json"))
    # The labels only, for a scorer that checks what a detector found
    app.add_egress(
        JsonlStorageEgress(default_path="labels/labels.jsonl"), when="labels"
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/full/scenarios/ground_truth_low_level.py:sinks"
    env.setup_egress(
        [
            # The data under test: events and telemetry, and no label
            ConsoleEgress(format="json"),
            # The labels only, for a scorer that checks what a detector found
            JsonlStorageEgress(default_path="labels/labels.jsonl"),
        ],
        labels=[False, True],
    )
    ```

A [`warmup`](../../build-a-model/time-and-run-control/start-end-and-warm-up.md#warm-up) holds for all sinks.

---

## Format of Each Sink

| Sink | Writes |
|---|---|
| `ConsoleEgress` | a line for each record: `[EVT]`, `[TEL]` or `[LBL]` and its fields, or JSON with `format: json`. A trace record is an `[EVT]` line |
| `KafkaEgress` | JSON without `stream_type`, unless `include_stream_type` is on. The key of the message is `key` for an event and `path_id` for telemetry. A label has no key and goes to `event_topic` |
| `RedisEgress` | JSON in one field, `payload` |
| `HttpEgress` | a JSON array with the records of a batch, or one record in each request with `batch: false` |
| `OtlpEgress` | a trace for each entity, and a metric for each telemetry number. The events themselves are not sent |
| `ParquetStorageEgress`, `JsonlStorageEgress`, `IcebergStorageEgress` | a flat row for each event or label, with the fields of `value` as columns. No telemetry. With a router, each record as the router returns it |
| `PostgresEgress` | a row for each record whose `value` is a mapping, in the table that `__table__` names. [PostgreSQL](redis-and-postgresql.md#postgresql) lists the columns that the sink adds |
| `InMemoryEgress` | a table for each kind of record. [Keep Records in Memory](keep-records-in-memory.md) describes them |

In a flat row, a finished event has the columns of its payload. The `queued` and `started` rows of the task have `path_id`, `sim_id`, `service` and `status` instead, which are empty in the finished row.

---

## Omit the Envelope

A record has an envelope around your data: `sim_ts`, `timestamp`, `key`, `task` and so on. If your consumer wants only the data, write `envelope: false`:

=== "YAML"

    ```yaml title="docs/snippets/yaml/egress_envelope.yaml:envelope"
    egress:
      # Each event's value alone is written: no telemetry, and no queued or started record
      - {type: Console, envelope: false}
    ```

    A Kafka sink takes the key in the same way. The value alone is the message, and a null value is sent as a tombstone:

    ```yaml title="docs/snippets/full/egress/envelope_kafka.yaml:envelope"
    # The value of each event alone is the message: no telemetry, no queued or started
    # record, and a null value is sent as a tombstone
    - type: Kafka
      config:
        bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}
        event_topic: sim-orders
      envelope: false
    ```

=== "Builder"

    ```python title="docs/snippets/full/egress/envelope.py:envelope"
    # Each event's value alone is written: no telemetry, and no queued or started record
    app.add_egress(ConsoleEgress(), envelope=False)
    ```

=== "Low-level"

    ```python title="docs/snippets/full/egress/envelope_low_level.py:envelope"
    # Each event's value alone is written: no telemetry, and no queued or started record
    env.setup_egress([ConsoleEgress()], envelopes=[False])
    ```

The sink then gets no telemetry and no `queued` or `started` records.

- **Kafka** still has the key of the record. If the value is null, the message is a tombstone, which deletes the key in a compacted topic. To choose the key, see [`key_field`](../fields-and-values/values-and-records.md#record-keys).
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

**Small groups for streams, large ones for files.** Each group becomes one file, and in Iceberg one commit with a snapshot of its own. Iceberg groups that wait for an earlier commit are joined into one, up to 100,000 records. Ten thousand tiny files make every query slow. In a long live run, expire old Iceberg snapshots as you do for any table.

=== "YAML"

    ```yaml title="docs/snippets/full/egress/batching.yaml:batching"
    # Defaults for every sink
    batching:
      batch_size: 500  # records per batch
      flush_interval: 1.0  # simulation seconds; not used at factor 0
      max_queued_batches: 2000  # a full queue makes the simulation wait
      drain_stall_seconds: 30  # how long the end waits for a queue that stopped

    egress:
      # Small and often
      - {type: Console, batch_size: 50, flush_interval: 0.5}
      # Large files, the default interval
      - type: Jsonl
        config: {default_path: lake/orders.jsonl}
        batch_size: 200000
    ```

=== "Builder"

    ```python title="docs/snippets/full/egress/batching.py:defaults"
    # The defaults for every sink
    app.with_batching(
        batch_size=500,  # records per batch
        flush_interval=1.0,  # simulation seconds; not used at factor=0
        max_queued_batches=2_000,  # a full queue makes the simulation wait
        drain_stall_seconds=30.0,  # how long teardown waits for a queue that stopped
    )
    ```

    ```python title="docs/snippets/full/egress/batching.py:per-sink"
    app.add_egress(stream, batch_size=50, flush_interval=0.5)  # small and often
    app.add_egress(lake, batch_size=200_000)  # large files, the default interval
    ```

=== "Low-level"

    The lists are matched to the sinks by position, and `None` means the default:

    ```python title="docs/snippets/full/egress/batching_low_level.py:batching"
    env = DynamicRealtimeEnvironment(factor=0.0)
    env.setup_egress(
        [stream, lake],
        batch_size=500,  # defaults for every provider
        flush_interval=1.0,
        max_queued_batches=2_000,
        drain_stall_seconds=30.0,
        batch_sizes=[50, 200_000],  # by position; None: the default
        flush_intervals=[0.5, None],
        labels=[False, False],  # True makes a provider a labels sink
        warmup=None,  # simulation seconds before which no provider gets a record
    )
    ```

At `factor: 0`, only the size counts, and the rest is written at the end.

---

## Backpressure and Failures

Each sink has a line of groups that wait to be written:

![A record from publish_event, publish_telemetry or publish_label is offered to every egress. Each checks whether it takes it: events and telemetry for the data sinks and labels only for a labels sink, after the warm-up, and its when. A record it takes goes into its buffer until batch_size or flush_interval, then into its queue of at most max_queued_batches, and the egress thread writes it](../../assets/diagrams/egress-path.png)

**A slow sink slows the run.** When its line is full, the simulation waits. That is on purpose: nothing is lost, and the memory does not fill up. A line is full with `max_queued_batches` groups. With large groups it is full earlier, at a million records or 500 times `max_queued_batches`, whichever is more.

**A run in real time stops instead.** With `factor: 1`, the default, a run that falls behind ends with `RuntimeError: Simulation too slow for real time`. [Strict Pacing](../../run-live/speed-and-pacing.md#strict-pacing) lets it go on late, and [Tune Performance](../size-and-speed/tune-performance.md) makes the sink faster.

**A service that is away for a moment loses nothing.** The sink keeps its records and tries again, after a second and then less often, up to once a minute. The run goes on meanwhile. A service that has answered before gets five minutes.

**A sink that stops with an error ends the run.** A refused password is an example. The run stops when it next sends a group to that sink, with the error: `RuntimeError: KafkaEgress stopped with an error: ...`. The other sinks still write what they hold.

**A sink that hangs ends the run too.** When its line is full and it takes nothing for `drain_stall_seconds`, 30 unless you change it, the run stops with `RuntimeError: Egress queue full: the sink stopped consuming events`. While the sink waits for a service that has answered before, that limit is five minutes. At the end of a run, desflow waits for the last records in the same way, and then gives up.

**Lost records make the run fail.** A sink loses records when its target stays away, refuses them or has no table for them. One value that does not fit costs only its own record, and so does an error in a function that chooses the topic, table or file. The log says why. Then:

- `desflow run` ends with exit code 1 and names the sink: `Error: Records of this run are lost: KafkaEgress did not write 1021 records. The log says why`.
- A run on the [server](../../server/runs.md) is marked as failed.
- In Python, `app.run()` returns as usual when the sink itself went on. Read `app.env.lost_records` after it: a dictionary with the number of lost records by sink, empty when all were written.

A record that a sink leaves out by a rule, such as one that no `when` or router accepts, is not lost.

### Delivery Guarantees

| Sink | After an error | When you run the model again |
|---|---|---|
| `Kafka` | sends the records again, so one can arrive twice | adds them again |
| `Redis` | sends the batch again, so a record can arrive twice | adds them again |
| `Http` | sends the request again when the server is busy or does not answer | sends them again |
| `Otlp` | sends the batch again for up to `timeout` seconds. Then this batch and those of the next 10 seconds are lost | sends them again |
| `Postgres` | writes the batch again. In a table without a key, a row can be stored twice | skips a row whose key exists, or updates it with [`upsert_keys`](redis-and-postgresql.md#postgresql) |
| `Iceberg` | writes the batch again, and first looks whether it was stored, so no row comes twice | adds the rows, or replaces them with [`upsert_keys`](write-to-iceberg-tables.md#replace-rows-instead-of-adding) |
| `Parquet`, `Jsonl` | writes the file again in cloud storage. On your own disk, such as a full one, the batch is lost | adds new files beside the old ones, so empty the folder first |

For a target that is not in the table, write a sink: one class with one method. [Custom Connectors](custom-connectors.md). To make records late, double or broken on purpose, see [Delivery Faults](../../test-your-systems/all-delivery-faults.md).

---

## Full Files

??? example "Console"

    === "YAML"

        ```yaml title="docs/snippets/full/egress/console.yaml"
        # A shop that prints each record twice: as text on stderr, and as JSON on stdout.
        # Run it with: desflow run console.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}
          # One JSON line per record on stdout, stream_type included
          - type: Console
            config: {format: json}

        stats: {level: minimal, interval: 10}

        resources:
          packers: {current_cap: 1, max_cap: 2}

        services:
          packing: {dist: constant, value: 1.5}

        arrivals:
          # An order every 2 seconds on average
          orders: {dist: exponential, rate: 0.5, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload: {event_type: order_packed}

        run: {until: 20}
        ```

        ```python title="docs/snippets/full/egress/check_records.py"
        """Checks the JSON lines that a shop prints, one Pydantic model for each stream type.

        Run it with: desflow run console.yaml | python check_records.py
        """

        import json
        import sys

        from desflow import EventPayload, LabelPayload, TelemetryPayload

        checked = 0
        # The model of each stream type; a record with a missing or mistyped field raises
        SCHEMAS = {"event": EventPayload, "telemetry": TelemetryPayload, "label": LabelPayload}
        for line in sys.stdin:
            record = json.loads(line)
            SCHEMAS[record["stream_type"]].model_validate(record)
            checked += 1
        print(checked, "records checked")
        ```

    === "Builder"

        ```python title="docs/snippets/full/egress/console.py"
        """A shop that prints each record twice, builder API: as text on stderr, as JSON on stdout.

        Run it with: python console.py
        """

        import logging

        from desflow import ConsoleEgress, SimulationContext

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_resource("packers", current_cap=1, max_cap=2)
        app.add_service("packing", dist="constant", value=1.5)
        # An order every 2 seconds on average
        app.add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")
        app.with_stats("minimal", interval=10)

        app.add_egress(ConsoleEgress())
        # One JSON line per record on stdout, stream_type included
        app.add_egress(ConsoleEgress(format="json"))


        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id):
            return {"event_type": "order_packed"}


        if __name__ == "__main__":
            # The text goes to the log, which Python shows only when it is set up
            logging.basicConfig(level=logging.INFO, format="%(message)s")
            app.run(until=20)
        ```

        ```python title="docs/snippets/full/egress/check_records.py"
        """Checks the JSON lines that a shop prints, one Pydantic model for each stream type.

        Run it with: desflow run console.yaml | python check_records.py
        """

        import json
        import sys

        from desflow import EventPayload, LabelPayload, TelemetryPayload

        checked = 0
        # The model of each stream type; a record with a missing or mistyped field raises
        SCHEMAS = {"event": EventPayload, "telemetry": TelemetryPayload, "label": LabelPayload}
        for line in sys.stdin:
            record = json.loads(line)
            SCHEMAS[record["stream_type"]].model_validate(record)
            checked += 1
        print(checked, "records checked")
        ```

    === "Low-level"

        ```python title="docs/snippets/full/egress/console_low_level.py"
        """A shop that prints its records, low-level API: as text, or as JSON.

        Run it with: python console_low_level.py
        Or, for JSON on stdout: python console_low_level.py json
        """

        import itertools
        import logging
        import sys

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            Sampler,
            SimParameter,
            SimulationContext,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            # An order every 2 seconds on average
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
            service={"packing": DistributionConfig(dist="constant", value=1.5)},
            resources={"packers": CapacityConfig(current_cap=1, max_cap=2)},
        )


        def pack_order(env, sampler, packers, key, task_id):
            """One order: it waits for a packer, is packed, and reports each step."""
            path = "Shop.service.packing"

            def publish(value):
                env.publish_event(key, value, task="pack_order", instance=task_id)

            step = {"path_id": path, "sim_id": "Shop", "service": "packing"}
            publish({**step, "status": "queued"})
            env.stats.task_queued("pack_order", task_id)
            with packers.request() as request:
                yield request
                publish({**step, "status": "started"})
                env.stats.task_started("pack_order", task_id)
                yield env.timeout(sampler.sample(env.registry.get_config(path)))
                publish({"event_type": "order_packed"})
                env.stats.task_finished("pack_order", task_id)


        def orders(env, sampler, packers):
            gap = env.registry.get_config("Shop.arrival.orders")
            for task_id in itertools.count():
                yield env.timeout(sampler.sample(gap))
                env.process(pack_order(env, sampler, packers, f"orders-{task_id + 1}", task_id))


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            packers = DynamicResource(env, "Shop", "packers")
            return [env.process(orders(env, sampler, packers))]


        # The desflow commands run this context, which has no sink of its own
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model)


        if __name__ == "__main__":
            # The text goes to the log, which Python shows only when it is set up
            logging.basicConfig(level=logging.INFO, format="%(message)s")
            env = DynamicRealtimeEnvironment(factor=0)
            if "json" in sys.argv:
                # One JSON line per record on stdout, stream_type included
                env.setup_egress([ConsoleEgress(format="json")])
            else:
                env.setup_egress([ConsoleEgress()])
            env.setup_stats("Shop", "minimal", interval=10)
            model(env, Sampler(seed=42))
            try:
                env.run(until=20)
            finally:
                env.teardown()
        ```

        ```python title="docs/snippets/full/egress/check_records.py"
        """Checks the JSON lines that a shop prints, one Pydantic model for each stream type.

        Run it with: desflow run console.yaml | python check_records.py
        """

        import json
        import sys

        from desflow import EventPayload, LabelPayload, TelemetryPayload

        checked = 0
        # The model of each stream type; a record with a missing or mistyped field raises
        SCHEMAS = {"event": EventPayload, "telemetry": TelemetryPayload, "label": LabelPayload}
        for line in sys.stdin:
            record = json.loads(line)
            SCHEMAS[record["stream_type"]].model_validate(record)
            checked += 1
        print(checked, "records checked")
        ```

??? example "Filter Records by Sink"

    === "YAML"

        ```yaml title="docs/snippets/full/egress/choose_records.yaml"
        # A shop that takes orders, and three sinks that each print a part of its records.
        # Run it with: desflow run choose_records.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          # Only the event records
          - {type: Console, when: events}
          # Only the telemetry records
          - {type: Console, when: telemetry}
          # Only the events that carry an amount over 100
          - type: Console
            when: {expr: "record.stream_type == 'event' and record.value.amount > 100"}

        stats: {level: minimal, interval: 10}

        arrivals:
          # An order every 2 seconds on average
          orders: {dist: exponential, rate: 0.5, spawn: take_order}

        tasks:
          # No service, so each order gives one record, and each has an amount
          take_order:
            payload:
              amount: {gen: uniform, low: 5, high: 200, decimals: 2}

        run: {until: 20}
        ```

    === "Builder"

        ```python title="docs/snippets/full/egress/choose_records.py"
        """A shop that takes orders, and three sinks for parts of its records, builder API.

        Run it with: python choose_records.py
        """

        import logging

        from desflow import ConsoleEgress, SimulationContext
        from desflow.values import Template

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        # An order every 2 seconds on average
        app.add_arrival("orders", dist="exponential", rate=0.5, spawn="take_order")
        app.with_stats("minimal", interval=10)
        order = Template(
            {"amount": {"gen": "uniform", "low": 5, "high": 200, "decimals": 2}},
            name="tasks.take_order",
        )


        # No service, so each order gives one record, and each has an amount
        @app.task()
        def take_order(task_id):
            return order


        def is_large(record):
            """Only the events that carry an amount over 100."""
            return record["stream_type"] == "event" and record["value"].get("amount", 0) > 100


        # Only the event records
        app.add_egress(ConsoleEgress(), when="events")
        # Only the telemetry records
        app.add_egress(ConsoleEgress(), when="telemetry")
        app.add_egress(ConsoleEgress(), when=is_large)

        if __name__ == "__main__":
            # The text goes to the log, which Python shows only when it is set up
            logging.basicConfig(level=logging.INFO, format="%(message)s")
            app.run(until=20)
        ```

    === "Low-level"

        ```python title="docs/snippets/full/egress/choose_records_low_level.py"
        """A shop that takes orders, and three sinks for parts of its records, low-level API.

        Run it with: python choose_records_low_level.py
        """

        import itertools
        import logging

        from desflow import (
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            Sampler,
            SimParameter,
            SimulationContext,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            # An order every 2 seconds on average
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
        )


        def orders(env, sampler):
            """Takes an order at each arrival: one record, which has an amount."""
            gap = env.registry.get_config("Shop.arrival.orders")
            # The random sequence that the blueprint draws from
            amounts = sampler.generator("tasks.take_order.payload.amount")
            for task_id in itertools.count():
                yield env.timeout(sampler.sample(gap))
                value = {"amount": round(float(amounts.uniform(5, 200)), 2)}
                key = f"orders-{task_id + 1}"
                env.publish_event(key, value, task="take_order", instance=task_id)
                env.stats.task_finished("take_order", task_id)


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            return [env.process(orders(env, sampler))]


        # The desflow commands run this context, which has no sink of its own
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model)


        def is_large(record):
            """Only the events that carry an amount over 100."""
            return record["stream_type"] == "event" and record["value"].get("amount", 0) > 100


        if __name__ == "__main__":
            # The text goes to the log, which Python shows only when it is set up
            logging.basicConfig(level=logging.INFO, format="%(message)s")
            env = DynamicRealtimeEnvironment(factor=0)
            env.setup_egress(
                [ConsoleEgress(), ConsoleEgress(), ConsoleEgress()],
                # One for each sink, by position
                predicates=[
                    lambda record: record["stream_type"] == "event",
                    lambda record: record["stream_type"] == "telemetry",
                    is_large,
                ],
            )
            env.setup_stats("Shop", "minimal", interval=10)
            model(env, Sampler(seed=42))
            try:
                env.run(until=20)
            finally:
                env.teardown()
        ```

??? example "Choose What Each Sink Gets: History and Live"

    === "YAML"

        ```yaml title="docs/snippets/full/egress/history_and_live.yaml"
        # Ten minutes of history at once, then half a minute of live orders: live records go to
        # the console, the history to the folder lake, and every record to the folder audit.
        #
        # Needs the parquet extra, which holds the file writers.
        # Run it with: desflow run history_and_live.yaml
        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          # From go_live_at on, 1 simulated second takes 1 real second
          logical_start_time: -10m
          go_live_at: now

        egress:
          # Only the records stamped at go_live_at or later
          - {type: Console, when: live}
          # Only the records stamped before go_live_at
          - type: Jsonl
            config: {default_path: lake/orders.jsonl}
            when: history
          # No when: everything
          - type: Jsonl
            config: {default_path: audit/orders.jsonl}

        resources:
          packers: {current_cap: 1, max_cap: 2}

        services:
          packing: {dist: constant, value: 1.5}

        arrivals:
          # An order every 2 seconds on average
          orders: {dist: exponential, rate: 0.5, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload: {event_type: order_packed}

        # 10 minutes of history and 30 live seconds
        run: {until: 630}
        ```

    === "Builder"

        ```python title="docs/snippets/full/egress/history_and_live.py"
        """Ten minutes of history, then half a minute of live orders, builder API.

        Live records go to the console, the history to the folder lake, and every record to
        the folder audit. Needs the parquet extra, which holds the file writers.
        Run it with: python history_and_live.py
        """

        from datetime import datetime, timedelta, timezone

        from desflow import ConsoleEgress, JsonlStorageEgress, SimulationContext

        # A record's timestamp is an ISO string with its zone offset, so read it as a time
        hot_from = datetime.now(timezone.utc)


        def is_hot(record) -> bool:
            return datetime.fromisoformat(record["timestamp"]) >= hot_from


        app = SimulationContext(
            sim_id="Shop",
            factor=0,
            random_seed=42,
            logical_start_time=hot_from - timedelta(minutes=10),
            # From here on, 1 simulated second takes 1 real second
            go_live_at=hot_from,
        )
        app.add_resource("packers", current_cap=1, max_cap=2)
        app.add_service("packing", dist="constant", value=1.5)
        # An order every 2 seconds on average
        app.add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")


        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id):
            return {"event_type": "order_packed"}


        if __name__ == "__main__":
            stream = ConsoleEgress(format="json")
            lake = JsonlStorageEgress(default_path="lake/orders.jsonl")
            audit = JsonlStorageEgress(default_path="audit/orders.jsonl")
            app.add_egress(stream, when=is_hot)  # hot tail
            app.add_egress(lake, when=lambda r: not is_hot(r))  # cold history
            app.add_egress(audit)  # no predicate: everything
            app.run(until=630)  # 10 minutes of history and 30 live seconds
        ```

    === "Low-level"

        ```python title="docs/snippets/full/egress/history_and_live_low_level.py"
        """Ten minutes of history, then half a minute of live orders, low-level API.

        Live records go to the console, the history to the folder lake, and every record to
        the folder audit. Needs the parquet extra, which holds the file writers.
        Run it with: python history_and_live_low_level.py
        """

        import itertools
        from datetime import datetime, timedelta, timezone

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            JsonlStorageEgress,
            Sampler,
            SimParameter,
            SimulationContext,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            # An order every 2 seconds on average
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
            service={"packing": DistributionConfig(dist="constant", value=1.5)},
            resources={"packers": CapacityConfig(current_cap=1, max_cap=2)},
        )


        def pack_order(env, sampler, packers, key, task_id):
            """One order: it waits for a packer, is packed, and reports each step."""
            path = "Shop.service.packing"

            def publish(value):
                env.publish_event(key, value, task="pack_order", instance=task_id)

            step = {"path_id": path, "sim_id": "Shop", "service": "packing"}
            publish({**step, "status": "queued"})
            env.stats.task_queued("pack_order", task_id)
            with packers.request() as request:
                yield request
                publish({**step, "status": "started"})
                env.stats.task_started("pack_order", task_id)
                yield env.timeout(sampler.sample(env.registry.get_config(path)))
                publish({"event_type": "order_packed"})
                env.stats.task_finished("pack_order", task_id)


        def orders(env, sampler, packers):
            gap = env.registry.get_config("Shop.arrival.orders")
            for task_id in itertools.count():
                yield env.timeout(sampler.sample(gap))
                env.process(pack_order(env, sampler, packers, f"orders-{task_id + 1}", task_id))


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            packers = DynamicResource(env, "Shop", "packers")
            return [env.process(orders(env, sampler, packers))]


        # The desflow commands run this context, which has no sink of its own
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model)


        # A record's timestamp is an ISO string with its zone offset, so read it as a time
        hot_from = datetime.now(timezone.utc)


        def is_hot(record) -> bool:
            return datetime.fromisoformat(record["timestamp"]) >= hot_from


        if __name__ == "__main__":
            env = DynamicRealtimeEnvironment(
                factor=0,
                logical_start_time=hot_from - timedelta(minutes=10),
                # From here on, 1 simulated second takes 1 real second
                go_live_at=hot_from,
            )
            stream = ConsoleEgress(format="json")
            lake = JsonlStorageEgress(default_path="lake/orders.jsonl")
            audit = JsonlStorageEgress(default_path="audit/orders.jsonl")
            env.setup_egress(
                [stream, lake, audit],
                # The hot tail, the cold history, and None: everything
                predicates=[is_hot, lambda r: not is_hot(r), None],
            )
            model(env, Sampler(seed=42))
            try:
                env.run(until=630)
            finally:
                env.teardown()
        ```

??? example "Choose What Each Sink Gets: Labels"

    === "YAML"

        ```yaml title="docs/snippets/yaml/ground_truth.yaml"
        # Ground-truth records of the Live Parameters page: what a scenario changed, and why.
        # Run it with: desflow run ground_truth.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          # The data under test: events and telemetry, and no label
          - {type: Console}
          # The labels only, for a scorer that checks what a detector found
          - type: Jsonl
            config: {default_path: labels/labels.jsonl}
            when: labels

        resources:
          packers: {current_cap: 2, max_cap: 5}

        services:
          packing: {dist: constant, value: 1.5 s}

        arrivals:
          orders: {dist: exponential, rate: 0.5, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload: {event_type: order_packed}

        scenario:
          # Changes the rate and publishes a ground-truth record of the change
          - at: 30
            path: Shop.arrival.orders.rate
            value: 1.5
            record: {fault: order_surge, cause: flash sale}
          # A record with no change, such as a fault planted outside the model
          - at: 45
            record: {fault: label_printer_offline}

        run: {until: 1 min}
        ```

    === "Builder"

        ```python title="docs/snippets/full/scenarios/ground_truth.py"
        """Labels, builder API: what a scenario changed, and why, in a file of their own.

        Needs the parquet extra, which holds the file writers.
        Run it with: python ground_truth.py
        """

        from desflow import ConsoleEgress, JsonlStorageEgress, SimulationContext

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_resource("packers", current_cap=2, max_cap=5)
        app.add_service("packing", dist="constant", value=1.5)
        app.add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")

        # Changes the rate and publishes a ground-truth record of the change
        app.add_step(
            30,
            path="Shop.arrival.orders.rate",
            value=1.5,
            record={"fault": "order_surge", "cause": "flash sale"},
        )
        # A record with no change, such as a fault planted outside the model
        app.add_step(45, record={"fault": "label_printer_offline"})


        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id):
            return {"event_type": "order_packed"}


        if __name__ == "__main__":
            # The data under test: events and telemetry, and no label
            app.add_egress(ConsoleEgress(format="json"))
            # The labels only, for a scorer that checks what a detector found
            app.add_egress(
                JsonlStorageEgress(default_path="labels/labels.jsonl"), when="labels"
            )
            app.run(until="1 min")
        ```

    === "Low-level"

        ```python title="docs/snippets/full/scenarios/ground_truth_low_level.py"
        """Labels, low-level API: what a scenario changed, and why, in a file of their own.

        Needs the parquet extra, which holds the file writers.
        Run it with: python ground_truth_low_level.py
        """

        import itertools

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            JsonlStorageEgress,
            Sampler,
            SimParameter,
            SimulationContext,
            Step,
            run_scenario,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
            service={"packing": DistributionConfig(dist="constant", value=1.5)},
            resources={"packers": CapacityConfig(current_cap=2, max_cap=5)},
        )


        def pack_order(env, sampler, packers, key, task_id):
            """One order: it waits for a packer, is packed, and reports each step."""
            path = "Shop.service.packing"

            def publish(value):
                env.publish_event(key, value, task="pack_order", instance=task_id)

            step = {"path_id": path, "sim_id": "Shop", "service": "packing"}
            publish({**step, "status": "queued"})
            env.stats.task_queued("pack_order", task_id)
            with packers.request() as request:
                yield request
                publish({**step, "status": "started"})
                env.stats.task_started("pack_order", task_id)
                yield env.timeout(sampler.sample(env.registry.get_config(path)))
                publish({"event_type": "order_packed"})
                env.stats.task_finished("pack_order", task_id)


        def orders(env, sampler, packers):
            gap = env.registry.get_config("Shop.arrival.orders")
            for task_id in itertools.count():
                yield env.timeout(sampler.sample(gap))
                env.process(pack_order(env, sampler, packers, f"orders-{task_id + 1}", task_id))


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            packers = DynamicResource(env, "Shop", "packers")
            STEPS = [
                # Changes the rate and publishes a ground-truth record of the change
                Step(
                    at=30,
                    path="Shop.arrival.orders.rate",
                    value=1.5,
                    record={"fault": "order_surge", "cause": "flash sale"},
                ),
                # A record with no change, such as a fault planted outside the model
                Step(at=45, record={"fault": "label_printer_offline"}),
            ]
            env.process(run_scenario(env, STEPS, until=60))
            return [env.process(orders(env, sampler, packers))]


        # The desflow commands run this context, which has no sink of its own
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            env = DynamicRealtimeEnvironment(factor=0)
            env.setup_egress(
                [
                    # The data under test: events and telemetry, and no label
                    ConsoleEgress(format="json"),
                    # The labels only, for a scorer that checks what a detector found
                    JsonlStorageEgress(default_path="labels/labels.jsonl"),
                ],
                labels=[False, True],
            )
            model(env, Sampler(seed=42))
            try:
                env.run(until=60)
            finally:
                env.teardown()
        ```

??? example "Omit the Envelope"

    === "YAML"

        ```yaml title="docs/snippets/yaml/egress_envelope.yaml"
        # The value of each event alone: envelope false on a sink.
        # Run it with: desflow run egress_envelope.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          # Each event's value alone is written: no telemetry, and no queued or started record
          - {type: Console, envelope: false}

        arrivals:
          orders: {dist: exponential, rate: 1, spawn: place_order}

        tasks:
          place_order:
            payload:
              order_id: {gen: sequence}

        run: {until: 5}
        ```

        ```yaml title="docs/snippets/full/egress/envelope_kafka.yaml"
        # The value of each event alone, as the messages of a Kafka topic.
        #
        # Needs the kafka extra and a broker: odctl up kafka-lite.
        # Run it with: desflow run envelope_kafka.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          # The value of each event alone is the message: no telemetry, no queued or started
          # record, and a null value is sent as a tombstone
          - type: Kafka
            config:
              bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}
              event_topic: sim-orders
            envelope: false

        arrivals:
          orders: {dist: exponential, rate: 1, spawn: place_order}

        tasks:
          place_order:
            payload:
              order_id: {gen: sequence}

        run: {until: 5}
        ```

    === "Builder"

        ```python title="docs/snippets/full/egress/envelope.py"
        """The value of each event alone, builder API.

        Run it with: python envelope.py
        """

        import logging

        from desflow import ConsoleEgress, SimulationContext

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_arrival("orders", dist="exponential", rate=1, spawn="place_order")

        # Each event's value alone is written: no telemetry, and no queued or started record
        app.add_egress(ConsoleEgress(), envelope=False)


        @app.task()
        def place_order(task_id):
            return {"order_id": task_id}


        if __name__ == "__main__":
            # The text goes to the log, which Python shows only when it is set up
            logging.basicConfig(level=logging.INFO, format="%(message)s")
            app.run(until=5)
        ```

    === "Low-level"

        ```python title="docs/snippets/full/egress/envelope_low_level.py"
        """The value of each event alone, low-level API.

        Run it with: python envelope_low_level.py
        """

        import itertools
        import logging

        from desflow import (
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            Sampler,
            SimParameter,
            SimulationContext,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=1)},
        )


        def orders(env, sampler):
            gap = env.registry.get_config("Shop.arrival.orders")
            for task_id in itertools.count():
                yield env.timeout(sampler.sample(gap))
                key, value = f"orders-{task_id + 1}", {"order_id": task_id}
                env.publish_event(key, value, task="place_order", instance=task_id)
                env.stats.task_finished("place_order", task_id)


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            return [env.process(orders(env, sampler))]


        # The desflow commands run this context, which has no sink of its own
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            # The text goes to the log, which Python shows only when it is set up
            logging.basicConfig(level=logging.INFO, format="%(message)s")
            env = DynamicRealtimeEnvironment(factor=0)
            # Each event's value alone is written: no telemetry, and no queued or started record
            env.setup_egress([ConsoleEgress()], envelopes=[False])
            model(env, Sampler(seed=42))
            try:
                env.run(until=5)
            finally:
                env.teardown()
        ```

??? example "Batch Size and Flush Interval"

    === "YAML"

        ```yaml title="docs/snippets/full/egress/batching.yaml"
        # Batch sizes: small and often for the console, one large file for the folder lake.
        #
        # Needs the parquet extra, which holds the file writers.
        # Run it with: desflow run batching.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        # Defaults for every sink
        batching:
          batch_size: 500  # records per batch
          flush_interval: 1.0  # simulation seconds; not used at factor 0
          max_queued_batches: 2000  # a full queue makes the simulation wait
          drain_stall_seconds: 30  # how long the end waits for a queue that stopped

        egress:
          # Small and often
          - {type: Console, batch_size: 50, flush_interval: 0.5}
          # Large files, the default interval
          - type: Jsonl
            config: {default_path: lake/orders.jsonl}
            batch_size: 200000

        resources:
          packers: {current_cap: 1, max_cap: 2}

        services:
          packing: {dist: constant, value: 1.5}

        arrivals:
          # An order every 2 seconds on average
          orders: {dist: exponential, rate: 0.5, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload: {event_type: order_packed}

        run: {until: 60}
        ```

    === "Builder"

        ```python title="docs/snippets/full/egress/batching.py"
        """Batch sizes, builder API: small for the console, one large file for the folder lake.

        Needs the parquet extra, which holds the file writers.
        Run it with: python batching.py
        """

        from desflow import ConsoleEgress, JsonlStorageEgress, SimulationContext

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_resource("packers", current_cap=1, max_cap=2)
        app.add_service("packing", dist="constant", value=1.5)
        # An order every 2 seconds on average
        app.add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")


        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id):
            return {"event_type": "order_packed"}


        if __name__ == "__main__":
            stream = ConsoleEgress(format="json")
            lake = JsonlStorageEgress(default_path="lake/orders.jsonl")
            # The defaults for every sink
            app.with_batching(
                batch_size=500,  # records per batch
                flush_interval=1.0,  # simulation seconds; not used at factor=0
                max_queued_batches=2_000,  # a full queue makes the simulation wait
                drain_stall_seconds=30.0,  # how long teardown waits for a queue that stopped
            )
            app.add_egress(stream, batch_size=50, flush_interval=0.5)  # small and often
            app.add_egress(lake, batch_size=200_000)  # large files, the default interval
            app.run(until=60)
        ```

    === "Low-level"

        ```python title="docs/snippets/full/egress/batching_low_level.py"
        """Batch sizes, low-level API: small for the console, a large file for the folder lake.

        Needs the parquet extra, which holds the file writers.
        Run it with: python batching_low_level.py
        """

        import itertools

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            JsonlStorageEgress,
            Sampler,
            SimParameter,
            SimulationContext,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            # An order every 2 seconds on average
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
            service={"packing": DistributionConfig(dist="constant", value=1.5)},
            resources={"packers": CapacityConfig(current_cap=1, max_cap=2)},
        )


        def pack_order(env, sampler, packers, key, task_id):
            """One order: it waits for a packer, is packed, and reports each step."""
            path = "Shop.service.packing"

            def publish(value):
                env.publish_event(key, value, task="pack_order", instance=task_id)

            step = {"path_id": path, "sim_id": "Shop", "service": "packing"}
            publish({**step, "status": "queued"})
            env.stats.task_queued("pack_order", task_id)
            with packers.request() as request:
                yield request
                publish({**step, "status": "started"})
                env.stats.task_started("pack_order", task_id)
                yield env.timeout(sampler.sample(env.registry.get_config(path)))
                publish({"event_type": "order_packed"})
                env.stats.task_finished("pack_order", task_id)


        def orders(env, sampler, packers):
            gap = env.registry.get_config("Shop.arrival.orders")
            for task_id in itertools.count():
                yield env.timeout(sampler.sample(gap))
                env.process(pack_order(env, sampler, packers, f"orders-{task_id + 1}", task_id))


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            packers = DynamicResource(env, "Shop", "packers")
            return [env.process(orders(env, sampler, packers))]


        # The desflow commands run this context, which has no sink of its own
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model)


        if __name__ == "__main__":
            stream = ConsoleEgress(format="json")
            lake = JsonlStorageEgress(default_path="lake/orders.jsonl")
            env = DynamicRealtimeEnvironment(factor=0.0)
            env.setup_egress(
                [stream, lake],
                batch_size=500,  # defaults for every provider
                flush_interval=1.0,
                max_queued_batches=2_000,
                drain_stall_seconds=30.0,
                batch_sizes=[50, 200_000],  # by position; None: the default
                flush_intervals=[0.5, None],
                labels=[False, False],  # True makes a provider a labels sink
                warmup=None,  # simulation seconds before which no provider gets a record
            )
            model(env, Sampler(seed=42))
            try:
                env.run(until=60)
            finally:
                env.teardown()
        ```

??? example "Example: One Shop, Four Sinks"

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
        # Run it with: desflow run send_data_to_a_sink.yaml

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
        # Run it with: desflow run send_data_to_kafka.yaml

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
        # Run it with: desflow run send_data_to_postgres.yaml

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
        # Run it with: desflow run send_data_to_a_file.yaml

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
        Run it with: python send_data_to_a_sink_builder.py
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
        Run it with: python send_data_to_a_sink_low_level.py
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
