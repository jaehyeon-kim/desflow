# Log Sources and Formats

`desflow discover`, `fit`, `compare` and `payload` read an [event log](discover-a-model.md#log-format) from a file, and also from cloud storage, a database, a table or a Kafka topic. This page shows the settings for each, and how a log with several kinds of object is read.

---

## Files

| Format | File | Columns |
|---|---|---|
| CSV | `.csv` | one row for each step, as in [Log Format](discover-a-model.md#log-format) |
| Parquet | `.parquet`, or a folder of them | the same. It needs the `parquet` extra |
| JSON Lines | `.jsonl`, or a folder of them | the same, one object in each line |
| XES, the format of process mining tools | `.xes`, `.xes.gz` | a start and an end event of a step become one step |
| OCEL 2.0 | `.jsonocel`, `.xmlocel`, `.sqlite` and others | as in [Object-Centric Logs](#object-centric-logs) |
| The records of a desflow run | a file or a folder of JSON Lines or Parquet | known, so no option is needed |

For columns with other names, both commands take `--case`, `--start`, `--end`, `--enabled` and `--resource`. The column of the step is `--activity` in `desflow discover`. In `desflow fit`, `--activity` names the step itself, so the column is `--activity-column`:

```bash
desflow discover shop_log.csv --case case_id --activity activity --out shop.yaml
desflow fit shop_log.csv --activity pack --case case_id --activity-column activity --out pack.yaml
```

---

## Cloud Storage

Give the address in place of the file: `s3://` for S3, `gs://` for Google Cloud and `abfs://` for Azure. A folder works too:

```bash
desflow discover s3://shop/orders.parquet --case order_id --out shop.yaml
desflow fit s3://shop/orders.parquet --case order_id --activity pack --out pack.yaml
```

---

## Databases, Tables and Topics

Write a small YAML file that says where the log is, and give this file to the command. `columns` says which of your columns is what:

=== "PostgreSQL"

    ```yaml title="docs/snippets/guides/log_postgres.yaml"
    # A log in PostgreSQL, for desflow discover, fit, compare and payload
    type: Postgres

    dsn: ${SHOP_DSN}  # such as postgresql://reader:password@db:5432/shop

    query: select order_id, step, started, ended, packer from order_steps

    # The columns that have another name than the default
    columns: {case: order_id, activity: step, start: started, end: ended, resource: packer}
    ```

    A `json` or `jsonb` column is read as nested fields. It needs the `postgres` extra.

=== "Iceberg"

    ```yaml title="docs/snippets/guides/log_iceberg.yaml"
    # A log in an Iceberg table
    type: Iceberg

    table: shop.order_steps

    catalog: {type: rest, uri: "http://127.0.0.1:8181"}  # PyIceberg's catalog properties

    filter: end_time >= '2026-10-01T00:00:00+00:00'  # may be left out
    ```

    `filter` is a row filter of PyIceberg, so files that cannot match are not read. It needs the `iceberg` extra.

=== "Kafka"

    ```yaml title="docs/snippets/guides/log_kafka.yaml"
    # A log in a Kafka topic, one activity in each message
    type: Kafka

    topic: order-steps

    bootstrap_servers: 127.0.0.1:9092

    # For messages that are not JSON
    deserializer: {type: confluent_avro, registry_url: "http://127.0.0.1:8081"}
    ```

    Each message is an object with the columns as its fields. desflow reads from the oldest message to the newest one at the start, in no consumer group, so it commits nothing and the other readers of the topic notice nothing. It leaves out what an aborted transaction wrote, unless `config` sets `isolation_level: read_uncommitted`. `ssl` and `sasl_oauth_token_provider` are those of the [Kafka sink](../../generate-and-send-data/kafka/write-to-kafka.md), and `config` holds other settings of the consumer. It needs the `kafka` extra, or `confluent` or `glue` for a schema registry.

=== "Storage"

    ```yaml title="docs/snippets/guides/log_storage.yaml"
    # A log file in an S3 store that is not that of AWS
    type: Storage

    path: s3://shop/order_steps.parquet

    filesystem:
      type: s3
      endpoint_override: http://127.0.0.1:8333
      access_key: ${STORE_KEY}
      secret_key: ${STORE_SECRET}
    ```

    This form is for a store that needs an address or keys of its own. `filesystem` is that of the [Parquet sink](../../generate-and-send-data/write-records-out/files-s3-and-cloud-storage.md). It needs the `parquet` extra, as a path does.

**Passwords:** write `${NAME}`, and the value comes from the environment. It never appears in the model, the report or an error message.

---

## Object-Centric Logs

In an object-centric log, one event can belong to several objects, such as a delivery of eight orders by one van. The standard format for such logs is OCEL 2.0, as JSON (`.jsonocel`, `.json`), XML (`.xmlocel`, `.xml`) or SQLite (`.sqlite`, `.sqlite3`). `--object` names the kind of object that is the case:

```bash
desflow discover orders.jsonocel --object order --out shop.yaml
```

If you leave it out, the command lists the kinds there are. What happens to the others depends on how they belong to a case:

| Each object of the kind | Example | In the model |
|---|---|---|
| belongs to one case, and a case can have several | the items of an order | a flow of its own: the case starts one child flow for each item and waits for all of them |
| belongs to several cases | a van with many orders, or a customer | its events are events of the cases that are with it at that time, and can be found as [batches](../../cli/discover.md#batches) |
| belongs to one case, and a case has one | the invoice of an order | its events are events of the case |
| has no link to a case | a price list | left out, and counted in the report |

- **Orders on a trip.** The times decide. An order belongs to the van from the first event that names both, until the van starts a new trip.
- **Calls of a customer.** A customer can have several orders, and a call belongs to the orders that are still open.
- **Events without a case** are left out and counted in the report.

Events in OCEL have only one time, so `desflow discover` estimates the start of each step. `desflow fit` needs a measured start, so it stops at such a log and says so. To limit the model to the vans or machines that exist, name them with `--resource van`. Without that, the model has as many as it needs.

The parts of an item, such as the boxes it is packed in, get no flow of their own. To compare a run with such a log, give `desflow compare` the same `--object`.

---

## Full Files

??? example "Full files"

    ```yaml title="docs/snippets/guides/log_postgres.yaml"
    # A log in PostgreSQL, for desflow discover, fit, compare and payload
    type: Postgres

    dsn: ${SHOP_DSN}  # such as postgresql://reader:password@db:5432/shop

    query: select order_id, step, started, ended, packer from order_steps

    # The columns that have another name than the default
    columns: {case: order_id, activity: step, start: started, end: ended, resource: packer}
    ```

    ```yaml title="docs/snippets/guides/log_iceberg.yaml"
    # A log in an Iceberg table
    type: Iceberg

    table: shop.order_steps

    catalog: {type: rest, uri: "http://127.0.0.1:8181"}  # PyIceberg's catalog properties

    filter: end_time >= '2026-10-01T00:00:00+00:00'  # may be left out
    ```

    ```yaml title="docs/snippets/guides/log_kafka.yaml"
    # A log in a Kafka topic, one activity in each message
    type: Kafka

    topic: order-steps

    bootstrap_servers: 127.0.0.1:9092

    # For messages that are not JSON
    deserializer: {type: confluent_avro, registry_url: "http://127.0.0.1:8081"}
    ```

    ```yaml title="docs/snippets/guides/log_storage.yaml"
    # A log file in an S3 store that is not that of AWS
    type: Storage

    path: s3://shop/order_steps.parquet

    filesystem:
      type: s3
      endpoint_override: http://127.0.0.1:8333
      access_key: ${STORE_KEY}
      secret_key: ${STORE_SECRET}
    ```
