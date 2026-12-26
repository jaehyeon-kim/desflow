# File and Table Sinks

These [sinks](egress.md) keep the records, so that you can query them later: files on your disk or in the cloud, Iceberg tables, PostgreSQL, or tables in the memory of your program.

---

## Parquet and JSON Lines

=== "YAML"

    ```yaml title="docs/snippets/yaml_build/connectors.yaml:storage-egress"
    # Parquet files on the local disk, output/events_<8 hex digits>.parquet
    - type: Parquet
      config: {default_path: output/events.parquet}
    # JSON Lines files on S3-compatible storage, here SeaweedFS from odctl; a mapping
    # becomes PyArrow's S3FileSystem
    - type: Jsonl
      config:
        default_path: warehouse/events.jsonl
        filesystem:
          type: s3
          access_key: user
          secret_key: password
          endpoint_override: 127.0.0.1:8333
          scheme: http
    ```

=== "Builder"

    ```python title="docs/snippets/pages/connectors.py:storage-egress"
    # Parquet files on the local disk, output/events_<8 hex digits>.parquet
    app.add_egress(ParquetStorageEgress(default_path="output/events.parquet"))

    # JSON Lines files on S3-compatible storage, here SeaweedFS from odctl
    seaweedfs = fs.S3FileSystem(
        access_key="user",
        secret_key="password",
        endpoint_override="127.0.0.1:8333",
        scheme="http",
    )
    app.add_egress(
        JsonlStorageEgress(default_path="warehouse/events.jsonl", filesystem=seaweedfs)
    )
    ```

=== "Low-level"

    The low-level API passes the same sinks to `env.setup_egress`, in its list of sinks, as [Low-level API](../writing-a-model/low-level-api.md#attach-the-connectors) shows.

Each group of records becomes one file. `default_path` is only the beginning of its name: `output/events.parquet` gives `output/events_1a2b3c4d.parquet` and so on. To read them all as one table:

```python title="docs/snippets/pages/file_sink.py:read"
def read_events(folder="output"):
    """Every file the sink wrote under `folder`, as one table."""
    import pyarrow.dataset as ds

    # format="json" reads the files of a JsonlStorageEgress the same way
    return ds.dataset(folder, format="parquet").to_table()
```

**Clear the folder between runs**, or give each run its own. A second run adds its files to the first, and you count both.

### What Is in a Row

An event is one row, and the fields of its payload are columns. Telemetry is left out, because a number and a mapping cannot share the column `value`. If you want both, send them to different files with a `path_router`.

- `queued` and `started` events have `path_id` and `status`. In the row of a finished event these are empty, unless your payload has them.
- A new field in a later group is a new column in the later files.
- **A mapping keeps the fields that it had in the first group.** Fields that first appear later are lost, so give all of them from the start.
- A group that cannot be written is logged as an error, and the next one is tried.

### Choose the File of a Record

Put `__path__` into the payload, and the record goes to that file. With `{gen: format_time, format: "folder/%Y-%m-%d.jsonl"}` each day gets its own files. A `path_router` does the same in Python and wins over `__path__`.

### Cloud Storage

`filesystem` says where the files are:

=== "YAML"

    ```yaml title="docs/snippets/yaml_build/storage_backends.yaml:cloud"
    # Parquet files on Google Cloud Storage, with Google's default credentials
    - type: Parquet
      config:
        default_path: my-bucket/events.parquet
        # type: gcs makes PyArrow's GcsFileSystem; without credentials it uses Google's
        # default ones
        filesystem: {type: gcs}
    # JSON Lines files on Azure Blob Storage, with Azure's default credentials
    - type: Jsonl
      config:
        default_path: my-container/events.jsonl
        # type: azure makes PyArrow's AzureFileSystem; without a key it uses Azure's
        # default credentials
        filesystem: {type: azure, account_name: myaccount}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/storage_backends.py:cloud"
    # Parquet files on Google Cloud Storage, with Google's default credentials
    cloud.add_egress(
        ParquetStorageEgress(
            default_path="my-bucket/events.parquet",
            filesystem={"type": "gcs"},
        )
    )
    # JSON Lines files on Azure Blob Storage, with Azure's default credentials
    cloud.add_egress(
        JsonlStorageEgress(
            default_path="my-container/events.jsonl",
            filesystem={"type": "azure", "account_name": "myaccount"},
        )
    )
    ```

=== "Low-level"

    The low-level API passes the same sinks to `env.setup_egress`, in its list of sinks, as [Low-level API](../writing-a-model/low-level-api.md#attach-the-connectors) shows.

| `type` | PyArrow class | Credentials |
|---|---|---|
| `local` (the default) | `LocalFileSystem` | none |
| `s3` | `S3FileSystem` | `access_key` and `secret_key`; without them, the standard AWS settings |
| `gcs` | `GcsFileSystem` | `anonymous: true`; or `access_token` with `credential_token_expiration`; without them, Google's default credentials |
| `azure` | `AzureFileSystem` | `account_name`, always; with it `account_key`, or `sas_token` (pyarrow 20.0.0 or later), or `client_id`, `client_secret` and `tenant_id` (pyarrow 21.0.0 or later); with `account_name` alone, Azure's default credentials |

- An `endpoint_override` with `http://` or `https://` sets the `scheme` too, for `s3` and `gcs`. For an emulator of Azure, use `blob_storage_authority` and `blob_storage_scheme`.
- On Windows, `azure` needs pyarrow 24.0.0 or later from PyPI.

[Write to Cloud Storage](../../how-to/storage-and-tables/cloud-storage.md) runs the shop against each store.

---

## Iceberg

An Iceberg table is a set of files that behaves like a database table. The easiest catalog needs no service, only a folder:

=== "YAML"

    ```yaml title="docs/snippets/yaml_build/storage_backends.yaml:sqlite"
    # The catalog's database and the table files are under the folder iceberg/
    - type: Iceberg
      config:
        default_table: sim.events
        # The folder iceberg/ must exist before the run
        catalog:
          name: local
          type: sql
          uri: sqlite:///iceberg/catalog.db
          warehouse: file://${PWD}/iceberg/warehouse
    ```

=== "Builder"

    ```python title="docs/snippets/pages/storage_backends.py:sqlite"
    # The catalog's database and the table files are under the folder iceberg/
    folder = Path("iceberg").resolve()
    folder.mkdir(exist_ok=True)
    catalog = {
        "name": "local",
        "type": "sql",
        "uri": f"sqlite:///{folder}/catalog.db",
        "warehouse": f"file://{folder}/warehouse",
    }
    app.add_egress(IcebergStorageEgress(catalog=catalog, default_table="sim.events"))
    ```

=== "Low-level"

    The low-level API passes the same `IcebergStorageEgress` to `env.setup_egress`, in its list of sinks, as [Low-level API](../writing-a-model/low-level-api.md#attach-the-connectors) shows.

With a catalog server:

=== "YAML"

    ```yaml title="docs/snippets/yaml_build/connectors.yaml:iceberg-egress"
    # A mapping of PyIceberg catalog properties, here the REST catalog of odctl.
    # One commit per flush, so this sink gets a large batch of its own
    - type: Iceberg
      config:
        default_table: sim.events
        catalog:
          name: odctl
          type: rest
          uri: http://127.0.0.1:8181
          warehouse: s3://warehouse/
          s3.endpoint: http://127.0.0.1:8333
          s3.access-key-id: user
          s3.secret-access-key: password
          s3.region: us-east-1
      batch_size: 200000
    ```

=== "Builder"

    ```python title="docs/snippets/pages/connectors.py:iceberg-egress"
    catalog = RestCatalog(
        "odctl",
        uri="http://127.0.0.1:8181",
        warehouse="s3://warehouse/",
        **{
            "s3.endpoint": "http://127.0.0.1:8333",
            "s3.access-key-id": "user",
            "s3.secret-access-key": "password",
            "s3.region": "us-east-1",
        },
    )
    # One commit per flush, so this sink gets a large batch of its own
    app.add_egress(
        IcebergStorageEgress(catalog=catalog, default_table="sim.events"),
        batch_size=200_000,
    )
    ```

=== "Low-level"

    The low-level API passes the same `IcebergStorageEgress` to `env.setup_egress`, in its list of sinks, and gives its batch size in `batch_sizes`, as [Batch Size and Flush Interval](egress.md#batch-size-and-flush-interval) shows.

**Use a large `batch_size`.** Every group is one commit, and many small commits make queries slow.

| Catalog | `type` | Tested against |
|---|---|---|
| REST | `rest` | the odctl `catalog` profile |
| SQL on SQLite | `sql` | the unit tests, with a database file |
| SQL on PostgreSQL | `sql` | the odctl `postgres` profile |
| Glue | `glue` | Floci, an AWS emulator, not AWS itself |

All other settings are those of [PyIceberg](https://py.iceberg.apache.org/configuration/). [Write to Iceberg Tables](../../how-to/storage-and-tables/iceberg-tables.md) runs each one.

### Columns and Types

The table gets its columns from the first group of records. New fields are added later.

**Beware of a price that is a whole number at first.** If the first group has only 3 and 4, the column holds whole numbers, and a later group with 3.5 is refused with an error and lost. Name such columns before the first run: `schemas: {shop.events: {key: string, price: double}}`. A table named there has exactly these columns.

Telemetry is left out, as with files. To write it too, use a `table_router`.

### Replace Rows Instead of Adding

Run the same model twice, and you have every order twice. `upsert_keys` replaces the row with the same key:

=== "YAML"

    ```yaml title="docs/snippets/yaml_build/connectors.yaml:iceberg-upsert"
    - type: Iceberg
      config:
        default_table: sim.orders
        upsert_keys: {sim.orders: [order_id]}
        catalog:
          name: odctl
          type: rest
          uri: http://127.0.0.1:8181
          warehouse: s3://warehouse/
      batch_size: 200000
    ```

=== "Builder"

    ```python title="docs/snippets/pages/connectors.py:iceberg-upsert"
    app.add_egress(
        IcebergStorageEgress(
            catalog=catalog,
            default_table="sim.orders",
            upsert_keys={"sim.orders": ["order_id"]},
        ),
        batch_size=200_000,
    )
    ```

=== "Low-level"

    The low-level API passes the same `IcebergStorageEgress` to `env.setup_egress`, in its list of sinks, and gives its batch size in `batch_sizes`, as [Batch Size and Flush Interval](egress.md#batch-size-and-flush-interval) shows.

Name all columns of such a table in `schemas`, because it cannot get new ones later. A record without the key is skipped, with a warning. It needs pyiceberg 0.9.0 or later.

### Create and Empty Tables

`table_policy` is `create` (the default), `drop_and_create`, which **deletes the table at the first write of each run**, or `manual`:

=== "YAML"

    ```yaml title="docs/snippets/yaml_build/connectors.yaml:table-policy"
    # Each run starts with an empty table: dropped and created again at the first write
    - type: Iceberg
      config:
        default_table: sim.events
        table_policy: drop_and_create
        catalog:
          name: odctl
          type: rest
          uri: http://127.0.0.1:8181
          warehouse: s3://warehouse/
      batch_size: 200000
    ```

=== "Builder"

    `IcebergStorageEgress` takes the same `table_policy` as an argument.

=== "Low-level"

    The low-level API passes the same `IcebergStorageEgress(table_policy=...)` to `env.setup_egress`.

To choose the table of a record, put `__table__` into the payload, with its namespace, such as `shop.orders`. A `table_router` wins over it. A name without a namespace is skipped with a warning.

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

    The low-level API passes the same `PostgresEgress` to `env.setup_egress`, in its list of sinks, as [Low-level API](../writing-a-model/low-level-api.md#attach-the-connectors) shows.

A field of the payload goes into the column of the same name, and fields without a column are left out. `sim_ts`, `timestamp`, `event_id` (the key of the record), `path_id`, `task` and `instance` are filled if the table has them. Only events whose value is a mapping are written, and labels on a labels sink.

- **Tables:** describe them under `tables`, with `columns` and `primary_key`, and they are created. `table_policy` is as for Iceberg.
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

    The low-level API passes the same `PostgresEgress` to `env.setup_egress`, in its list of sinks, as [Low-level API](../writing-a-model/low-level-api.md#attach-the-connectors) shows.

The key needs a unique index. Only the columns that the record has are changed. A record without the key is skipped, with a warning.

---

## In Memory

Your Python program runs the model and wants the records as a table. No file is needed:

=== "YAML"

    A blueprint cannot name the sink: `type: InMemory` is refused, because `desflow run` has no program to hand the tables to. Load the blueprint in Python with `SimulationContext.from_yaml()`, then add the sink with `add_egress()`:

    ```python title="docs/snippets/guides/keep_records_in_memory_yaml.py:run"
    from keep_records_in_memory import show

    from desflow import InMemoryEgress, SimulationContext

    sink = InMemoryEgress()
    app = SimulationContext.from_yaml("keep_records_in_memory.yaml")
    app.add_egress(sink)

    if __name__ == "__main__":
        app.run()  # until 120, from the blueprint
        show(sink)
    ```

=== "Builder"

    The builder adds it as any other sink, `app.add_egress(sink)`, and reads `sink.table()` after `app.run()`.

=== "Low-level"

    The low-level API passes the sink to `env.setup_egress`, in its list of sinks, and reads `sink.table()` after `env.teardown()`, which hands the sink the last records.

`sink.table()` gives the events as a `pyarrow` table. `sink.tables()` gives all: `events`, `telemetry`, and `labels` or `trace` for a sink that gets these.

The records of the whole run are in memory, so for a long run write files instead. The next run starts with empty tables. [Keep Records in Memory](../../how-to/storage-and-tables/keep-records-in-memory.md) turns them into pandas.
