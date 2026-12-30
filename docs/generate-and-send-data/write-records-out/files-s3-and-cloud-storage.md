# Files, S3 and Cloud Storage

The Parquet sink and the JSON Lines sink write to your disk, to Amazon S3, to Google Cloud Storage or to Azure, and only one setting changes. This page writes an hour of orders to a store that you pick, and reads the files back as one table.

---

## Before You Start

- [Choose a Sink (Egress)](choose-a-sink.md) explains what a sink is, and what all sinks can do.
- Install the extra: `pip install "desflow[parquet]"`.
- For a cloud, create the bucket first. Your own disk needs nothing.

---

## Steps

### Choose the Store

This sink writes Parquet files to a bucket of Amazon S3. Without `filesystem`, it writes to your disk:

=== "YAML"

    ```yaml title="docs/snippets/full/cloud-storage/s3.yaml:sink"
    - type: Parquet
      config:
        # The bucket, then the folder and the start of the file names
        default_path: my-bucket/shop/events.parquet
        filesystem: {type: s3, region: us-east-1}
    ```

=== "Builder"

    ```python title="docs/snippets/full/cloud-storage/s3.py:sink"
    app.add_egress(
        ParquetStorageEgress(
            # The bucket, then the folder and the start of the file names
            default_path="my-bucket/shop/events.parquet",
            filesystem=fs.S3FileSystem(region="us-east-1"),
        )
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/full/cloud-storage/s3_low_level.py:sink"
    env.setup_egress(
        [
            ParquetStorageEgress(
                # The bucket, then the folder and the start of the file names
                default_path="my-bucket/shop/events.parquet",
                filesystem=fs.S3FileSystem(region="us-east-1"),
            )
        ]
    )
    ```

Each store has a `type` and settings of its own:

| `type` | PyArrow class | Credentials |
|---|---|---|
| `local` (the default) | `LocalFileSystem` | none |
| `s3` | `S3FileSystem` | `access_key` and `secret_key`; without them, the variables `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`, the files in `~/.aws`, or the role of the machine |
| `gcs` | `GcsFileSystem` | `anonymous: true`; or `access_token` with `credential_token_expiration`; without them, what `gcloud auth application-default login` has saved |
| `azure` | `AzureFileSystem` | `account_name`, always; with it `account_key`, or `sas_token` (pyarrow 20.0.0 or later), or `client_id`, `client_secret` and `tenant_id` (pyarrow 21.0.0 or later); with `account_name` alone, Azure's default credentials |

- An `endpoint_override` with `http://` or `https://` sets the `scheme` too, for `s3` and `gcs`. For an emulator of Azure, use `blob_storage_authority` and `blob_storage_scheme`.
- On Windows, `azure` needs pyarrow 24.0.0 or later from PyPI.

### Write the Files

The example of this page takes the store from two variables, so that the same file runs on your disk and in a cloud. `STORAGE` is `local`, `s3`, `gcs` or `azure`, and `STORAGE_BUCKET` is the bucket, the container or, on your disk, the folder.

The shop runs for an hour of simulated time, which takes a few seconds. Both sinks get the same store, and each writes into a folder of its own, so that a reader finds only one format there:

=== "YAML"

    ```yaml title="docs/snippets/yaml/cloud_storage.yaml:egress"
    egress:
      # Every event as Parquet and as JSON Lines, in two folders of the bucket
      - type: Parquet
        config:
          default_path: ${STORAGE_BUCKET:-output}/parquet/events.parquet
          filesystem: !include cloud_storage_stores/${STORAGE:-local}.yaml
      - type: Jsonl
        config:
          default_path: ${STORAGE_BUCKET:-output}/jsonl/events.jsonl
          filesystem: !include cloud_storage_stores/${STORAGE:-local}.yaml
    ```

    `!include cloud_storage_stores/${STORAGE:-local}.yaml` puts one of four small files in place: `local.yaml`, `s3.yaml`, `gcs.yaml` or `azure.yaml`. They are in [Full Files](#full-files).

    ```yaml title="docs/snippets/yaml/cloud_storage_stores/s3.yaml"
    # Amazon S3, with the standard AWS settings: environment variables, ~/.aws or a role
    type: s3

    region: ${AWS_REGION:-us-east-1}
    ```

=== "Builder"

    The four stores and the two sinks are in `cloud_storage_stores.py`:

    ```python title="docs/snippets/guides/cloud_storage_stores.py:stores"
    import os

    # One filesystem mapping for each store; desflow builds it into a PyArrow filesystem
    STORES: dict[str, dict] = {
        # The local disk, for a first run
        "local": {"type": "local"},
        # Amazon S3, with the standard AWS settings: environment variables, ~/.aws or a role
        "s3": {"type": "s3", "region": os.getenv("AWS_REGION", "us-east-1")},
        # Google Cloud Storage, with Google's default credentials
        "gcs": {"type": "gcs"},
        # Azure Blob Storage, with Azure's default credentials for the storage account
        "azure": {"type": "azure", "account_name": os.getenv("AZURE_STORAGE_ACCOUNT")},
    }

    filesystem = STORES[os.getenv("STORAGE", "local")]
    bucket = os.getenv("STORAGE_BUCKET", "output")
    ```

    ```python title="docs/snippets/guides/cloud_storage_stores.py:sinks"
    from desflow import JsonlStorageEgress, ParquetStorageEgress


    def storage_sinks(filesystem: dict, bucket: str) -> list:
        """Every event as Parquet and as JSON Lines, in two folders of the bucket."""
        return [
            ParquetStorageEgress(
                default_path=f"{bucket}/parquet/events.parquet", filesystem=filesystem
            ),
            JsonlStorageEgress(
                default_path=f"{bucket}/jsonl/events.jsonl", filesystem=filesystem
            ),
        ]


    sinks = storage_sinks(filesystem, bucket)
    ```

    The shop uses the sinks:

    ```python title="docs/snippets/guides/cloud_storage.py:shop"
    import logging

    from cloud_storage_stores import sinks

    from desflow import SimulationContext


    def build_shop(sinks: list) -> SimulationContext:
        """The shop, writing to the sinks given, as fast as the machine allows."""
        app = (
            SimulationContext(sim_id="Shop", factor=0.0, random_seed=42)
            .add_resource("packers", current_cap=1, max_cap=1)
            .add_service("packing", dist="constant", value=1.5)
            .add_arrival("orders", dist="exponential", rate=0.5)
        )
        for sink in sinks:
            app.add_egress(sink)

        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id: int, entity):
            # The finished event is the order record
            return {"order_id": task_id, "amount": 19.99}

        @app.arrival_loop("orders")
        def orders(context: SimulationContext):
            while True:
                order = yield context.wait_for_arrival("orders")
                context.spawn(pack_order(context.next_instance("pack_order"), entity=order))

        return app


    app = build_shop(sinks)

    if __name__ == "__main__":
        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )
        app.run(until="1 hour")
    ```

=== "Low-level"

    `shop` takes the sinks as an argument, and the script passes it `sinks` from `cloud_storage_stores.py`:

    ```python title="docs/snippets/guides/cloud_storage_low_level.py:shop"
    def pack_order(env, packers, sampler, key, task_id):
        path_id = "Shop.service.packing"
        env.publish_event(
            key,
            {
                "path_id": path_id,
                "sim_id": "Shop",
                "service": "packing",
                "status": "queued",
            },
            "pack_order",
            task_id,
        )
        with packers.request() as unit:
            yield unit
            env.publish_event(
                key,
                {
                    "path_id": path_id,
                    "sim_id": "Shop",
                    "service": "packing",
                    "status": "started",
                },
                "pack_order",
                task_id,
            )
            yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
            # The finished event is the order record
            order = {"order_id": task_id, "amount": 19.99}
            env.publish_event(key, order, "pack_order", task_id)


    def orders(env, packers, sampler):
        gap = env.registry.get_config("Shop.arrival.orders")
        for number in itertools.count(1):
            yield env.timeout(sampler.sample(gap))
            env.process(pack_order(env, packers, sampler, f"orders-{number}", number - 1))


    def shop(sinks: list, factor: float = 0.0) -> DynamicRealtimeEnvironment:
        """The shop, writing to the sinks given, as fast as the machine allows."""
        env = DynamicRealtimeEnvironment(factor=factor)
        env.registry.register_sim_parameter(PARAMS)
        env.setup_egress(sinks)
        packers = DynamicResource(env, "Shop", "packers")
        env.process(orders(env, packers, Sampler(seed=42)))
        return env
    ```

Each group of records becomes one file. `default_path` is only the beginning of its name: `output/events.parquet` gives `output/events_1a2b3c4d.parquet` and so on.

### Use a Service Like S3

SeaweedFS and MinIO have the S3 API, so they take the type `s3` with their own address in `endpoint_override`. The second sink here writes to SeaweedFS:

=== "YAML"

    ```yaml title="docs/snippets/full/cloud-storage/seaweedfs.yaml:storage-egress"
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

    ```python title="docs/snippets/full/cloud-storage/seaweedfs.py:storage-egress"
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

    ```python title="docs/snippets/full/cloud-storage/seaweedfs_low_level.py:storage-egress"
    # JSON Lines files on S3-compatible storage, here SeaweedFS from odctl
    seaweedfs = fs.S3FileSystem(
        access_key="user",
        secret_key="password",
        endpoint_override="127.0.0.1:8333",
        scheme="http",
    )
    files = "warehouse/events.jsonl"
    env.setup_egress(
        [
            # Parquet files on the local disk, output/events_<8 hex digits>.parquet
            ParquetStorageEgress(default_path="output/events.parquet"),
            JsonlStorageEgress(default_path=files, filesystem=seaweedfs),
        ]
    )
    ```

### Row Format

An event is one row, and the fields of its payload are columns. Telemetry is left out, because a number and a mapping cannot share the column `value`. If you want both, send them to different files with a `path_router`.

- `queued` and `started` events have `path_id` and `status`. In the row of a finished event these are empty, unless your payload has them.
- A new field in a later group is a new column in the later files.
- **In Parquet files, a mapping keeps the fields that it had in the first group.** Fields that first appear later are lost, so give all of them from the start. JSON Lines files keep them.
- A group that cannot be written is logged as an error, and the next one is tried.

### Write a File for Each Day

Data is often queried by day. With the name of the file in the payload as `__path__`, made from the simulated time, each day gets its own files. This shop packs an order every hour for two days:

=== "YAML"

    ```yaml title="docs/snippets/yaml/cloud_storage_daily.yaml:payload"
    payload:
      order_id: {gen: sequence}
      amount: 19.99
      # The file of the order: the day it was packed, in the simulated calendar
      __path__:
        gen: format_time
        format: "${STORAGE_BUCKET:-output}/daily/%Y-%m-%d.jsonl"
    ```

    The same file gives the sink a `default_path` and `!include`s the store, as the first shop does.

=== "Builder"

    ```python title="docs/snippets/guides/cloud_storage_daily.py:shop"
    import logging
    from datetime import datetime, timezone

    from cloud_storage_stores import bucket, filesystem

    from desflow import JsonlStorageEgress, SimulationContext
    from desflow.values import Template


    def build_shop() -> SimulationContext:
        """The shop, writing each order to the file of its day."""
        app = SimulationContext(
            sim_id="Shop",
            factor=0.0,
            random_seed=42,
            timezone="UTC",
            logical_start_time=datetime(2026, 1, 1, tzinfo=timezone.utc),
        )
        app.add_arrival("orders", dist="constant", value=3600, spawn="pack_order")
        app.add_egress(
            # The file of a record with no __path__
            JsonlStorageEgress(
                default_path=f"{bucket}/daily/other.jsonl", filesystem=filesystem
            )
        )
        order = Template(
            {
                "order_id": {"gen": "sequence"},
                "amount": 19.99,
                # The file of the order: the day it was packed, in the simulated calendar
                "__path__": {
                    "gen": "format_time",
                    "format": f"{bucket}/daily/%Y-%m-%d.jsonl",
                },
            },
            name="tasks.pack_order",
        )

        @app.task(name="pack_order")
        def pack_order(task_id):
            return order

        return app


    app = build_shop()

    if __name__ == "__main__":
        logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
        app.run(until="2 days")
    ```

=== "Low-level"

    ```python title="docs/snippets/guides/cloud_storage_daily_low_level.py:shop"
    import itertools
    import logging
    from datetime import datetime, timedelta, timezone

    from cloud_storage_stores import bucket, filesystem

    from desflow import DynamicRealtimeEnvironment, JsonlStorageEgress

    START = datetime(2026, 1, 1, tzinfo=timezone.utc)


    def orders(env):
        for number in itertools.count():
            yield env.timeout(3600)
            # The file of the order: the day it was packed, in the simulated calendar
            day = env.start_datetime + timedelta(seconds=env.now)
            order = {
                "order_id": number,
                "amount": 19.99,
                "__path__": day.strftime(f"{bucket}/daily/%Y-%m-%d.jsonl"),
            }
            env.publish_event(f"orders-{number + 1}", order, "pack_order", number)


    def shop() -> DynamicRealtimeEnvironment:
        """The shop, writing each order to the file of its day."""
        env = DynamicRealtimeEnvironment(
            factor=0.0, logical_start_time=START, timezone="UTC"
        )
        env.setup_egress(
            # The file of a record with no __path__
            [
                JsonlStorageEgress(
                    default_path=f"{bucket}/daily/other.jsonl", filesystem=filesystem
                )
            ]
        )
        env.process(orders(env))
        return env


    if __name__ == "__main__":
        logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
        env = shop()
        try:
            env.run(until=2 * 24 * 3600)
        finally:
            env.teardown()
    ```

The orders of 1 January go to `output/daily/2026-01-01_<id>.jsonl`. The sink adds the id, because each group of records is a new file. A record without a `__path__` goes to `default_path`. If there is none, it is skipped, and a warning says how many were. In Python, a `path_router` function can choose the file instead, and it takes precedence over `__path__`.

### Read the Files

`read_events` reads all files of a folder as one table:

```python title="docs/snippets/guides/cloud_storage_stores.py:read"
def read_events(store, folder: str, format: str = "parquet"):
    """Every file a sink wrote under `folder`, as one table.

    `store` is a PyArrow filesystem, such as pyarrow.fs.S3FileSystem(region="us-east-1").
    """
    import pyarrow.dataset as ds

    # format="json" reads the files of the JSON Lines sink
    return ds.dataset(folder, format=format, filesystem=store).to_table()
```

**Clear the folder before you run again**, or use a new one. A second run adds its files to the first, and you count both.

---

## Check the Result

Run `desflow run cloud_storage.yaml`, `python cloud_storage.py` or `python cloud_storage_low_level.py`. The files are in the folder `output`. To write to S3 instead:

```bash
STORAGE=s3 STORAGE_BUCKET=my-bucket python cloud_storage.py
```

To count the rows, run the file with the stores, with the same variables:

```python title="docs/snippets/guides/cloud_storage_stores.py:check"
if __name__ == "__main__":
    from pyarrow import fs

    # The PyArrow class of the store takes the keys of its mapping. It is looked up
    # by name, because some pyarrow builds lack the classes of the other clouds.
    classes = {
        "local": "LocalFileSystem",
        "s3": "S3FileSystem",
        "gcs": "GcsFileSystem",
        "azure": "AzureFileSystem",
    }
    options = {
        key: value for key, value in filesystem.items() if key != "type" and value
    }
    store = getattr(fs, classes[filesystem["type"]])(**options)
    for folder, format in (("parquet", "parquet"), ("jsonl", "json")):
        events = read_events(store, f"{bucket}/{folder}", format)
        print(f"{folder}: {events.num_rows} rows")
```

```bash
python cloud_storage_stores.py
```

```text
parquet: 5465 rows
jsonl: 5465 rows
```

Both folders have the same number of rows, because both sinks got the same records.

For the files by day, run `desflow run cloud_storage_daily.yaml`, `python cloud_storage_daily.py` or `python cloud_storage_daily_low_level.py`. It writes 47 orders, 23 on 1 January and 24 on 2 January. The order packed at midnight belongs to the new day.

---

## Full Files

The Builder and Low-level forms use the store and the sinks of `cloud_storage_stores.py`, which builds no shop. The YAML form uses the folder `cloud_storage_stores` instead. Keep the files of the form you run in one folder.

??? example "Full files"

    ```python title="docs/snippets/guides/cloud_storage_stores.py"
    """The stores, sinks and reader of the cloud storage page.

    The builder and low-level forms of the shop import the store and the sinks from this file:
    cloud_storage.py and cloud_storage_low_level.py, and the daily shops. cloud_storage.yaml
    reads the same mappings from the folder cloud_storage_stores. It builds no simulation.
    STORAGE picks the store: local (the default), s3, gcs or azure. STORAGE_BUCKET names the
    bucket or container, or the folder on the local disk, with the credentials of that cloud
    set up as the page describes.
    """

    # Each section carries its own imports, as the page shows it.
    # ruff: noqa: E402

    import os

    # One filesystem mapping for each store; desflow builds it into a PyArrow filesystem
    STORES: dict[str, dict] = {
        # The local disk, for a first run
        "local": {"type": "local"},
        # Amazon S3, with the standard AWS settings: environment variables, ~/.aws or a role
        "s3": {"type": "s3", "region": os.getenv("AWS_REGION", "us-east-1")},
        # Google Cloud Storage, with Google's default credentials
        "gcs": {"type": "gcs"},
        # Azure Blob Storage, with Azure's default credentials for the storage account
        "azure": {"type": "azure", "account_name": os.getenv("AZURE_STORAGE_ACCOUNT")},
    }

    filesystem = STORES[os.getenv("STORAGE", "local")]
    bucket = os.getenv("STORAGE_BUCKET", "output")


    from desflow import JsonlStorageEgress, ParquetStorageEgress


    def storage_sinks(filesystem: dict, bucket: str) -> list:
        """Every event as Parquet and as JSON Lines, in two folders of the bucket."""
        return [
            ParquetStorageEgress(
                default_path=f"{bucket}/parquet/events.parquet", filesystem=filesystem
            ),
            JsonlStorageEgress(
                default_path=f"{bucket}/jsonl/events.jsonl", filesystem=filesystem
            ),
        ]


    sinks = storage_sinks(filesystem, bucket)


    def read_events(store, folder: str, format: str = "parquet"):
        """Every file a sink wrote under `folder`, as one table.

        `store` is a PyArrow filesystem, such as pyarrow.fs.S3FileSystem(region="us-east-1").
        """
        import pyarrow.dataset as ds

        # format="json" reads the files of the JSON Lines sink
        return ds.dataset(folder, format=format, filesystem=store).to_table()


    if __name__ == "__main__":
        from pyarrow import fs

        # The PyArrow class of the store takes the keys of its mapping. It is looked up
        # by name, because some pyarrow builds lack the classes of the other clouds.
        classes = {
            "local": "LocalFileSystem",
            "s3": "S3FileSystem",
            "gcs": "GcsFileSystem",
            "azure": "AzureFileSystem",
        }
        options = {
            key: value for key, value in filesystem.items() if key != "type" and value
        }
        store = getattr(fs, classes[filesystem["type"]])(**options)
        for folder, format in (("parquet", "parquet"), ("jsonl", "json")):
            events = read_events(store, f"{bucket}/{folder}", format)
            print(f"{folder}: {events.num_rows} rows")
    ```

    === "YAML"

        ```yaml title="docs/snippets/yaml/cloud_storage.yaml"
        # The cloud storage guide: the shop writes an hour of orders as Parquet and
        # JSON Lines files, as fast as the machine allows. STORAGE picks the store (local, the
        # default, s3, gcs or azure) and STORAGE_BUCKET the bucket, container or local folder.
        # Needs the folder cloud_storage_stores beside it. Run it with:
        # desflow run cloud_storage.yaml
        simulation: {sim_id: Shop, factor: 0.0, random_seed: 42}

        resources:
          packers: {current_cap: 1, max_cap: 1}

        services:
          packing: {dist: constant, value: 1.5}

        arrivals:
          orders: {dist: exponential, rate: 0.5, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            # The finished event is the order record
            payload:
              order_id: {gen: sequence}
              amount: 19.99

        egress:
          # Every event as Parquet and as JSON Lines, in two folders of the bucket
          - type: Parquet
            config:
              default_path: ${STORAGE_BUCKET:-output}/parquet/events.parquet
              filesystem: !include cloud_storage_stores/${STORAGE:-local}.yaml
          - type: Jsonl
            config:
              default_path: ${STORAGE_BUCKET:-output}/jsonl/events.jsonl
              filesystem: !include cloud_storage_stores/${STORAGE:-local}.yaml

        run: {until: 1 hour}
        ```


        ```yaml title="docs/snippets/yaml/cloud_storage_stores/local.yaml"
        # The local disk, for a first run
        type: local
        ```

        ```yaml title="docs/snippets/yaml/cloud_storage_stores/s3.yaml"
        # Amazon S3, with the standard AWS settings: environment variables, ~/.aws or a role
        type: s3

        region: ${AWS_REGION:-us-east-1}
        ```

        ```yaml title="docs/snippets/yaml/cloud_storage_stores/gcs.yaml"
        # Google Cloud Storage, with Google's default credentials
        type: gcs
        ```

        ```yaml title="docs/snippets/yaml/cloud_storage_stores/azure.yaml"
        # Azure Blob Storage, with Azure's default credentials for the storage account
        type: azure

        account_name: ${AZURE_STORAGE_ACCOUNT}
        ```

        ```yaml title="docs/snippets/yaml/cloud_storage_daily.yaml"
        # The cloud storage guide, "Write a File for Each Day": two days of orders,
        # each day in a file of its own. STORAGE picks the store and STORAGE_BUCKET the bucket,
        # as in cloud_storage.yaml. Needs the folder cloud_storage_stores beside it. Run it
        # with: desflow run cloud_storage_daily.yaml
        simulation:
          sim_id: Shop
          factor: 0.0
          random_seed: 42
          timezone: UTC
          logical_start_time: "2026-01-01T00:00:00+00:00"

        arrivals:
          orders: {dist: constant, value: 3600, spawn: pack_order}

        tasks:
          pack_order:
            payload:
              order_id: {gen: sequence}
              amount: 19.99
              # The file of the order: the day it was packed, in the simulated calendar
              __path__:
                gen: format_time
                format: "${STORAGE_BUCKET:-output}/daily/%Y-%m-%d.jsonl"

        egress:
          - type: Jsonl
            config:
              # The file of a record with no __path__
              default_path: ${STORAGE_BUCKET:-output}/daily/other.jsonl
              filesystem: !include cloud_storage_stores/${STORAGE:-local}.yaml

        run: {until: 2 days}
        ```

    === "Builder"

        ```python title="docs/snippets/guides/cloud_storage.py"
        """The shop of the cloud storage page, built with the builder API.

        The shop writes an hour of orders as Parquet and JSON Lines files, as fast as the machine
        allows. Run it with `STORAGE=s3 STORAGE_BUCKET=my-bucket python cloud_storage.py`, with the
        credentials of that cloud set up as the page describes. cloud_storage.yaml and
        cloud_storage_low_level.py are the same shop in YAML and the low-level API. All three
        import the store and the sinks of cloud_storage_stores.py, which must be beside them.
        """

        # ruff: noqa: E402

        import logging

        from cloud_storage_stores import sinks

        from desflow import SimulationContext


        def build_shop(sinks: list) -> SimulationContext:
            """The shop, writing to the sinks given, as fast as the machine allows."""
            app = (
                SimulationContext(sim_id="Shop", factor=0.0, random_seed=42)
                .add_resource("packers", current_cap=1, max_cap=1)
                .add_service("packing", dist="constant", value=1.5)
                .add_arrival("orders", dist="exponential", rate=0.5)
            )
            for sink in sinks:
                app.add_egress(sink)

            @app.task(service_id="packing", resource_id="packers")
            def pack_order(task_id: int, entity):
                # The finished event is the order record
                return {"order_id": task_id, "amount": 19.99}

            @app.arrival_loop("orders")
            def orders(context: SimulationContext):
                while True:
                    order = yield context.wait_for_arrival("orders")
                    context.spawn(pack_order(context.next_instance("pack_order"), entity=order))

            return app


        app = build_shop(sinks)

        if __name__ == "__main__":
            logging.basicConfig(
                level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
            )
            app.run(until="1 hour")
        ```

        ```python title="docs/snippets/guides/cloud_storage_daily.py"
        """The "Write a File for Each Day" step of the cloud storage page, built with the
        builder API.

        The shop packs an order every hour for two days, and each order goes to the file of its
        day. STORAGE and STORAGE_BUCKET pick the store as in cloud_storage.py. Needs
        cloud_storage_stores.py beside it. Run it with `python cloud_storage_daily.py`.
        """

        import logging
        from datetime import datetime, timezone

        from cloud_storage_stores import bucket, filesystem

        from desflow import JsonlStorageEgress, SimulationContext
        from desflow.values import Template


        def build_shop() -> SimulationContext:
            """The shop, writing each order to the file of its day."""
            app = SimulationContext(
                sim_id="Shop",
                factor=0.0,
                random_seed=42,
                timezone="UTC",
                logical_start_time=datetime(2026, 1, 1, tzinfo=timezone.utc),
            )
            app.add_arrival("orders", dist="constant", value=3600, spawn="pack_order")
            app.add_egress(
                # The file of a record with no __path__
                JsonlStorageEgress(
                    default_path=f"{bucket}/daily/other.jsonl", filesystem=filesystem
                )
            )
            order = Template(
                {
                    "order_id": {"gen": "sequence"},
                    "amount": 19.99,
                    # The file of the order: the day it was packed, in the simulated calendar
                    "__path__": {
                        "gen": "format_time",
                        "format": f"{bucket}/daily/%Y-%m-%d.jsonl",
                    },
                },
                name="tasks.pack_order",
            )

            @app.task(name="pack_order")
            def pack_order(task_id):
                return order

            return app


        app = build_shop()

        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            app.run(until="2 days")
        ```

    === "Low-level"

        ```python title="docs/snippets/guides/cloud_storage_low_level.py"
        """The cloud storage guide, low-level API: the shop writes an hour of orders as
        Parquet and JSON Lines files, as fast as the machine allows.

        The store and the sinks are those of cloud_storage_stores.py, which must be beside this script.
        STORAGE picks the store (local, the default, s3, gcs or azure) and STORAGE_BUCKET the
        bucket, container or local folder. Run it with `python cloud_storage_low_level.py`.
        """

        import itertools
        import logging

        from cloud_storage_stores import sinks

        from desflow import (
            CapacityConfig,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            Sampler,
            SimParameter,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
            service={"packing": DistributionConfig(dist="constant", value=1.5)},
            resources={"packers": CapacityConfig(current_cap=1, max_cap=1)},
        )


        def pack_order(env, packers, sampler, key, task_id):
            path_id = "Shop.service.packing"
            env.publish_event(
                key,
                {
                    "path_id": path_id,
                    "sim_id": "Shop",
                    "service": "packing",
                    "status": "queued",
                },
                "pack_order",
                task_id,
            )
            with packers.request() as unit:
                yield unit
                env.publish_event(
                    key,
                    {
                        "path_id": path_id,
                        "sim_id": "Shop",
                        "service": "packing",
                        "status": "started",
                    },
                    "pack_order",
                    task_id,
                )
                yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
                # The finished event is the order record
                order = {"order_id": task_id, "amount": 19.99}
                env.publish_event(key, order, "pack_order", task_id)


        def orders(env, packers, sampler):
            gap = env.registry.get_config("Shop.arrival.orders")
            for number in itertools.count(1):
                yield env.timeout(sampler.sample(gap))
                env.process(pack_order(env, packers, sampler, f"orders-{number}", number - 1))


        def shop(sinks: list, factor: float = 0.0) -> DynamicRealtimeEnvironment:
            """The shop, writing to the sinks given, as fast as the machine allows."""
            env = DynamicRealtimeEnvironment(factor=factor)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress(sinks)
            packers = DynamicResource(env, "Shop", "packers")
            env.process(orders(env, packers, Sampler(seed=42)))
            return env


        if __name__ == "__main__":
            logging.basicConfig(
                level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
            )
            env = shop(sinks)  # Parquet and JSON Lines files in the store STORAGE names
            try:
                env.run(until=3600)
            finally:
                env.teardown()
        ```

        ```python title="docs/snippets/guides/cloud_storage_daily_low_level.py"
        """The "Write a File for Each Day" step of the cloud storage page, low-level API.

        The shop packs an order every hour for two days, and each order goes to the file of its
        day. The path is built from the start time of the environment plus the simulation time,
        as the blueprint's `format_time` builds it. Needs cloud_storage_stores.py beside it. Run
        it with `python cloud_storage_daily_low_level.py`.
        """

        import itertools
        import logging
        from datetime import datetime, timedelta, timezone

        from cloud_storage_stores import bucket, filesystem

        from desflow import DynamicRealtimeEnvironment, JsonlStorageEgress

        START = datetime(2026, 1, 1, tzinfo=timezone.utc)


        def orders(env):
            for number in itertools.count():
                yield env.timeout(3600)
                # The file of the order: the day it was packed, in the simulated calendar
                day = env.start_datetime + timedelta(seconds=env.now)
                order = {
                    "order_id": number,
                    "amount": 19.99,
                    "__path__": day.strftime(f"{bucket}/daily/%Y-%m-%d.jsonl"),
                }
                env.publish_event(f"orders-{number + 1}", order, "pack_order", number)


        def shop() -> DynamicRealtimeEnvironment:
            """The shop, writing each order to the file of its day."""
            env = DynamicRealtimeEnvironment(
                factor=0.0, logical_start_time=START, timezone="UTC"
            )
            env.setup_egress(
                # The file of a record with no __path__
                [
                    JsonlStorageEgress(
                        default_path=f"{bucket}/daily/other.jsonl", filesystem=filesystem
                    )
                ]
            )
            env.process(orders(env))
            return env


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            env = shop()
            try:
                env.run(until=2 * 24 * 3600)
            finally:
                env.teardown()
        ```

??? example "Use a Service Like S3"

    === "YAML"

        ```yaml title="docs/snippets/full/cloud-storage/seaweedfs.yaml"
        # Orders to Parquet files on the local disk and to JSON Lines files on SeaweedFS.
        # Needs SeaweedFS: odctl up storage. Run it with: desflow run seaweedfs.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        arrivals:
          orders: {dist: exponential, rate: 0.5, spawn: take_order}

        tasks:
          take_order:
            payload: {event_type: order_taken}

        egress:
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

        run: {until: 10 min}
        ```

    === "Builder"

        ```python title="docs/snippets/full/cloud-storage/seaweedfs.py"
        """Orders to Parquet files on the local disk and to JSON Lines files on SeaweedFS.

        Needs SeaweedFS: odctl up storage. Run it with: python seaweedfs.py
        """

        from pyarrow import fs

        from desflow import JsonlStorageEgress, ParquetStorageEgress, SimulationContext

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_arrival("orders", dist="exponential", rate=0.5, spawn="take_order")


        @app.task()
        def take_order(task_id):
            return {"event_type": "order_taken"}


        if __name__ == "__main__":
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
            app.run(until="10 min")
        ```

    === "Low-level"

        ```python title="docs/snippets/full/cloud-storage/seaweedfs_low_level.py"
        """Orders to Parquet files on the local disk and to JSON Lines files on SeaweedFS.

        Needs SeaweedFS: odctl up storage. Run it with: python seaweedfs_low_level.py
        """

        import itertools

        from pyarrow import fs

        from desflow import (
            DistributionConfig,
            DynamicRealtimeEnvironment,
            JsonlStorageEgress,
            ParquetStorageEgress,
            Sampler,
        )


        def orders(env, sampler):
            gap = DistributionConfig(dist="exponential", rate=0.5)
            for number in itertools.count(1):
                yield env.timeout(sampler.sample(gap))
                value = {"event_type": "order_taken"}
                env.publish_event(f"orders-{number}", value, task="take_order")


        if __name__ == "__main__":
            env = DynamicRealtimeEnvironment(factor=0)
            # JSON Lines files on S3-compatible storage, here SeaweedFS from odctl
            seaweedfs = fs.S3FileSystem(
                access_key="user",
                secret_key="password",
                endpoint_override="127.0.0.1:8333",
                scheme="http",
            )
            files = "warehouse/events.jsonl"
            env.setup_egress(
                [
                    # Parquet files on the local disk, output/events_<8 hex digits>.parquet
                    ParquetStorageEgress(default_path="output/events.parquet"),
                    JsonlStorageEgress(default_path=files, filesystem=seaweedfs),
                ]
            )
            env.process(orders(env, Sampler(seed=42)))
            try:
                env.run(until=600)
            finally:
                env.teardown()
        ```

??? example "Choose the Store"

    === "YAML"

        ```yaml title="docs/snippets/full/cloud-storage/s3.yaml"
        # Orders to Parquet files in a bucket of Amazon S3.
        # Needs a bucket and the standard AWS credentials. Run it with: desflow run s3.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        arrivals:
          orders: {dist: exponential, rate: 0.5, spawn: take_order}

        tasks:
          take_order:
            payload: {event_type: order_taken}

        egress:
          - type: Parquet
            config:
              # The bucket, then the folder and the start of the file names
              default_path: my-bucket/shop/events.parquet
              filesystem: {type: s3, region: us-east-1}

        run: {until: 10 min}
        ```

    === "Builder"

        ```python title="docs/snippets/full/cloud-storage/s3.py"
        """Orders to Parquet files in a bucket of Amazon S3.

        Needs a bucket and the standard AWS credentials. Run it with: python s3.py
        """

        from pyarrow import fs

        from desflow import ParquetStorageEgress, SimulationContext

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_arrival("orders", dist="exponential", rate=0.5, spawn="take_order")


        @app.task()
        def take_order(task_id):
            return {"event_type": "order_taken"}


        if __name__ == "__main__":
            app.add_egress(
                ParquetStorageEgress(
                    # The bucket, then the folder and the start of the file names
                    default_path="my-bucket/shop/events.parquet",
                    filesystem=fs.S3FileSystem(region="us-east-1"),
                )
            )
            app.run(until="10 min")
        ```

    === "Low-level"

        ```python title="docs/snippets/full/cloud-storage/s3_low_level.py"
        """Orders to Parquet files in a bucket of Amazon S3.

        Needs a bucket and the standard AWS credentials. Run it with: python s3_low_level.py
        """

        import itertools

        from pyarrow import fs

        from desflow import (
            DistributionConfig,
            DynamicRealtimeEnvironment,
            ParquetStorageEgress,
            Sampler,
        )


        def orders(env, sampler):
            gap = DistributionConfig(dist="exponential", rate=0.5)
            for number in itertools.count(1):
                yield env.timeout(sampler.sample(gap))
                value = {"event_type": "order_taken"}
                env.publish_event(f"orders-{number}", value, task="take_order")


        if __name__ == "__main__":
            env = DynamicRealtimeEnvironment(factor=0)
            env.setup_egress(
                [
                    ParquetStorageEgress(
                        # The bucket, then the folder and the start of the file names
                        default_path="my-bucket/shop/events.parquet",
                        filesystem=fs.S3FileSystem(region="us-east-1"),
                    )
                ]
            )
            env.process(orders(env, Sampler(seed=42)))
            try:
                env.run(until=600)
            finally:
                env.teardown()
        ```
