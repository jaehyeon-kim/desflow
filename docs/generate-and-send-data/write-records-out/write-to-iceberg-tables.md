# Write to Iceberg Tables

An Apache Iceberg table tracks which files belong to it and makes each write visible as one commit, and Spark, Trino and DuckDB can query it. This page writes an hour of orders to the table `shop.events` and reads it back.

---

## Before You Start

- [Choose a Sink (Egress)](choose-a-sink.md) explains what a sink is, and what all sinks can do.
- Install the extra: `pip install "desflow[iceberg]"`.

---

## Steps

### Choose the Catalog

A catalog is the list of the tables and where their files are. A sink names its catalog and the table. This one keeps both on your disk, in the folder `iceberg`, which must exist:

=== "YAML"

    ```yaml title="docs/snippets/full/iceberg-tables/one_table.yaml:sink"
    - type: Iceberg
      config:
        default_table: shop.events
        catalog:
          name: local
          type: sql
          uri: sqlite:///iceberg/catalog.db
          warehouse: iceberg/warehouse
    ```

=== "Builder"

    ```python title="docs/snippets/full/iceberg-tables/one_table.py:sink"
    app.add_egress(
        IcebergStorageEgress(
            default_table="shop.events",
            catalog={
                "name": "local",
                "type": "sql",
                "uri": "sqlite:///iceberg/catalog.db",
                "warehouse": "iceberg/warehouse",
            },
        )
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/full/iceberg-tables/one_table_low_level.py:sink"
    env.setup_egress(
        [
            IcebergStorageEgress(
                default_table="shop.events",
                catalog={
                    "name": "local",
                    "type": "sql",
                    "uri": "sqlite:///iceberg/catalog.db",
                    "warehouse": "iceberg/warehouse",
                },
            )
        ]
    )
    ```

The example of this page takes the catalog from a variable, so that the same file runs with each of four. Set `ICEBERG_CATALOG` to the one that you want:

| `ICEBERG_CATALOG` | Catalog | Needs |
|---|---|---|
| `sqlite`, the default | a file on your disk | nothing |
| `rest` | a catalog server | `odctl up catalog` |
| `postgres` | a PostgreSQL database | `odctl up postgres` |
| `glue` | AWS Glue | AWS credentials, and an S3 folder in `ICEBERG_WAREHOUSE` |

The settings go to PyIceberg as they are, and [its documentation](https://py.iceberg.apache.org/configuration/) lists them all. For Glue, the credentials come from the usual places of AWS: the variables, the files in `~/.aws` or the role of the machine.

### Write the Table

The sink makes the table when the first records arrive, with a column for each field. Every group of records is one commit, and many small commits make a table slow. So give the sink a large `batch_size`. Here the whole hour is one commit:

=== "YAML"

    ```yaml title="docs/snippets/yaml/iceberg_tables.yaml:egress"
    egress:
      # Every event as a row of shop.events, which the sink creates from the first batch
      - type: Iceberg
        config:
          default_table: shop.events
          catalog: !include iceberg_tables_catalogs/${ICEBERG_CATALOG:-sqlite}.yaml
        # One commit per flush, so the sink gets a large batch of its own
        batch_size: 200000
    ```

    `!include iceberg_tables_catalogs/${ICEBERG_CATALOG:-sqlite}.yaml` puts one of four small files in place: `sqlite.yaml`, `rest.yaml`, `postgres.yaml` or `glue.yaml`. For SQLite, run `mkdir iceberg` first, because it does not create the folder of its database.

    ```yaml title="docs/snippets/yaml/iceberg_tables_catalogs/sqlite.yaml"
    # A SQL catalog on SQLite, with no service, for a first run. The folder iceberg must
    # exist
    name: sqlite

    type: sql

    uri: sqlite:///iceberg/catalog.db

    warehouse: iceberg/warehouse
    ```

=== "Builder"

    The four catalogs and the sink are in `iceberg_tables_catalog.py`:

    ```python title="docs/snippets/guides/iceberg_tables_catalog.py:catalogs"
    import os
    from pathlib import Path

    # The SQLite database and the local table files go in the folder iceberg/
    FOLDER = Path("iceberg").resolve()
    FOLDER.mkdir(exist_ok=True)

    # One mapping of PyIceberg catalog properties for each catalog
    CATALOGS = {
        # A SQL catalog on SQLite, with no service, for a first run
        "sqlite": {
            "type": "sql",
            "uri": f"sqlite:///{FOLDER}/catalog.db",
            "warehouse": f"file://{FOLDER}/warehouse",
        },
        # The REST catalog of `odctl up catalog`, with the table files on its SeaweedFS
        "rest": {
            "type": "rest",
            "uri": "http://127.0.0.1:8181",
            "warehouse": "s3://warehouse/",
            "s3.endpoint": "http://127.0.0.1:8333",
            "s3.access-key-id": "user",
            "s3.secret-access-key": "password",
            "s3.region": "us-east-1",
        },
        # A SQL catalog on the PostgreSQL of `odctl up postgres`, with local table files
        "postgres": {
            "type": "sql",
            "uri": "postgresql+psycopg2://user:password@127.0.0.1:5432/odctl",
            "warehouse": f"file://{FOLDER}/warehouse",
        },
        # The AWS Glue Data Catalog, with the table files in S3 and the standard AWS settings
        "glue": {
            "type": "glue",
            "glue.region": "us-east-1",
            "s3.region": "us-east-1",
            "warehouse": os.getenv("ICEBERG_WAREHOUSE", "s3://my-bucket/warehouse"),
        },
    }

    name = os.getenv("ICEBERG_CATALOG", "sqlite")
    catalog = {"name": name, **CATALOGS[name]}
    ```

    ```python title="docs/snippets/guides/iceberg_tables_catalog.py:sink"
    from desflow import IcebergStorageEgress


    def iceberg_sink(catalog: dict, table: str = "shop.events") -> IcebergStorageEgress:
        """Every event as a row of `table`, which the sink creates from the first batch."""
        return IcebergStorageEgress(catalog=catalog, default_table=table)


    sink = iceberg_sink(catalog)
    # One commit per flush, so the sink gets a large batch of its own
    BATCH_SIZE = 200_000
    ```

    The shop uses the sink:

    ```python title="docs/snippets/guides/iceberg_tables.py:shop"
    import logging

    from iceberg_tables_catalog import BATCH_SIZE, sink

    from desflow import IcebergStorageEgress, SimulationContext


    def build_shop(sink: IcebergStorageEgress) -> SimulationContext:
        """The shop, appending to the table of the sink given, as fast as it can."""
        app = (
            SimulationContext(sim_id="Shop", factor=0.0, random_seed=42)
            .add_resource("packers", current_cap=1, max_cap=1)
            .add_service("packing", dist="constant", value=1.5)
            .add_arrival("orders", dist="exponential", rate=0.5)
            .add_egress(sink, batch_size=BATCH_SIZE)
        )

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


    app = build_shop(sink)

    if __name__ == "__main__":
        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )
        app.run(until="1 hour")
    ```

=== "Low-level"

    `shop` takes the sink as an argument, and the script passes it `sink` from `iceberg_tables_catalog.py`. `shop` sets the batch size of the sink, `BATCH_SIZE` from the same file, in `batch_sizes`:

    ```python title="docs/snippets/guides/iceberg_tables_low_level.py:shop"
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


    def shop(sink, factor: float = 0.0) -> DynamicRealtimeEnvironment:
        """The shop, appending to the table of the sink given, as fast as it can."""
        env = DynamicRealtimeEnvironment(factor=factor)
        env.registry.register_sim_parameter(PARAMS)
        # One commit per flush, so the sink gets a large batch of its own
        env.setup_egress([sink], batch_sizes=[BATCH_SIZE])
        packers = DynamicResource(env, "Shop", "packers")
        env.process(orders(env, packers, Sampler(seed=42)))
        return env
    ```

**Name the columns if a number can have a fraction.** The type of a column comes from the first records. If the first amounts are 3 and 4, the column holds whole numbers, and 2.5 is refused later:

```text
could not write 1 rows to shop.events: row 1 holds 2.5 for the int64 column 'amount', which would lose its fraction. Iceberg cannot change the type of a column that exists. Name the column double in schemas before the table is created (for a list or struct column, in a PyArrow schema), or create the table again: run once with table_policy: drop_and_create, then set it back to create
```

To avoid it, name the columns before the first run, in `schemas`. The table then has exactly these:

```text
schemas:
  shop.events:
    stream_type: string
    sim_ts: double
    timestamp: string
    key: string
    task: string
    instance: long
    path_id: string
    sim_id: string
    service: string
    status: string
    order_id: long
    amount: double
```

**A time is text by default.** For a column that Spark or Trino can use as a time, name its type here: `timestamp: timestamptz`.

If the table exists already, it has to be made again. Run once with `table_policy: drop_and_create`, which **deletes the table with its rows**, and then set it back to `create`. If you leave it, every later run deletes the table too.

Without `schemas`, a field that first comes in a later group becomes a new column. Telemetry is left out, unless a `table_router` gives it a table.

### Replace Rows Instead of Adding

A second run of the same model adds every order again. `upsert_keys` replaces the row with the same key. It also recovers lost rows. When a commit is refused, or the catalog stays away for more than five minutes, the whole batch is lost. With a `batch_size` of 200,000 that can be the whole run. Run the model again with the same `random_seed` and `logical_start_time`, and the missing rows are added while no other comes twice:

=== "YAML"

    ```yaml title="docs/snippets/full/iceberg-tables/replace_rows.yaml:iceberg-upsert"
    - type: Iceberg
      config:
        default_table: sim.orders
        upsert_keys: {sim.orders: [order_id]}
        catalog: &catalog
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

    ```python title="docs/snippets/full/iceberg-tables/replace_rows.py:iceberg-upsert"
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

    ```python title="docs/snippets/full/iceberg-tables/replace_rows_low_level.py:iceberg-upsert"
    orders_table = IcebergStorageEgress(
        catalog=catalog,
        default_table="sim.orders",
        upsert_keys={"sim.orders": ["order_id"]},
    )
    ```

Name all columns of such a table in `schemas`, because it cannot get new ones later. A record without the key is skipped, with a warning. `upsert_keys` needs pyiceberg 0.9.0 or later.

### Create and Empty Tables

`table_policy` is `create` (the default), `drop_and_create`, which **deletes the table at the first write of each run**, or `manual`:

=== "YAML"

    ```yaml title="docs/snippets/full/iceberg-tables/replace_rows.yaml:table-policy"
    # Each run starts with an empty table: dropped and created again at the first write
    - type: Iceberg
      config:
        default_table: sim.events
        table_policy: drop_and_create
        catalog: *catalog
                           # the same catalog as above
      batch_size: 200000
    ```

=== "Builder"

    ```python title="docs/snippets/full/iceberg-tables/replace_rows.py:table-policy"
    # Each run starts with an empty table: dropped and created again at the first write
    app.add_egress(
        IcebergStorageEgress(
            catalog=catalog, default_table="sim.events", table_policy="drop_and_create"
        ),
        batch_size=200_000,
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/full/iceberg-tables/replace_rows_low_level.py:table-policy"
    # Each run starts with an empty table: dropped and created again at the first write
    events_table = IcebergStorageEgress(
        catalog=catalog, default_table="sim.events", table_policy="drop_and_create"
    )
    ```

**The sink makes tables without partitions.** If you need them, make the table yourself, with Spark, Trino or PyIceberg, and set `table_policy: manual`. The sink then writes into the partitions of your table. For a partition by day or by month, PyIceberg also needs `pip install pyiceberg-core`.

To choose the table of a record, put `__table__` into the payload, with its namespace, such as `shop.orders`. A `table_router` takes precedence over it. A name without a namespace is skipped with a warning.

### Read the Table

`read_events` loads the table through the same catalog:

```python title="docs/snippets/guides/iceberg_tables_catalog.py:read"
def read_events(catalog: dict, table: str = "shop.events"):
    """Every row of `table`, as one PyArrow table."""
    from pyiceberg.catalog import load_catalog

    properties = {key: value for key, value in catalog.items() if key != "name"}
    return (
        load_catalog(catalog["name"], **properties).load_table(table).scan().to_arrow()
    )
```

---

## Check the Result

Run `desflow run iceberg_tables.yaml`, `python iceberg_tables.py` or `python iceberg_tables_low_level.py`. With SQLite, everything is in the folder `iceberg`. To use the catalog server instead:

```bash
ICEBERG_CATALOG=rest python iceberg_tables.py
```

To count the rows, run the file with the catalogs, with the same variable:

```python title="docs/snippets/guides/iceberg_tables_catalog.py:check"
if __name__ == "__main__":
    events = read_events(catalog)
    print(f"{events.num_rows} rows in shop.events")
```

```bash
python iceberg_tables_catalog.py
```

```text
5465 rows in shop.events
```

One run gives 5,465 rows, one for each event. After a second run it is the sum of both.

A batch that the table refuses, such as a fraction for a column of whole numbers, is lost. The log says `could not write 10 rows` with the reason, the run goes on, and `desflow run` ends with [exit code 1](choose-a-sink.md#backpressure-and-failures).

If no table appears, check the address of the catalog: desflow contacts it at the first write, and not when it loads the model.

---

## Full Files

The Builder and Low-level forms use the catalog and the sink of `iceberg_tables_catalog.py`, which builds no shop. The YAML form uses the folder `iceberg_tables_catalogs` instead. Keep the files of the form you run in one folder.

??? example "Full files"

    ```python title="docs/snippets/guides/iceberg_tables_catalog.py"
    """The catalogs, sink and reader of the Iceberg tables page.

    The builder and low-level forms of the shop import the catalog and the sink from this file:
    iceberg_tables.py and iceberg_tables_low_level.py. iceberg_tables.yaml reads the same
    mappings from the folder iceberg_tables_catalogs. It builds no simulation.
    ICEBERG_CATALOG picks the catalog: sqlite (the default), rest, postgres or glue.
    """

    # Each section carries its own imports, as the page shows it.
    # ruff: noqa: E402

    import os
    from pathlib import Path

    # The SQLite database and the local table files go in the folder iceberg/
    FOLDER = Path("iceberg").resolve()
    FOLDER.mkdir(exist_ok=True)

    # One mapping of PyIceberg catalog properties for each catalog
    CATALOGS = {
        # A SQL catalog on SQLite, with no service, for a first run
        "sqlite": {
            "type": "sql",
            "uri": f"sqlite:///{FOLDER}/catalog.db",
            "warehouse": f"file://{FOLDER}/warehouse",
        },
        # The REST catalog of `odctl up catalog`, with the table files on its SeaweedFS
        "rest": {
            "type": "rest",
            "uri": "http://127.0.0.1:8181",
            "warehouse": "s3://warehouse/",
            "s3.endpoint": "http://127.0.0.1:8333",
            "s3.access-key-id": "user",
            "s3.secret-access-key": "password",
            "s3.region": "us-east-1",
        },
        # A SQL catalog on the PostgreSQL of `odctl up postgres`, with local table files
        "postgres": {
            "type": "sql",
            "uri": "postgresql+psycopg2://user:password@127.0.0.1:5432/odctl",
            "warehouse": f"file://{FOLDER}/warehouse",
        },
        # The AWS Glue Data Catalog, with the table files in S3 and the standard AWS settings
        "glue": {
            "type": "glue",
            "glue.region": "us-east-1",
            "s3.region": "us-east-1",
            "warehouse": os.getenv("ICEBERG_WAREHOUSE", "s3://my-bucket/warehouse"),
        },
    }

    name = os.getenv("ICEBERG_CATALOG", "sqlite")
    catalog = {"name": name, **CATALOGS[name]}


    from desflow import IcebergStorageEgress


    def iceberg_sink(catalog: dict, table: str = "shop.events") -> IcebergStorageEgress:
        """Every event as a row of `table`, which the sink creates from the first batch."""
        return IcebergStorageEgress(catalog=catalog, default_table=table)


    sink = iceberg_sink(catalog)
    # One commit per flush, so the sink gets a large batch of its own
    BATCH_SIZE = 200_000


    def read_events(catalog: dict, table: str = "shop.events"):
        """Every row of `table`, as one PyArrow table."""
        from pyiceberg.catalog import load_catalog

        properties = {key: value for key, value in catalog.items() if key != "name"}
        return (
            load_catalog(catalog["name"], **properties).load_table(table).scan().to_arrow()
        )


    if __name__ == "__main__":
        events = read_events(catalog)
        print(f"{events.num_rows} rows in shop.events")
    ```

    === "YAML"

        ```yaml title="docs/snippets/yaml/iceberg_tables.yaml"
        # The Write to Iceberg Tables guide: the shop appends an hour of orders to the Iceberg
        # table shop.events, as fast as the machine allows. ICEBERG_CATALOG picks the catalog
        # (sqlite, the default, rest, postgres or glue). Needs the folder
        # iceberg_tables_catalogs beside it, and for sqlite an empty folder iceberg. Run it
        # with: desflow run iceberg_tables.yaml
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
          # Every event as a row of shop.events, which the sink creates from the first batch
          - type: Iceberg
            config:
              default_table: shop.events
              catalog: !include iceberg_tables_catalogs/${ICEBERG_CATALOG:-sqlite}.yaml
            # One commit per flush, so the sink gets a large batch of its own
            batch_size: 200000

        run: {until: 1 hour}
        ```

        ```yaml title="docs/snippets/yaml/iceberg_tables_catalogs/sqlite.yaml"
        # A SQL catalog on SQLite, with no service, for a first run. The folder iceberg must
        # exist
        name: sqlite

        type: sql

        uri: sqlite:///iceberg/catalog.db

        warehouse: iceberg/warehouse
        ```

        ```yaml title="docs/snippets/yaml/iceberg_tables_catalogs/rest.yaml"
        # The REST catalog of `odctl up catalog`, with the table files on its SeaweedFS
        name: rest

        type: rest

        uri: http://127.0.0.1:8181

        warehouse: s3://warehouse/

        s3.endpoint: http://127.0.0.1:8333

        s3.access-key-id: user

        s3.secret-access-key: password

        s3.region: us-east-1
        ```

        ```yaml title="docs/snippets/yaml/iceberg_tables_catalogs/postgres.yaml"
        # A SQL catalog on the PostgreSQL of `odctl up postgres`, with local table files
        name: postgres

        type: sql

        uri: postgresql+psycopg2://user:password@127.0.0.1:5432/odctl

        warehouse: iceberg/warehouse
        ```

        ```yaml title="docs/snippets/yaml/iceberg_tables_catalogs/glue.yaml"
        # The AWS Glue Data Catalog, with the table files in S3 and the standard AWS settings
        name: glue

        type: glue

        glue.region: us-east-1

        s3.region: us-east-1

        warehouse: ${ICEBERG_WAREHOUSE:-s3://my-bucket/warehouse}
        ```


    === "Builder"

        ```python title="docs/snippets/guides/iceberg_tables.py"
        """The shop of the Iceberg tables page, built with the builder API.

        The shop appends an hour of orders to the Iceberg table shop.events, as fast as the
        machine allows. Run it with `python iceberg_tables.py`; rest needs `odctl up catalog`,
        postgres needs `odctl up postgres`, and glue needs AWS credentials and ICEBERG_WAREHOUSE.
        iceberg_tables.yaml and iceberg_tables_low_level.py are the same shop in YAML and the
        low-level API. The two Python forms import the catalog and the sink of iceberg_tables_catalog.py, which
        must be beside them.
        """

        # ruff: noqa: E402

        import logging

        from iceberg_tables_catalog import BATCH_SIZE, sink

        from desflow import IcebergStorageEgress, SimulationContext


        def build_shop(sink: IcebergStorageEgress) -> SimulationContext:
            """The shop, appending to the table of the sink given, as fast as it can."""
            app = (
                SimulationContext(sim_id="Shop", factor=0.0, random_seed=42)
                .add_resource("packers", current_cap=1, max_cap=1)
                .add_service("packing", dist="constant", value=1.5)
                .add_arrival("orders", dist="exponential", rate=0.5)
                .add_egress(sink, batch_size=BATCH_SIZE)
            )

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


        app = build_shop(sink)

        if __name__ == "__main__":
            logging.basicConfig(
                level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
            )
            app.run(until="1 hour")
        ```

    === "Low-level"

        ```python title="docs/snippets/guides/iceberg_tables_low_level.py"
        """The Write to Iceberg Tables guide, low-level API: the shop appends an hour of orders
        to the Iceberg table shop.events, as fast as the machine allows.

        The catalog and the sink are those of iceberg_tables_catalog.py, which must be beside this
        script. ICEBERG_CATALOG picks the catalog: sqlite (the default), rest, postgres or glue.
        Run it with `python iceberg_tables_low_level.py`.
        """

        import itertools
        import logging

        from iceberg_tables_catalog import BATCH_SIZE, sink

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


        def shop(sink, factor: float = 0.0) -> DynamicRealtimeEnvironment:
            """The shop, appending to the table of the sink given, as fast as it can."""
            env = DynamicRealtimeEnvironment(factor=factor)
            env.registry.register_sim_parameter(PARAMS)
            # One commit per flush, so the sink gets a large batch of its own
            env.setup_egress([sink], batch_sizes=[BATCH_SIZE])
            packers = DynamicResource(env, "Shop", "packers")
            env.process(orders(env, packers, Sampler(seed=42)))
            return env


        if __name__ == "__main__":
            logging.basicConfig(
                level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
            )
            env = shop(sink)  # rows of shop.events in the catalog ICEBERG_CATALOG names
            try:
                env.run(until=3600)
            finally:
                env.teardown()
        ```

??? example "Replace Rows Instead of Adding, and Create and Empty Tables"

    === "YAML"

        ```yaml title="docs/snippets/full/iceberg-tables/replace_rows.yaml"
        # Two Iceberg tables: sim.orders, where a second run replaces the rows of the first, and
        # sim.events, which each run empties. Needs a REST catalog and its storage: odctl up
        # catalog. Run it with: desflow run replace_rows.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        arrivals:
          orders: {dist: exponential, rate: 0.5, spawn: take_order}

        tasks:
          take_order:
            payload:
              order_id: {gen: sequence}
              amount: 19.99

        egress:
          - type: Iceberg
            config:
              default_table: sim.orders
              upsert_keys: {sim.orders: [order_id]}
              catalog: &catalog
                name: odctl
                type: rest
                uri: http://127.0.0.1:8181
                warehouse: s3://warehouse/
                s3.endpoint: http://127.0.0.1:8333
                s3.access-key-id: user
                s3.secret-access-key: password
                s3.region: us-east-1
            batch_size: 200000
          # Each run starts with an empty table: dropped and created again at the first write
          - type: Iceberg
            config:
              default_table: sim.events
              table_policy: drop_and_create
              catalog: *catalog
                                 # the same catalog as above
            batch_size: 200000

        run: {until: 10 min}
        ```

    === "Builder"

        ```python title="docs/snippets/full/iceberg-tables/replace_rows.py"
        """Two Iceberg tables: sim.orders, where a second run replaces the rows of the first, and
        sim.events, which each run empties.

        Needs a REST catalog and its storage: odctl up catalog.
        Run it with: python replace_rows.py
        """

        import itertools

        from pyiceberg.catalog.rest import RestCatalog

        from desflow import IcebergStorageEgress, SimulationContext

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_arrival("orders", dist="exponential", rate=0.5, spawn="take_order")
        order_ids = itertools.count(1)


        @app.task()
        def take_order(task_id):
            return {"order_id": next(order_ids), "amount": 19.99}


        def main():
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
            app.add_egress(
                IcebergStorageEgress(
                    catalog=catalog,
                    default_table="sim.orders",
                    upsert_keys={"sim.orders": ["order_id"]},
                ),
                batch_size=200_000,
            )
            # Each run starts with an empty table: dropped and created again at the first write
            app.add_egress(
                IcebergStorageEgress(
                    catalog=catalog, default_table="sim.events", table_policy="drop_and_create"
                ),
                batch_size=200_000,
            )
            app.run(until="10 min")


        if __name__ == "__main__":
            main()
        ```

    === "Low-level"

        ```python title="docs/snippets/full/iceberg-tables/replace_rows_low_level.py"
        """Two Iceberg tables: sim.orders, where a second run replaces the rows of the first, and
        sim.events, which each run empties.

        Needs a REST catalog and its storage: odctl up catalog.
        Run it with: python replace_rows_low_level.py
        """

        import itertools

        from pyiceberg.catalog.rest import RestCatalog

        from desflow import (
            DistributionConfig,
            DynamicRealtimeEnvironment,
            IcebergStorageEgress,
            Sampler,
        )


        def orders(env, sampler):
            gap = DistributionConfig(dist="exponential", rate=0.5)
            for number in itertools.count(1):
                yield env.timeout(sampler.sample(gap))
                value = {"order_id": number, "amount": 19.99}
                env.publish_event(f"orders-{number}", value, task="take_order")


        def main():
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
            orders_table = IcebergStorageEgress(
                catalog=catalog,
                default_table="sim.orders",
                upsert_keys={"sim.orders": ["order_id"]},
            )
            # Each run starts with an empty table: dropped and created again at the first write
            events_table = IcebergStorageEgress(
                catalog=catalog, default_table="sim.events", table_policy="drop_and_create"
            )
            env = DynamicRealtimeEnvironment(factor=0)
            env.setup_egress([orders_table, events_table], batch_sizes=[200_000, 200_000])
            env.process(orders(env, Sampler(seed=42)))
            try:
                env.run(until=600)
            finally:
                env.teardown()


        if __name__ == "__main__":
            main()
        ```

??? example "Choose the Catalog"

    === "YAML"

        ```yaml title="docs/snippets/full/iceberg-tables/one_table.yaml"
        # Orders to one Iceberg table, with the catalog and the files on this computer.
        # Make the folder of the catalog first: mkdir iceberg
        # Run it with: desflow run one_table.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        arrivals:
          orders: {dist: exponential, rate: 0.5, spawn: take_order}

        tasks:
          take_order:
            payload: {event_type: order_taken}

        egress:
          - type: Iceberg
            config:
              default_table: shop.events
              catalog:
                name: local
                type: sql
                uri: sqlite:///iceberg/catalog.db
                warehouse: iceberg/warehouse

        run: {until: 10 min}
        ```

    === "Builder"

        ```python title="docs/snippets/full/iceberg-tables/one_table.py"
        """Orders to one Iceberg table, with the catalog and the files on this computer.

        Make the folder of the catalog first: mkdir iceberg
        Run it with: python one_table.py
        """

        from desflow import IcebergStorageEgress, SimulationContext

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_arrival("orders", dist="exponential", rate=0.5, spawn="take_order")


        @app.task()
        def take_order(task_id):
            return {"event_type": "order_taken"}


        if __name__ == "__main__":
            app.add_egress(
                IcebergStorageEgress(
                    default_table="shop.events",
                    catalog={
                        "name": "local",
                        "type": "sql",
                        "uri": "sqlite:///iceberg/catalog.db",
                        "warehouse": "iceberg/warehouse",
                    },
                )
            )
            app.run(until="10 min")
        ```

    === "Low-level"

        ```python title="docs/snippets/full/iceberg-tables/one_table_low_level.py"
        """Orders to one Iceberg table, with the catalog and the files on this computer.

        Make the folder of the catalog first: mkdir iceberg
        Run it with: python one_table_low_level.py
        """

        import itertools

        from desflow import (
            DistributionConfig,
            DynamicRealtimeEnvironment,
            IcebergStorageEgress,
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
                    IcebergStorageEgress(
                        default_table="shop.events",
                        catalog={
                            "name": "local",
                            "type": "sql",
                            "uri": "sqlite:///iceberg/catalog.db",
                            "warehouse": "iceberg/warehouse",
                        },
                    )
                ]
            )
            env.process(orders(env, Sampler(seed=42)))
            try:
                env.run(until=600)
            finally:
                env.teardown()
        ```
