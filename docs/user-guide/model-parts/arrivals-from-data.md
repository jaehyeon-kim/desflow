# Replay and Message Arrivals

What would yesterday have looked like with one more packer? To answer that, the model needs the real orders of yesterday, not random ones. This page shows two ways to give a model real arrivals:

- **Replay:** the orders come from a file or a database, at the times when they really came.
- **Stream:** the orders come from Kafka or Redis while the model runs, so it works beside the real system.

Each order brings its fields along, such as its number of items, as attributes that every task can read. The rest of the model stays as it is. [Replaying Orders](../../learn/inputs/local-replay.md) in the tutorial compares a recorded morning with a model of it.

---

## Replay

Name the file, the column with the time, and the fields that each order keeps. Leave `fields` out to keep them all:

=== "YAML"

    ```yaml title="examples/yaml/local_replay.yaml:replay"
    arrivals:
      orders:
        replay:
          # A CSV or Parquet file, relative to this blueprint
          path: ../local_replay_orders.csv
          time: time
          unit: s
          fields: [order_id, items]
        spawn: pack
    ```

=== "Builder"

    ```python title="examples/builder/local_replay_example.py:replay"
    # A CSV or Parquet file, or a list of dicts
    .add_arrival_replay(
        "orders", TRACE, time="time", unit="s", fields=["order_id", "items"]
    )
    ```

    `add_arrival_replay` takes `spawn=` as `add_arrival` does, which starts the named task for each row. This example writes an `@app.arrival_loop` of its own instead, where `wait_for_arrival("orders")` waits for the next row.

=== "Low-level"

    ```python title="examples/low-level/local_replay_example.py:replay"
    def replay(env, sampler, packers):
        """Starts one order at each row's time, carrying the row's fields."""
        rows = read_trace(TRACE, time="time", unit="s", fields=["order_id", "items"])
        number = 0
        # Rows with one time start in one step, as the blueprint starts them
        for time, same_time in itertools.groupby(rows, key=lambda row: row.time):
            yield env.timeout(time - env.now)
            for row in same_time:
                number += 1
                key = f"orders-{number}"
                env.process(pack(env, sampler, packers, key, number - 1, row.fields))
    ```

    `read_trace` reads and checks the rows, and returns each with its simulation `time`, row `number` and `fields`.

`unit` says what the time column holds: `ms`, `s`, `min` or `h` since the start of the run, or `timestamp` for a date and time. With `timestamp`, set `logical_start_time` to the start of your recording, so that desflow knows which moment is second 0.

**The recording fixes when orders come, not how long they take.** The packing times are still random. When the result differs from the real day, the reason can be there.

---

## Read the Rows from Storage or a Database

A file on S3 or another object store needs `filesystem`, and the `parquet` extra. The settings are the same as for the [storage sinks](../../how-to/storage-and-tables/cloud-storage.md):

=== "YAML"

    ```yaml title="docs/snippets/yaml_build/arrivals_from_data.yaml:cloud"
    # A Parquet file on S3-compatible storage, here SeaweedFS from odctl
    stored:
      replay:
        path: warehouse/orders.parquet
        filesystem:
          type: s3
          access_key: user
          secret_key: password
          endpoint_override: 127.0.0.1:8333
          scheme: http
      spawn: pack
    ```

=== "Builder"

    ```python title="docs/snippets/pages/arrivals_from_data.py:cloud"
    # A Parquet file on S3-compatible storage, here SeaweedFS from odctl
    app.add_arrival_replay(
        "stored",
        "warehouse/orders.parquet",
        filesystem={
            "type": "s3",
            "access_key": "user",
            "secret_key": "password",
            "endpoint_override": "127.0.0.1:8333",
            "scheme": "http",
        },
        spawn="pack",
    )
    ```

=== "Low-level"

    Read the file with PyArrow, and give its rows to `read_trace`:

    ```python title="docs/snippets/pages/shop_parts_low_level.py:cloud"
    def rows_of_file(path):
        """The rows of a Parquet file on S3-compatible storage, here SeaweedFS."""
        import pyarrow.parquet as pq
        from pyarrow.fs import S3FileSystem

        storage = S3FileSystem(
            access_key="user",
            secret_key="password",
            endpoint_override="127.0.0.1:8333",
            scheme="http",
        )
        return pq.read_table(path, filesystem=storage).to_pylist()
    ```

    ```python title="docs/snippets/pages/shop_parts_low_level.py:replay"
    def replay(env, rows):
        """Starts each order at its own time."""
        first = env.start_datetime
        for row in read_trace(rows, time="placed_at", unit="timestamp", start=first):
            yield env.timeout(row.time - env.now)
            env.process(pack(env, row))
    ```

A PostgreSQL query needs an `ORDER BY` on the time, and the `postgres` extra:

=== "YAML"

    ```yaml title="docs/snippets/yaml_build/arrivals_from_data.yaml:query"
    # The orders of one day, by the time they were placed
    queried:
      replay:
        dsn: postgresql://user:password@127.0.0.1:5432/odctl
        query: SELECT placed_at, order_id, items FROM orders WHERE placed_at::date =
          '2027-01-04' ORDER BY placed_at
        time: placed_at
        unit: timestamp
      spawn: pack
    ```

=== "Builder"

    ```python title="docs/snippets/pages/arrivals_from_data.py:query"
    # The orders of one day, by the time they were placed
    app.add_arrival_replay(
        "queried",
        dsn="postgresql://user:password@127.0.0.1:5432/odctl",
        query=(
            "SELECT placed_at, order_id, items FROM orders "
            "WHERE placed_at::date = '2027-01-04' ORDER BY placed_at"
        ),
        time="placed_at",
        unit="timestamp",
        spawn="pack",
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/shop_parts_low_level.py:query"
    async def rows_of_query():
        """The orders of one day, by the time they were placed."""
        import asyncpg

        database = await asyncpg.connect(
            "postgresql://user:password@127.0.0.1:5432/odctl"
        )
        try:
            found = await database.fetch(
                "SELECT placed_at, order_id, items FROM orders "
                "WHERE placed_at::date = '2027-01-04' ORDER BY placed_at"
            )
        finally:
            await database.close()
        return [dict(row) for row in found]
    ```

    Give the rows to `replay`, as for the file above.

---

## Replay a Share of the Rows, or Go On after the Last

`fraction: 0.1` keeps about one order in ten: a smaller day with the same busy hours. The same seed keeps the same orders.

`on_end` says what happens after the last row:

| Value | What happens |
|---|---|
| `stop` | no more orders come. This is the default |
| `loop` | the rows start again, later by the length of the recording. Set an `until`, because this has no end |
| `switch` | the arrival goes on with the `dist` or the `stream` that you write beside `replay` |

This arrival begins with a tenth of the recorded orders and then follows the live ones:

=== "YAML"

    ```yaml title="docs/snippets/yaml_build/arrivals_from_data.yaml:switch"
    # A tenth of the recorded orders, and after the last one the messages of a topic
    orders:
      replay:
        path: ../../../examples/local_replay_orders.csv
        fraction: 0.1
        on_end: switch
      stream: {}
      spawn: pack
    ```

=== "Builder"

    ```python title="docs/snippets/pages/arrivals_from_data.py:switch"
    # A tenth of the recorded orders, and after the last one the messages of a topic
    app.add_arrival_replay(
        "recorded",
        "local_replay_orders.csv",
        fraction=0.1,
        on_end="switch",
        stream={},
        spawn="pack",
    )
    ```

=== "Low-level"

    `replay_rows` gives the rows of `read_trace` in turn, with a share of them left out, or repeated without an end:

    ```python title="docs/snippets/pages/arrivals_from_data.py:rows"
    def replay(env, sampler):
        """Half of the recorded orders, day after day."""
        rows = replay_rows(
            read_trace(ORDERS, time="time", unit="s"),
            fraction=0.5,
            generator=sampler.generator("orders.fraction"),
            loop=True,
        )
        for row in rows:
            yield env.timeout(row.time - env.now)
            print(env.now, row.fields["order_id"])
    ```

    To go on with messages, leave out `loop=True`, so that the rows end, and write a second loop after this one, over `env.stream`, as [Start an Entity from Each Message](#start-an-entity-from-each-message) shows.

---

## Start an Entity from Each Message

A stream has two parts. A connector under `ingress` reads the messages, and the arrival of the same name says what to do with them. This shop packs the orders that another system writes to the Kafka topic `shop-orders`:

=== "YAML"

    ```yaml title="docs/snippets/yaml/stream_orders.yaml:ingress"
    ingress:
      # {"order_id": "A-17", "items": 3, "placed_at": "2027-01-04T09:30:00+00:00"}
      - type: Kafka
        arrival: orders
        config:
          topic: shop-orders
          bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}
    ```

    ```yaml title="docs/snippets/yaml/stream_orders.yaml:arrival"
    arrivals:
      orders:
        stream:
          fields: [order_id, items]
          time: placed_at
          max_lateness: 5 min
          on_late: drop
        key: {gen: attr, name: order_id}
        spawn: pack_order
    ```

=== "Builder"

    ```python title="docs/snippets/pages/arrivals_from_data.py:stream"
    app.add_ingress(KafkaIngress("shop-orders", "127.0.0.1:9092", arrival="orders"))
    app.add_arrival_stream(
        "orders",
        fields=["order_id", "items"],
        time="placed_at",
        max_lateness="5 min",
        on_late="drop",
        key=generator({"gen": "attr", "name": "order_id"}),
        spawn="pack",
    )
    ```

=== "Low-level"

    A process yields `env.stream("orders")`, which gives the next message. The connector is one of [Change Values from Outside](../live-runs-and-connectors/ingress.md), or a class of your own:

    ```python title="docs/snippets/pages/arrivals_from_data.py:low-level"
    def take_orders(env, count):
        """Waits for each message of the arrival `orders`."""
        for _ in range(count):
            order = yield env.stream("orders")
            print(order["order_id"])


    env.setup_ingress([Orders()])  # or KafkaIngress(..., arrival="orders")
    env.run(until=env.process(take_orders(env, count=3)))
    env.teardown()
    ```

| Key of `stream` | What it does |
|---|---|
| `fields` | the fields that each order keeps, or `all`. A message without one of them is skipped with a warning |
| `time` | the field with the date and time of the message |
| `max_lateness` | how old a message may be |
| `on_late` | what to do with an older one: `keep` it or `drop` it |

**A message counts from when it is read.** Its own time only decides whether it is late. It does not move the order back.

**A stream needs a run at real speed.** With `factor: 0` the run would be over before the first message, so desflow refuses it, unless `go_live_at` makes the run live later. The run also has no end of its own: set an `until`, or stop it with Ctrl+C.

A connector without an `arrival` changes parameters instead, as [Change Values from Outside](../live-runs-and-connectors/ingress.md) shows. A model can have both.

---

## Rules and Limits

**Replay.**

- The rows must be in time order. Rows with the same time come in the order of the file. A row before the start stops the run.
- A row without a valid time stops the run too, unless `on_invalid` is `skip`.
- Text that looks like a number becomes one, so an id such as `00123` in a CSV file becomes 123. A query keeps the types of its columns.
- A row with too many or too few values, or two columns with one name, is refused.

**Stream.**

- A message starts nobody while an order with the same `key` is still in the model, or while the arrival is off.
- A message that cannot be read is skipped with a warning. At the end, the log says how many were skipped or late.
- Kafka keeps the order of messages only within one partition. If the order matters, give them one key.
- Without a `group_id`, Kafka gives you only the messages that come after the run connects. With one, a new run goes on where the last one stopped. Messages that were read but had not started an order are lost, and the log says how many.

**Both.**

- There is no rate to change during the run. The `dist` after `on_end: switch` has one as usual.
- Replications, experiments and `--sample` connect to nothing, so a stream starts nobody there. A replay works.

---

## Example: Local Replay

One packer and the 40 orders of a recorded morning. It needs no other service and ends on its own.

=== "YAML"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get local-replay --api yaml
        cd local-replay/yaml

        # 3. Run it
        desflow run local_replay.yaml
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get local-replay --api yaml
        cd local-replay/yaml

        # 3. Run it
        desflow run local_replay.yaml
        ```

=== "Builder"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get local-replay --api builder
        cd local-replay/builder

        # 3. Run it
        uv run --no-project --with desflow local_replay_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get local-replay --api builder
        cd local-replay/builder

        # 3. Run it
        python local_replay_example.py
        ```

=== "Low-level"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get local-replay --api low-level
        cd local-replay/low-level

        # 3. Run it
        uv run --no-project --with desflow local_replay_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get local-replay --api low-level
        cd local-replay/low-level

        # 3. Run it
        python local_replay_example.py
        ```
