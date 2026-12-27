# Replay and Message Arrivals

A model can take its arrivals from recorded or live data in place of a distribution. This page describes both sources:

- **Replay:** the orders come from a file or a database, at the times when they really came.
- **Stream:** the orders come from Kafka or Redis while the model runs, so it works beside the real system.

The fields of each row or message, such as the number of items, become attributes that every task can read. The rest of the model stays as it is. [Replaying Orders](../../learn/inputs/local-replay.md) in the tutorial compares a recorded morning with a model of it.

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

**The recording sets when orders come, not how long they take.** The packing times are still random. This can explain a difference between the result and the recorded day.

---

## Read the Rows from Storage or a Database

A file on S3 or another object store needs `filesystem`, and the `parquet` extra. The settings are the same as for the [storage sinks](../../how-to/storage-and-tables/cloud-storage.md):

=== "YAML"

    ```yaml title="docs/snippets/full/arrivals-from-data/stored_orders.yaml:cloud"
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

    ```python title="docs/snippets/full/arrivals-from-data/stored_orders.py:cloud"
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

    ```python title="docs/snippets/full/arrivals-from-data/stored_orders_low_level.py:cloud"
    def rows_of_file(path):
        """The rows of a Parquet file on S3-compatible storage, here SeaweedFS."""
        storage = S3FileSystem(
            access_key="user",
            secret_key="password",
            endpoint_override="127.0.0.1:8333",
            scheme="http",
        )
        return pq.read_table(path, filesystem=storage).to_pylist()
    ```

    ```python title="docs/snippets/full/arrivals-from-data/stored_orders_low_level.py:replay"
    def replay(env, sampler, packers, rows):
        """Starts each order at its own time, in seconds from the start of the run."""
        for row in read_trace(rows, time="time", unit="s", fields=["order_id", "items"]):
            yield env.timeout(row.time - env.now)
            key = f"stored-{row.number}"
            env.process(pack(env, sampler, packers, key, row.number - 1, row.fields))
    ```

A PostgreSQL query needs an `ORDER BY` on the time, and the `postgres` extra:

=== "YAML"

    ```yaml title="docs/snippets/full/arrivals-from-data/queried_orders.yaml:query"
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

    ```python title="docs/snippets/full/arrivals-from-data/queried_orders.py:query"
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

    ```python title="docs/snippets/full/arrivals-from-data/queried_orders_low_level.py:query"
    async def rows_of_query():
        """The orders of one day, by the time they were placed."""
        database = await asyncpg.connect("postgresql://user:password@127.0.0.1:5432/odctl")
        try:
            found = await database.fetch(
                "SELECT placed_at, order_id, items FROM orders "
                "WHERE placed_at::date = '2027-01-04' ORDER BY placed_at"
            )
        finally:
            await database.close()
        return [dict(row) for row in found]
    ```

    Here the rows have a date and time, so `read_trace` also needs the start of the run:

    ```python title="docs/snippets/full/arrivals-from-data/queried_orders_low_level.py:replay"
    def replay(env, sampler, packers, rows):
        """Starts each order at its own date and time."""
        first = env.start_datetime
        kept = ["order_id", "items"]
        for row in read_trace(
            rows, time="placed_at", unit="timestamp", start=first, fields=kept
        ):
            yield env.timeout(row.time - env.now)
            key = f"queried-{row.number}"
            env.process(pack(env, sampler, packers, key, row.number - 1, row.fields))
    ```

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

    ```yaml title="docs/snippets/full/arrivals-from-data/recorded_then_live.yaml:switch"
    # A tenth of the recorded orders, and after the last one the messages of a topic
    orders:
      replay: {path: local_replay_orders.csv, fraction: 0.1, on_end: switch}
      stream: {}
      spawn: pack
    ```

=== "Builder"

    ```python title="docs/snippets/full/arrivals-from-data/recorded_then_live.py:switch"
    # A tenth of the recorded orders, and after the last one the messages of a topic
    app.add_arrival_replay(
        "orders",
        "local_replay_orders.csv",
        fraction=0.1,
        on_end="switch",
        stream={},
        spawn="pack",
    )
    ```

=== "Low-level"

    `replay_rows` gives the rows of `read_trace` in turn, with a share of them left out, or repeated without an end:

    ```python title="docs/snippets/full/arrivals-from-data/recorded_then_live_low_level.py:rows"
    def orders(env, sampler):
        """A tenth of the recorded orders, and then the messages of a topic."""
        task_ids = itertools.count()
        rows = replay_rows(
            read_trace("local_replay_orders.csv", time="time", unit="s"),
            fraction=0.1,
            generator=sampler.generator("arrival.orders.fraction"),
        )
        for row in rows:
            yield env.timeout(row.time - env.now)
            task_id = next(task_ids)
            env.process(pack(env, f"orders-{task_id + 1}", task_id, row.fields))
        while True:
            message = yield env.stream("orders")
            task_id = next(task_ids)
            env.process(pack(env, f"orders-{task_id + 1}", task_id, message))
    ```

    The second loop takes the messages, as [Start an Entity from Each Message](#start-an-entity-from-each-message) shows. With `loop=True`, `replay_rows` never ends, so there is no second loop.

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

    ```python title="docs/snippets/full/arrivals-from-data/stream_orders.py:stream"
    app.add_ingress(KafkaIngress("shop-orders", "127.0.0.1:9092", arrival="orders"))
    app.add_arrival_stream(
        "orders",
        fields=["order_id", "items"],
        time="placed_at",
        max_lateness="5 min",
        on_late="drop",
        key=generator({"gen": "attr", "name": "order_id"}),
        spawn="pack_order",
    )
    ```

=== "Low-level"

    A process yields `env.stream("orders")`, which gives the next message. The connector is one of [Change Values from Outside](../live-runs-and-connectors/ingress.md), or a class of your own:

    ```python title="docs/snippets/full/arrivals-from-data/stream_orders_low_level.py:take"
    def take_orders(env, sampler, packers):
        """Waits for each message of the arrival `orders`, and starts its order."""
        task_ids = itertools.count()
        while True:
            message = yield env.stream("orders")
            placed_at = datetime.fromisoformat(message["placed_at"])
            if datetime.now(timezone.utc) - placed_at > timedelta(minutes=5):
                continue  # too late: dropped
            key = message["order_id"]
            fields = {"order_id": key, "items": message["items"]}
            env.process(pack_order(env, sampler, packers, key, next(task_ids), fields))
    ```

    ```python title="docs/snippets/full/arrivals-from-data/stream_orders_low_level.py:connector"
    env.setup_ingress([KafkaIngress("shop-orders", "127.0.0.1:9092", arrival="orders")])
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

---

## Full Files

??? example "Replay"

    === "YAML"

        ```yaml title="examples/yaml/local_replay.yaml"
        # Local replay: the orders of a recorded morning, at their recorded times, in YAML.
        #
        # The YAML version of local_replay_example.py, which --api builder downloads. Each row
        # of ../local_replay_orders.csv is one order, arriving at its time in seconds from the
        # start of the run and carrying its order_id and items as attributes. The last
        # row is at 73 seconds; after it the arrival stops, and the run ends at 120.
        #
        # Needs no containers. Runs unpaced and ends after 120 simulation seconds.
        # Run it from its folder with: desflow run local_replay.yaml

        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        resources:
          packers: {current_cap: 1, max_cap: 2}

        services:
          packing: {dist: triangular, low: 1 s, mode: 2 s, high: 3 s}

        arrivals:
          orders:
            replay:
              # A CSV or Parquet file, relative to this blueprint
              path: ../local_replay_orders.csv
              time: time
              unit: s
              fields: [order_id, items]
            spawn: pack

        tasks:
          pack:
            service: packing
            resource: packers
            payload: {event_type: order_packed}
            # The recorded fields, carried by each order
            attributes: [order_id, items]

        run: {until: 120}
        ```

        ```text title="examples/local_replay_orders.csv"
        time,order_id,items
        1.0,A1001,2
        2.3,A1002,1
        2.5,A1003,1
        3.6,A1004,1
        9.6,A1005,2
        9.7,A1006,4
        11.1,A1007,2
        11.3,A1008,4
        11.5,A1009,1
        18.9,A1010,1
        18.9,A1011,4
        21.2,A1012,2
        21.3,A1013,2
        22.2,A1014,2
        24.1,A1015,3
        26.2,A1016,2
        26.5,A1017,2
        27.7,A1018,1
        29.8,A1019,2
        31.5,A1020,4
        35.3,A1021,4
        37.5,A1022,4
        38.6,A1023,2
        42.6,A1024,2
        42.8,A1025,3
        44.7,A1026,3
        48.0,A1027,3
        50.3,A1028,1
        50.6,A1029,4
        51.1,A1030,3
        51.5,A1031,4
        52.9,A1032,1
        56.5,A1033,3
        57.5,A1034,3
        59.8,A1035,4
        60.0,A1036,1
        67.2,A1037,4
        70.2,A1038,1
        70.4,A1039,3
        73.0,A1040,4
        ```

    === "Builder"

        ```python title="examples/builder/local_replay_example.py"
        """Local replay: the orders of a recorded morning, at their recorded times, builder API.

        Each row of ../local_replay_orders.csv is one order, arriving at its time in seconds
        from the start of the run and carrying its order_id and items as attributes. The
        last row is at 73 seconds; after it the arrival stops, and the run ends at 120.

        Needs no containers. Runs unpaced and ends after 120 simulation seconds.
        """

        import logging
        from pathlib import Path

        from desflow import ConsoleEgress, SimulationContext

        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
            datefmt="%H:%M:%S",
        )

        TRACE = Path(__file__).resolve().parent.parent / "local_replay_orders.csv"

        app = (
            SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            .add_egress(ConsoleEgress())
            .add_resource("packers", current_cap=1, max_cap=2)
            .add_service("packing", dist="triangular", low=1, mode=2, high=3)
            # A CSV or Parquet file, or a list of dicts
            .add_arrival_replay(
                "orders", TRACE, time="time", unit="s", fields=["order_id", "items"]
            )
        )


        @app.task(service_id="packing", resource_id="packers")
        def pack(task_id, context, entity):
            # The recorded fields, carried by each order
            return {
                "event_type": "order_packed",
                "order_id": entity.attributes["order_id"],
                "items": entity.attributes["items"],
            }


        @app.arrival_loop("orders")
        def order_loop(context):
            while True:
                # The wait for the next row, as for any other arrival
                entity = yield context.wait_for_arrival("orders")
                context.spawn(pack(context.next_instance("pack"), context, entity=entity))


        def run():
            """Runs 120 simulation seconds."""
            app.run(until=120)


        if __name__ == "__main__":
            run()
        ```

        ```text title="examples/local_replay_orders.csv"
        time,order_id,items
        1.0,A1001,2
        2.3,A1002,1
        2.5,A1003,1
        3.6,A1004,1
        9.6,A1005,2
        9.7,A1006,4
        11.1,A1007,2
        11.3,A1008,4
        11.5,A1009,1
        18.9,A1010,1
        18.9,A1011,4
        21.2,A1012,2
        21.3,A1013,2
        22.2,A1014,2
        24.1,A1015,3
        26.2,A1016,2
        26.5,A1017,2
        27.7,A1018,1
        29.8,A1019,2
        31.5,A1020,4
        35.3,A1021,4
        37.5,A1022,4
        38.6,A1023,2
        42.6,A1024,2
        42.8,A1025,3
        44.7,A1026,3
        48.0,A1027,3
        50.3,A1028,1
        50.6,A1029,4
        51.1,A1030,3
        51.5,A1031,4
        52.9,A1032,1
        56.5,A1033,3
        57.5,A1034,3
        59.8,A1035,4
        60.0,A1036,1
        67.2,A1037,4
        70.2,A1038,1
        70.4,A1039,3
        73.0,A1040,4
        ```

    === "Low-level"

        ```python title="examples/low-level/local_replay_example.py"
        """Local replay: the orders of a recorded morning, at their recorded times, low-level API.

        The low-level version of `builder/local_replay_example.py`. `read_trace` reads and
        checks the rows of ../local_replay_orders.csv; a SimPy loop waits for each row's
        time and starts its order, which carries the row's order_id and items. The last
        row is at 73 seconds; after it the arrival stops, and the run ends at 120.

        Needs no containers. Runs unpaced and ends after 120 simulation seconds.
        """

        import itertools
        import logging
        from pathlib import Path

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            Sampler,
            SimParameter,
            read_trace,
        )

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )

        TRACE = Path(__file__).resolve().parent.parent / "local_replay_orders.csv"
        PARAMS = SimParameter(
            sim_id="Shop",
            service={"packing": DistributionConfig(dist="triangular", low=1, mode=2, high=3)},
            resources={"packers": CapacityConfig(current_cap=1, max_cap=2)},
        )


        def pack(env, sampler, packers, key, task_id, fields):
            path_id = "Shop.service.packing"

            def publish(value):
                env.publish_event(key, value, task="pack", instance=task_id)

            publish(
                {"path_id": path_id, "sim_id": "Shop", "service": "packing", "status": "queued"}
            )
            with packers.request() as request:
                yield request
                publish(
                    {
                        "path_id": path_id,
                        "sim_id": "Shop",
                        "service": "packing",
                        "status": "started",
                    }
                )
                yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
                publish({"event_type": "order_packed", **fields})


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


        def build(env):
            return DynamicResource(env, "Shop", "packers")


        def processes(env, sampler, packers):
            return [replay(env, sampler, packers)]


        def run():
            env = DynamicRealtimeEnvironment(factor=0)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress([ConsoleEgress()])
            sampler = Sampler(seed=42)
            packers = build(env)
            for process in processes(env, sampler, packers):
                env.process(process)
            try:
                env.run(until=120)
            finally:
                env.teardown()


        if __name__ == "__main__":
            run()
        ```

        ```text title="examples/local_replay_orders.csv"
        time,order_id,items
        1.0,A1001,2
        2.3,A1002,1
        2.5,A1003,1
        3.6,A1004,1
        9.6,A1005,2
        9.7,A1006,4
        11.1,A1007,2
        11.3,A1008,4
        11.5,A1009,1
        18.9,A1010,1
        18.9,A1011,4
        21.2,A1012,2
        21.3,A1013,2
        22.2,A1014,2
        24.1,A1015,3
        26.2,A1016,2
        26.5,A1017,2
        27.7,A1018,1
        29.8,A1019,2
        31.5,A1020,4
        35.3,A1021,4
        37.5,A1022,4
        38.6,A1023,2
        42.6,A1024,2
        42.8,A1025,3
        44.7,A1026,3
        48.0,A1027,3
        50.3,A1028,1
        50.6,A1029,4
        51.1,A1030,3
        51.5,A1031,4
        52.9,A1032,1
        56.5,A1033,3
        57.5,A1034,3
        59.8,A1035,4
        60.0,A1036,1
        67.2,A1037,4
        70.2,A1038,1
        70.4,A1039,3
        73.0,A1040,4
        ```

??? example "Read the Rows from Storage"

    === "YAML"

        ```yaml title="docs/snippets/full/arrivals-from-data/stored_orders.yaml"
        # The recorded orders of a Parquet file on object storage, each packed by one packer.
        #
        # Needs the parquet extra, SeaweedFS (odctl up seaweedfs), and the file that
        # orders_to_storage.py writes.
        # Run it with: desflow run stored_orders.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        resources:
          packers: {current_cap: 1, max_cap: 2}

        services:
          packing: {dist: triangular, low: 1 s, mode: 2 s, high: 3 s}

        arrivals:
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

        tasks:
          pack:
            service: packing
            resource: packers
            payload: {event_type: order_packed}
            # The recorded fields, carried by each order
            attributes: [order_id, items]

        run: {until: 2 min}
        ```

        ```python title="docs/snippets/full/arrivals-from-data/orders_to_storage.py"
        """Writes three recorded orders to a Parquet file on S3-compatible storage, which
        stored_orders replays.

        Needs the parquet extra, SeaweedFS (odctl up seaweedfs) and a bucket called warehouse.
        Run it with: python orders_to_storage.py
        """

        import pyarrow as pa
        import pyarrow.parquet as pq
        from pyarrow.fs import S3FileSystem

        ORDERS = [
            {"time": 5.0, "order_id": "A1001", "items": 2},
            {"time": 6.5, "order_id": "A1002", "items": 1},
            {"time": 30.0, "order_id": "A1003", "items": 4},
        ]
        storage = S3FileSystem(
            access_key="user",
            secret_key="password",
            endpoint_override="127.0.0.1:8333",
            scheme="http",
        )

        if __name__ == "__main__":
            table = pa.Table.from_pylist(ORDERS)
            pq.write_table(table, "warehouse/orders.parquet", filesystem=storage)
        ```

    === "Builder"

        ```python title="docs/snippets/full/arrivals-from-data/stored_orders.py"
        """The recorded orders of a Parquet file on object storage, builder API.

        Needs the parquet extra, SeaweedFS (odctl up seaweedfs), and the file that
        orders_to_storage.py writes.
        Run it with: python stored_orders.py
        """

        from desflow import ConsoleEgress, SimulationContext

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_resource("packers", current_cap=1, max_cap=2)
        app.add_service("packing", dist="triangular", low=1, mode=2, high=3)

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


        @app.task(service_id="packing", resource_id="packers")
        def pack(task_id, context, entity):
            # The recorded fields, carried by each order
            order = entity.attributes
            return {
                "event_type": "order_packed",
                "order_id": order["order_id"],
                "items": order["items"],
            }


        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until=120)
        ```

        ```python title="docs/snippets/full/arrivals-from-data/orders_to_storage.py"
        """Writes three recorded orders to a Parquet file on S3-compatible storage, which
        stored_orders replays.

        Needs the parquet extra, SeaweedFS (odctl up seaweedfs) and a bucket called warehouse.
        Run it with: python orders_to_storage.py
        """

        import pyarrow as pa
        import pyarrow.parquet as pq
        from pyarrow.fs import S3FileSystem

        ORDERS = [
            {"time": 5.0, "order_id": "A1001", "items": 2},
            {"time": 6.5, "order_id": "A1002", "items": 1},
            {"time": 30.0, "order_id": "A1003", "items": 4},
        ]
        storage = S3FileSystem(
            access_key="user",
            secret_key="password",
            endpoint_override="127.0.0.1:8333",
            scheme="http",
        )

        if __name__ == "__main__":
            table = pa.Table.from_pylist(ORDERS)
            pq.write_table(table, "warehouse/orders.parquet", filesystem=storage)
        ```

    === "Low-level"

        ```python title="docs/snippets/full/arrivals-from-data/stored_orders_low_level.py"
        """The recorded orders of a Parquet file on object storage, low-level API.

        Needs the parquet extra, SeaweedFS (odctl up seaweedfs), and the file that
        orders_to_storage.py writes.
        Run it with: python stored_orders_low_level.py
        """

        import pyarrow.parquet as pq
        from pyarrow.fs import S3FileSystem

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicResource,
            SimParameter,
            SimulationContext,
            read_trace,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            service={"packing": DistributionConfig(dist="triangular", low=1, mode=2, high=3)},
            resources={"packers": CapacityConfig(current_cap=1, max_cap=2)},
        )


        def rows_of_file(path):
            """The rows of a Parquet file on S3-compatible storage, here SeaweedFS."""
            storage = S3FileSystem(
                access_key="user",
                secret_key="password",
                endpoint_override="127.0.0.1:8333",
                scheme="http",
            )
            return pq.read_table(path, filesystem=storage).to_pylist()


        def pack(env, sampler, packers, key, task_id, fields):
            """One order: it waits for a packer, is packed, and keeps the fields of its row."""
            path = "Shop.service.packing"

            def publish(value):
                env.publish_event(key, value, task="pack", instance=task_id)

            step = {"path_id": path, "sim_id": "Shop", "service": "packing"}
            publish({**step, "status": "queued"})
            env.stats.task_queued("pack", task_id)
            with packers.request() as request:
                yield request
                publish({**step, "status": "started"})
                env.stats.task_started("pack", task_id)
                yield env.timeout(sampler.sample(env.registry.get_config(path)))
                publish({"event_type": "order_packed", **fields})
                env.stats.task_finished("pack", task_id)


        def replay(env, sampler, packers, rows):
            """Starts each order at its own time, in seconds from the start of the run."""
            for row in read_trace(rows, time="time", unit="s", fields=["order_id", "items"]):
                yield env.timeout(row.time - env.now)
                key = f"stored-{row.number}"
                env.process(pack(env, sampler, packers, key, row.number - 1, row.fields))


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            packers = DynamicResource(env, "Shop", "packers")
            rows = rows_of_file("warehouse/orders.parquet")
            return [env.process(replay(env, sampler, packers, rows))]


        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until=120)
        ```

        ```python title="docs/snippets/full/arrivals-from-data/orders_to_storage.py"
        """Writes three recorded orders to a Parquet file on S3-compatible storage, which
        stored_orders replays.

        Needs the parquet extra, SeaweedFS (odctl up seaweedfs) and a bucket called warehouse.
        Run it with: python orders_to_storage.py
        """

        import pyarrow as pa
        import pyarrow.parquet as pq
        from pyarrow.fs import S3FileSystem

        ORDERS = [
            {"time": 5.0, "order_id": "A1001", "items": 2},
            {"time": 6.5, "order_id": "A1002", "items": 1},
            {"time": 30.0, "order_id": "A1003", "items": 4},
        ]
        storage = S3FileSystem(
            access_key="user",
            secret_key="password",
            endpoint_override="127.0.0.1:8333",
            scheme="http",
        )

        if __name__ == "__main__":
            table = pa.Table.from_pylist(ORDERS)
            pq.write_table(table, "warehouse/orders.parquet", filesystem=storage)
        ```

??? example "Read the Rows from a Database"

    === "YAML"

        ```yaml title="docs/snippets/full/arrivals-from-data/queried_orders.yaml"
        # The recorded orders of a database table, each packed by one packer.
        #
        # Needs the postgres extra, a database (odctl up postgres), and the table that
        # orders_to_database.py writes.
        # Run it with: desflow run queried_orders.yaml
        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          # The moment that is second 0 of the run
          logical_start_time: 2027-01-04T09:00:00+00:00

        egress:
          - {type: Console}

        resources:
          packers: {current_cap: 1, max_cap: 2}

        services:
          packing: {dist: triangular, low: 1 s, mode: 2 s, high: 3 s}

        arrivals:
          # The orders of one day, by the time they were placed
          queried:
            replay:
              dsn: postgresql://user:password@127.0.0.1:5432/odctl
              query: SELECT placed_at, order_id, items FROM orders WHERE placed_at::date =
                '2027-01-04' ORDER BY placed_at
              time: placed_at
              unit: timestamp
            spawn: pack

        tasks:
          pack:
            service: packing
            resource: packers
            payload: {event_type: order_packed}
            # The recorded fields, carried by each order
            attributes: [order_id, items]

        run: {until: 2 min}
        ```

        ```python title="docs/snippets/full/arrivals-from-data/orders_to_database.py"
        """Writes three recorded orders to a table called orders, which queried_orders replays.

        Needs the postgres extra, a database (odctl up postgres), and no table orders yet.
        Run it with: python orders_to_database.py
        """

        import asyncio
        from datetime import datetime, timezone

        import asyncpg

        ORDERS = [
            (datetime(2027, 1, 4, 9, 0, 5, tzinfo=timezone.utc), "A1001", 2),
            (datetime(2027, 1, 4, 9, 0, 7, tzinfo=timezone.utc), "A1002", 1),
            (datetime(2027, 1, 4, 9, 0, 30, tzinfo=timezone.utc), "A1003", 4),
        ]


        async def write_orders():
            database = await asyncpg.connect("postgresql://user:password@127.0.0.1:5432/odctl")
            try:
                await database.execute(
                    "CREATE TABLE orders (placed_at timestamptz, order_id text, items int)"
                )
                await database.executemany("INSERT INTO orders VALUES ($1, $2, $3)", ORDERS)
            finally:
                await database.close()


        if __name__ == "__main__":
            asyncio.run(write_orders())
        ```

    === "Builder"

        ```python title="docs/snippets/full/arrivals-from-data/queried_orders.py"
        """The recorded orders of a database table, each packed by one packer, builder API.

        Needs the postgres extra, a database (odctl up postgres), and the table that
        orders_to_database.py writes.
        Run it with: python queried_orders.py
        """

        from datetime import datetime, timezone

        from desflow import ConsoleEgress, SimulationContext

        app = SimulationContext(
            sim_id="Shop",
            factor=0,
            random_seed=42,
            # The moment that is second 0 of the run
            logical_start_time=datetime(2027, 1, 4, 9, tzinfo=timezone.utc),
        )
        app.add_resource("packers", current_cap=1, max_cap=2)
        app.add_service("packing", dist="triangular", low=1, mode=2, high=3)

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


        @app.task(service_id="packing", resource_id="packers")
        def pack(task_id, context, entity):
            # The recorded fields, carried by each order
            order = entity.attributes
            return {
                "event_type": "order_packed",
                "order_id": order["order_id"],
                "items": order["items"],
            }


        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until=120)
        ```

        ```python title="docs/snippets/full/arrivals-from-data/orders_to_database.py"
        """Writes three recorded orders to a table called orders, which queried_orders replays.

        Needs the postgres extra, a database (odctl up postgres), and no table orders yet.
        Run it with: python orders_to_database.py
        """

        import asyncio
        from datetime import datetime, timezone

        import asyncpg

        ORDERS = [
            (datetime(2027, 1, 4, 9, 0, 5, tzinfo=timezone.utc), "A1001", 2),
            (datetime(2027, 1, 4, 9, 0, 7, tzinfo=timezone.utc), "A1002", 1),
            (datetime(2027, 1, 4, 9, 0, 30, tzinfo=timezone.utc), "A1003", 4),
        ]


        async def write_orders():
            database = await asyncpg.connect("postgresql://user:password@127.0.0.1:5432/odctl")
            try:
                await database.execute(
                    "CREATE TABLE orders (placed_at timestamptz, order_id text, items int)"
                )
                await database.executemany("INSERT INTO orders VALUES ($1, $2, $3)", ORDERS)
            finally:
                await database.close()


        if __name__ == "__main__":
            asyncio.run(write_orders())
        ```

    === "Low-level"

        ```python title="docs/snippets/full/arrivals-from-data/queried_orders_low_level.py"
        """The recorded orders of a database table, each packed by one packer, low-level API.

        Needs the postgres extra, a database (odctl up postgres), and the table that
        orders_to_database.py writes.
        Run it with: python queried_orders_low_level.py
        """

        import asyncio
        from datetime import datetime, timezone

        import asyncpg

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicResource,
            SimParameter,
            SimulationContext,
            read_trace,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            service={"packing": DistributionConfig(dist="triangular", low=1, mode=2, high=3)},
            resources={"packers": CapacityConfig(current_cap=1, max_cap=2)},
        )


        async def rows_of_query():
            """The orders of one day, by the time they were placed."""
            database = await asyncpg.connect("postgresql://user:password@127.0.0.1:5432/odctl")
            try:
                found = await database.fetch(
                    "SELECT placed_at, order_id, items FROM orders "
                    "WHERE placed_at::date = '2027-01-04' ORDER BY placed_at"
                )
            finally:
                await database.close()
            return [dict(row) for row in found]


        def pack(env, sampler, packers, key, task_id, fields):
            """One order: it waits for a packer, is packed, and keeps the fields of its row."""
            path = "Shop.service.packing"

            def publish(value):
                env.publish_event(key, value, task="pack", instance=task_id)

            step = {"path_id": path, "sim_id": "Shop", "service": "packing"}
            publish({**step, "status": "queued"})
            env.stats.task_queued("pack", task_id)
            with packers.request() as request:
                yield request
                publish({**step, "status": "started"})
                env.stats.task_started("pack", task_id)
                yield env.timeout(sampler.sample(env.registry.get_config(path)))
                publish({"event_type": "order_packed", **fields})
                env.stats.task_finished("pack", task_id)


        def replay(env, sampler, packers, rows):
            """Starts each order at its own date and time."""
            first = env.start_datetime
            kept = ["order_id", "items"]
            for row in read_trace(
                rows, time="placed_at", unit="timestamp", start=first, fields=kept
            ):
                yield env.timeout(row.time - env.now)
                key = f"queried-{row.number}"
                env.process(pack(env, sampler, packers, key, row.number - 1, row.fields))


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            packers = DynamicResource(env, "Shop", "packers")
            rows = asyncio.run(rows_of_query())
            return [env.process(replay(env, sampler, packers, rows))]


        app = SimulationContext(
            sim_id="Shop",
            factor=0,
            random_seed=42,
            # The moment that is second 0 of the run
            logical_start_time=datetime(2027, 1, 4, 9, tzinfo=timezone.utc),
        )
        app.add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until=120)
        ```

        ```python title="docs/snippets/full/arrivals-from-data/orders_to_database.py"
        """Writes three recorded orders to a table called orders, which queried_orders replays.

        Needs the postgres extra, a database (odctl up postgres), and no table orders yet.
        Run it with: python orders_to_database.py
        """

        import asyncio
        from datetime import datetime, timezone

        import asyncpg

        ORDERS = [
            (datetime(2027, 1, 4, 9, 0, 5, tzinfo=timezone.utc), "A1001", 2),
            (datetime(2027, 1, 4, 9, 0, 7, tzinfo=timezone.utc), "A1002", 1),
            (datetime(2027, 1, 4, 9, 0, 30, tzinfo=timezone.utc), "A1003", 4),
        ]


        async def write_orders():
            database = await asyncpg.connect("postgresql://user:password@127.0.0.1:5432/odctl")
            try:
                await database.execute(
                    "CREATE TABLE orders (placed_at timestamptz, order_id text, items int)"
                )
                await database.executemany("INSERT INTO orders VALUES ($1, $2, $3)", ORDERS)
            finally:
                await database.close()


        if __name__ == "__main__":
            asyncio.run(write_orders())
        ```

??? example "Replay a Share of the Rows, or Go On after the Last"

    === "YAML"

        ```yaml title="docs/snippets/full/arrivals-from-data/recorded_then_live.yaml"
        # A tenth of the recorded orders, and then the orders that another system sends to the
        # Kafka topic shop-orders. Each is packed in 3 seconds.
        #
        # Needs the kafka extra and a broker: odctl up kafka-lite. send_orders.py sends
        # messages. Run it with: desflow run recorded_then_live.yaml
        simulation: {sim_id: Shop, factor: 1, random_seed: 42}

        egress:
          - type: Console
            config: {format: json}

        ingress:
          - type: Kafka
            arrival: orders
            config:
              topic: shop-orders
              bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}

        arrivals:
          # A tenth of the recorded orders, and after the last one the messages of a topic
          orders:
            replay: {path: local_replay_orders.csv, fraction: 0.1, on_end: switch}
            stream: {}
            spawn: pack

        tasks:
          pack:
            service_time: 3
            payload:
              event_type: packed
              order_id: {gen: attr, name: order_id}

        run: {until: 2 min}
        ```

        ```text title="docs/snippets/full/arrivals-from-data/local_replay_orders.csv"
        time,order_id,items
        1.0,A1001,2
        2.3,A1002,1
        2.5,A1003,1
        3.6,A1004,1
        9.6,A1005,2
        9.7,A1006,4
        11.1,A1007,2
        11.3,A1008,4
        11.5,A1009,1
        18.9,A1010,1
        18.9,A1011,4
        21.2,A1012,2
        21.3,A1013,2
        22.2,A1014,2
        24.1,A1015,3
        26.2,A1016,2
        26.5,A1017,2
        27.7,A1018,1
        29.8,A1019,2
        31.5,A1020,4
        35.3,A1021,4
        37.5,A1022,4
        38.6,A1023,2
        42.6,A1024,2
        42.8,A1025,3
        44.7,A1026,3
        48.0,A1027,3
        50.3,A1028,1
        50.6,A1029,4
        51.1,A1030,3
        51.5,A1031,4
        52.9,A1032,1
        56.5,A1033,3
        57.5,A1034,3
        59.8,A1035,4
        60.0,A1036,1
        67.2,A1037,4
        70.2,A1038,1
        70.4,A1039,3
        73.0,A1040,4
        ```

        ```python title="docs/snippets/full/arrivals-from-data/send_orders.py"
        """Sends three orders to the Kafka topic shop-orders, while the shop runs.

        Needs the kafka extra and a broker: odctl up kafka-lite.
        Run it with: python send_orders.py
        """

        import asyncio
        import json
        from datetime import datetime, timezone

        from aiokafka import AIOKafkaProducer


        async def send_orders():
            producer = AIOKafkaProducer(bootstrap_servers="127.0.0.1:9092")
            await producer.start()
            try:
                for number in range(1, 4):
                    placed_at = datetime.now(timezone.utc).isoformat()
                    order = {"order_id": f"A-{number}", "items": number, "placed_at": placed_at}
                    await producer.send_and_wait("shop-orders", json.dumps(order).encode())
            finally:
                await producer.stop()


        if __name__ == "__main__":
            asyncio.run(send_orders())
        ```

    === "Builder"

        ```python title="docs/snippets/full/arrivals-from-data/recorded_then_live.py"
        """A tenth of the recorded orders, and then the messages of a Kafka topic, builder API.

        Needs the kafka extra and a broker: odctl up kafka-lite. send_orders.py sends messages.
        Run it with: python recorded_then_live.py
        """

        from desflow import ConsoleEgress, KafkaIngress, SimulationContext

        app = SimulationContext(sim_id="Shop", factor=1, random_seed=42)
        app.add_ingress(KafkaIngress("shop-orders", "127.0.0.1:9092", arrival="orders"))
        # A tenth of the recorded orders, and after the last one the messages of a topic
        app.add_arrival_replay(
            "orders",
            "local_replay_orders.csv",
            fraction=0.1,
            on_end="switch",
            stream={},
            spawn="pack",
        )


        @app.task(service_time=3)
        def pack(task_id, context, entity):
            return {"event_type": "packed", "order_id": entity.attributes["order_id"]}


        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until=120)
        ```

        ```text title="docs/snippets/full/arrivals-from-data/local_replay_orders.csv"
        time,order_id,items
        1.0,A1001,2
        2.3,A1002,1
        2.5,A1003,1
        3.6,A1004,1
        9.6,A1005,2
        9.7,A1006,4
        11.1,A1007,2
        11.3,A1008,4
        11.5,A1009,1
        18.9,A1010,1
        18.9,A1011,4
        21.2,A1012,2
        21.3,A1013,2
        22.2,A1014,2
        24.1,A1015,3
        26.2,A1016,2
        26.5,A1017,2
        27.7,A1018,1
        29.8,A1019,2
        31.5,A1020,4
        35.3,A1021,4
        37.5,A1022,4
        38.6,A1023,2
        42.6,A1024,2
        42.8,A1025,3
        44.7,A1026,3
        48.0,A1027,3
        50.3,A1028,1
        50.6,A1029,4
        51.1,A1030,3
        51.5,A1031,4
        52.9,A1032,1
        56.5,A1033,3
        57.5,A1034,3
        59.8,A1035,4
        60.0,A1036,1
        67.2,A1037,4
        70.2,A1038,1
        70.4,A1039,3
        73.0,A1040,4
        ```

        ```python title="docs/snippets/full/arrivals-from-data/send_orders.py"
        """Sends three orders to the Kafka topic shop-orders, while the shop runs.

        Needs the kafka extra and a broker: odctl up kafka-lite.
        Run it with: python send_orders.py
        """

        import asyncio
        import json
        from datetime import datetime, timezone

        from aiokafka import AIOKafkaProducer


        async def send_orders():
            producer = AIOKafkaProducer(bootstrap_servers="127.0.0.1:9092")
            await producer.start()
            try:
                for number in range(1, 4):
                    placed_at = datetime.now(timezone.utc).isoformat()
                    order = {"order_id": f"A-{number}", "items": number, "placed_at": placed_at}
                    await producer.send_and_wait("shop-orders", json.dumps(order).encode())
            finally:
                await producer.stop()


        if __name__ == "__main__":
            asyncio.run(send_orders())
        ```

    === "Low-level"

        ```python title="docs/snippets/full/arrivals-from-data/recorded_then_live_low_level.py"
        """A tenth of the recorded orders, and then the messages of a Kafka topic, low-level API.

        Needs the kafka extra and a broker: odctl up kafka-lite. send_orders.py sends messages.
        Run it with: python recorded_then_live_low_level.py
        """

        import itertools

        from desflow import (
            ConsoleEgress,
            DynamicRealtimeEnvironment,
            KafkaIngress,
            Sampler,
            SimParameter,
            SimulationContext,
            read_trace,
            replay_rows,
        )


        def pack(env, key, task_id, fields):
            def publish(value):
                env.publish_event(key, value, task="pack", instance=task_id)

            publish({"status": "started"})
            env.stats.task_started("pack", task_id)
            yield env.timeout(3)
            publish({"event_type": "packed", "order_id": fields["order_id"]})
            env.stats.task_finished("pack", task_id)


        def orders(env, sampler):
            """A tenth of the recorded orders, and then the messages of a topic."""
            task_ids = itertools.count()
            rows = replay_rows(
                read_trace("local_replay_orders.csv", time="time", unit="s"),
                fraction=0.1,
                generator=sampler.generator("arrival.orders.fraction"),
            )
            for row in rows:
                yield env.timeout(row.time - env.now)
                task_id = next(task_ids)
                env.process(pack(env, f"orders-{task_id + 1}", task_id, row.fields))
            while True:
                message = yield env.stream("orders")
                task_id = next(task_ids)
                env.process(pack(env, f"orders-{task_id + 1}", task_id, message))


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(SimParameter(sim_id="Shop"))
            return [env.process(orders(env, sampler))]


        # The desflow commands run this context, which has no connector of its own
        app = SimulationContext(sim_id="Shop", factor=1, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            env = DynamicRealtimeEnvironment(factor=1)
            env.setup_egress([ConsoleEgress(format="json")])
            env.setup_ingress([KafkaIngress("shop-orders", "127.0.0.1:9092", arrival="orders")])
            model(env, Sampler(seed=42))
            try:
                env.run(until=120)
            finally:
                env.teardown()
        ```

        ```text title="docs/snippets/full/arrivals-from-data/local_replay_orders.csv"
        time,order_id,items
        1.0,A1001,2
        2.3,A1002,1
        2.5,A1003,1
        3.6,A1004,1
        9.6,A1005,2
        9.7,A1006,4
        11.1,A1007,2
        11.3,A1008,4
        11.5,A1009,1
        18.9,A1010,1
        18.9,A1011,4
        21.2,A1012,2
        21.3,A1013,2
        22.2,A1014,2
        24.1,A1015,3
        26.2,A1016,2
        26.5,A1017,2
        27.7,A1018,1
        29.8,A1019,2
        31.5,A1020,4
        35.3,A1021,4
        37.5,A1022,4
        38.6,A1023,2
        42.6,A1024,2
        42.8,A1025,3
        44.7,A1026,3
        48.0,A1027,3
        50.3,A1028,1
        50.6,A1029,4
        51.1,A1030,3
        51.5,A1031,4
        52.9,A1032,1
        56.5,A1033,3
        57.5,A1034,3
        59.8,A1035,4
        60.0,A1036,1
        67.2,A1037,4
        70.2,A1038,1
        70.4,A1039,3
        73.0,A1040,4
        ```

        ```python title="docs/snippets/full/arrivals-from-data/send_orders.py"
        """Sends three orders to the Kafka topic shop-orders, while the shop runs.

        Needs the kafka extra and a broker: odctl up kafka-lite.
        Run it with: python send_orders.py
        """

        import asyncio
        import json
        from datetime import datetime, timezone

        from aiokafka import AIOKafkaProducer


        async def send_orders():
            producer = AIOKafkaProducer(bootstrap_servers="127.0.0.1:9092")
            await producer.start()
            try:
                for number in range(1, 4):
                    placed_at = datetime.now(timezone.utc).isoformat()
                    order = {"order_id": f"A-{number}", "items": number, "placed_at": placed_at}
                    await producer.send_and_wait("shop-orders", json.dumps(order).encode())
            finally:
                await producer.stop()


        if __name__ == "__main__":
            asyncio.run(send_orders())
        ```

??? example "Start an Entity from Each Message"

    === "YAML"

        ```yaml title="docs/snippets/yaml/stream_orders.yaml"
        # A shop that packs the orders another system sends. Each message on the Kafka topic
        # shop-orders starts one order, and its fields become its attributes. The run has
        # no end: stop it with Ctrl+C. Run it with: desflow run stream_orders.yaml
        simulation: {sim_id: Shop, factor: 1, random_seed: 42}

        resources:
          packers: {current_cap: 2, max_cap: 5}

        services:
          pack: {dist: lognormal, mean: 20, std: 5}

        ingress:
          # {"order_id": "A-17", "items": 3, "placed_at": "2027-01-04T09:30:00+00:00"}
          - type: Kafka
            arrival: orders
            config:
              topic: shop-orders
              bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}

        arrivals:
          orders:
            stream:
              fields: [order_id, items]
              time: placed_at
              max_lateness: 5 min
              on_late: drop
            key: {gen: attr, name: order_id}
            spawn: pack_order

        tasks:
          pack_order:
            service: pack
            resource: packers
            payload:
              event_type: order_packed
              order_id: {gen: attr, name: order_id}
              items: {gen: attr, name: items}

        egress:
          - type: Console
            config: {format: json}
        ```

        ```python title="docs/snippets/full/arrivals-from-data/send_orders.py"
        """Sends three orders to the Kafka topic shop-orders, while the shop runs.

        Needs the kafka extra and a broker: odctl up kafka-lite.
        Run it with: python send_orders.py
        """

        import asyncio
        import json
        from datetime import datetime, timezone

        from aiokafka import AIOKafkaProducer


        async def send_orders():
            producer = AIOKafkaProducer(bootstrap_servers="127.0.0.1:9092")
            await producer.start()
            try:
                for number in range(1, 4):
                    placed_at = datetime.now(timezone.utc).isoformat()
                    order = {"order_id": f"A-{number}", "items": number, "placed_at": placed_at}
                    await producer.send_and_wait("shop-orders", json.dumps(order).encode())
            finally:
                await producer.stop()


        if __name__ == "__main__":
            asyncio.run(send_orders())
        ```

    === "Builder"

        ```python title="docs/snippets/full/arrivals-from-data/stream_orders.py"
        """A shop that packs the orders another system sends, builder API.

        Each message on the Kafka topic shop-orders starts one order, and its fields become its
        attributes. The run has no end: stop it with Ctrl+C.
        Needs the kafka extra and a broker: odctl up kafka-lite. send_orders.py sends messages.
        Run it with: python stream_orders.py
        """

        from desflow import ConsoleEgress, KafkaIngress, SimulationContext
        from desflow.values import generator

        app = SimulationContext(sim_id="Shop", factor=1, random_seed=42)
        app.add_resource("packers", current_cap=2, max_cap=5)
        app.add_service("pack", dist="lognormal", mean=20, std=5)

        app.add_ingress(KafkaIngress("shop-orders", "127.0.0.1:9092", arrival="orders"))
        app.add_arrival_stream(
            "orders",
            fields=["order_id", "items"],
            time="placed_at",
            max_lateness="5 min",
            on_late="drop",
            key=generator({"gen": "attr", "name": "order_id"}),
            spawn="pack_order",
        )


        @app.task(service_id="pack", resource_id="packers")
        def pack_order(task_id, context, entity):
            return {"event_type": "order_packed", **entity.attributes}


        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run()
        ```

        ```python title="docs/snippets/full/arrivals-from-data/send_orders.py"
        """Sends three orders to the Kafka topic shop-orders, while the shop runs.

        Needs the kafka extra and a broker: odctl up kafka-lite.
        Run it with: python send_orders.py
        """

        import asyncio
        import json
        from datetime import datetime, timezone

        from aiokafka import AIOKafkaProducer


        async def send_orders():
            producer = AIOKafkaProducer(bootstrap_servers="127.0.0.1:9092")
            await producer.start()
            try:
                for number in range(1, 4):
                    placed_at = datetime.now(timezone.utc).isoformat()
                    order = {"order_id": f"A-{number}", "items": number, "placed_at": placed_at}
                    await producer.send_and_wait("shop-orders", json.dumps(order).encode())
            finally:
                await producer.stop()


        if __name__ == "__main__":
            asyncio.run(send_orders())
        ```

    === "Low-level"

        ```python title="docs/snippets/full/arrivals-from-data/stream_orders_low_level.py"
        """A shop that packs the orders another system sends, low-level API.

        Each message on the Kafka topic shop-orders starts one order, and its fields become its
        attributes. The run has no end: stop it with Ctrl+C.
        Needs the kafka extra and a broker: odctl up kafka-lite. send_orders.py sends messages.
        Run it with: python stream_orders_low_level.py
        """

        import itertools
        from datetime import datetime, timedelta, timezone

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            KafkaIngress,
            Sampler,
            SimParameter,
            SimulationContext,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            service={"pack": DistributionConfig(dist="lognormal", mean=20, std=5)},
            resources={"packers": CapacityConfig(current_cap=2, max_cap=5)},
        )


        def pack_order(env, sampler, packers, key, task_id, fields):
            """One order: it waits for a packer, is packed, and keeps the fields of its row."""
            path = "Shop.service.pack"

            def publish(value):
                env.publish_event(key, value, task="pack_order", instance=task_id)

            step = {"path_id": path, "sim_id": "Shop", "service": "pack"}
            publish({**step, "status": "queued"})
            env.stats.task_queued("pack_order", task_id)
            with packers.request() as request:
                yield request
                publish({**step, "status": "started"})
                env.stats.task_started("pack_order", task_id)
                yield env.timeout(sampler.sample(env.registry.get_config(path)))
                publish({"event_type": "order_packed", **fields})
                env.stats.task_finished("pack_order", task_id)


        def take_orders(env, sampler, packers):
            """Waits for each message of the arrival `orders`, and starts its order."""
            task_ids = itertools.count()
            while True:
                message = yield env.stream("orders")
                placed_at = datetime.fromisoformat(message["placed_at"])
                if datetime.now(timezone.utc) - placed_at > timedelta(minutes=5):
                    continue  # too late: dropped
                key = message["order_id"]
                fields = {"order_id": key, "items": message["items"]}
                env.process(pack_order(env, sampler, packers, key, next(task_ids), fields))


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            packers = DynamicResource(env, "Shop", "packers")
            return [env.process(take_orders(env, sampler, packers))]


        # The desflow commands run this context, which has no connector of its own
        app = SimulationContext(sim_id="Shop", factor=1, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            env = DynamicRealtimeEnvironment(factor=1)
            env.setup_egress([ConsoleEgress(format="json")])
            env.setup_ingress([KafkaIngress("shop-orders", "127.0.0.1:9092", arrival="orders")])
            model(env, Sampler(seed=42))
            try:
                env.run()
            finally:
                env.teardown()
        ```

        ```python title="docs/snippets/full/arrivals-from-data/send_orders.py"
        """Sends three orders to the Kafka topic shop-orders, while the shop runs.

        Needs the kafka extra and a broker: odctl up kafka-lite.
        Run it with: python send_orders.py
        """

        import asyncio
        import json
        from datetime import datetime, timezone

        from aiokafka import AIOKafkaProducer


        async def send_orders():
            producer = AIOKafkaProducer(bootstrap_servers="127.0.0.1:9092")
            await producer.start()
            try:
                for number in range(1, 4):
                    placed_at = datetime.now(timezone.utc).isoformat()
                    order = {"order_id": f"A-{number}", "items": number, "placed_at": placed_at}
                    await producer.send_and_wait("shop-orders", json.dumps(order).encode())
            finally:
                await producer.stop()


        if __name__ == "__main__":
            asyncio.run(send_orders())
        ```
