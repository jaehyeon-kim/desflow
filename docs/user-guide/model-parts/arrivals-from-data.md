# Arrivals from Data

This page shows how entities enter a model from data in place of a distribution: from the rows of a recorded day, or from the messages that another system sends while the simulation runs.

---

## What It Is

| Arrival | Each entity comes from | Use it to |
|---|---|---|
| `replay` | one row of a file, a query or a list, at the time the row gives | run the model on a day that has happened, and compare it with what happened |
| `stream` | one message, at the moment it is read | keep the model beside the real system, with its real orders |

Either way the fields of the row or the message become the entity's attributes, so a task can read them. Everything after the arrival is an ordinary model: you can add a packer, or slow one down, and see what the same orders would have met.

An arrival drawn from a distribution is on [Arrivals and Services](arrivals-and-services.md). [Local Replay](../../learn/inputs/local-replay.md), in the tutorial, compares a recorded morning with a model of it.

---

## How to Use It

### Replay

Each row of a CSV or Parquet file, or of a list of dicts, becomes one entity at the row's time. The fields named in `fields` become the entity's attributes, or all of them when you leave it out. Here each row of `local_replay_orders.csv` is an order, at its time in seconds from the start of the run:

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

`unit` is `ms`, `s`, `min` or `h` from the start of the run, or `timestamp` for a date and time, which is placed on the run's clock from `logical_start_time`.

### Read the Rows from Storage or a Database

`filesystem` reads a file on object storage. It takes the same settings as the [storage sinks](../live-runs-and-connectors/egress.md#parquet-and-json-lines), and needs the `parquet` extra:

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

    Read the file with PyArrow, and give its rows to `read_trace`, which takes a list of dicts.

`query` reads the rows of a PostgreSQL query, and `dsn` names the database. The query needs an `ORDER BY` on the time column. With `unit: timestamp`, the `logical_start_time` of the run is the date and time of its second 0, so set it to the start of the day the query reads. It needs the `postgres` extra:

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

    Run the query with a PostgreSQL driver, and give its rows to `read_trace`, which takes a list of dicts.

### Replay a Share of the Rows, or Go On after the Last

`fraction` keeps each row with that probability, which gives a smaller day of the same shape. `on_end` says what follows the last row:

- `stop`, the default, ends the arrival.
- `loop` starts the rows again. Each pass is later by the time from the first row to the last, plus the mean gap between two rows. Give the run an `until`, or in YAML the arrival a `max_events`, because a loop has no end.
- `switch` goes on with the `dist` or the `stream` written beside `replay`, from the time of the last row.

This arrival starts from a tenth of the recorded orders and then follows the live ones. The stream needs its connector too, as the next section shows:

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

### Start an Entity from Each Message

A `stream` needs two parts: a connector under `ingress` that names the arrival, and the arrival that says what to do with each message. The shop of [`stream_orders.yaml`](https://github.com/jaehyeon-kim/desflow/blob/main/docs/snippets/yaml/stream_orders.yaml) packs the orders that another system writes to the Kafka topic `shop-orders`, such as `{"order_id": "A-17", "items": 3, "placed_at": "2027-01-04T09:30:00+00:00"}`:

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

    A process yields `env.stream("orders")`, which gives the next message. The connector is one of [Ingress](../live-runs-and-connectors/ingress.md), or a class of your own:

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

The keys of `stream` are:

- `fields` is the fields each entity carries, or `all`. A message that lacks one is skipped with a warning.
- `time` is the field with the date and time of the message.
- `max_lateness` is how much older than the simulation's clock a message may be. It needs `time`.
- `on_late` is what happens to an older one: `keep` starts its entity all the same, and `drop` leaves it out.

The Kafka and Redis connectors take an `arrival`. A connector without one changes parameters, as [Ingress](../live-runs-and-connectors/ingress.md) shows, and a model can have both.

---

## How It Works

**Replay.** The rows are read and checked when the run starts, and they must be in time order:

- Rows at equal times arrive at that time, in the order of the file.
- A row before the start stops the run, and rows at or after `until` never arrive.
- A row without a valid time stops the run, unless `on_invalid` is `skip`, which leaves it out with a warning.
- After the last row, the arrival stops and logs one INFO line, unless `on_end` says otherwise.

Text that is a number, such as `12` or `1e5`, becomes one, because a CSV file holds text only. The same holds for a text column of a Parquet file and for a list of dicts, so an id such as `00123` becomes 123 there. A query keeps the types of its columns. `1_0`, `nan` and `0x1` stay text, and as a time they are refused. A CSV file may start with a byte order mark. A row with more or fewer values than the header, and a header that names a column twice, are refused with the row or the column named.

`fraction` draws from a random stream of its own, so the rows it keeps are the same in each run with one seed, and no other draw changes.

**Stream.** A message starts its entity at the simulation time at which it is read, at most 0.1 simulation seconds after it came. The time inside the message does not move the entity: it only decides whether the message is late. Messages and parameter changes from one connector are applied in the order they came. Kafka keeps the order within a partition only, so messages that must keep theirs need one key or a topic with one partition.

- A message starts nobody when an entity with its `key` is still in the model, or while the arrival is switched off.
- A message that cannot be read, or that has no valid `time`, is skipped with a warning.
- At the end, the log gives the number of messages that were skipped or late.
- A run with a `go_live_at` holds the messages until it is live.

---

## Stability and Limits

- **A stream needs a paced run.** It is refused at `factor` 0 unless the run has a `go_live_at`, because a run that does not wait would end before the first message.
- **A run with a stream has no end of its own.** Give it an `until`, or stop it with Ctrl+C or on the server.
- **Replications, experiments and `desflow run --sample`** connect to no service, so a stream starts nobody there, with one warning. A replay works, and a query or a file on object storage is read once for the whole study.
- **A replayed or streamed arrival has no parameters,** so it has no path in the registry and no rate to change. The `dist` that follows a replay with `on_end: switch` has its path as usual, such as `Shop.arrival.orders.rate`.
- **A Kafka connector without a `group_id`** reads the messages that come after it connects. With a `group_id` in its `config`, a new run goes on after the last message that was read. A message that was read but had started no entity when the run ended is lost: the log gives their number, and Kafka does not send them again.
- **A replay repeats the arrivals, not the day.** The service times are still drawn, so a difference from the recorded day can come from them.

---

## Example: Local Replay

The `local-replay` example has one packer and the 40 orders of a recorded morning, which it replays from a CSV file at their times. The last order arrives at 73 seconds. It needs no Docker service and ends on its own after 120 simulation seconds.

The tutorial page [Local Replay](../../learn/inputs/local-replay.md) teaches these features step by step.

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
