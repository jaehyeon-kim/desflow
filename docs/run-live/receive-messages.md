# Receive Messages (Ingress)

An **ingress connector** receives changes from outside the run and applies them to its parameters, or starts an order for each message. The source is a file, a Kafka topic, a Redis channel, a PostgreSQL table or a schedule in the code.

---

## Connector Types

| Connector | `type` | Source | Message | Extra |
|---|---|---|---|---|
| `LocalIngress` | `Local` | a schedule in the code | `(delay in wall-clock seconds, path, value)` | none |
| `FileIngress` | `File` | a YAML file you edit | `path: value` lines | none |
| `KafkaIngress` | `Kafka` | a topic | a JSON object `{"path": ..., "value": ...}` | `kafka` |
| `RedisIngress` | `Redis` | a Pub/Sub channel | the same JSON object | `redis` |
| `PostgresIngress` | `Postgres` | a table, polled | a row with the columns `path` and `value`, the value as JSON text | `postgres` |

**Start with `File`.** It needs nothing, and you see the effect a second after you save. A change is always a [path](change-values-live.md#find-the-path) and a new value.

A Kafka or Redis message can also bring an order into the shop. Then the connector has an `arrival`, as [Messages That Start Orders](#messages-that-start-orders) shows.

All connectors in and out of a run:

![Parameter changes from outside reach the registry through LocalIngress, FileIngress, KafkaIngress, RedisIngress or PostgresIngress, and messages from Kafka and Redis reach the arrivals; records from tasks and processes leave through ConsoleEgress, KafkaEgress, ParquetStorageEgress, JsonlStorageEgress, RedisEgress, PostgresEgress, IcebergStorageEgress, HttpEgress, OtlpEgress or InMemoryEgress](../assets/diagrams/connectors-overview.png)

A connector you do not have installed is named in an error with the `pip install` command. [YAML Keys](../reference/yaml-keys.md#ingress) lists all settings.

---

## File

=== "YAML"

    ```yaml title="docs/snippets/full/ingress/file_ingress.yaml:file-ingress"
    # Applies an entry of params.yaml when it first appears or its value changes
    - type: File
      config: {path: params.yaml, poll: 1.0}
    ```

=== "Builder"

    ```python title="docs/snippets/full/ingress/file_ingress.py:file-ingress"
    # Applies an entry of params.yaml when it first appears or its value changes
    app.add_ingress(FileIngress("params.yaml", poll=1.0))
    ```

=== "Low-level"

    ```python title="docs/snippets/full/ingress/file_ingress_low_level.py:file-ingress"
    # Applies an entry of params.yaml when it first appears or its value changes
    env.setup_ingress([FileIngress("params.yaml", poll=1.0)])
    ```

Write one path on each line:

```text
Shop.resources.packers.current_cap: 3
Shop.arrival.orders.rate: 0.5
```

- What is in the file at the start applies at once.
- After that, a line applies when its value changes. Deleting a line changes nothing.
- A file that does not exist yet is waited for. One with a mistake in it is skipped with a warning, until you save it again.

---

## Kafka

=== "YAML"

    ```yaml title="docs/snippets/full/ingress/kafka_ingress.yaml:kafka-ingress"
    # Reads {"path": ..., "value": ...} messages from the sim-config topic
    - type: Kafka
      config:
        topic: sim-config
        bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}
    ```

=== "Builder"

    ```python title="docs/snippets/full/ingress/kafka_ingress.py:kafka-ingress"
    # Reads {"path": ..., "value": ...} messages from the sim-config topic
    app.add_ingress(KafkaIngress(topic="sim-config", bootstrap_servers="127.0.0.1:9092"))
    ```

=== "Low-level"

    ```python title="docs/snippets/full/ingress/kafka_ingress_low_level.py:kafka-ingress"
    # Reads {"path": ..., "value": ...} messages from the sim-config topic
    env.setup_ingress(
        [KafkaIngress(topic="sim-config", bootstrap_servers="127.0.0.1:9092")]
    )
    ```

The message is a JSON object: `{"path": "Shop.arrival.orders.rate", "value": 0.5}`. To send one from Python, for a model of any form:

```python title="docs/snippets/pages/live_parameters_kafka.py"
"""Sets the packers capacity of the running Kafka example.

`KafkaAdminConnector.send_config` publishes `{"path": ..., "value": ...}` to the
topic `KafkaIngress` reads, `sim-config` in the example. Call `set_packer_capacity(3)`
while the example runs.
"""

import asyncio

from desflow import KafkaAdminConnector


def set_packer_capacity(value: int) -> None:
    admin = KafkaAdminConnector(bootstrap_servers="127.0.0.1:9092")
    asyncio.run(
        admin.send_config("sim-config", "Shop.resources.packers.current_cap", value)
    )
```

Or with any Kafka client:

```python title="docs/snippets/full/ingress/send_with_kafka.py:kafka"
async def send_with_kafka(rate: float) -> None:
    """A JSON object with path and value, to the topic KafkaIngress reads."""
    from aiokafka import AIOKafkaProducer

    producer = AIOKafkaProducer(bootstrap_servers="127.0.0.1:9092")
    await producer.start()
    try:
        message = {"path": "Shop.arrival.orders.rate", "value": rate}
        await producer.send_and_wait("sim-config", json.dumps(message).encode())
    finally:
        await producer.stop()
```

The topic is created if it is missing. `topic_policy: manual` leaves that to you, and `drop_and_create` empties it at each start. This happens even in a preview with `desflow run --stdout`, so be careful with it.

A run reads only the messages that arrive while it listens. With a `group_id`, Kafka remembers how far the group has read, and the next run goes on from there.

For messages in Avro, JSON Schema or Protobuf, see [Avro and Schema Registry](../generate-and-send-data/kafka/avro-and-schema-registry.md) and [JSON Schema, Protobuf, Glue](../generate-and-send-data/kafka/json-schema-protobuf-glue.md). For a password or certificates, see [Connect to Secure Kafka](../generate-and-send-data/kafka/connect-to-secure-kafka.md).

---

## Redis

The same message on a Pub/Sub channel:

=== "YAML"

    ```yaml title="docs/snippets/full/ingress/redis_ingress.yaml:redis-ingress"
    # Reads {"path": ..., "value": ...} messages from a Pub/Sub channel
    - type: Redis
      config:
        url: redis://user:password@127.0.0.1:6379/0
        channel_name: simulation_params
    ```

=== "Builder"

    ```python title="docs/snippets/full/ingress/redis_ingress.py:redis-ingress"
    # Reads {"path": ..., "value": ...} messages from a Pub/Sub channel
    app.add_ingress(
        RedisIngress(
            "redis://user:password@127.0.0.1:6379/0", channel_name="simulation_params"
        )
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/full/ingress/redis_ingress_low_level.py:redis-ingress"
    # Reads {"path": ..., "value": ...} messages from a Pub/Sub channel
    env.setup_ingress(
        [
            RedisIngress(
                "redis://user:password@127.0.0.1:6379/0",
                channel_name="simulation_params",
            )
        ]
    )
    ```

To send one:

```python title="docs/snippets/full/ingress/send_with_redis.py:redis"
async def send_with_redis(rate: float) -> None:
    """The same JSON object, published to the channel RedisIngress subscribes to."""
    import redis.asyncio as redis

    client = redis.from_url("redis://user:password@127.0.0.1:6379/0")
    message = {"path": "Shop.arrival.orders.rate", "value": rate}
    await client.publish("simulation_params", json.dumps(message))
    await client.aclose()
```

Or from a shell, while the [Redis example](../examples/complete-models/redis.md) runs:

```bash
# Change the order arrival rate of the running simulation
docker exec -it valkey valkey-cli --user user --pass password PUBLISH simulation_params '{"path": "Shop.arrival.orders.rate", "value": 10.0}'
```

---

## PostgreSQL

Each change is a row in a table. desflow looks for new rows every 2 seconds:

=== "YAML"

    ```yaml title="docs/snippets/full/ingress/postgres_ingress.yaml:postgres-ingress"
    # Applies new rows (path, value) of simulation_params, checking every 2 seconds
    - type: Postgres
      config:
        connection_dsn: postgresql://user:password@127.0.0.1:5432/odctl
        table_name: simulation_params
        poll_interval: 2.0
    ```

=== "Builder"

    ```python title="docs/snippets/full/ingress/postgres_ingress.py:postgres-ingress"
    # Applies new rows (path, value) of simulation_params, checking every 2 seconds
    app.add_ingress(
        PostgresIngress(
            "postgresql://user:password@127.0.0.1:5432/odctl",
            table_name="simulation_params",
            poll_interval=2.0,
        )
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/full/ingress/postgres_ingress_low_level.py:postgres-ingress"
    # Applies new rows (path, value) of simulation_params, checking every 2 seconds
    env.setup_ingress(
        [
            PostgresIngress(
                "postgresql://user:password@127.0.0.1:5432/odctl",
                table_name="simulation_params",
                poll_interval=2.0,
            )
        ]
    )
    ```

To send one, insert a row:

```python title="docs/snippets/full/ingress/send_with_postgres.py:postgres"
async def send_with_postgres(rate: float) -> None:
    """A row in the table PostgresIngress polls; value is JSON text."""
    import asyncpg

    conn = await asyncpg.connect("postgresql://user:password@127.0.0.1:5432/odctl")
    try:
        await conn.execute(
            "INSERT INTO simulation_params (path, value) VALUES ($1, $2)",
            "Shop.arrival.orders.rate",
            json.dumps(rate),
        )
    finally:
        await conn.close()
```

Or from a shell, while the [PostgreSQL example](../examples/complete-models/postgresql.md) runs:

```bash
# Change the order arrival rate of the running simulation
docker exec -it postgres psql -U user -d odctl -c "INSERT INTO simulation_params (path, value) VALUES ('Shop.arrival.orders.rate', '5.0');"
```

The table is created if it is missing, with an index on the rows that wait. A row that was used is marked with `is_applied` and stays, so you can see later who changed what. **When you start the run again, it takes over the last value of each path.** Empty the table if you do not want that.

---

## Local Schedule

For a demo that runs by itself, give the changes in the model. The delay is in real seconds:

=== "YAML"

    ```yaml title="docs/snippets/full/ingress/local_ingress.yaml:local-ingress"
    # 10 wall-clock seconds after the start, set the packers capacity to 3
    - type: Local
      config: {schedule: [[10.0, Shop.resources.packers.current_cap, 3]]}
    ```

=== "Builder"

    ```python title="docs/snippets/full/ingress/local_ingress.py:local-ingress"
    # 10 wall-clock seconds after the start, set the packers capacity to 3
    app.add_ingress(
        LocalIngress(schedule=[(10.0, "Shop.resources.packers.current_cap", 3)])
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/full/ingress/local_ingress_low_level.py:local-ingress"
    # 10 wall-clock seconds after the start, set the packers capacity to 3
    env.setup_ingress(
        [LocalIngress(schedule=[(10.0, "Shop.resources.packers.current_cap", 3)])]
    )
    ```

For an experiment, take a [scenario](../build-a-model/when-things-happen/scenarios-and-incidents.md) instead. It lands at exactly the same simulated time in every run.

---

## Messages That Start Orders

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

    A process yields `env.stream("orders")`, which gives the next message. The connector is one of this page, or a class of your own:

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

- A message starts nobody while an order with the same `key` is still in the model, or while the arrival is off.
- A message that cannot be read is skipped with a warning. At the end, the log says how many were skipped or late.
- Kafka keeps the order of messages only within one partition. If the order matters, give them one key.
- Without a `group_id`, Kafka gives you only the messages that come after the run connects. With one, a new run goes on where the last one stopped. Messages that were read but had not started an order are lost, and the log says how many.
- Replications, experiments and `--sample` connect to nothing, so a stream starts nobody there.

A connector without an `arrival` changes parameters instead. A model can have both.

---

## Rules for Messages

### Time of a Change

![A JSON message on the Kafka topic sim-config is decoded by KafkaIngress on the ingress thread, which puts the path and value on the ingress queue; on the SimPy thread, the ingress monitor applies what is queued every 0.1 simulation seconds with registry.update](../assets/diagrams/ingress-message.png)

A message waits until the model looks. In real time that is ten times in each simulated second, so almost at once. At `factor: 0` it looks less often, down to once a simulated minute, because the time passes too fast for a message to arrive between two looks.

- **Two runs with the same messages can differ**, because the messages do not arrive at exactly the same simulated time.
- **At `factor: 0` the run may be over before the first change comes.** Use `factor: 1.0` for live changes.
- **Set `until`.** A run that only listens has nothing to do and ends at once. Ctrl+C ends it earlier.

### Invalid Messages

An invalid message is skipped with one line in the log, and the run goes on. The path or the value may be missing, or the path may not exist. So look in the log when nothing happens. Only a schema registry that refuses your password stops the connector.

When Kafka or PostgreSQL is away, the connector connects again and goes on where it stopped. Redis Pub/Sub keeps no messages, so what is sent meanwhile is missed.

For another source, write a connector: one class with one method. [Custom Connectors](../generate-and-send-data/write-records-out/custom-connectors.md).

---

## Example: File Steering

One packer has more orders than the capacity allows. Change the 1 in `params.yaml`, one folder above the model, to 5 while the run goes on, and watch the queue get shorter. It needs no other service and ends after a minute.

=== "YAML"

    ```yaml title="examples/yaml/file.yaml:file-ingress"
    ingress:
      # A relative path is relative to the folder the command runs in
      - type: File
        config: {path: ../params.yaml}
    ```

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get file --api yaml
        cd file/yaml

        # 3. Run it
        desflow run file.yaml
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get file --api yaml
        cd file/yaml

        # 3. Run it
        desflow run file.yaml
        ```

=== "Builder"

    ```python title="examples/builder/file_example.py:file-ingress"
    # Applies an entry of the file when it first appears or its value changes
    .add_ingress(FileIngress(PARAMS_FILE))
    ```

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get file --api builder
        cd file/builder

        # 3. Run it
        uv run --no-project --with desflow file_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get file --api builder
        cd file/builder

        # 3. Run it
        python file_example.py
        ```

=== "Low-level"

    ```python title="examples/low-level/file_example.py:file-ingress"
    # Applies an entry of the file when it first appears or its value changes
    env.setup_ingress([FileIngress(PARAMS_FILE)])
    ```

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get file --api low-level
        cd file/low-level

        # 3. Run it
        uv run --no-project --with desflow file_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get file --api low-level
        cd file/low-level

        # 3. Run it
        python file_example.py
        ```

---

## Full Files

??? example "File"

    === "YAML"

        ```yaml title="docs/snippets/full/ingress/file_ingress.yaml"
        # A shop that you change through a text file while it runs.
        #
        # Write Shop.resources.packers.current_cap: 3 into params.yaml, in the folder you start
        # it from. Runs for a minute in real time.
        #
        # Run it with: desflow run file_ingress.yaml
        simulation: {sim_id: Shop, factor: 1, random_seed: 42}

        egress:
          - {type: Console}

        ingress:
          # Applies an entry of params.yaml when it first appears or its value changes
          - type: File
            config: {path: params.yaml, poll: 1.0}

        stats: {level: minimal, interval: 5}

        resources:
          packers: {current_cap: 1, max_cap: 5}

        services:
          packing: {dist: constant, value: 1.5}

        arrivals:
          # An order every 2 seconds on average
          orders: {dist: exponential, rate: 0.5, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload:
              event_type: order_packed
              order_id: {gen: sequence, start: 1}

        run: {until: 60}
        ```

    === "Builder"

        ```python title="docs/snippets/full/ingress/file_ingress.py"
        """A shop that you change through a text file while it runs, builder API.

        Write Shop.resources.packers.current_cap: 3 into params.yaml, in the folder you start
        it from. Runs for a minute in real time.

        Run it with: python file_ingress.py
        """

        from desflow import ConsoleEgress, FileIngress, SimulationContext

        app = SimulationContext(sim_id="Shop", factor=1, random_seed=42)
        app.add_resource("packers", current_cap=1, max_cap=5)
        app.add_service("packing", dist="constant", value=1.5)
        # An order every 2 seconds on average
        app.add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")
        app.with_stats("minimal", interval=5)
        app.add_egress(ConsoleEgress(format="json"))

        # Applies an entry of params.yaml when it first appears or its value changes
        app.add_ingress(FileIngress("params.yaml", poll=1.0))


        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id):
            return {"event_type": "order_packed", "order_id": task_id + 1}


        if __name__ == "__main__":
            app.run(until=60)
        ```

    === "Low-level"

        ```python title="docs/snippets/full/ingress/file_ingress_low_level.py"
        """A shop that you change through a text file while it runs, low-level API.

        Write Shop.resources.packers.current_cap: 3 into params.yaml, in the folder you start
        it from. Runs for a minute in real time.

        Run it with: python file_ingress_low_level.py
        """

        import itertools

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            FileIngress,
            Sampler,
            SimParameter,
            SimulationContext,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            # An order every 2 seconds on average
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
            service={
                "packing": DistributionConfig(dist="constant", value=1.5),
            },
            resources={"packers": CapacityConfig(current_cap=1, max_cap=5)},
        )


        def pack_order(env, sampler, packers, task_id):
            """One order: it waits for a packer, is packed, and reports each step."""
            key = f"orders-{task_id + 1}"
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
                publish({"event_type": "order_packed", "order_id": task_id + 1})
                env.stats.task_finished("pack_order", task_id)


        def orders(env, sampler, packers):
            gap = env.registry.get_config("Shop.arrival.orders")
            for task_id in itertools.count():
                yield env.timeout(sampler.sample(gap))
                env.process(pack_order(env, sampler, packers, task_id))


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            packers = DynamicResource(env, "Shop", "packers")
            return [env.process(orders(env, sampler, packers))]


        # The desflow commands run this context, which has no connector of its own
        app = SimulationContext(sim_id="Shop", factor=1, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            env = DynamicRealtimeEnvironment(factor=1)
            env.setup_egress([ConsoleEgress(format="json")])
            # Applies an entry of params.yaml when it first appears or its value changes
            env.setup_ingress([FileIngress("params.yaml", poll=1.0)])
            env.setup_stats("Shop", "minimal", interval=5)
            model(env, Sampler(seed=42))
            try:
                env.run(until=60)
            finally:
                env.teardown()
        ```

??? example "Kafka"

    === "YAML"

        ```yaml title="docs/snippets/full/ingress/kafka_ingress.yaml"
        # A shop that is changed by messages on a Kafka topic.
        #
        # Needs the kafka extra and a broker: odctl up kafka-lite. Runs for a minute in real
        # time.
        #
        # Run it with: desflow run kafka_ingress.yaml
        simulation: {sim_id: Shop, factor: 1, random_seed: 42}

        egress:
          - {type: Console}

        ingress:
          # Reads {"path": ..., "value": ...} messages from the sim-config topic
          - type: Kafka
            config:
              topic: sim-config
              bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}

        stats: {level: minimal, interval: 5}

        resources:
          packers: {current_cap: 1, max_cap: 5}

        services:
          packing: {dist: constant, value: 1.5}

        arrivals:
          # An order every 2 seconds on average
          orders: {dist: exponential, rate: 0.5, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload:
              event_type: order_packed
              order_id: {gen: sequence, start: 1}

        run: {until: 60}
        ```

        ```python title="docs/snippets/full/ingress/send_with_kafka.py"
        """Sends one new arrival rate to the shop of the Kafka example, while it runs.

        Needs the kafka extra and a broker: odctl up kafka-lite.
        Run it with: python send_with_kafka.py
        """

        import asyncio
        import json


        async def send_with_kafka(rate: float) -> None:
            """A JSON object with path and value, to the topic KafkaIngress reads."""
            from aiokafka import AIOKafkaProducer

            producer = AIOKafkaProducer(bootstrap_servers="127.0.0.1:9092")
            await producer.start()
            try:
                message = {"path": "Shop.arrival.orders.rate", "value": rate}
                await producer.send_and_wait("sim-config", json.dumps(message).encode())
            finally:
                await producer.stop()


        if __name__ == "__main__":
            asyncio.run(send_with_kafka(1.5))
        ```

        ```python title="docs/snippets/pages/live_parameters_kafka.py"
        """Sets the packers capacity of the running Kafka example.

        `KafkaAdminConnector.send_config` publishes `{"path": ..., "value": ...}` to the
        topic `KafkaIngress` reads, `sim-config` in the example. Call `set_packer_capacity(3)`
        while the example runs.
        """

        import asyncio

        from desflow import KafkaAdminConnector


        def set_packer_capacity(value: int) -> None:
            admin = KafkaAdminConnector(bootstrap_servers="127.0.0.1:9092")
            asyncio.run(
                admin.send_config("sim-config", "Shop.resources.packers.current_cap", value)
            )
        ```

    === "Builder"

        ```python title="docs/snippets/full/ingress/kafka_ingress.py"
        """A shop that is changed by messages on a Kafka topic, builder API.

        Needs the kafka extra and a broker: odctl up kafka-lite. Runs for a minute in real
        time.

        Run it with: python kafka_ingress.py
        """

        from desflow import ConsoleEgress, KafkaIngress, SimulationContext

        app = SimulationContext(sim_id="Shop", factor=1, random_seed=42)
        app.add_resource("packers", current_cap=1, max_cap=5)
        app.add_service("packing", dist="constant", value=1.5)
        # An order every 2 seconds on average
        app.add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")
        app.with_stats("minimal", interval=5)
        app.add_egress(ConsoleEgress(format="json"))

        # Reads {"path": ..., "value": ...} messages from the sim-config topic
        app.add_ingress(KafkaIngress(topic="sim-config", bootstrap_servers="127.0.0.1:9092"))


        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id):
            return {"event_type": "order_packed", "order_id": task_id + 1}


        if __name__ == "__main__":
            app.run(until=60)
        ```

        ```python title="docs/snippets/full/ingress/send_with_kafka.py"
        """Sends one new arrival rate to the shop of the Kafka example, while it runs.

        Needs the kafka extra and a broker: odctl up kafka-lite.
        Run it with: python send_with_kafka.py
        """

        import asyncio
        import json


        async def send_with_kafka(rate: float) -> None:
            """A JSON object with path and value, to the topic KafkaIngress reads."""
            from aiokafka import AIOKafkaProducer

            producer = AIOKafkaProducer(bootstrap_servers="127.0.0.1:9092")
            await producer.start()
            try:
                message = {"path": "Shop.arrival.orders.rate", "value": rate}
                await producer.send_and_wait("sim-config", json.dumps(message).encode())
            finally:
                await producer.stop()


        if __name__ == "__main__":
            asyncio.run(send_with_kafka(1.5))
        ```

        ```python title="docs/snippets/pages/live_parameters_kafka.py"
        """Sets the packers capacity of the running Kafka example.

        `KafkaAdminConnector.send_config` publishes `{"path": ..., "value": ...}` to the
        topic `KafkaIngress` reads, `sim-config` in the example. Call `set_packer_capacity(3)`
        while the example runs.
        """

        import asyncio

        from desflow import KafkaAdminConnector


        def set_packer_capacity(value: int) -> None:
            admin = KafkaAdminConnector(bootstrap_servers="127.0.0.1:9092")
            asyncio.run(
                admin.send_config("sim-config", "Shop.resources.packers.current_cap", value)
            )
        ```

    === "Low-level"

        ```python title="docs/snippets/full/ingress/kafka_ingress_low_level.py"
        """A shop that is changed by messages on a Kafka topic, low-level API.

        Needs the kafka extra and a broker: odctl up kafka-lite. Runs for a minute in real
        time.

        Run it with: python kafka_ingress_low_level.py
        """

        import itertools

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
            # An order every 2 seconds on average
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
            service={
                "packing": DistributionConfig(dist="constant", value=1.5),
            },
            resources={"packers": CapacityConfig(current_cap=1, max_cap=5)},
        )


        def pack_order(env, sampler, packers, task_id):
            """One order: it waits for a packer, is packed, and reports each step."""
            key = f"orders-{task_id + 1}"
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
                publish({"event_type": "order_packed", "order_id": task_id + 1})
                env.stats.task_finished("pack_order", task_id)


        def orders(env, sampler, packers):
            gap = env.registry.get_config("Shop.arrival.orders")
            for task_id in itertools.count():
                yield env.timeout(sampler.sample(gap))
                env.process(pack_order(env, sampler, packers, task_id))


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            packers = DynamicResource(env, "Shop", "packers")
            return [env.process(orders(env, sampler, packers))]


        # The desflow commands run this context, which has no connector of its own
        app = SimulationContext(sim_id="Shop", factor=1, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            env = DynamicRealtimeEnvironment(factor=1)
            env.setup_egress([ConsoleEgress(format="json")])
            # Reads {"path": ..., "value": ...} messages from the sim-config topic
            env.setup_ingress(
                [KafkaIngress(topic="sim-config", bootstrap_servers="127.0.0.1:9092")]
            )
            env.setup_stats("Shop", "minimal", interval=5)
            model(env, Sampler(seed=42))
            try:
                env.run(until=60)
            finally:
                env.teardown()
        ```

        ```python title="docs/snippets/full/ingress/send_with_kafka.py"
        """Sends one new arrival rate to the shop of the Kafka example, while it runs.

        Needs the kafka extra and a broker: odctl up kafka-lite.
        Run it with: python send_with_kafka.py
        """

        import asyncio
        import json


        async def send_with_kafka(rate: float) -> None:
            """A JSON object with path and value, to the topic KafkaIngress reads."""
            from aiokafka import AIOKafkaProducer

            producer = AIOKafkaProducer(bootstrap_servers="127.0.0.1:9092")
            await producer.start()
            try:
                message = {"path": "Shop.arrival.orders.rate", "value": rate}
                await producer.send_and_wait("sim-config", json.dumps(message).encode())
            finally:
                await producer.stop()


        if __name__ == "__main__":
            asyncio.run(send_with_kafka(1.5))
        ```

        ```python title="docs/snippets/pages/live_parameters_kafka.py"
        """Sets the packers capacity of the running Kafka example.

        `KafkaAdminConnector.send_config` publishes `{"path": ..., "value": ...}` to the
        topic `KafkaIngress` reads, `sim-config` in the example. Call `set_packer_capacity(3)`
        while the example runs.
        """

        import asyncio

        from desflow import KafkaAdminConnector


        def set_packer_capacity(value: int) -> None:
            admin = KafkaAdminConnector(bootstrap_servers="127.0.0.1:9092")
            asyncio.run(
                admin.send_config("sim-config", "Shop.resources.packers.current_cap", value)
            )
        ```

??? example "Redis"

    === "YAML"

        ```yaml title="docs/snippets/full/ingress/redis_ingress.yaml"
        # A shop that is changed by messages on a Redis channel.
        #
        # Needs the redis extra and a server: odctl up valkey. Runs for a minute in real time.
        #
        # Run it with: desflow run redis_ingress.yaml
        simulation: {sim_id: Shop, factor: 1, random_seed: 42}

        egress:
          - {type: Console}

        ingress:
          # Reads {"path": ..., "value": ...} messages from a Pub/Sub channel
          - type: Redis
            config:
              url: redis://user:password@127.0.0.1:6379/0
              channel_name: simulation_params

        stats: {level: minimal, interval: 5}

        resources:
          packers: {current_cap: 1, max_cap: 5}

        services:
          packing: {dist: constant, value: 1.5}

        arrivals:
          # An order every 2 seconds on average
          orders: {dist: exponential, rate: 0.5, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload:
              event_type: order_packed
              order_id: {gen: sequence, start: 1}

        run: {until: 60}
        ```

        ```python title="docs/snippets/full/ingress/send_with_redis.py"
        """Sends one new arrival rate to the shop of the Redis example, while it runs.

        Needs the redis extra and a server: odctl up valkey.
        Run it with: python send_with_redis.py
        """

        import asyncio
        import json


        async def send_with_redis(rate: float) -> None:
            """The same JSON object, published to the channel RedisIngress subscribes to."""
            import redis.asyncio as redis

            client = redis.from_url("redis://user:password@127.0.0.1:6379/0")
            message = {"path": "Shop.arrival.orders.rate", "value": rate}
            await client.publish("simulation_params", json.dumps(message))
            await client.aclose()


        if __name__ == "__main__":
            asyncio.run(send_with_redis(1.5))
        ```

    === "Builder"

        ```python title="docs/snippets/full/ingress/redis_ingress.py"
        """A shop that is changed by messages on a Redis channel, builder API.

        Needs the redis extra and a server: odctl up valkey. Runs for a minute in real time.

        Run it with: python redis_ingress.py
        """

        from desflow import ConsoleEgress, RedisIngress, SimulationContext

        app = SimulationContext(sim_id="Shop", factor=1, random_seed=42)
        app.add_resource("packers", current_cap=1, max_cap=5)
        app.add_service("packing", dist="constant", value=1.5)
        # An order every 2 seconds on average
        app.add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")
        app.with_stats("minimal", interval=5)
        app.add_egress(ConsoleEgress(format="json"))

        # Reads {"path": ..., "value": ...} messages from a Pub/Sub channel
        app.add_ingress(
            RedisIngress(
                "redis://user:password@127.0.0.1:6379/0", channel_name="simulation_params"
            )
        )


        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id):
            return {"event_type": "order_packed", "order_id": task_id + 1}


        if __name__ == "__main__":
            app.run(until=60)
        ```

        ```python title="docs/snippets/full/ingress/send_with_redis.py"
        """Sends one new arrival rate to the shop of the Redis example, while it runs.

        Needs the redis extra and a server: odctl up valkey.
        Run it with: python send_with_redis.py
        """

        import asyncio
        import json


        async def send_with_redis(rate: float) -> None:
            """The same JSON object, published to the channel RedisIngress subscribes to."""
            import redis.asyncio as redis

            client = redis.from_url("redis://user:password@127.0.0.1:6379/0")
            message = {"path": "Shop.arrival.orders.rate", "value": rate}
            await client.publish("simulation_params", json.dumps(message))
            await client.aclose()


        if __name__ == "__main__":
            asyncio.run(send_with_redis(1.5))
        ```

    === "Low-level"

        ```python title="docs/snippets/full/ingress/redis_ingress_low_level.py"
        """A shop that is changed by messages on a Redis channel, low-level API.

        Needs the redis extra and a server: odctl up valkey. Runs for a minute in real time.

        Run it with: python redis_ingress_low_level.py
        """

        import itertools

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            RedisIngress,
            Sampler,
            SimParameter,
            SimulationContext,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            # An order every 2 seconds on average
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
            service={
                "packing": DistributionConfig(dist="constant", value=1.5),
            },
            resources={"packers": CapacityConfig(current_cap=1, max_cap=5)},
        )


        def pack_order(env, sampler, packers, task_id):
            """One order: it waits for a packer, is packed, and reports each step."""
            key = f"orders-{task_id + 1}"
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
                publish({"event_type": "order_packed", "order_id": task_id + 1})
                env.stats.task_finished("pack_order", task_id)


        def orders(env, sampler, packers):
            gap = env.registry.get_config("Shop.arrival.orders")
            for task_id in itertools.count():
                yield env.timeout(sampler.sample(gap))
                env.process(pack_order(env, sampler, packers, task_id))


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            packers = DynamicResource(env, "Shop", "packers")
            return [env.process(orders(env, sampler, packers))]


        # The desflow commands run this context, which has no connector of its own
        app = SimulationContext(sim_id="Shop", factor=1, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            env = DynamicRealtimeEnvironment(factor=1)
            env.setup_egress([ConsoleEgress(format="json")])
            # Reads {"path": ..., "value": ...} messages from a Pub/Sub channel
            env.setup_ingress(
                [
                    RedisIngress(
                        "redis://user:password@127.0.0.1:6379/0",
                        channel_name="simulation_params",
                    )
                ]
            )
            env.setup_stats("Shop", "minimal", interval=5)
            model(env, Sampler(seed=42))
            try:
                env.run(until=60)
            finally:
                env.teardown()
        ```

        ```python title="docs/snippets/full/ingress/send_with_redis.py"
        """Sends one new arrival rate to the shop of the Redis example, while it runs.

        Needs the redis extra and a server: odctl up valkey.
        Run it with: python send_with_redis.py
        """

        import asyncio
        import json


        async def send_with_redis(rate: float) -> None:
            """The same JSON object, published to the channel RedisIngress subscribes to."""
            import redis.asyncio as redis

            client = redis.from_url("redis://user:password@127.0.0.1:6379/0")
            message = {"path": "Shop.arrival.orders.rate", "value": rate}
            await client.publish("simulation_params", json.dumps(message))
            await client.aclose()


        if __name__ == "__main__":
            asyncio.run(send_with_redis(1.5))
        ```

??? example "PostgreSQL"

    === "YAML"

        ```yaml title="docs/snippets/full/ingress/postgres_ingress.yaml"
        # A shop that is changed by new rows of a PostgreSQL table.
        #
        # Needs the postgres extra and a database: odctl up postgres. Runs for a minute in real
        # time.
        #
        # Run it with: desflow run postgres_ingress.yaml
        simulation: {sim_id: Shop, factor: 1, random_seed: 42}

        egress:
          - {type: Console}

        ingress:
          # Applies new rows (path, value) of simulation_params, checking every 2 seconds
          - type: Postgres
            config:
              connection_dsn: postgresql://user:password@127.0.0.1:5432/odctl
              table_name: simulation_params
              poll_interval: 2.0

        stats: {level: minimal, interval: 5}

        resources:
          packers: {current_cap: 1, max_cap: 5}

        services:
          packing: {dist: constant, value: 1.5}

        arrivals:
          # An order every 2 seconds on average
          orders: {dist: exponential, rate: 0.5, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload:
              event_type: order_packed
              order_id: {gen: sequence, start: 1}

        run: {until: 60}
        ```

        ```python title="docs/snippets/full/ingress/send_with_postgres.py"
        """Sends one new arrival rate to the shop of the PostgreSQL example, while it runs.

        Needs the postgres extra and a database: odctl up postgres.
        Run it with: python send_with_postgres.py
        """

        import asyncio
        import json


        async def send_with_postgres(rate: float) -> None:
            """A row in the table PostgresIngress polls; value is JSON text."""
            import asyncpg

            conn = await asyncpg.connect("postgresql://user:password@127.0.0.1:5432/odctl")
            try:
                await conn.execute(
                    "INSERT INTO simulation_params (path, value) VALUES ($1, $2)",
                    "Shop.arrival.orders.rate",
                    json.dumps(rate),
                )
            finally:
                await conn.close()


        if __name__ == "__main__":
            asyncio.run(send_with_postgres(1.5))
        ```

    === "Builder"

        ```python title="docs/snippets/full/ingress/postgres_ingress.py"
        """A shop that is changed by new rows of a PostgreSQL table, builder API.

        Needs the postgres extra and a database: odctl up postgres. Runs for a minute in real
        time.

        Run it with: python postgres_ingress.py
        """

        from desflow import ConsoleEgress, PostgresIngress, SimulationContext

        app = SimulationContext(sim_id="Shop", factor=1, random_seed=42)
        app.add_resource("packers", current_cap=1, max_cap=5)
        app.add_service("packing", dist="constant", value=1.5)
        # An order every 2 seconds on average
        app.add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")
        app.with_stats("minimal", interval=5)
        app.add_egress(ConsoleEgress(format="json"))

        # Applies new rows (path, value) of simulation_params, checking every 2 seconds
        app.add_ingress(
            PostgresIngress(
                "postgresql://user:password@127.0.0.1:5432/odctl",
                table_name="simulation_params",
                poll_interval=2.0,
            )
        )


        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id):
            return {"event_type": "order_packed", "order_id": task_id + 1}


        if __name__ == "__main__":
            app.run(until=60)
        ```

        ```python title="docs/snippets/full/ingress/send_with_postgres.py"
        """Sends one new arrival rate to the shop of the PostgreSQL example, while it runs.

        Needs the postgres extra and a database: odctl up postgres.
        Run it with: python send_with_postgres.py
        """

        import asyncio
        import json


        async def send_with_postgres(rate: float) -> None:
            """A row in the table PostgresIngress polls; value is JSON text."""
            import asyncpg

            conn = await asyncpg.connect("postgresql://user:password@127.0.0.1:5432/odctl")
            try:
                await conn.execute(
                    "INSERT INTO simulation_params (path, value) VALUES ($1, $2)",
                    "Shop.arrival.orders.rate",
                    json.dumps(rate),
                )
            finally:
                await conn.close()


        if __name__ == "__main__":
            asyncio.run(send_with_postgres(1.5))
        ```

    === "Low-level"

        ```python title="docs/snippets/full/ingress/postgres_ingress_low_level.py"
        """A shop that is changed by new rows of a PostgreSQL table, low-level API.

        Needs the postgres extra and a database: odctl up postgres. Runs for a minute in real
        time.

        Run it with: python postgres_ingress_low_level.py
        """

        import itertools

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            PostgresIngress,
            Sampler,
            SimParameter,
            SimulationContext,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            # An order every 2 seconds on average
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
            service={
                "packing": DistributionConfig(dist="constant", value=1.5),
            },
            resources={"packers": CapacityConfig(current_cap=1, max_cap=5)},
        )


        def pack_order(env, sampler, packers, task_id):
            """One order: it waits for a packer, is packed, and reports each step."""
            key = f"orders-{task_id + 1}"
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
                publish({"event_type": "order_packed", "order_id": task_id + 1})
                env.stats.task_finished("pack_order", task_id)


        def orders(env, sampler, packers):
            gap = env.registry.get_config("Shop.arrival.orders")
            for task_id in itertools.count():
                yield env.timeout(sampler.sample(gap))
                env.process(pack_order(env, sampler, packers, task_id))


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            packers = DynamicResource(env, "Shop", "packers")
            return [env.process(orders(env, sampler, packers))]


        # The desflow commands run this context, which has no connector of its own
        app = SimulationContext(sim_id="Shop", factor=1, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            env = DynamicRealtimeEnvironment(factor=1)
            env.setup_egress([ConsoleEgress(format="json")])
            # Applies new rows (path, value) of simulation_params, checking every 2 seconds
            env.setup_ingress(
                [
                    PostgresIngress(
                        "postgresql://user:password@127.0.0.1:5432/odctl",
                        table_name="simulation_params",
                        poll_interval=2.0,
                    )
                ]
            )
            env.setup_stats("Shop", "minimal", interval=5)
            model(env, Sampler(seed=42))
            try:
                env.run(until=60)
            finally:
                env.teardown()
        ```

        ```python title="docs/snippets/full/ingress/send_with_postgres.py"
        """Sends one new arrival rate to the shop of the PostgreSQL example, while it runs.

        Needs the postgres extra and a database: odctl up postgres.
        Run it with: python send_with_postgres.py
        """

        import asyncio
        import json


        async def send_with_postgres(rate: float) -> None:
            """A row in the table PostgresIngress polls; value is JSON text."""
            import asyncpg

            conn = await asyncpg.connect("postgresql://user:password@127.0.0.1:5432/odctl")
            try:
                await conn.execute(
                    "INSERT INTO simulation_params (path, value) VALUES ($1, $2)",
                    "Shop.arrival.orders.rate",
                    json.dumps(rate),
                )
            finally:
                await conn.close()


        if __name__ == "__main__":
            asyncio.run(send_with_postgres(1.5))
        ```

??? example "Local Schedule"

    === "YAML"

        ```yaml title="docs/snippets/full/ingress/local_ingress.yaml"
        # A shop that gets two more packers after 10 real seconds.
        #
        # Needs nothing else. Runs for a minute in real time.
        #
        # Run it with: desflow run local_ingress.yaml
        simulation: {sim_id: Shop, factor: 1, random_seed: 42}

        egress:
          - {type: Console}

        ingress:
          # 10 wall-clock seconds after the start, set the packers capacity to 3
          - type: Local
            config: {schedule: [[10.0, Shop.resources.packers.current_cap, 3]]}

        stats: {level: minimal, interval: 5}

        resources:
          packers: {current_cap: 1, max_cap: 5}

        services:
          packing: {dist: constant, value: 1.5}

        arrivals:
          # An order every 2 seconds on average
          orders: {dist: exponential, rate: 0.5, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload:
              event_type: order_packed
              order_id: {gen: sequence, start: 1}

        run: {until: 60}
        ```

    === "Builder"

        ```python title="docs/snippets/full/ingress/local_ingress.py"
        """A shop that gets two more packers after 10 real seconds, builder API.

        Needs nothing else. Runs for a minute in real time.

        Run it with: python local_ingress.py
        """

        from desflow import ConsoleEgress, LocalIngress, SimulationContext

        app = SimulationContext(sim_id="Shop", factor=1, random_seed=42)
        app.add_resource("packers", current_cap=1, max_cap=5)
        app.add_service("packing", dist="constant", value=1.5)
        # An order every 2 seconds on average
        app.add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")
        app.with_stats("minimal", interval=5)
        app.add_egress(ConsoleEgress(format="json"))

        # 10 wall-clock seconds after the start, set the packers capacity to 3
        app.add_ingress(
            LocalIngress(schedule=[(10.0, "Shop.resources.packers.current_cap", 3)])
        )


        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id):
            return {"event_type": "order_packed", "order_id": task_id + 1}


        if __name__ == "__main__":
            app.run(until=60)
        ```

    === "Low-level"

        ```python title="docs/snippets/full/ingress/local_ingress_low_level.py"
        """A shop that gets two more packers after 10 real seconds, low-level API.

        Needs nothing else. Runs for a minute in real time.

        Run it with: python local_ingress_low_level.py
        """

        import itertools

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            LocalIngress,
            Sampler,
            SimParameter,
            SimulationContext,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            # An order every 2 seconds on average
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
            service={
                "packing": DistributionConfig(dist="constant", value=1.5),
            },
            resources={"packers": CapacityConfig(current_cap=1, max_cap=5)},
        )


        def pack_order(env, sampler, packers, task_id):
            """One order: it waits for a packer, is packed, and reports each step."""
            key = f"orders-{task_id + 1}"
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
                publish({"event_type": "order_packed", "order_id": task_id + 1})
                env.stats.task_finished("pack_order", task_id)


        def orders(env, sampler, packers):
            gap = env.registry.get_config("Shop.arrival.orders")
            for task_id in itertools.count():
                yield env.timeout(sampler.sample(gap))
                env.process(pack_order(env, sampler, packers, task_id))


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            packers = DynamicResource(env, "Shop", "packers")
            return [env.process(orders(env, sampler, packers))]


        # The desflow commands run this context, which has no connector of its own
        app = SimulationContext(sim_id="Shop", factor=1, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            env = DynamicRealtimeEnvironment(factor=1)
            env.setup_egress([ConsoleEgress(format="json")])
            # 10 wall-clock seconds after the start, set the packers capacity to 3
            env.setup_ingress(
                [LocalIngress(schedule=[(10.0, "Shop.resources.packers.current_cap", 3)])]
            )
            env.setup_stats("Shop", "minimal", interval=5)
            model(env, Sampler(seed=42))
            try:
                env.run(until=60)
            finally:
                env.teardown()
        ```

??? example "Example: File Steering"

    === "YAML"

        ```yaml title="examples/yaml/file.yaml"
        # File steering: change the packers' capacity by editing a file, in YAML.
        #
        # The YAML version of file_example.py, which --api builder downloads. This simulation
        # models a shop packing orders, and orders arrive faster than one packer can pack
        # them. The File connector reads ../params.yaml, whose one line sets the capacity.
        # Open that file in an editor while the run goes, change the 1 to 5 and save it. The
        # packers' capacity and queue_length, which the statistics publish every 2 seconds,
        # show the effect within about a second.
        #
        # Needs no containers. The run goes in real time and ends after 60 seconds.
        # Run it from its folder with: desflow run file.yaml

        simulation: {sim_id: Shop, factor: 1.0, random_seed: 42}

        egress:
          - {type: Console}

        ingress:
          # A relative path is relative to the folder the command runs in
          - type: File
            config: {path: ../params.yaml}

        resources:
          packers: {current_cap: 1, max_cap: 5}

        services:
          packing: {dist: normal, mean: 3.0, std: 0.5}

        arrivals:
          orders: {dist: exponential, rate: 1.0, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload: {event_type: order_packed, shipping: standard}
            id_field: order_id

        stats: {level: minimal, interval: 2}

        run: {until: 60}
        ```

        ```yaml title="examples/params.yaml"
        # The packers' capacity, read by the file example. Edit the number while it runs.
        Shop.resources.packers.current_cap: 1
        ```

    === "Builder"

        ```python title="examples/builder/file_example.py"
        """File steering, builder API, no containers.

        The builder version of `yaml/file.yaml`. This example models a shop packing orders,
        and orders arrive faster than one packer can pack them. `FileIngress` reads
        ../params.yaml, whose one line sets the packers' capacity. Open that file in an
        editor while the run goes, change the 1 to 5 and save it. The packers' capacity and
        queue_length, which the statistics publish every 2 seconds, show the effect within
        about a second.

        Needs no containers. The run goes in real time and ends after 60 seconds.
        """

        import logging
        from pathlib import Path

        from desflow import ConsoleEgress, FileIngress, SimulationContext

        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
            datefmt="%H:%M:%S",
        )

        PARAMS_FILE = Path(__file__).resolve().parent.parent / "params.yaml"

        app = (
            SimulationContext(sim_id="Shop", factor=1.0, random_seed=42)
            .add_egress(ConsoleEgress())
            # Applies an entry of the file when it first appears or its value changes
            .add_ingress(FileIngress(PARAMS_FILE))
            .add_resource("packers", current_cap=1, max_cap=5)
            .add_service("packing", dist="normal", mean=3.0, std=0.5)
            .add_arrival("orders", dist="exponential", rate=1.0)
            .with_stats("minimal", interval=2.0)
        )


        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id: int, context):
            """Packs one order and returns the payload of its finished event."""
            return {"event_type": "order_packed", "shipping": "standard", "order_id": task_id}


        @app.arrival_loop("orders")
        def arrival_generator(context):
            """Spawns a pack_order task for every order the 'orders' distribution draws."""
            task_id = 0
            while True:
                entity = yield context.wait_for_arrival("orders")
                context.spawn(pack_order(task_id, context, entity=entity))
                task_id += 1


        def run():
            """Runs 60 seconds in real time."""
            app.run(until=60)


        if __name__ == "__main__":
            run()
        ```

        ```yaml title="examples/params.yaml"
        # The packers' capacity, read by the file example. Edit the number while it runs.
        Shop.resources.packers.current_cap: 1
        ```

    === "Low-level"

        ```python title="examples/low-level/file_example.py"
        """File steering, low-level API, no containers.

        The low-level version of `builder/file_example.py`, built on
        `DynamicRealtimeEnvironment` directly. `FileIngress` reads ../params.yaml, whose one
        line sets the packers' capacity. Open that file in an editor while the run goes,
        change the 1 to 5 and save it. The packers' capacity and queue_length, which the
        statistics publish every 2 seconds, show the effect within about a second.

        Needs no containers. The run goes in real time and ends after 60 seconds.
        """

        import logging
        from pathlib import Path

        import numpy as np

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            FileIngress,
            Sampler,
            SimParameter,
        )

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )

        PARAMS_FILE = Path(__file__).resolve().parent.parent / "params.yaml"
        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=1.0)},
            service={"packing": DistributionConfig(dist="normal", mean=3.0, std=0.5)},
            resources={"packers": CapacityConfig(current_cap=1, max_cap=5)},
        )


        def pack_order(env, sampler, packers, key, task_id):
            """Models the task lifecycle: queued, started, then finished with its payload."""
            path_id = "Shop.service.packing"

            def publish(value):
                env.publish_event(key, value, task="pack_order", instance=task_id)

            publish(
                {"path_id": path_id, "sim_id": "Shop", "service": "packing", "status": "queued"}
            )
            env.stats.task_queued("pack_order", task_id)
            with packers.request() as req:
                yield req
                publish(
                    {
                        "path_id": path_id,
                        "sim_id": "Shop",
                        "service": "packing",
                        "status": "started",
                    }
                )
                env.stats.task_started("pack_order", task_id)
                yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
                publish(
                    {"event_type": "order_packed", "shipping": "standard", "order_id": task_id}
                )
                env.stats.task_finished("pack_order", task_id)


        def arrival_generator(env, sampler, packers):
            """Spawns a pack_order task for every order the arrival distribution draws."""
            gap = env.registry.get_config("Shop.arrival.orders")
            task_id = 0
            while True:
                yield env.timeout(sampler.sample(gap))
                env.process(pack_order(env, sampler, packers, f"orders-{task_id + 1}", task_id))
                task_id += 1


        def run():
            env = DynamicRealtimeEnvironment(factor=1.0, strict=False)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress([ConsoleEgress()])
            # Applies an entry of the file when it first appears or its value changes
            env.setup_ingress([FileIngress(PARAMS_FILE)])
            env.setup_stats("Shop", "minimal", interval=2.0)

            packers = DynamicResource(env, "Shop", "packers")
            sampler = Sampler(rng=np.random.default_rng(42))
            env.process(arrival_generator(env, sampler, packers))
            try:
                env.run(until=60)
            finally:
                env.teardown()


        if __name__ == "__main__":
            run()
        ```

        ```yaml title="examples/params.yaml"
        # The packers' capacity, read by the file example. Edit the number while it runs.
        Shop.resources.packers.current_cap: 1
        ```

??? example "Messages That Start Orders"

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
