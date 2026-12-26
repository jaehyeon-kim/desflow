# Change Values from Outside

The shop runs, and somebody outside wants to change it: you, with a text editor, or another program, over Kafka. An **ingress connector** listens and passes each change on. The word means "the way in".

---

## Which Connector?

| Connector | `type` | Source | Message | Extra |
|---|---|---|---|---|
| `LocalIngress` | `Local` | a schedule in the code | `(delay in wall-clock seconds, path, value)` | none |
| `FileIngress` | `File` | a YAML file you edit | `path: value` lines | none |
| `KafkaIngress` | `Kafka` | a topic | a JSON object `{"path": ..., "value": ...}` | `kafka` |
| `RedisIngress` | `Redis` | a Pub/Sub channel | the same JSON object | `redis` |
| `PostgresIngress` | `Postgres` | a table, polled | a row with the columns `path` and `value`, the value as JSON text | `postgres` |

**Start with `File`.** It needs nothing, and you see the effect a second after you save. A change is always a [path](live-parameters.md#find-the-path) and a new value.

A Kafka or Redis message can also bring an order into the shop. Then the connector has an `arrival`, as [Replay and Message Arrivals](../model-parts/arrivals-from-data.md#start-an-entity-from-each-message) shows.

All connectors in and out of a run:

![Parameter changes from outside reach the registry through LocalIngress, FileIngress, KafkaIngress, RedisIngress or PostgresIngress, and messages from Kafka and Redis reach the arrivals; records from tasks and processes leave through ConsoleEgress, KafkaEgress, ParquetStorageEgress, JsonlStorageEgress, RedisEgress, PostgresEgress, IcebergStorageEgress, HttpEgress, OtlpEgress or InMemoryEgress](../../assets/diagrams/connectors-overview.png)

A connector you do not have installed is named in an error with the `pip install` command. [YAML Keys](../../reference/yaml-keys.md#ingress) lists all settings.

---

## File

=== "YAML"

    ```yaml title="docs/snippets/yaml_build/connectors.yaml:file-ingress"
    # Applies an entry of params.yaml when it first appears or its value changes
    - type: File
      config: {path: params.yaml, poll: 1.0}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/connectors.py:file-ingress"
    # Applies an entry of params.yaml when it first appears or its value changes
    app.add_ingress(FileIngress("params.yaml", poll=1.0))
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/connectors_low_level.py:file-ingress"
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

    ```yaml title="docs/snippets/yaml_build/connectors.yaml:kafka-ingress"
    # Reads {"path": ..., "value": ...} messages from the sim-config topic
    - type: Kafka
      config:
        topic: sim-config
        bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/connectors.py:kafka-ingress"
    # Reads {"path": ..., "value": ...} messages from the sim-config topic
    app.add_ingress(KafkaIngress(topic="sim-config", bootstrap_servers="127.0.0.1:9092"))
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/connectors_low_level.py:kafka-ingress"
    # Reads {"path": ..., "value": ...} messages from the sim-config topic
    env.setup_ingress(
        [KafkaIngress(topic="sim-config", bootstrap_servers="127.0.0.1:9092")]
    )
    ```

The message is a JSON object: `{"path": "Shop.arrival.orders.rate", "value": 0.5}`. To send one from Python:

=== "YAML"

    A blueprint has no sender of its own. Send the message from Python, as the Builder tab shows, or from any Kafka client, as below.

=== "Builder"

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

    The sender is the same for every form:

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

```python title="docs/snippets/pages/ingress_senders.py:kafka"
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

Is your message Avro, JSON Schema or Protobuf? See [Avro and Schema Registry](../../how-to/records-and-kafka/avro-and-pydantic.md) and [JSON Schema, Protobuf, Glue](../../how-to/records-and-kafka/json-schema-and-protobuf.md). For a password or certificates, see [Connect to Secure Kafka](../../how-to/records-and-kafka/kafka-security.md).

---

## Redis

The same message on a Pub/Sub channel:

=== "YAML"

    ```yaml title="docs/snippets/yaml_build/connectors.yaml:redis-ingress"
    # Reads {"path": ..., "value": ...} messages from a Pub/Sub channel
    - type: Redis
      config:
        url: redis://user:password@127.0.0.1:6379/0
        channel_name: simulation_params
    ```

=== "Builder"

    ```python title="docs/snippets/pages/connectors.py:redis-ingress"
    # Reads {"path": ..., "value": ...} messages from a Pub/Sub channel
    app.add_ingress(
        RedisIngress(
            "redis://user:password@127.0.0.1:6379/0", channel_name="simulation_params"
        )
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/connectors_low_level.py:redis-ingress"
    # Reads {"path": ..., "value": ...} messages from a Pub/Sub channel
    env.setup_ingress(
        [
            RedisIngress(
                "redis://user:password@127.0.0.1:6379/0", channel_name="simulation_params"
            )
        ]
    )
    ```

To send one:

```python title="docs/snippets/pages/ingress_senders.py:redis"
async def send_with_redis(rate: float) -> None:
    """The same JSON object, published to the channel RedisIngress subscribes to."""
    import redis.asyncio as redis

    client = redis.from_url("redis://user:password@127.0.0.1:6379/0")
    message = {"path": "Shop.arrival.orders.rate", "value": rate}
    await client.publish("simulation_params", json.dumps(message))
    await client.aclose()
```

Or from a shell, while the [Redis example](../../gallery/simulation-models/redis.md) runs:

```bash
# Change the order arrival rate of the running simulation
docker exec -it valkey valkey-cli --user user --pass password PUBLISH simulation_params '{"path": "Shop.arrival.orders.rate", "value": 10.0}'
```

---

## PostgreSQL

Each change is a row in a table. desflow looks for new rows every 2 seconds:

=== "YAML"

    ```yaml title="docs/snippets/yaml_build/connectors.yaml:postgres-ingress"
    # Applies new rows (path, value) of simulation_params, checking every 2 seconds
    - type: Postgres
      config:
        connection_dsn: postgresql://user:password@127.0.0.1:5432/odctl
        table_name: simulation_params
        poll_interval: 2.0
    ```

=== "Builder"

    ```python title="docs/snippets/pages/connectors.py:postgres-ingress"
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

    ```python title="docs/snippets/pages/connectors_low_level.py:postgres-ingress"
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

```python title="docs/snippets/pages/ingress_senders.py:postgres"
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

Or from a shell, while the [PostgreSQL example](../../gallery/simulation-models/postgres.md) runs:

```bash
# Change the order arrival rate of the running simulation
docker exec -it postgres psql -U user -d odctl -c "INSERT INTO simulation_params (path, value) VALUES ('Shop.arrival.orders.rate', '5.0');"
```

The table is created if it is missing. A row that was used is marked with `is_applied` and stays, so you can see later who changed what. **When you start the run again, it takes over the last value of each path.** Empty the table if you do not want that.

---

## Local Schedule

For a demo that runs by itself, give the changes in the model. The delay is in real seconds:

=== "YAML"

    ```yaml title="docs/snippets/yaml_build/connectors.yaml:local-ingress"
    # 10 wall-clock seconds after the start, set the packers capacity to 3
    - type: Local
      config: {schedule: [[10.0, Shop.resources.packers.current_cap, 3]]}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/connectors.py:local-ingress"
    # 10 wall-clock seconds after the start, set the packers capacity to 3
    app.add_ingress(
        LocalIngress(schedule=[(10.0, "Shop.resources.packers.current_cap", 3)])
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/connectors_low_level.py:local-ingress"
    # 10 wall-clock seconds after the start, set the packers capacity to 3
    env.setup_ingress(
        [LocalIngress(schedule=[(10.0, "Shop.resources.packers.current_cap", 3)])]
    )
    ```

For an experiment, take a [scenario](scenarios.md) instead. It lands at exactly the same simulated time in every run.

---

## When a Change Lands

![A JSON message on the Kafka topic sim-config is decoded by KafkaIngress on the ingress thread, which puts the path and value on the ingress queue; on the SimPy thread, the ingress monitor applies what is queued every 0.1 simulation seconds with registry.update](../../assets/diagrams/ingress-message.png)

A message waits until the model looks, which it does ten times in each simulated second. In real time that is almost at once.

- **Two runs with the same messages can differ**, because the messages do not arrive at exactly the same simulated time.
- **At `factor: 0` the run may be over before the first change comes.** Use `factor: 1.0` for live changes.
- **A long history takes longer.** At `factor: 0` the model also looks ten times in each simulated second. On a laptop that adds about 0.7 seconds for each simulated day, so about 4 minutes for a year. If only the live part needs changes, write a long history with a run that has no ingress.
- **Set `until`.** A run that only listens has nothing to do and ends at once. Ctrl+C ends it earlier.

---

## When a Message Is Wrong

It is skipped with one line in the log, and the run goes on. The path or the value may be missing, or the path may not exist. So look in the log when nothing happens. Only a schema registry that refuses your password stops the connector.

??? note "Messages and tables from before desflow 0.21"

    The keys were `path_id`, `param_path` and `param_value`. A message with these is skipped, and the log says so:

    <!-- records: ingress-old-keys -->
    ```text
    Skipped a Kafka ingress message: expected a non-empty path and a non-null value, got {'path_id': 'Shop.arrival.orders.rate', 'value': 1.0}; path_id, param_path and param_value were renamed to path and value in desflow 0.21.0
    ```

    An old table needs new column names:

    ```sql
    ALTER TABLE simulation_params RENAME COLUMN param_path TO path;
    ALTER TABLE simulation_params RENAME COLUMN param_value TO value;
    ```

Your source is not here? A connector is one class with one method: [Write Your Own Sink or Source](../../how-to/records-and-kafka/write-a-connector.md).

---

## Example: File Steering

One packer has more orders than one person can pack. Change the 1 in `params.yaml` to 5 while the run goes on, and watch the queue get shorter. It needs no other service and ends after a minute.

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
