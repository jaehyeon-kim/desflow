# Ingress

An ingress connector brings parameter changes into a running simulation from outside: from a file you edit, Kafka, Redis, PostgreSQL or a local schedule. This page shows each connector, the message it reads, how to send one, and when the change lands.

---

## What It Is

An ingress connector listens to a source while the run goes on. Every message it reads is one change, unless the connector names an `arrival`: then each message [starts an entity](../model-parts/arrivals-from-data.md#start-an-entity-from-each-message). A change is a registry `path` and its new `value`, the same two names a scenario step uses. A Kafka or Redis message can have a `key` too, to change only [one entry of a mapping](live-parameters.md#change-one-entry-of-a-mapping). The change reaches the registry, and the simulation follows it, as [Live Parameters](live-parameters.md) describes. Five ingress connectors bring changes in. The connectors described on [Egress](egress.md) write records out or keep them in memory:

![Parameter changes from outside reach the registry through LocalIngress, FileIngress, KafkaIngress, RedisIngress or PostgresIngress, and messages from Kafka and Redis reach the arrivals; records from tasks and processes leave through ConsoleEgress, KafkaEgress, ParquetStorageEgress, JsonlStorageEgress, RedisEgress, PostgresEgress, IcebergStorageEgress, HttpEgress, OtlpEgress or InMemoryEgress](../../assets/diagrams/connectors-overview.png)

A Kafka or Redis connector with an `arrival` does something else: each of its messages starts an entity, as [Arrivals from Data](../model-parts/arrivals-from-data.md#start-an-entity-from-each-message) shows.

The tutorial page [Live Changes](../../learn/running-live/live-changes.md) teaches these features step by step.

---

## How to Use It

Each connector is attached with `add_ingress` in the builder, passed to `env.setup_ingress` in the low-level API, or listed under `ingress` in a blueprint with its `type` and `config`. In a blueprint, `type` is one of the short names below, or a `!python` class from another package. `config` holds the constructor's arguments. A connector's module is imported only when a blueprint names it. A missing package stops the load with its line and the `pip install` command. [YAML Keys](../../reference/yaml-keys.md#ingress) lists the keys of an ingress entry.

| Connector | `type` | Source | Message | Extra |
|---|---|---|---|---|
| `LocalIngress` | `Local` | a schedule in the code | `(delay in wall-clock seconds, path, value)` | none |
| `FileIngress` | `File` | a YAML file you edit | `path: value` lines | none |
| `KafkaIngress` | `Kafka` | a topic | a JSON object `{"path": ..., "value": ...}` | `kafka` |
| `RedisIngress` | `Redis` | a Pub/Sub channel | the same JSON object | `redis` |
| `PostgresIngress` | `Postgres` | a table, polled | a row with the columns `path` and `value`, the value as JSON text | `postgres` |

### Local Schedule

`LocalIngress` applies changes after set delays in wall-clock seconds from the start of the run. It suits a local run. For a change at an exact simulation time, use a scenario step.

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

    The low-level API passes the same `LocalIngress` to `env.setup_ingress`, in its list of connectors, as [Low-level API](../writing-a-model/low-level-api.md#attach-the-connectors) shows.

### File

`FileIngress` watches a local YAML file of `path: value` lines and applies a line when you edit it. It needs no service and no extra, so it is the quickest way to change a parameter while a local run goes. It checks the file's modification time every `poll` wall-clock seconds, 1 by default, and reads the file only when the time has changed.

An entry is applied when it first appears or when its value differs from the last valid read. The file as it stands when the run starts counts as a first read, so the entries in it apply at the start. A save that changes no value applies nothing, and an entry whose value is NaN is not applied again when you edit the file, because two NaN values count as the same. An entry you remove changes nothing, and the model keeps the value it has. A file that does not exist yet is waited for.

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

    The low-level API passes the same `FileIngress` to `env.setup_ingress`, in its list of connectors, as [Low-level API](../writing-a-model/low-level-api.md#attach-the-connectors) shows.

The file holds one registry path on each line, with its new value:

```text
Shop.resources.packers.current_cap: 3
Shop.arrival.orders.rate: 0.5
```

A relative `path` is relative to the folder the run starts in.

### Kafka

`KafkaIngress` consumes a topic and reads each message as a JSON object with `path` and `value`, or through a deserializer of your own, such as Avro, JSON Schema or Protobuf, as [Use Avro and Pydantic](../../how-to/records-and-kafka/avro-and-pydantic.md) and [JSON Schema and Protobuf](../../how-to/records-and-kafka/json-schema-and-protobuf.md) show. [Connect to Secure Kafka](../../how-to/records-and-kafka/kafka-security.md) connects it to a secured cluster.

At the start of a run, `KafkaIngress` creates its topic when it is missing, as `KafkaEgress` does. A consumer that starts before any producer therefore does not wait for a topic that is not there. `topic_policy` sets this: `create` is the default, `drop_and_create` deletes the topic and creates it again, and `manual` creates nothing and keeps the behaviour before 1.0, when the ingress never created its topic. A `desflow run --stdout` run keeps its ingress, so it applies the ingress's `topic_policy` too: it creates the control topic, and with `drop_and_create` it deletes and recreates it. A `--sample` run leaves the ingress out.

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

    The low-level API passes the same `KafkaIngress` to `env.setup_ingress`, in its list of connectors, as [Low-level API](../writing-a-model/low-level-api.md#attach-the-connectors) shows.

`KafkaAdminConnector.send_config(topic, path, value)` sends one such message. The [Kafka example](../../gallery/simulation-models/kafka.md) listens on `sim-config`, and this sets its number of packers:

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

    The sender does not depend on how the model is written: use the function the Builder tab shows.

From any Kafka client, the message is the JSON object itself:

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

### Redis

`RedisIngress` subscribes to a Pub/Sub channel and reads each message as the same JSON object.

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

    The low-level API passes the same `RedisIngress` to `env.setup_ingress`, in its list of connectors, as [Low-level API](../writing-a-model/low-level-api.md#attach-the-connectors) shows.

```python title="docs/snippets/pages/ingress_senders.py:redis"
async def send_with_redis(rate: float) -> None:
    """The same JSON object, published to the channel RedisIngress subscribes to."""
    import redis.asyncio as redis

    client = redis.from_url("redis://user:password@127.0.0.1:6379/0")
    message = {"path": "Shop.arrival.orders.rate", "value": rate}
    await client.publish("simulation_params", json.dumps(message))
    await client.aclose()
```

With the [Redis example](../../gallery/simulation-models/redis.md) running, `valkey-cli` sends one from a shell:

```bash
# Change the order arrival rate of the running simulation
docker exec -it valkey valkey-cli --user user --pass password PUBLISH simulation_params '{"path": "Shop.arrival.orders.rate", "value": 10.0}'
```

### PostgreSQL

`PostgresIngress` polls a table, `simulation_params` by default, every `poll_interval` seconds, 2 by default. It creates the table when it is missing, with the columns `id`, `path`, `value`, `is_applied` and `created_at`, and first its schema when the name has one that the database does not have, such as `dashboard` in `dashboard.params`. It applies the rows in two steps:

1. At the start, it applies the latest applied value of each path, in the order the changes were made, so a restarted run resumes from the last settings. A `current_cap` that was made after a `max_cap` is applied after it, so the new maximum clamps it as it did the first time.
2. At each poll, it applies every row whose `is_applied` is false and marks it true, so the table keeps the history of every change.

`value` is read as JSON, and as plain text when it is not JSON.

The connection string names `odctl`, the database that the odctl `postgres` profile creates, with the user `user` and the password `password`.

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

    The low-level API passes the same `PostgresIngress` to `env.setup_ingress`, in its list of connectors, as [Low-level API](../writing-a-model/low-level-api.md#attach-the-connectors) shows.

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

With the [PostgreSQL example](../../gallery/simulation-models/postgres.md) running, `psql` adds one from a shell:

```bash
# Change the order arrival rate of the running simulation
docker exec -it postgres psql -U user -d odctl -c "INSERT INTO simulation_params (path, value) VALUES ('Shop.arrival.orders.rate', '5.0');"
```

---

## How It Works

The connectors run on the ingress thread, apart from the simulation. Each reads its source, turns every message into a `(path, value)` pair with one shared check, and puts it on a queue. A SimPy process, the ingress monitor, applies everything queued every 0.1 simulation seconds:

![A JSON message on the Kafka topic sim-config is decoded by KafkaIngress on the ingress thread, which puts the path and value on the ingress queue; on the SimPy thread, the ingress monitor applies what is queued every 0.1 simulation seconds with registry.update](../../assets/diagrams/ingress-message.png)

At `factor: 1.0`, 0.1 simulation seconds take 0.1 real seconds, so a change lands within 0.1 seconds of arriving. The simulation time it lands at depends on when it arrives, so two runs with the same seed and the same messages can differ. A change that must land at an exact simulation time needs a scenario step.

A connector is a class with one method, `async run(queue)`, so a source desflow does not have takes one class to write: [Write a Connector](../../how-to/records-and-kafka/write-a-connector.md) shows how.

---

## Stability and Limits

- **A bad message is skipped.** A message that cannot be decoded, that is not an object, or that lacks a non-empty `path` or a non-null `value` is logged as one WARNING line and skipped, and the run goes on. A PostgreSQL row like that is marked applied, so it is read once. A path the model does not have is a warning from the registry. A schema registry that refuses a Kafka deserializer's credentials or access stops `KafkaIngress` instead, as [Connect to Secure Kafka](../../how-to/records-and-kafka/kafka-security.md#connect-to-a-secured-schema-registry) describes. Beside a `key`, a null `value` is no error: it removes the entry.
- **Old keys get a hint.** Before 0.21.0, Kafka read `path_id`, and Redis and PostgreSQL read `param_path` and `param_value`. A message with the old keys is skipped with a line that says so, such as this one, which `parse_change` gives for a Kafka message written for 0.20.0:

    <!-- records: ingress-old-keys -->
    ```text
    Skipped a Kafka ingress message: expected a non-empty path and a non-null value, got {'path_id': 'Shop.arrival.orders.rate', 'value': 1.0}; path_id, param_path and param_value were renamed to path and value in desflow 0.21.0
    ```

- **Old PostgreSQL columns.** A table created before 0.21.0 has the columns `param_path` and `param_value`. Reading it fails with an error line that gives the two statements to rename them:

    ```sql
    ALTER TABLE simulation_params RENAME COLUMN param_path TO path;
    ALTER TABLE simulation_params RENAME COLUMN param_value TO value;
    ```

- **An invalid file is skipped.** An empty file, which an editor can leave for a moment while it saves, is skipped with no log line. A file that is not valid YAML, or is not a mapping, is logged as one WARNING line that names the file and the parser's error, and nothing from that read is applied. The next valid read is compared with the last valid one. An entry with an empty path or a null value is logged as one WARNING line and skipped, as for the other connectors.
- **`LocalIngress` follows the wall clock,** so at `factor: 0` an unpaced run can end before its first change. `FileIngress` does too.
- **Ingress needs an `until`.** A run that only waits for ingress has no model event of its own, so without `until` it ends at once. An arrival that starts entities from messages keeps the run going by itself. In any other model, set `until`, and Ctrl+C then stops the run before it reaches that time, as [Run Length](../time-and-pacing/run-length.md#run-length_1) explains.

---

## Example: File Steering

The `file` example has a shop with one packer and more orders than one packer can pack. A `File` connector reads `params.yaml`, whose one line sets the packers' capacity. Change the 1 to 5 while the run goes and save the file. The statistics, published every 2 seconds, show the capacity change and the queue shrink. It needs no Docker service and ends on its own after 60 seconds of real time. Each tab shows how the example attaches the connector, then how to download and run it.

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
