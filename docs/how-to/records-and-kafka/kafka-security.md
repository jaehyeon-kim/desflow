# Connect to Secure Kafka

A protected Kafka cluster needs a user name and a password (SASL), a certificate (mutual TLS) or an AWS role (MSK IAM). This page shows the settings for each, and for a protected schema registry.

You need no code for this. The Kafka connectors hand every setting that they do not know to the Kafka client, `aiokafka`. So every setting of that client works in a sink.

---

## Before You Start

- Install the Kafka connectors: `pip install "desflow[kafka]"`. Only the step on the schema registry needs more.
- [Kafka, Redis and PostgreSQL](../../user-guide/live-runs-and-connectors/message-sinks.md#kafka) and [Change Values from Outside](../../user-guide/live-runs-and-connectors/ingress.md#kafka) explain the Kafka connectors without security.
- You need a protected cluster of your own, for example on Confluent Cloud. odctl has none. To try the sinks without security, run `odctl up kafka-lite`.

---

## Steps

### Connect with SASL

This is the usual way, also for Confluent Cloud. Set `security_protocol` and `sasl_mechanism` (`PLAIN` or `SCRAM-SHA-512`), and give the user name and the password. **Never write the password into the file.** Read it from a variable, as here:

=== "YAML"

    ```yaml title="docs/snippets/yaml/kafka_security.yaml:shop"
    simulation: {sim_id: Shop, factor: 0, random_seed: 42}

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
        payload: {event_type: order_packed}

    egress:
      - type: Kafka
        config:
          bootstrap_servers:
            ${KAFKA_BOOTSTRAP_SERVERS:-pkc-xxxx.us-east-1.aws.confluent.cloud:9092}
          # Passed as they are to the Kafka client
          security_protocol: SASL_SSL
          sasl_mechanism: PLAIN  # or SCRAM-SHA-512
          sasl_plain_username: ${KAFKA_API_KEY:-<YOUR_API_KEY>}
          sasl_plain_password: ${KAFKA_API_SECRET:-<YOUR_API_SECRET>}

    run: {until: 1 min}
    ```

=== "Builder"

    ```python title="docs/snippets/guides/kafka_security_connections.py:sasl"
    import os
    from typing import Any, Dict

    from desflow import KafkaEgress


    def sasl_connection() -> Dict[str, Any]:
        """The settings of a cluster that uses SASL. The environment holds the credentials."""
        return dict(
            bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
            # Passed as they are to the Kafka client
            security_protocol="SASL_SSL",
            sasl_mechanism="PLAIN",  # or SCRAM-SHA-512
            sasl_plain_username=os.environ["KAFKA_API_KEY"],
            sasl_plain_password=os.environ["KAFKA_API_SECRET"],
        )


    def sasl_egress() -> KafkaEgress:
        """The egress of a cluster that uses SASL."""
        return KafkaEgress(**sasl_connection())
    ```

    ```python title="docs/snippets/guides/kafka_security.py:shop"
    def build(egress: KafkaEgress) -> SimulationContext:
        """Builds the shop, with `egress` as its one sink."""
        app = (
            SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            .add_resource("packers", current_cap=1, max_cap=1)
            .add_service("packing", dist="constant", value=1.5)
            .add_arrival("orders", dist="exponential", rate=0.5)
            .add_egress(egress)
        )

        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id: int):
            return {"event_type": "order_packed"}

        @app.arrival_loop("orders")
        def orders(context: SimulationContext):
            while True:
                order = yield context.wait_for_arrival("orders")
                context.spawn(pack_order(context.next_instance("pack_order"), entity=order))

        return app


    if __name__ == "__main__":
        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )
        build(selected_egress()).run(until="1 min")
    ```

    ```python title="docs/snippets/guides/kafka_security.py:sasl"
    def sasl_app() -> SimulationContext:
        """The shop with the egress of a cluster that uses SASL."""
        return build(sasl_egress())
    ```

=== "Low-level"

    ```python title="docs/snippets/guides/kafka_security_low_level.py:shop"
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
            env.publish_event(key, {"event_type": "order_packed"}, "pack_order", task_id)


    def orders(env, packers, sampler):
        gap = env.registry.get_config("Shop.arrival.orders")
        for number in itertools.count(1):
            yield env.timeout(sampler.sample(gap))
            env.process(pack_order(env, packers, sampler, f"orders-{number}", number - 1))


    def shop(sinks: list, factor: float = 0.0) -> DynamicRealtimeEnvironment:
        """The shop, publishing to the sinks given."""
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
        env = shop([selected_egress()])  # KAFKA_CONNECTION picks the cluster
        try:
            env.run(until=60)
        finally:
            env.teardown()
    ```

### Connect with mTLS

The cluster identifies the client by a certificate. Set `security_protocol: SSL`, and name the files in `ssl`: `cafile`, `certfile`, `keyfile`, and `password` if the key is encrypted. The shop is the same as before:

=== "YAML"

    ```yaml title="docs/snippets/yaml/kafka_security_mtls.yaml:egress"
    egress:
      - type: Kafka
        config:
          bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS}
          security_protocol: SSL
          # The arguments of aiokafka.helpers.create_ssl_context
          ssl:
            cafile: ${KAFKA_CA_FILE}
            certfile: ${KAFKA_CERT_FILE}
            keyfile: ${KAFKA_KEY_FILE}
    ```

=== "Builder"

    ```python title="docs/snippets/guides/kafka_security_connections.py:mtls"
    import os


    def mtls_egress() -> KafkaEgress:
        """The egress of a cluster that requires mutual TLS."""
        return KafkaEgress(
            bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
            security_protocol="SSL",
            # The arguments of aiokafka.helpers.create_ssl_context
            ssl={
                "cafile": os.environ["KAFKA_CA_FILE"],
                "certfile": os.environ["KAFKA_CERT_FILE"],
                "keyfile": os.environ["KAFKA_KEY_FILE"],
            },
        )
    ```

    ```python title="docs/snippets/guides/kafka_security.py:mtls"
    def mtls_app() -> SimulationContext:
        """The shop with the egress of a cluster that requires mutual TLS."""
        return build(mtls_egress())
    ```

=== "Low-level"

    ```python title="docs/snippets/guides/kafka_security_low_level.py:mtls"
    def mtls_shop() -> DynamicRealtimeEnvironment:
        """The shop with the egress of a cluster that requires mutual TLS."""
        return shop([mtls_egress()])
    ```

### Connect to AWS MSK

The cluster identifies the client by its AWS role. The token provider `aws_msk_iam` signs a token with the AWS credentials of your environment, or with the role of the machine. It needs one more package: `pip install aws-msk-iam-sasl-signer-python`.

=== "YAML"

    ```yaml title="docs/snippets/yaml/kafka_security_msk.yaml:egress"
    egress:
      - type: Kafka
        config:
          bootstrap_servers: b-1.my-msk.amazonaws.com:9098
          security_protocol: SASL_SSL
          sasl_mechanism: OAUTHBEARER
          # The token comes from the AWS credentials of your environment or role
          sasl_oauth_token_provider: {type: aws_msk_iam, region: us-east-1}
    ```

=== "Builder"

    ```python title="docs/snippets/guides/kafka_security_connections.py:msk"
    def msk_egress() -> KafkaEgress:
        """The egress of an Amazon MSK cluster with IAM access control."""
        return KafkaEgress(
            bootstrap_servers="b-1.my-msk.amazonaws.com:9098",
            security_protocol="SASL_SSL",
            sasl_mechanism="OAUTHBEARER",
            # The token comes from the AWS credentials of your environment or role
            sasl_oauth_token_provider={"type": "aws_msk_iam", "region": "us-east-1"},
        )
    ```

    ```python title="docs/snippets/guides/kafka_security.py:msk"
    def msk_app() -> SimulationContext:
        """The shop with the egress of an Amazon MSK cluster."""
        return build(msk_egress())
    ```

=== "Low-level"

    ```python title="docs/snippets/guides/kafka_security_low_level.py:msk"
    def msk_shop() -> DynamicRealtimeEnvironment:
        """The shop with the egress of an Amazon MSK cluster."""
        return shop([msk_egress()])
    ```

### Connect to a Secured Schema Registry

A schema registry has settings of its own. The Confluent serializers and deserializers take these:

| Setting | What it is |
|---|---|
| `auth` | a user name and a password |
| `verify` | `true`, `false` or the path of a CA file or folder; in Python also an `ssl.SSLContext` |
| `cert` | a client certificate file, or a list of the certificate, the key and the key's password |
| `headers` | extra headers, such as a bearer token |
| `proxy` | the address of a proxy |
| `timeout` | seconds for each step of a request, 10 by default; `null` waits without a limit |
| `max_retries` | how often a request is repeated after a timeout or a similar error, 3 by default |

This shop uses all of them. It sends its predictions as Avro, as in [Avro and Schema Registry](avro-and-pydantic.md). Install `pip install "desflow[confluent]"`. The Builder and Low-level forms also need `avro_and_pydantic_models.py` of that page beside them, and its package.

=== "YAML"

    ```yaml title="docs/snippets/yaml/kafka_security_registry.yaml:egress"
    egress:
      - type: Kafka
        config:
          bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS}
          topics:
            ml-predictions:
              serializer:
                type: confluent_avro
                registry_url: ${SCHEMA_REGISTRY_URL}
                schema_file: prediction_event.avsc
                auth:  # a user name and a password
                  - ${REGISTRY_USER}
                  - ${REGISTRY_PASSWORD}
                verify: ${REGISTRY_CA_FILE}  # true, false or a CA file or directory
                cert:  # a client certificate file and its key file
                  - ${REGISTRY_CERT_FILE}
                  - ${REGISTRY_KEY_FILE}
                headers: {X-Team: shop}  # added to every request
                proxy: http://proxy.example.com:3128
                timeout: 30  # seconds for each step of a request
                max_retries: 5
    ```

=== "Builder"

    ```python title="docs/snippets/guides/kafka_security_registry_connection.py:registry"
    import os
    import ssl

    from avro_and_pydantic_models import PredictionRecord

    from desflow import KafkaEgress
    from desflow.connectors.egress.kafka import ConfluentAvroSerializer


    def registry_egress() -> KafkaEgress:
        """The egress of the Avro shop, with a serializer for a secured registry."""
        serializer = ConfluentAvroSerializer(
            registry_url=os.environ["SCHEMA_REGISTRY_URL"],
            schema_str=PredictionRecord.avro_schema(),
            auth=(os.environ["REGISTRY_USER"], os.environ["REGISTRY_PASSWORD"]),
            # True, False, a CA file or directory, or an ssl.SSLContext
            verify=ssl.create_default_context(cafile=os.environ["REGISTRY_CA_FILE"]),
            # A client certificate file and its key file
            cert=(os.environ["REGISTRY_CERT_FILE"], os.environ["REGISTRY_KEY_FILE"]),
            headers={"X-Team": "shop"},  # added to every request
            proxy="http://proxy.example.com:3128",
            timeout=30,  # seconds for each step of a request
            max_retries=5,
        )
        return KafkaEgress(
            bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
            topics={"ml-predictions": {"serializer": serializer}},
        )
    ```

    ```python title="docs/snippets/guides/kafka_security_registry.py:shop"
    def build(egress: KafkaEgress) -> SimulationContext:
        """Builds the shop of Avro and Schema Registry, with `egress` as its one sink."""
        app = (
            SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            .add_resource("packers", current_cap=1, max_cap=1)
            .add_service("packing", dist="constant", value=1.5)
            .add_arrival("orders", dist="exponential", rate=0.5)
            .add_egress(egress)
        )

        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id: int, entity):
            prediction = MLPrediction(task_id=entity.key, confidence=0.9)
            return {**prediction.model_dump(), "__topic__": "ml-predictions"}

        @app.arrival_loop("orders")
        def orders(context: SimulationContext):
            while True:
                order = yield context.wait_for_arrival("orders")
                context.spawn(pack_order(context.next_instance("pack_order"), entity=order))

        return app


    if __name__ == "__main__":
        logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
        build(registry_egress()).run(until="1 min")
    ```

=== "Low-level"

    ```python title="docs/snippets/guides/kafka_security_registry_connection.py:registry"
    import os
    import ssl

    from avro_and_pydantic_models import PredictionRecord

    from desflow import KafkaEgress
    from desflow.connectors.egress.kafka import ConfluentAvroSerializer


    def registry_egress() -> KafkaEgress:
        """The egress of the Avro shop, with a serializer for a secured registry."""
        serializer = ConfluentAvroSerializer(
            registry_url=os.environ["SCHEMA_REGISTRY_URL"],
            schema_str=PredictionRecord.avro_schema(),
            auth=(os.environ["REGISTRY_USER"], os.environ["REGISTRY_PASSWORD"]),
            # True, False, a CA file or directory, or an ssl.SSLContext
            verify=ssl.create_default_context(cafile=os.environ["REGISTRY_CA_FILE"]),
            # A client certificate file and its key file
            cert=(os.environ["REGISTRY_CERT_FILE"], os.environ["REGISTRY_KEY_FILE"]),
            headers={"X-Team": "shop"},  # added to every request
            proxy="http://proxy.example.com:3128",
            timeout=30,  # seconds for each step of a request
            max_retries=5,
        )
        return KafkaEgress(
            bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
            topics={"ml-predictions": {"serializer": serializer}},
        )
    ```

    ```python title="docs/snippets/guides/kafka_security_registry_low_level.py:shop"
    if __name__ == "__main__":
        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )
        env = shop([registry_egress()])  # the shop of Avro and Schema Registry
        try:
            env.run(until=60)
        finally:
            env.teardown()
    ```

**Errors of the registry** are handled by their kind:

| The registry | The Kafka sink | The Kafka source |
|---|---|---|
| is down or too busy (a 5xx, 408 or 429 answer, a timeout, a lost connection) | keeps the records and tries again, after a wait that grows to one minute | tries again in the same way |
| refuses your credentials (a 401 or 403 answer) | stops, and logs an error that starts with `Egress KafkaEgress stopped:` | stops, and logs `Ingress KafkaIngress stopped:` |
| refuses one record (another 4xx answer, or a value that does not fit the schema) | skips the record with a warning, and sends the rest | skips the message with an error, and reads the next |

The simulation goes on meanwhile, until the queue of the sink is full. Then the run stops, as [Choose a Sink (Egress)](../../user-guide/live-runs-and-connectors/egress.md#backpressure-and-failures) describes. With the default settings, one request takes at most about 50 seconds for each address of the registry.

The serializers of [JSON Schema, Protobuf, Glue](json-schema-and-protobuf.md) take the same settings. Those for AWS Glue do not: they take `registry_name` and `boto3`, which holds the AWS settings.

---

## Check the Result

Set `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_API_KEY` and `KAFKA_API_SECRET`, and run your form: `desflow run kafka_security.yaml`, `python kafka_security.py` or `python kafka_security_low_level.py`. It runs for one simulated minute and ends at once.

For the other steps:

- **mTLS:** set `KAFKA_CA_FILE`, `KAFKA_CERT_FILE` and `KAFKA_KEY_FILE`. Run `desflow run kafka_security_mtls.yaml`, or set `KAFKA_CONNECTION=mtls` for the scripts.
- **MSK:** run `desflow run kafka_security_msk.yaml`, or set `KAFKA_CONNECTION=msk` for the scripts.
- **Schema registry:** run `desflow run kafka_security_registry.yaml`, `python kafka_security_registry.py` or `python kafka_security_registry_low_level.py`.

A Kafka source takes the same settings: see [Change Values from Outside](../../user-guide/live-runs-and-connectors/ingress.md#kafka). So does `KafkaAdminConnector`.

To check that the records arrived, run the file with the connections, with the same variables. It reads the first events of `sim-events`:

```python title="docs/snippets/guides/kafka_security_connections.py:check"
import asyncio

from aiokafka import AIOKafkaConsumer


async def show_events(count: int = 3) -> None:
    """Prints the first events of sim-events, read with the settings of the SASL egress."""
    consumer = AIOKafkaConsumer(
        "sim-events", **sasl_connection(), auto_offset_reset="earliest"
    )
    await consumer.start()
    try:
        for _ in range(count):
            message = await asyncio.wait_for(consumer.getone(), timeout=10)
            print(message.value.decode())
    finally:
        await consumer.stop()


if __name__ == "__main__":
    asyncio.run(show_events())
```

```bash
python kafka_security_connections.py
```

```text
{"sim_ts":0.6283113312939436,"timestamp":"2026-11-09T00:00:00.628+00:00","key":"orders-1","task":"pack_order","instance":0,"value":{"path_id":"Shop.service.packing","sim_id":"Shop","service":"packing","status":"queued"}}
{"sim_ts":0.6283113312939436,"timestamp":"2026-11-09T00:00:00.628+00:00","key":"orders-1","task":"pack_order","instance":0,"value":{"path_id":"Shop.service.packing","sim_id":"Shop","service":"packing","status":"started"}}
{"sim_ts":2.1283113312939435,"timestamp":"2026-11-09T00:00:02.128+00:00","key":"orders-1","task":"pack_order","instance":0,"value":{"event_type":"order_packed"}}
```

Each line is one event as JSON. The `timestamp` is the clock time of your run.

---

## Full Files

The Builder and Low-level scripts import the egresses of `kafka_security_connections.py`, which builds no shop, so keep the files in one folder.

??? example "Full files"

    ```python title="docs/snippets/guides/kafka_security_connections.py"
    """The secured Kafka connections of the Connect to Secure Kafka page.

    The Builder and Low-level forms of the shop import their egress from this file:
    kafka_security.py (builder) and kafka_security_low_level.py use it directly, and the YAML
    files set the same keys in the `config` of their sink. It builds no simulation. Each
    function builds the egress of one kind of cluster, and `selected_egress()` picks one by the
    variable KAFKA_CONNECTION: sasl (the default), mtls or msk. The SASL egress reads
    KAFKA_BOOTSTRAP_SERVERS, KAFKA_API_KEY and KAFKA_API_SECRET, the mTLS egress reads
    KAFKA_BOOTSTRAP_SERVERS, KAFKA_CA_FILE, KAFKA_CERT_FILE and KAFKA_KEY_FILE, and the MSK
    egress calls AWS when the sink starts.

    After a shop has run with the SASL egress, `python kafka_security_connections.py` prints
    the first events of sim-events.
    """

    # Each section carries its own imports, as the page shows it.
    # ruff: noqa: E402, F811

    import os
    from typing import Any, Dict

    from desflow import KafkaEgress


    def sasl_connection() -> Dict[str, Any]:
        """The settings of a cluster that uses SASL. The environment holds the credentials."""
        return dict(
            bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
            # Passed as they are to the Kafka client
            security_protocol="SASL_SSL",
            sasl_mechanism="PLAIN",  # or SCRAM-SHA-512
            sasl_plain_username=os.environ["KAFKA_API_KEY"],
            sasl_plain_password=os.environ["KAFKA_API_SECRET"],
        )


    def sasl_egress() -> KafkaEgress:
        """The egress of a cluster that uses SASL."""
        return KafkaEgress(**sasl_connection())


    import os


    def mtls_egress() -> KafkaEgress:
        """The egress of a cluster that requires mutual TLS."""
        return KafkaEgress(
            bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
            security_protocol="SSL",
            # The arguments of aiokafka.helpers.create_ssl_context
            ssl={
                "cafile": os.environ["KAFKA_CA_FILE"],
                "certfile": os.environ["KAFKA_CERT_FILE"],
                "keyfile": os.environ["KAFKA_KEY_FILE"],
            },
        )


    def msk_egress() -> KafkaEgress:
        """The egress of an Amazon MSK cluster with IAM access control."""
        return KafkaEgress(
            bootstrap_servers="b-1.my-msk.amazonaws.com:9098",
            security_protocol="SASL_SSL",
            sasl_mechanism="OAUTHBEARER",
            # The token comes from the AWS credentials of your environment or role
            sasl_oauth_token_provider={"type": "aws_msk_iam", "region": "us-east-1"},
        )


    import os


    def selected_egress() -> KafkaEgress:
        """The egress that KAFKA_CONNECTION names: sasl (the default), mtls or msk."""
        makers = {"sasl": sasl_egress, "mtls": mtls_egress, "msk": msk_egress}
        return makers[os.environ.get("KAFKA_CONNECTION", "sasl")]()


    import asyncio

    from aiokafka import AIOKafkaConsumer


    async def show_events(count: int = 3) -> None:
        """Prints the first events of sim-events, read with the settings of the SASL egress."""
        consumer = AIOKafkaConsumer(
            "sim-events", **sasl_connection(), auto_offset_reset="earliest"
        )
        await consumer.start()
        try:
            for _ in range(count):
                message = await asyncio.wait_for(consumer.getone(), timeout=10)
                print(message.value.decode())
        finally:
            await consumer.stop()


    if __name__ == "__main__":
        asyncio.run(show_events())
    ```

    ```python title="docs/snippets/guides/kafka_security_registry_connection.py"
    """The Kafka connection with a secured schema registry, of the Connect to Secure Kafka page.

    `registry_egress()` needs avro_and_pydantic_models.py of Avro and Schema Registry beside this
    file, and the registry variables of kafka_security_registry.yaml.
    """

    import os
    import ssl

    from avro_and_pydantic_models import PredictionRecord

    from desflow import KafkaEgress
    from desflow.connectors.egress.kafka import ConfluentAvroSerializer


    def registry_egress() -> KafkaEgress:
        """The egress of the Avro shop, with a serializer for a secured registry."""
        serializer = ConfluentAvroSerializer(
            registry_url=os.environ["SCHEMA_REGISTRY_URL"],
            schema_str=PredictionRecord.avro_schema(),
            auth=(os.environ["REGISTRY_USER"], os.environ["REGISTRY_PASSWORD"]),
            # True, False, a CA file or directory, or an ssl.SSLContext
            verify=ssl.create_default_context(cafile=os.environ["REGISTRY_CA_FILE"]),
            # A client certificate file and its key file
            cert=(os.environ["REGISTRY_CERT_FILE"], os.environ["REGISTRY_KEY_FILE"]),
            headers={"X-Team": "shop"},  # added to every request
            proxy="http://proxy.example.com:3128",
            timeout=30,  # seconds for each step of a request
            max_retries=5,
        )
        return KafkaEgress(
            bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
            topics={"ml-predictions": {"serializer": serializer}},
        )


    ```

    === "YAML"

        ```yaml title="docs/snippets/yaml/kafka_security.yaml"
        # The Connect to Secure Kafka guide: a shop that publishes its events to a cluster
        # that uses SASL PLAIN, such as Confluent Cloud. Set KAFKA_BOOTSTRAP_SERVERS,
        # KAFKA_API_KEY and KAFKA_API_SECRET, then run it with:
        # desflow run kafka_security.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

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
            payload: {event_type: order_packed}

        egress:
          - type: Kafka
            config:
              bootstrap_servers:
                ${KAFKA_BOOTSTRAP_SERVERS:-pkc-xxxx.us-east-1.aws.confluent.cloud:9092}
              # Passed as they are to the Kafka client
              security_protocol: SASL_SSL
              sasl_mechanism: PLAIN  # or SCRAM-SHA-512
              sasl_plain_username: ${KAFKA_API_KEY:-<YOUR_API_KEY>}
              sasl_plain_password: ${KAFKA_API_SECRET:-<YOUR_API_SECRET>}

        run: {until: 1 min}
        ```

        ```yaml title="docs/snippets/yaml/kafka_security_mtls.yaml"
        # The Connect to Secure Kafka guide: a shop that publishes its events to a cluster that
        # requires mutual TLS. Set KAFKA_BOOTSTRAP_SERVERS, KAFKA_CA_FILE, KAFKA_CERT_FILE and
        # KAFKA_KEY_FILE, then run it with: desflow run kafka_security_mtls.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - type: Kafka
            config:
              bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS}
              security_protocol: SSL
              # The arguments of aiokafka.helpers.create_ssl_context
              ssl:
                cafile: ${KAFKA_CA_FILE}
                certfile: ${KAFKA_CERT_FILE}
                keyfile: ${KAFKA_KEY_FILE}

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
            payload: {event_type: order_packed}

        run: {until: 1 min}
        ```

        ```yaml title="docs/snippets/yaml/kafka_security_msk.yaml"
        # The Connect to Secure Kafka guide: a shop that publishes its events to Amazon MSK with
        # IAM access control. Needs the package aws-msk-iam-sasl-signer-python and AWS
        # credentials in the environment. Run it with: desflow run kafka_security_msk.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - type: Kafka
            config:
              bootstrap_servers: b-1.my-msk.amazonaws.com:9098
              security_protocol: SASL_SSL
              sasl_mechanism: OAUTHBEARER
              # The token comes from the AWS credentials of your environment or role
              sasl_oauth_token_provider: {type: aws_msk_iam, region: us-east-1}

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
            payload: {event_type: order_packed}

        run: {until: 1 min}
        ```

        ```yaml title="docs/snippets/yaml/kafka_security_registry.yaml"
        # The Connect to Secure Kafka guide: the shop of Avro and Schema Registry, with its
        # predictions serialized through a schema registry that needs a user name, a client
        # certificate and more. Needs prediction_event.avsc from Avro and Schema Registry beside
        # it. Set KAFKA_BOOTSTRAP_SERVERS, SCHEMA_REGISTRY_URL, REGISTRY_USER,
        # REGISTRY_PASSWORD, REGISTRY_CA_FILE, REGISTRY_CERT_FILE and REGISTRY_KEY_FILE, then
        # run it with: desflow run kafka_security_registry.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - type: Kafka
            config:
              bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS}
              topics:
                ml-predictions:
                  serializer:
                    type: confluent_avro
                    registry_url: ${SCHEMA_REGISTRY_URL}
                    schema_file: prediction_event.avsc
                    auth:  # a user name and a password
                      - ${REGISTRY_USER}
                      - ${REGISTRY_PASSWORD}
                    verify: ${REGISTRY_CA_FILE}  # true, false or a CA file or directory
                    cert:  # a client certificate file and its key file
                      - ${REGISTRY_CERT_FILE}
                      - ${REGISTRY_KEY_FILE}
                    headers: {X-Team: shop}  # added to every request
                    proxy: http://proxy.example.com:3128
                    timeout: 30  # seconds for each step of a request
                    max_retries: 5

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
            # The finished event is a prediction for the order: the fields of MLPrediction
            payload:
              __topic__: ml-predictions
              event_type: prediction
              task_id: {gen: entity}
              confidence: 0.9

        run: {until: 1 min}
        ```

        ```json title="docs/snippets/yaml/prediction_event.avsc"
        {
          "type": "record",
          "name": "PredictionEvent",
          "fields": [
            {
              "name": "key",
              "type": "string"
            },
            {
              "name": "task",
              "type": [
                "null",
                "string"
              ],
              "default": null
            },
            {
              "name": "instance",
              "type": [
                "null",
                "long"
              ],
              "default": null
            },
            {
              "name": "sim_ts",
              "type": "double"
            },
            {
              "name": "timestamp",
              "type": "string"
            },
            {
              "name": "value",
              "type": {
                "type": "record",
                "name": "MLPrediction",
                "fields": [
                  {
                    "name": "event_type",
                    "type": "string",
                    "default": "prediction"
                  },
                  {
                    "name": "task_id",
                    "type": "string"
                  },
                  {
                    "name": "confidence",
                    "type": "double"
                  }
                ],
                "doc": "The prediction, published as the event value."
              }
            }
          ],
          "doc": "The record KafkaEgress serializes for an event.",
          "namespace": "com.desflow.ml"
        }
        ```

    === "Builder"

        ```python title="docs/snippets/guides/kafka_security.py"
        """The shop of the Connect to Secure Kafka page, built with the builder API.

        `build(egress)` gives the shop with the egress it is given. Run `python kafka_security.py`
        to publish to a cluster that uses SASL PLAIN, such as Confluent Cloud: set
        KAFKA_BOOTSTRAP_SERVERS, KAFKA_API_KEY and KAFKA_API_SECRET. Set KAFKA_CONNECTION to mtls
        or msk to publish to a cluster of that kind instead, as kafka_security_connections.py sets
        out. That file, which holds the egresses, must be beside this one.
        """

        # ruff: noqa: E402

        import logging

        from kafka_security_connections import (
            msk_egress,
            mtls_egress,
            sasl_egress,
            selected_egress,
        )

        from desflow import KafkaEgress, SimulationContext


        def build(egress: KafkaEgress) -> SimulationContext:
            """Builds the shop, with `egress` as its one sink."""
            app = (
                SimulationContext(sim_id="Shop", factor=0, random_seed=42)
                .add_resource("packers", current_cap=1, max_cap=1)
                .add_service("packing", dist="constant", value=1.5)
                .add_arrival("orders", dist="exponential", rate=0.5)
                .add_egress(egress)
            )

            @app.task(service_id="packing", resource_id="packers")
            def pack_order(task_id: int):
                return {"event_type": "order_packed"}

            @app.arrival_loop("orders")
            def orders(context: SimulationContext):
                while True:
                    order = yield context.wait_for_arrival("orders")
                    context.spawn(pack_order(context.next_instance("pack_order"), entity=order))

            return app


        if __name__ == "__main__":
            logging.basicConfig(
                level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
            )
            build(selected_egress()).run(until="1 min")


        def sasl_app() -> SimulationContext:
            """The shop with the egress of a cluster that uses SASL."""
            return build(sasl_egress())


        def mtls_app() -> SimulationContext:
            """The shop with the egress of a cluster that requires mutual TLS."""
            return build(mtls_egress())


        def msk_app() -> SimulationContext:
            """The shop with the egress of an Amazon MSK cluster."""
            return build(msk_egress())


        ```

        ```python title="docs/snippets/guides/kafka_security_registry.py"
        """The shop of Avro and Schema Registry, built with the builder API, with its predictions
        serialized through a secured schema registry.

        The egress is `registry_egress()` of kafka_security_registry_connection.py, which needs
        avro_and_pydantic_models.py of Avro and Schema Registry beside it. Set the variables of
        kafka_security_registry.yaml, then run `python kafka_security_registry.py`. It runs for
        one minute.
        """

        import logging

        from avro_and_pydantic_models import MLPrediction
        from kafka_security_registry_connection import registry_egress

        from desflow import KafkaEgress, SimulationContext


        def build(egress: KafkaEgress) -> SimulationContext:
            """Builds the shop of Avro and Schema Registry, with `egress` as its one sink."""
            app = (
                SimulationContext(sim_id="Shop", factor=0, random_seed=42)
                .add_resource("packers", current_cap=1, max_cap=1)
                .add_service("packing", dist="constant", value=1.5)
                .add_arrival("orders", dist="exponential", rate=0.5)
                .add_egress(egress)
            )

            @app.task(service_id="packing", resource_id="packers")
            def pack_order(task_id: int, entity):
                prediction = MLPrediction(task_id=entity.key, confidence=0.9)
                return {**prediction.model_dump(), "__topic__": "ml-predictions"}

            @app.arrival_loop("orders")
            def orders(context: SimulationContext):
                while True:
                    order = yield context.wait_for_arrival("orders")
                    context.spawn(pack_order(context.next_instance("pack_order"), entity=order))

            return app


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            build(registry_egress()).run(until="1 min")
        ```

        ```python title="docs/snippets/guides/avro_and_pydantic_models.py"
        """The Pydantic models and the Avro serializer of the Avro and Schema Registry page.

        Every code form of the shop imports the models and the serializer from this file:
        avro_and_pydantic.py (builder) and avro_and_pydantic_low_level.py. It builds no
        simulation. Install `dataclasses-avroschema[pydantic]` for the models.

        `python avro_and_pydantic_models.py` prints the Avro schema of the models, which is the
        file prediction_event.avsc of the blueprint.
        """

        # Each section carries its own imports, as the page shows it.
        # ruff: noqa: E402

        import json


        from typing import Optional

        from dataclasses_avroschema.pydantic import AvroBaseModel
        from pydantic import Field


        class MLPrediction(AvroBaseModel):
            """The prediction, published as the event value."""

            event_type: str = "prediction"
            task_id: str = Field(...)
            confidence: float = Field(...)


        class PredictionRecord(AvroBaseModel):
            """The record KafkaEgress serializes for an event."""

            key: str
            task: Optional[str] = None
            instance: Optional[int] = None
            sim_ts: float
            timestamp: str
            value: MLPrediction

            class Meta:
                namespace = "com.desflow.ml"
                schema_name = "PredictionEvent"


        schema_string = PredictionRecord.avro_schema()


        from desflow.connectors.egress.kafka import ConfluentAvroSerializer

        generated_serializer = ConfluentAvroSerializer(
            registry_url="http://127.0.0.1:8081",
            schema_str=PredictionRecord.avro_schema(),  # follows the model
        )


        if __name__ == "__main__":
            print(json.dumps(json.loads(schema_string), indent=2))
        ```

    === "Low-level"

        ```python title="docs/snippets/guides/kafka_security_low_level.py"
        """The Connect to Secure Kafka guide, low-level API: a shop that publishes its events
        through the egress of kafka_security_connections.py, which must be beside this script.

        Set KAFKA_BOOTSTRAP_SERVERS, KAFKA_API_KEY and KAFKA_API_SECRET, then run
        `python kafka_security_low_level.py`. It runs for one minute and publishes to a cluster
        that uses SASL. Set KAFKA_CONNECTION to mtls or msk to publish to a cluster of that kind
        instead, as kafka_security_connections.py sets out.
        """

        import itertools
        import logging

        from kafka_security_connections import msk_egress, mtls_egress, selected_egress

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
                env.publish_event(key, {"event_type": "order_packed"}, "pack_order", task_id)


        def orders(env, packers, sampler):
            gap = env.registry.get_config("Shop.arrival.orders")
            for number in itertools.count(1):
                yield env.timeout(sampler.sample(gap))
                env.process(pack_order(env, packers, sampler, f"orders-{number}", number - 1))


        def shop(sinks: list, factor: float = 0.0) -> DynamicRealtimeEnvironment:
            """The shop, publishing to the sinks given."""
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
            env = shop([selected_egress()])  # KAFKA_CONNECTION picks the cluster
            try:
                env.run(until=60)
            finally:
                env.teardown()


        def mtls_shop() -> DynamicRealtimeEnvironment:
            """The shop with the egress of a cluster that requires mutual TLS."""
            return shop([mtls_egress()])


        def msk_shop() -> DynamicRealtimeEnvironment:
            """The shop with the egress of an Amazon MSK cluster."""
            return shop([msk_egress()])


        ```

        ```python title="docs/snippets/guides/kafka_security_registry_low_level.py"
        """The shop of Avro and Schema Registry, low-level API, with its predictions serialized
        through a secured schema registry.

        The egress is `registry_egress()` of kafka_security_registry_connection.py, and the shop is that of
        avro_and_pydantic_low_level.py. Both files, and avro_and_pydantic_models.py, must be beside
        this script. Set the variables of kafka_security_registry.yaml, then run
        `python kafka_security_registry_low_level.py`. It runs for one minute.
        """

        import logging

        from avro_and_pydantic_low_level import shop
        from kafka_security_registry_connection import registry_egress

        if __name__ == "__main__":
            logging.basicConfig(
                level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
            )
            env = shop([registry_egress()])  # the shop of Avro and Schema Registry
            try:
                env.run(until=60)
            finally:
                env.teardown()
        ```

        ```python title="docs/snippets/guides/avro_and_pydantic_low_level.py"
        """The Avro and Schema Registry guide, low-level API: each packed order publishes a
        prediction, sent to ml-predictions as Avro, and every other record goes to its topic
        as JSON.

        The model and the serializer are those of avro_and_pydantic_models.py, which must be
        beside this script. It needs a Kafka broker and a schema registry: start both with
        `odctl up kafka-lite`, then run `python avro_and_pydantic_low_level.py`.
        """

        import itertools
        import logging
        import os

        from avro_and_pydantic_models import MLPrediction, generated_serializer

        from desflow import (
            CapacityConfig,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            KafkaEgress,
            Sampler,
            SimParameter,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
            service={"packing": DistributionConfig(dist="constant", value=1.5)},
            resources={"packers": CapacityConfig(current_cap=1, max_cap=1)},
        )


        egress = KafkaEgress(
            bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
            topics={"ml-predictions": {"serializer": generated_serializer}},  # Avro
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
                # The finished event is a prediction for the order: the fields of MLPrediction
                prediction = MLPrediction(task_id=key, confidence=0.9)
                payload = {**prediction.model_dump(), "__topic__": "ml-predictions"}
                env.publish_event(key, payload, "pack_order", task_id)


        def orders(env, packers, sampler):
            gap = env.registry.get_config("Shop.arrival.orders")
            for number in itertools.count(1):
                yield env.timeout(sampler.sample(gap))
                env.process(pack_order(env, packers, sampler, f"orders-{number}", number - 1))


        def shop(sinks: list, factor: float = 0.0) -> DynamicRealtimeEnvironment:
            """The shop, publishing to the sinks given."""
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
            env = shop([egress])  # predictions as Avro, the rest as JSON
            try:
                env.run(until=60)
            finally:
                env.teardown()
        ```
