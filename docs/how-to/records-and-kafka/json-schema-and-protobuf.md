# JSON Schema, Protobuf, Glue

A schema defines the fields of a topic, and refuses a record that does not fit. This page sends orders to two topics in two formats. **JSON Schema** keeps the records readable. **Protobuf** makes them small, and needs a class generated from a file. For the third common format, see [Avro](avro-and-pydantic.md).

---

## Before You Start

- [Route Records to Topics](complex-routing.md) explains `__topic__`, which picks the topic of a record.
- Start Kafka and a schema registry with `odctl up kafka-lite`. [Services on Your Machine](../../get-started/local-services.md) shows how to get odctl.
- Install `pip install "desflow[confluent]"` for the Confluent registry, or `pip install "desflow[glue]"` for the one of AWS.

---

## Steps

### Describe the Record in JSON Schema

The schema describes the whole record, with your payload as `value`. A blueprint reads it from a file, `order_record.schema.json`. In Python it is a string:

```python title="docs/snippets/guides/json_schema_and_protobuf_serializers.py:json-schema"
from desflow.connectors.egress.kafka import ConfluentJsonSchemaSerializer

# The schema describes the whole record KafkaEgress sends, with the order as its value.
json_schema = """{
  "type": "object",
  "properties": {
    "key": {"type": "string"},
    "task": {"type": ["string", "null"]},
    "instance": {"type": ["integer", "null"]},
    "sim_ts": {"type": "number"},
    "timestamp": {"type": "string"},
    "value": {
      "type": "object",
      "properties": {
        "order_id": {"type": "integer"},
        "amount": {"type": "number"}
      },
      "required": ["order_id", "amount"]
    }
  },
  "required": ["key", "sim_ts", "timestamp", "value"]
}"""

json_serializer = ConfluentJsonSchemaSerializer(
    registry_url="http://127.0.0.1:8081", schema_str=json_schema
)
```

A record that does not fit raises `SerializationError`, so it is never sent. The schema is registered under the name `<topic>-value` with the first record.

The schema must contain everything that it uses: a `$ref` may point only inside the schema. Without a `$schema` it is read as Draft 2020-12.

### Describe the Record in Protobuf

This `.proto` file describes the same record:

```proto title="docs/snippets/guides/shop_record.proto"
// The record KafkaEgress sends for an order, as the JSON Schema and Protobuf
// guide publishes it. Generate shop_record_pb2.py from it with the command on that page.
syntax = "proto3";

package com.desflow.shop;

message Order {
  int64 order_id = 1;
  double amount = 2;
}

// `optional` keeps a missing task or instance apart from 0 and "", as null is in JSON.
message ShopRecord {
  string key = 1;
  optional string task = 2;
  optional int64 instance = 3;
  double sim_ts = 4;
  string timestamp = 5;
  Order value = 6;
}
```

Now generate what your form needs. **For Python**, a module:

```bash
uvx --from grpcio-tools==1.85.0 python -m grpc_tools.protoc -I. --python_out=. --pyi_out=. shop_record.proto
```

The module works only with a protobuf at least as new as the `protoc` that wrote it. This command brings protoc 35.1, and the head of the generated file says `Protobuf Python Version: 7.35.1`. If the import complains, install a newer protobuf or use an older `protoc`.

**For YAML**, a descriptor file:

```bash
uvx --from grpcio-tools==1.85.0 python -m grpc_tools.protoc -I. --descriptor_set_out=shop_record.desc --include_imports shop_record.proto
```

The serializer takes the generated class and fills it by field name. **A field that the file does not have is dropped with no message**, so keep the two in step:

```python title="docs/snippets/guides/json_schema_and_protobuf_serializers.py:protobuf"
from shop_record_pb2 import ShopRecord

from desflow.connectors.egress.kafka import ConfluentProtobufSerializer

# message_type is the class that protoc generated. The serializer registers its file.
protobuf_serializer = ConfluentProtobufSerializer(
    registry_url="http://127.0.0.1:8081", message_type=ShopRecord
)
```

### Serialize Two Topics

Name a serializer under each topic. In YAML the types are `confluent_json_schema` and `confluent_protobuf`:

=== "YAML"

    ```yaml title="docs/snippets/yaml/json_schema_and_protobuf.yaml:egress"
    egress:
      - type: Kafka
        config:
          bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}
          topics:
            orders-json:
              serializer:
                type: confluent_json_schema
                registry_url: ${SCHEMA_REGISTRY_URL:-http://127.0.0.1:8081}
                schema_file: order_record.schema.json
            orders-protobuf:
              serializer:
                type: confluent_protobuf
                registry_url: ${SCHEMA_REGISTRY_URL:-http://127.0.0.1:8081}
                descriptor_file: shop_record.desc
                message: com.desflow.shop.ShopRecord
    ```

=== "Builder"

    ```python title="docs/snippets/guides/json_schema_and_protobuf.py:egress"
    import logging
    import os

    from json_schema_and_protobuf_serializers import json_serializer, protobuf_serializer

    from desflow import KafkaEgress, SimulationContext

    egress = KafkaEgress(
        bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
        topics={
            "orders-json": {"serializer": json_serializer},
            "orders-protobuf": {"serializer": protobuf_serializer},
        },
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/guides/json_schema_and_protobuf_low_level.py:egress"
    egress = KafkaEgress(
        bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
        topics={
            "orders-json": {"serializer": json_serializer},
            "orders-protobuf": {"serializer": protobuf_serializer},
        },
    )
    ```

### Publish Orders to Both Topics

The orders go to the two topics in turn, with `__topic__`. The `queued` and `started` records name no topic, so they go to `sim-events` as plain JSON:

=== "YAML"

    ```yaml title="docs/snippets/yaml/json_schema_and_protobuf.yaml:shop"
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
        payload:
          # Orders alternate between the two formats, so one run shows both
          __topic__:
            gen: when
            condition: "process.instance % 2 == 1"
            then: orders-protobuf
            else: orders-json
          order_id: {gen: expr, expr: process.instance}
          amount: 19.99
    ```

=== "Builder"

    ```python title="docs/snippets/guides/json_schema_and_protobuf.py:shop"
    app = (
        SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        .add_resource("packers", current_cap=1, max_cap=1)
        .add_service("packing", dist="constant", value=1.5)
        .add_arrival("orders", dist="exponential", rate=0.5)
        .add_egress(egress)  # orders as JSON Schema or Protobuf, the rest as JSON
    )


    @app.task(service_id="packing", resource_id="packers")
    def pack_order(task_id: int, entity):
        # Orders alternate between the two formats, so one run shows both
        topic = "orders-protobuf" if task_id % 2 else "orders-json"
        return {"__topic__": topic, "order_id": task_id, "amount": 19.99}


    @app.arrival_loop("orders")
    def orders(context: SimulationContext):
        while True:
            order = yield context.wait_for_arrival("orders")
            context.spawn(pack_order(context.next_instance("pack_order"), entity=order))
    ```

=== "Low-level"

    `shop` takes the sinks as an argument, and the script passes it `[egress]`:

    ```python title="docs/snippets/guides/json_schema_and_protobuf_low_level.py:shop"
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
            # Orders alternate between the two formats, so one run shows both
            topic = "orders-protobuf" if task_id % 2 else "orders-json"
            order = {"__topic__": topic, "order_id": task_id, "amount": 19.99}
            env.publish_event(key, order, "pack_order", task_id)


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
    ```

### Use the AWS Glue Schema Registry

With the registry of AWS, only the serializers change. In YAML the types are `glue_json_schema` and `glue_protobuf`, with a `registry_name`, and AWS settings such as `region_name` under `boto3`. In Python the classes take them as arguments.

- `GlueProtobufSerializer` also needs the text of the `.proto` file, `schema_str`, or `schema_file` in YAML, because Glue stores the text.
- `GlueJsonSchemaSerializer` reads the schema when you build it. A `$ref` to another document is fetched at that moment.
- `GlueJsonSchemaSerializer` fills in the `default` of a property that a record leaves out.
- Glue first checks whether a new version of a schema is compatible. The serializer waits up to about 30 seconds for the answer, and then raises an error.

=== "YAML"

    ```yaml title="docs/snippets/yaml/json_schema_and_protobuf_glue.yaml:egress"
    egress:
      - type: Kafka
        config:
          bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS}
          topics:
            orders-json:
              serializer:
                type: glue_json_schema
                registry_name: shop
                schema_file: order_record.schema.json
                boto3: {region_name: us-east-1}  # passed to boto3.client
            orders-protobuf:
              serializer:
                type: glue_protobuf
                registry_name: shop
                descriptor_file: shop_record.desc
                message: com.desflow.shop.ShopRecord
                schema_file: shop_record.proto  # the text of the .proto file
                boto3: {region_name: us-east-1}
    ```

=== "Builder"

    ```python title="docs/snippets/guides/json_schema_and_protobuf_serializers.py:glue"
    def glue_serializers():
        """The same two formats for an AWS Glue Schema Registry; they need `desflow[glue]`."""
        from pathlib import Path

        from desflow.connectors.egress.kafka import (
            GlueJsonSchemaSerializer,
            GlueProtobufSerializer,
        )

        glue_json = GlueJsonSchemaSerializer(
            registry_name="shop", schema_str=json_schema, region_name="us-east-1"
        )
        # Glue stores the text of the .proto file, so the serializer takes it as schema_str.
        # It must declare the same messages as message_type.
        glue_protobuf = GlueProtobufSerializer(
            registry_name="shop",
            message_type=ShopRecord,
            schema_str=Path(__file__).with_name("shop_record.proto").read_text(),
            region_name="us-east-1",
        )
        return glue_json, glue_protobuf


    def glue_egress():
        """The egress of the shop, sending the two order topics through the Glue serializers."""
        import os

        from desflow import KafkaEgress

        glue_json, glue_protobuf = glue_serializers()
        return KafkaEgress(
            bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
            topics={
                "orders-json": {"serializer": glue_json},
                "orders-protobuf": {"serializer": glue_protobuf},
            },
        )
    ```

    Pass `glue_egress()` to `add_egress` in place of the `egress` above.

=== "Low-level"

    `glue_egress()` is the function that the Builder tab shows. Pass it to the shop: `shop([glue_egress()])`.

### Read the Records Back

Each format has its deserializer. It gets the schema that the message names from the registry. `read_order` takes a topic and the value of a message, from any Kafka client:

```python title="docs/snippets/guides/json_schema_and_protobuf_serializers.py:read-back"
from desflow.connectors.ingress.kafka import (
    ConfluentJsonSchemaDeserializer,
    ConfluentProtobufDeserializer,
    MessageDeserializer,
)

# A consumer of the order topics reads each one with the deserializer of its format.
order_readers: dict[str, MessageDeserializer] = {
    "orders-json": ConfluentJsonSchemaDeserializer(
        registry_url="http://127.0.0.1:8081"
    ),
    "orders-protobuf": ConfluentProtobufDeserializer(
        registry_url="http://127.0.0.1:8081", message_type=ShopRecord
    ),
}


def read_order(topic: str, payload: bytes) -> dict:
    """Decodes one message of an order topic into the record that was sent."""
    return order_readers[topic].deserialize(topic, payload)
```

For Glue, use `GlueJsonSchemaDeserializer("shop", region_name="us-east-1")` and `GlueProtobufDeserializer("shop", ShopRecord, region_name="us-east-1")`. The first argument is the name of the registry.

---

## Check the Result

Run `desflow run json_schema_and_protobuf.yaml`, `python json_schema_and_protobuf.py` or `python json_schema_and_protobuf_low_level.py`. It sends 10 orders to `orders-json` and 10 to `orders-protobuf`, and ends at once.

To read the first order of each topic, run the file with the serializers:

```python title="docs/snippets/guides/json_schema_and_protobuf_serializers.py:check"
import asyncio

from aiokafka import AIOKafkaConsumer


async def show_first_order(topic: str) -> None:
    """Prints the first order of a topic, decoded by the reader of its format."""
    consumer = AIOKafkaConsumer(
        topic, bootstrap_servers="127.0.0.1:9092", auto_offset_reset="earliest"
    )
    await consumer.start()
    try:
        message = await asyncio.wait_for(consumer.getone(), timeout=10)
        print(topic, read_order(topic, message.value))
    finally:
        await consumer.stop()


if __name__ == "__main__":
    for topic in order_readers:
        asyncio.run(show_first_order(topic))
```

```bash
python json_schema_and_protobuf_serializers.py
```

```text
orders-json {'sim_ts': 2.1283113312939435, 'timestamp': '2026-11-09T00:00:00.000+00:00', 'key': 'orders-1', 'task': 'pack_order', 'instance': 0, 'value': {'order_id': 0, 'amount': 19.99}}
orders-protobuf {'key': 'orders-2', 'task': 'pack_order', 'instance': '1', 'sim_ts': 6.434338901219139, 'timestamp': '2026-11-09T00:00:00.000+00:00', 'value': {'order_id': '1', 'amount': 19.99}}
```

The two records differ in one thing. Protobuf writes 64-bit whole numbers as text, so `order_id` is `'1'` there and `1` in the JSON record. The `timestamp` is the clock time of your run.

---

## Full Files

Every code form uses the serializers in `json_schema_and_protobuf_serializers.py`, which builds no shop, so keep the files in one folder.

??? example "Full files"

    ```python title="docs/snippets/guides/json_schema_and_protobuf_serializers.py"
    """The serializers and order readers of the JSON Schema and Protobuf page.

    The code forms of the shop import the serializers from this file:
    json_schema_and_protobuf.py (builder) and json_schema_and_protobuf_low_level.py. It builds
    no simulation. shop_record.proto and shop_record_pb2.py, generated from it, must be beside
    this file. It needs a Kafka broker and a schema registry: start both with
    `odctl up kafka-lite`.

    After a shop has run, `python json_schema_and_protobuf_serializers.py` reads the first
    order of each order topic back.
    """

    # Each section carries its own imports, as the page shows it.
    # ruff: noqa: E402

    from desflow.connectors.egress.kafka import ConfluentJsonSchemaSerializer

    # The schema describes the whole record KafkaEgress sends, with the order as its value.
    json_schema = """{
      "type": "object",
      "properties": {
        "key": {"type": "string"},
        "task": {"type": ["string", "null"]},
        "instance": {"type": ["integer", "null"]},
        "sim_ts": {"type": "number"},
        "timestamp": {"type": "string"},
        "value": {
          "type": "object",
          "properties": {
            "order_id": {"type": "integer"},
            "amount": {"type": "number"}
          },
          "required": ["order_id", "amount"]
        }
      },
      "required": ["key", "sim_ts", "timestamp", "value"]
    }"""

    json_serializer = ConfluentJsonSchemaSerializer(
        registry_url="http://127.0.0.1:8081", schema_str=json_schema
    )


    from shop_record_pb2 import ShopRecord

    from desflow.connectors.egress.kafka import ConfluentProtobufSerializer

    # message_type is the class that protoc generated. The serializer registers its file.
    protobuf_serializer = ConfluentProtobufSerializer(
        registry_url="http://127.0.0.1:8081", message_type=ShopRecord
    )


    def glue_serializers():
        """The same two formats for an AWS Glue Schema Registry; they need `desflow[glue]`."""
        from pathlib import Path

        from desflow.connectors.egress.kafka import (
            GlueJsonSchemaSerializer,
            GlueProtobufSerializer,
        )

        glue_json = GlueJsonSchemaSerializer(
            registry_name="shop", schema_str=json_schema, region_name="us-east-1"
        )
        # Glue stores the text of the .proto file, so the serializer takes it as schema_str.
        # It must declare the same messages as message_type.
        glue_protobuf = GlueProtobufSerializer(
            registry_name="shop",
            message_type=ShopRecord,
            schema_str=Path(__file__).with_name("shop_record.proto").read_text(),
            region_name="us-east-1",
        )
        return glue_json, glue_protobuf


    def glue_egress():
        """The egress of the shop, sending the two order topics through the Glue serializers."""
        import os

        from desflow import KafkaEgress

        glue_json, glue_protobuf = glue_serializers()
        return KafkaEgress(
            bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
            topics={
                "orders-json": {"serializer": glue_json},
                "orders-protobuf": {"serializer": glue_protobuf},
            },
        )


    from desflow.connectors.ingress.kafka import (
        ConfluentJsonSchemaDeserializer,
        ConfluentProtobufDeserializer,
        MessageDeserializer,
    )

    # A consumer of the order topics reads each one with the deserializer of its format.
    order_readers: dict[str, MessageDeserializer] = {
        "orders-json": ConfluentJsonSchemaDeserializer(
            registry_url="http://127.0.0.1:8081"
        ),
        "orders-protobuf": ConfluentProtobufDeserializer(
            registry_url="http://127.0.0.1:8081", message_type=ShopRecord
        ),
    }


    def read_order(topic: str, payload: bytes) -> dict:
        """Decodes one message of an order topic into the record that was sent."""
        return order_readers[topic].deserialize(topic, payload)


    import asyncio

    from aiokafka import AIOKafkaConsumer


    async def show_first_order(topic: str) -> None:
        """Prints the first order of a topic, decoded by the reader of its format."""
        consumer = AIOKafkaConsumer(
            topic, bootstrap_servers="127.0.0.1:9092", auto_offset_reset="earliest"
        )
        await consumer.start()
        try:
            message = await asyncio.wait_for(consumer.getone(), timeout=10)
            print(topic, read_order(topic, message.value))
        finally:
            await consumer.stop()


    if __name__ == "__main__":
        for topic in order_readers:
            asyncio.run(show_first_order(topic))
    ```

    === "YAML"

        ```yaml title="docs/snippets/yaml/json_schema_and_protobuf.yaml"
        # The JSON Schema and Protobuf guide: each packed order publishes an order record, sent
        # to orders-json as JSON Schema or to orders-protobuf as Protobuf; every other record
        # goes to sim-events as JSON. Needs order_record.schema.json and shop_record.desc beside
        # it, and a Kafka broker with a schema registry: odctl up kafka-lite. Run it with:
        # desflow run json_schema_and_protobuf.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - type: Kafka
            config:
              bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}
              topics:
                orders-json:
                  serializer:
                    type: confluent_json_schema
                    registry_url: ${SCHEMA_REGISTRY_URL:-http://127.0.0.1:8081}
                    schema_file: order_record.schema.json
                orders-protobuf:
                  serializer:
                    type: confluent_protobuf
                    registry_url: ${SCHEMA_REGISTRY_URL:-http://127.0.0.1:8081}
                    descriptor_file: shop_record.desc
                    message: com.desflow.shop.ShopRecord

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
            payload:
              # Orders alternate between the two formats, so one run shows both
              __topic__:
                gen: when
                condition: "process.instance % 2 == 1"
                then: orders-protobuf
                else: orders-json
              order_id: {gen: expr, expr: process.instance}
              amount: 19.99

        run: {until: 1 min}
        ```

        ```yaml title="docs/snippets/yaml/json_schema_and_protobuf_glue.yaml"
        # The JSON Schema and Protobuf guide: the shop of json_schema_and_protobuf.yaml with the
        # AWS Glue Schema Registry in place of the Confluent one. Needs
        # order_record.schema.json, shop_record.desc and shop_record.proto beside it, and the
        # package desflow[glue]. Set KAFKA_BOOTSTRAP_SERVERS and give AWS credentials, then run
        # it with: desflow run json_schema_and_protobuf_glue.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - type: Kafka
            config:
              bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS}
              topics:
                orders-json:
                  serializer:
                    type: glue_json_schema
                    registry_name: shop
                    schema_file: order_record.schema.json
                    boto3: {region_name: us-east-1}  # passed to boto3.client
                orders-protobuf:
                  serializer:
                    type: glue_protobuf
                    registry_name: shop
                    descriptor_file: shop_record.desc
                    message: com.desflow.shop.ShopRecord
                    schema_file: shop_record.proto  # the text of the .proto file
                    boto3: {region_name: us-east-1}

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
            payload:
              # Orders alternate between the two formats, so one run shows both
              __topic__:
                gen: when
                condition: "process.instance % 2 == 1"
                then: orders-protobuf
                else: orders-json
              order_id: {gen: expr, expr: process.instance}
              amount: 19.99

        run: {until: 1 min}
        ```

        ```json title="docs/snippets/yaml/order_record.schema.json"
        {
          "type": "object",
          "properties": {
            "key": {"type": "string"},
            "task": {"type": ["string", "null"]},
            "instance": {"type": ["integer", "null"]},
            "sim_ts": {"type": "number"},
            "timestamp": {"type": "string"},
            "value": {
              "type": "object",
              "properties": {
                "order_id": {"type": "integer"},
                "amount": {"type": "number"}
              },
              "required": ["order_id", "amount"]
            }
          },
          "required": ["key", "sim_ts", "timestamp", "value"]
        }
        ```

    === "Builder"

        ```python title="docs/snippets/guides/json_schema_and_protobuf.py"
        """The shop of the JSON Schema and Protobuf page, built with the builder API.

        The shop publishes each packed order as JSON Schema or Protobuf and every other record as
        JSON. It needs a Kafka broker and a schema registry: start both with `odctl up kafka-lite`,
        then run `python json_schema_and_protobuf.py`. json_schema_and_protobuf.yaml and
        json_schema_and_protobuf_low_level.py are the same shop in YAML and the low-level API.
        The code forms import the serializers of json_schema_and_protobuf_serializers.py, which
        must be beside them.
        """

        # ruff: noqa: E402

        import logging
        import os

        from json_schema_and_protobuf_serializers import json_serializer, protobuf_serializer

        from desflow import KafkaEgress, SimulationContext

        egress = KafkaEgress(
            bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
            topics={
                "orders-json": {"serializer": json_serializer},
                "orders-protobuf": {"serializer": protobuf_serializer},
            },
        )

        app = (
            SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            .add_resource("packers", current_cap=1, max_cap=1)
            .add_service("packing", dist="constant", value=1.5)
            .add_arrival("orders", dist="exponential", rate=0.5)
            .add_egress(egress)  # orders as JSON Schema or Protobuf, the rest as JSON
        )


        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id: int, entity):
            # Orders alternate between the two formats, so one run shows both
            topic = "orders-protobuf" if task_id % 2 else "orders-json"
            return {"__topic__": topic, "order_id": task_id, "amount": 19.99}


        @app.arrival_loop("orders")
        def orders(context: SimulationContext):
            while True:
                order = yield context.wait_for_arrival("orders")
                context.spawn(pack_order(context.next_instance("pack_order"), entity=order))


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            app.run(until="1 min")
        ```

    === "Low-level"

        ```python title="docs/snippets/guides/json_schema_and_protobuf_low_level.py"
        """The JSON Schema and Protobuf guide, low-level API: each packed order publishes
        an order record, sent to orders-json as JSON Schema or to orders-protobuf as Protobuf, and
        every other record goes to its topic as JSON.

        The serializers are those of json_schema_and_protobuf_serializers.py, which must be
        beside this script, with shop_record.proto and shop_record_pb2.py. It needs a Kafka
        broker and a schema registry: start both with `odctl up kafka-lite`, then run
        `python json_schema_and_protobuf_low_level.py`.
        """

        import itertools
        import logging
        import os

        from json_schema_and_protobuf_serializers import json_serializer, protobuf_serializer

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
            topics={
                "orders-json": {"serializer": json_serializer},
                "orders-protobuf": {"serializer": protobuf_serializer},
            },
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
                # Orders alternate between the two formats, so one run shows both
                topic = "orders-protobuf" if task_id % 2 else "orders-json"
                order = {"__topic__": topic, "order_id": task_id, "amount": 19.99}
                env.publish_event(key, order, "pack_order", task_id)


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
            env = shop([egress])  # orders as JSON Schema or Protobuf, the rest as JSON
            try:
                env.run(until=60)
            finally:
                env.teardown()
        ```

??? example "Describe the Record in Protobuf"

    ```proto title="docs/snippets/guides/shop_record.proto"
    // The record KafkaEgress sends for an order, as the JSON Schema and Protobuf
    // guide publishes it. Generate shop_record_pb2.py from it with the command on that page.
    syntax = "proto3";

    package com.desflow.shop;

    message Order {
      int64 order_id = 1;
      double amount = 2;
    }

    // `optional` keeps a missing task or instance apart from 0 and "", as null is in JSON.
    message ShopRecord {
      string key = 1;
      optional string task = 2;
      optional int64 instance = 3;
      double sim_ts = 4;
      string timestamp = 5;
      Order value = 6;
    }
    ```
