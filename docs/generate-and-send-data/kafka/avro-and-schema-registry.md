# Avro and Schema Registry

By default every record goes to Kafka as JSON, with no schema. Avro messages are smaller, and their schema defines the fields that a consumer can rely on. This page sends one topic as Avro and leaves the others as JSON. The topic holds a prediction for each order, and any other record, such as the order itself, works the same way. The schema comes from a Pydantic model, so it needs no file written by hand.

---

## Before You Start

- [Route Records to Topics](route-records-to-topics.md) explains `__topic__`, which picks the topic of a record.
- Start Kafka and a schema registry with `odctl up kafka-lite`. [External Services and Simulation Server](../../get-started/local-services.md) shows how to get odctl.
- Install `pip install "dataclasses-avroschema[pydantic]"` for the model, and `pip install "desflow[confluent]"` for the Confluent registry, or `pip install "desflow[glue]"` for the one of AWS.

---

## Steps

### Generate the Schema from a Model

`AvroBaseModel` is a Pydantic model that writes its own schema, so the schema always agrees with the code.

The schema must describe the **whole record**, not only your payload: the key, the task, the times, and your payload as `value`. Here `MLPrediction` is the payload and `PredictionRecord` is the record around it. `task` and `instance` can be empty. If the sink has [`envelope: false`](../write-records-out/choose-a-sink.md#omit-the-envelope), it sends the payload alone, so the schema describes only the payload.

**Avro reports no missing field.** A field that the schema does not have is left out of the message, without an error. If a field [gets a new name during the run](../fields-and-values/change-fields-mid-run.md), the schema needs both names, each optional. A record that does not fit the schema, such as text where a number belongs, is skipped, and the log names it.

The models of this page:

```python title="docs/snippets/guides/avro_and_pydantic_models.py:schema"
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
```

`timestamp` is a `str`, because desflow sends every time as ISO 8601 text, such as `2026-11-09T00:00:00.000+00:00`. Turn it into a time where you read the topic.

Give the schema to a serializer. `ConfluentAvroSerializer` is for a Confluent registry, and `GlueAvroSerializer` for the one of AWS. If your registry asks for a password, see [Connect to a Secured Schema Registry](connect-to-secure-kafka.md#connect-to-a-secured-schema-registry).

```python title="docs/snippets/guides/avro_and_pydantic_models.py:serializer"
import os

from desflow.connectors.egress.kafka import ConfluentAvroSerializer

generated_serializer = ConfluentAvroSerializer(
    registry_url=os.environ.get("SCHEMA_REGISTRY_URL", "http://127.0.0.1:8081"),
    schema_str=PredictionRecord.avro_schema(),  # follows the model
)
```

A blueprint reads the schema from a file, so write it into one:

```bash
python avro_and_pydantic_models.py > prediction_event.avsc
```

### Use an Existing Schema

A topic that already has a schema needs no model. With `envelope: false` on the sink, the message is the payload alone, so the schema names only its fields:

```json title="docs/snippets/yaml/order.avsc"
{
  "type": "record",
  "name": "Order",
  "namespace": "shop",
  "fields": [
    {"name": "event_type", "type": "string"},
    {"name": "order_id", "type": "long"},
    {"name": "customer_id", "type": ["null", "long"], "default": null},
    {"name": "total", "type": "double"}
  ]
}
```

`customer_id` may be empty, and every other field must be in each record. Give the file as `schema_file: order.avsc` in the next step.

### Serialize One Topic as Avro

Name the serializer under the topic. All other topics stay JSON. In YAML the `type` is `confluent_avro`, or `glue_avro` with a `registry_name`:

![A prediction published with publish_event becomes a record; the KafkaEgress writes the topic ml-predictions as Avro, and any other topic as JSON](../../assets/diagrams/serializer-routing.png)

=== "YAML"

    ```yaml title="docs/snippets/yaml/avro_and_pydantic.yaml:egress"
    egress:
      - type: Kafka
        config:
          bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}
          topics:
            ml-predictions:  # Avro; sim-events and sim-telemetry stay JSON
              serializer:
                type: confluent_avro
                registry_url: ${SCHEMA_REGISTRY_URL:-http://127.0.0.1:8081}
                schema_file: prediction_event.avsc
    ```

=== "Builder"

    ```python title="docs/snippets/guides/avro_and_pydantic.py:egress"
    import logging
    import os

    from avro_and_pydantic_models import MLPrediction, generated_serializer

    from desflow import KafkaEgress, SimulationContext

    egress = KafkaEgress(
        bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
        topics={"ml-predictions": {"serializer": generated_serializer}},  # Avro
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/guides/avro_and_pydantic_low_level.py:egress"
    egress = KafkaEgress(
        bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
        topics={"ml-predictions": {"serializer": generated_serializer}},  # Avro
    )
    ```

### Publish a Prediction to That Topic

The packed order sends its prediction to the Avro topic with `__topic__`. The `queued` and `started` records name no topic, so they go to `sim-events` as JSON. In Python, the model also checks the values, and `model_dump()` turns it into the payload:

=== "YAML"

    ```yaml title="docs/snippets/yaml/avro_and_pydantic.yaml:shop"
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
    ```

=== "Builder"

    ```python title="docs/snippets/guides/avro_and_pydantic.py:shop"
    app = (
        SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        .add_resource("packers", current_cap=1, max_cap=1)
        .add_service("packing", dist="constant", value=1.5)
        .add_arrival("orders", dist="exponential", rate=0.5)
        .add_egress(egress)  # predictions as Avro, the rest as JSON
    )


    @app.task(service_id="packing", resource_id="packers")
    def pack_order(task_id: int, entity):
        # The finished event is a prediction for the order: the fields of MLPrediction
        prediction = MLPrediction(task_id=entity.key, confidence=0.9)
        return {**prediction.model_dump(), "__topic__": "ml-predictions"}


    @app.arrival_loop("orders")
    def orders(context: SimulationContext):
        while True:
            order = yield context.wait_for_arrival("orders")
            context.spawn(pack_order(context.next_instance("pack_order"), entity=order))
    ```

=== "Low-level"

    ```python title="docs/snippets/guides/avro_and_pydantic_low_level.py:model"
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
    ```

    The shop around it:

    ```python title="docs/snippets/guides/avro_and_pydantic_low_level.py:shop"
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

A task may also return the model itself. It cannot carry a `__topic__` then, so choose the topic with a [`topic_router`](route-records-to-topics.md#pick-the-topic-with-a-function). Only Pydantic 2 models work.

---

## Check the Result

Run `desflow run avro_and_pydantic.yaml`, `python avro_and_pydantic.py` or `python avro_and_pydantic_low_level.py`. It sends 20 predictions to `ml-predictions` and ends at once.

The schema is now in the registry, under the name `ml-predictions-value`. `curl http://127.0.0.1:8081/subjects` lists it.

To read a prediction, run this script. The message says which schema it was written with, and the deserializer gets it from the registry:

```python title="docs/snippets/guides/avro_and_pydantic_check.py:check"
import asyncio

from aiokafka import AIOKafkaConsumer

from desflow.connectors.ingress.kafka import ConfluentAvroDeserializer


async def show_first_prediction() -> None:
    """Prints the first message of ml-predictions, decoded with the schema it names."""
    consumer = AIOKafkaConsumer(
        "ml-predictions",
        bootstrap_servers="127.0.0.1:9092",
        auto_offset_reset="earliest",
    )
    await consumer.start()
    try:
        message = await asyncio.wait_for(consumer.getone(), timeout=10)
        reader = ConfluentAvroDeserializer(registry_url="http://127.0.0.1:8081")
        print(reader.deserialize("ml-predictions", message.value))
    finally:
        await consumer.stop()


if __name__ == "__main__":
    asyncio.run(show_first_prediction())
```

```bash
python avro_and_pydantic_check.py
```

```text
{'key': 'orders-1', 'task': 'pack_order', 'instance': 0, 'sim_ts': 2.1283113312939435, 'timestamp': '...', 'value': {'event_type': 'prediction', 'task_id': 'orders-1', 'confidence': 0.9}}
```

The `timestamp` is the clock time of your run.

---

## Full Files

Every code form imports the models and the serializer from `avro_and_pydantic_models.py`, which builds no shop, so keep the files in one folder.

??? example "Full files"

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


    import os

    from desflow.connectors.egress.kafka import ConfluentAvroSerializer

    generated_serializer = ConfluentAvroSerializer(
        registry_url=os.environ.get("SCHEMA_REGISTRY_URL", "http://127.0.0.1:8081"),
        schema_str=PredictionRecord.avro_schema(),  # follows the model
    )


    if __name__ == "__main__":
        print(json.dumps(json.loads(schema_string), indent=2))
    ```

    === "YAML"

        ```yaml title="docs/snippets/yaml/avro_and_pydantic.yaml"
        # The Avro and Schema Registry guide: each packed order publishes a prediction, sent to
        # ml-predictions as Avro; every other record goes to its topic as JSON. Needs
        # prediction_event.avsc beside it, and a Kafka broker with a schema registry:
        # odctl up kafka-lite. Run it with: desflow run avro_and_pydantic.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - type: Kafka
            config:
              bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}
              topics:
                ml-predictions:  # Avro; sim-events and sim-telemetry stay JSON
                  serializer:
                    type: confluent_avro
                    registry_url: ${SCHEMA_REGISTRY_URL:-http://127.0.0.1:8081}
                    schema_file: prediction_event.avsc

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

        ```python title="docs/snippets/guides/avro_and_pydantic.py"
        """The shop of the Avro and Schema Registry page, built with the builder API.

        The shop publishes predictions as Avro and every other record as JSON. It needs a Kafka
        broker and a schema registry: start both with `odctl up kafka-lite`, then run
        `python avro_and_pydantic.py`. avro_and_pydantic.yaml and avro_and_pydantic_low_level.py
        are the same shop in YAML and the low-level API. The code forms import the models and
        the serializer of avro_and_pydantic_models.py, which must be beside them.
        """

        # ruff: noqa: E402

        import logging
        import os

        from avro_and_pydantic_models import MLPrediction, generated_serializer

        from desflow import KafkaEgress, SimulationContext

        egress = KafkaEgress(
            bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
            topics={"ml-predictions": {"serializer": generated_serializer}},  # Avro
        )

        app = (
            SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            .add_resource("packers", current_cap=1, max_cap=1)
            .add_service("packing", dist="constant", value=1.5)
            .add_arrival("orders", dist="exponential", rate=0.5)
            .add_egress(egress)  # predictions as Avro, the rest as JSON
        )


        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id: int, entity):
            # The finished event is a prediction for the order: the fields of MLPrediction
            prediction = MLPrediction(task_id=entity.key, confidence=0.9)
            return {**prediction.model_dump(), "__topic__": "ml-predictions"}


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

??? example "Check the records in the topic"

    ```python title="docs/snippets/guides/avro_and_pydantic_check.py"
    """The read-back of the Avro and Schema Registry page: prints the first prediction of
    ml-predictions, decoded with the schema the message names. Run it with
    `python avro_and_pydantic_check.py` after a shop has run, while `odctl up kafka-lite`
    is up."""

    import asyncio

    from aiokafka import AIOKafkaConsumer

    from desflow.connectors.ingress.kafka import ConfluentAvroDeserializer


    async def show_first_prediction() -> None:
        """Prints the first message of ml-predictions, decoded with the schema it names."""
        consumer = AIOKafkaConsumer(
            "ml-predictions",
            bootstrap_servers="127.0.0.1:9092",
            auto_offset_reset="earliest",
        )
        await consumer.start()
        try:
            message = await asyncio.wait_for(consumer.getone(), timeout=10)
            reader = ConfluentAvroDeserializer(registry_url="http://127.0.0.1:8081")
            print(reader.deserialize("ml-predictions", message.value))
        finally:
            await consumer.stop()


    if __name__ == "__main__":
        asyncio.run(show_first_prediction())
    ```

??? example "Or Write the Schema by Hand"

    ```json title="docs/snippets/yaml/order.avsc"
    {
      "type": "record",
      "name": "Order",
      "namespace": "shop",
      "fields": [
        {"name": "event_type", "type": "string"},
        {"name": "order_id", "type": "long"},
        {"name": "customer_id", "type": ["null", "long"], "default": null},
        {"name": "total", "type": "double"}
      ]
    }
    ```
