# Connector Classes

Sinks, sources, message formats, and the Kafka helper. [Python API](index.md) lists every name.

## Connectors (Egress)

<!-- prettier-ignore -->
::: desflow.connectors.egress.base.BaseEgress
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.connectors.egress.kafka.KafkaEgress
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.connectors.egress.local.ConsoleEgress
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.connectors.egress.postgres.PostgresEgress
    options:
      heading_level: 3
      members:
        - run

<!-- prettier-ignore -->
::: desflow.connectors.egress.redis.RedisEgress
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.connectors.egress.storage.JsonlStorageEgress
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.connectors.egress.storage.ParquetStorageEgress
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.connectors.egress.iceberg.IcebergStorageEgress
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.connectors.egress.memory.InMemoryEgress
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.connectors.egress.http.HttpEgress
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.connectors.egress.otlp.OtlpEgress
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.SinkFaults
    options:
      heading_level: 3
      members:
        - rate_path

<!-- prettier-ignore -->
::: desflow.Faults
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.Drop
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.Repeat
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.Delay
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.NullField
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.ShiftTime
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.ChangeValue
    options:
      heading_level: 3

## Serializers

<!-- prettier-ignore -->
::: desflow.connectors.egress.kafka.MessageSerializer
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.connectors.egress.kafka.JsonSerializer
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.connectors.egress.kafka.ConfluentAvroSerializer
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.connectors.egress.kafka.GlueAvroSerializer
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.connectors.egress.kafka.ConfluentJsonSchemaSerializer
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.connectors.egress.kafka.ConfluentProtobufSerializer
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.connectors.egress.kafka.GlueJsonSchemaSerializer
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.connectors.egress.kafka.GlueProtobufSerializer
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.connectors.egress.kafka.SchemaRegistryError
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.connectors.egress.kafka.SerializationError
    options:
      heading_level: 3

## Connectors (Ingress)

<!-- prettier-ignore -->
::: desflow.connectors.ingress.base.BaseIngress
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.connectors.ingress.file.FileIngress
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.connectors.ingress.kafka.KafkaIngress
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.connectors.ingress.local.LocalIngress
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.connectors.ingress.postgres.PostgresIngress
    options:
      heading_level: 3
      members:
        - run

<!-- prettier-ignore -->
::: desflow.connectors.ingress.redis.RedisIngress
    options:
      heading_level: 3

## Deserializers

<!-- prettier-ignore -->
::: desflow.connectors.ingress.kafka.MessageDeserializer
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.connectors.ingress.kafka.JsonDeserializer
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.connectors.ingress.kafka.ConfluentAvroDeserializer
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.connectors.ingress.kafka.GlueAvroDeserializer
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.connectors.ingress.kafka.ConfluentJsonSchemaDeserializer
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.connectors.ingress.kafka.ConfluentProtobufDeserializer
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.connectors.ingress.kafka.GlueJsonSchemaDeserializer
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.connectors.ingress.kafka.GlueProtobufDeserializer
    options:
      heading_level: 3

## Connectors (Decisions)

A source of the `decisions` of a model. `DecisionLog` gives the decisions of an earlier run again.

<!-- prettier-ignore -->
::: desflow.connectors.decisions.base.BaseDecisions
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.connectors.decisions.python.PythonDecisions
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.connectors.decisions.kafka.KafkaDecisions
    options:
      heading_level: 3

<!-- prettier-ignore -->
::: desflow.DecisionLog
    options:
      heading_level: 3

## Admin and Infrastructure

<!-- prettier-ignore -->
::: desflow.connectors.admin.kafka.KafkaAdminConnector
    options:
      heading_level: 3
      members:
        - create_topics
        - send_config
        - collect_data
        - get_state
        - get_vitals
