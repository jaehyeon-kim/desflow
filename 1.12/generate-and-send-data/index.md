# Generate and Send Data

A running model is a data generator, because each event is a record. These pages shape the records into the data that a pipeline, table or test expects, and send them to a file, a topic or a database.

If you have sample records or a schema, start with [Records from Sample or Schema](https://jaehyeon.me/desflow/latest/generate-and-send-data/fields-and-values/records-from-sample-or-schema/index.md), which writes a first model from them. Without them, start with [Choices, Numbers and Nulls](https://jaehyeon.me/desflow/latest/generate-and-send-data/fields-and-values/choices-numbers-and-nulls/index.md).

For finished data sets to copy, such as payments or taxi rides, see [Ready-Made Data Sets](https://jaehyeon.me/desflow/latest/examples/#ready-made-data-sets).

## Fields and Values

| To                                                                           | Read                                                                                                                                                |
| ---------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------- |
| Let the values of a record depend on each other, and set its key             | [Values and Records](https://jaehyeon.me/desflow/latest/generate-and-send-data/fields-and-values/values-and-records/index.md)                       |
| Copy the shape of records you already have                                   | [Records from Sample or Schema](https://jaehyeon.me/desflow/latest/generate-and-send-data/fields-and-values/records-from-sample-or-schema/index.md) |
| Add names, emails and cities that look real                                  | [Names and Places](https://jaehyeon.me/desflow/latest/generate-and-send-data/fields-and-values/names-and-places/index.md)                           |
| Pick values with set odds, draw a number from a range, or leave values empty | [Choices, Numbers and Nulls](https://jaehyeon.me/desflow/latest/generate-and-send-data/fields-and-values/choices-numbers-and-nulls/index.md)        |
| Put times into records, and vary the gaps between them                       | [Timestamps and Gaps](https://jaehyeon.me/desflow/latest/generate-and-send-data/fields-and-values/timestamps-and-gaps/index.md)                     |
| Make each value depend on the one before it                                  | [Build on the Last Value](https://jaehyeon.me/desflow/latest/generate-and-send-data/fields-and-values/build-on-the-last-value/index.md)             |
| Let a few customers make most of the orders                                  | [Skewed Keys](https://jaehyeon.me/desflow/latest/generate-and-send-data/fields-and-values/skewed-keys/index.md)                                     |
| Add, rename or retype a field at a known time                                | [Change Fields Mid-run](https://jaehyeon.me/desflow/latest/generate-and-send-data/fields-and-values/change-fields-mid-run/index.md)                 |

[Generators](https://jaehyeon.me/desflow/latest/generators/index.md) lists every kind of value a field can have.

## Related Records

| To                                                                            | Read                                                                                                                                                           |
| ----------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Give an order the details of its customer                                     | [Link Orders to Customers](https://jaehyeon.me/desflow/latest/generate-and-send-data/related-records/link-orders-to-customers/index.md)                        |
| Give an order several items, each a record of its own                         | [Give an Order Several Items](https://jaehyeon.me/desflow/latest/generate-and-send-data/related-records/link-orders-to-customers/#give-an-order-several-items) |
| Write customers to one place and their orders to another, with ids that match | [Join Across Sinks](https://jaehyeon.me/desflow/latest/generate-and-send-data/related-records/join-across-sinks/index.md)                                      |
| Move a machine through states, such as running, slow and stopped              | [Change State Over Time](https://jaehyeon.me/desflow/latest/generate-and-send-data/related-records/change-state-over-time/index.md)                            |

## Size and Speed

| To                                                              | Read                                                                                                                         |
| --------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------- |
| Stop after a set number of records                              | [Stop After a Count](https://jaehyeon.me/desflow/latest/generate-and-send-data/size-and-speed/stop-after-a-count/index.md)   |
| Write a data set of a size you choose, such as months of orders | [Long and Large Runs](https://jaehyeon.me/desflow/latest/generate-and-send-data/size-and-speed/long-and-large-runs/index.md) |
| Generate records faster                                         | [Tune Performance](https://jaehyeon.me/desflow/latest/generate-and-send-data/size-and-speed/tune-performance/index.md)       |

To make some records late, double or damaged on purpose, see [Test Your Systems](https://jaehyeon.me/desflow/latest/test-your-systems/index.md).

## Write Records Out

| To                                                                 | Read                                                                                                                                           |
| ------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------- |
| Find the right sink, and use several at once                       | [Choose a Sink (Egress)](https://jaehyeon.me/desflow/latest/generate-and-send-data/write-records-out/choose-a-sink/index.md)                   |
| Know the fields of a record, or the keys that choose where it goes | [Record Format](https://jaehyeon.me/desflow/latest/generate-and-send-data/write-records-out/record-format/index.md)                            |
| Write files, on your disk or in S3                                 | [Files, S3 and Cloud Storage](https://jaehyeon.me/desflow/latest/generate-and-send-data/write-records-out/files-s3-and-cloud-storage/index.md) |
| Fill an Iceberg table                                              | [Write to Iceberg Tables](https://jaehyeon.me/desflow/latest/generate-and-send-data/write-records-out/write-to-iceberg-tables/index.md)        |
| Send records to Redis or PostgreSQL                                | [Redis and PostgreSQL](https://jaehyeon.me/desflow/latest/generate-and-send-data/write-records-out/redis-and-postgresql/index.md)              |
| Send them to a web service or a monitoring system                  | [HTTP and OpenTelemetry](https://jaehyeon.me/desflow/latest/generate-and-send-data/write-records-out/http-and-opentelemetry/index.md)          |
| Read the records in Python, in a test or a notebook                | [Keep Records in Memory](https://jaehyeon.me/desflow/latest/generate-and-send-data/write-records-out/keep-records-in-memory/index.md)          |
| Reach a system that desflow has no sink for                        | [Custom Connectors](https://jaehyeon.me/desflow/latest/generate-and-send-data/write-records-out/custom-connectors/index.md)                    |

## Kafka

| To                                                       | Read                                                                                                                              |
| -------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------- |
| Send records to Kafka                                    | [Write to Kafka](https://jaehyeon.me/desflow/latest/generate-and-send-data/kafka/write-to-kafka/index.md)                         |
| Send each kind of record to its own topic                | [Route Records to Topics](https://jaehyeon.me/desflow/latest/generate-and-send-data/kafka/route-records-to-topics/index.md)       |
| Write Avro with a schema registry                        | [Avro and Schema Registry](https://jaehyeon.me/desflow/latest/generate-and-send-data/kafka/avro-and-schema-registry/index.md)     |
| Write JSON Schema or Protobuf, or use AWS Glue           | [JSON Schema, Protobuf, Glue](https://jaehyeon.me/desflow/latest/generate-and-send-data/kafka/json-schema-protobuf-glue/index.md) |
| Log in to a Kafka that needs a password or a certificate | [Connect to Secure Kafka](https://jaehyeon.me/desflow/latest/generate-and-send-data/kafka/connect-to-secure-kafka/index.md)       |
