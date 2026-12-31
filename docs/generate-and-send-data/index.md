# Generate and Send Data

A running model is a data generator, because each event is a record. These pages shape the records into the data that a pipeline, table or test expects, and send them to a file, a topic or a database.

If you have sample records or a schema, start with [Records from Sample or Schema](fields-and-values/records-from-sample-or-schema.md), which writes a first model from them. Without them, start with [Choices, Numbers and Nulls](fields-and-values/choices-numbers-and-nulls.md).

For finished data sets to copy, such as payments or taxi rides, see [Ready-Made Data Sets](../examples/index.md#ready-made-data-sets).

## Fields and Values

| To | Read |
| --- | --- |
| Let the values of a record depend on each other, and set its key | [Values and Records](fields-and-values/values-and-records.md) |
| Copy the shape of records you already have | [Records from Sample or Schema](fields-and-values/records-from-sample-or-schema.md) |
| Add names, emails and cities that look real | [Names and Places](fields-and-values/names-and-places.md) |
| Pick values with set odds, draw a number from a range, or leave values empty | [Choices, Numbers and Nulls](fields-and-values/choices-numbers-and-nulls.md) |
| Put times into records, and vary the gaps between them | [Timestamps and Gaps](fields-and-values/timestamps-and-gaps.md) |
| Make each value depend on the one before it | [Build on the Last Value](fields-and-values/build-on-the-last-value.md) |
| Let a few customers make most of the orders | [Skewed Keys](fields-and-values/skewed-keys.md) |
| Add, rename or retype a field at a known time | [Change Fields Mid-run](fields-and-values/change-fields-mid-run.md) |

[Generators](../generators/index.md) lists every kind of value a field can have.

## Related Records

| To | Read |
| --- | --- |
| Give an order the details of its customer | [Link Orders to Customers](related-records/link-orders-to-customers.md) |
| Give an order several items, each a record of its own | [Give an Order Several Items](related-records/link-orders-to-customers.md#give-an-order-several-items) |
| Write customers to one place and their orders to another, with ids that match | [Join Across Sinks](related-records/join-across-sinks.md) |
| Move a machine through states, such as running, slow and stopped | [Change State Over Time](related-records/change-state-over-time.md) |

## Size and Speed

| To | Read |
| --- | --- |
| Stop after a set number of records | [Stop After a Count](size-and-speed/stop-after-a-count.md) |
| Write a data set of a size you choose, such as months of orders | [Long and Large Runs](size-and-speed/long-and-large-runs.md) |
| Use several cores for one job whose data changes, such as the status of a customer | [Runs That Share Data](size-and-speed/runs-that-share-data.md) |
| Generate records faster | [Tune Performance](size-and-speed/tune-performance.md) |

To make some records late, double or damaged on purpose, see [Test Your Systems](../test-your-systems/index.md).

## Write Records Out

| To | Read |
| --- | --- |
| Find the right sink, and use several at once | [Choose a Sink (Egress)](write-records-out/choose-a-sink.md) |
| Know the fields of a record, or the keys that choose where it goes | [Record Format](write-records-out/record-format.md) |
| Write files, on your disk or in S3 | [Files, S3 and Cloud Storage](write-records-out/files-s3-and-cloud-storage.md) |
| Fill an Iceberg table | [Write to Iceberg Tables](write-records-out/write-to-iceberg-tables.md) |
| Send records to Redis or PostgreSQL | [Redis and PostgreSQL](write-records-out/redis-and-postgresql.md) |
| Send them to a web service or a monitoring system | [HTTP and OpenTelemetry](write-records-out/http-and-opentelemetry.md) |
| Read the records in Python, in a test or a notebook | [Keep Records in Memory](write-records-out/keep-records-in-memory.md) |
| Reach a system that desflow has no sink for | [Custom Connectors](write-records-out/custom-connectors.md) |

## Kafka

| To | Read |
| --- | --- |
| Send records to Kafka | [Write to Kafka](kafka/write-to-kafka.md) |
| Send each kind of record to its own topic | [Route Records to Topics](kafka/route-records-to-topics.md) |
| Write Avro with a schema registry | [Avro and Schema Registry](kafka/avro-and-schema-registry.md) |
| Write JSON Schema or Protobuf, or use AWS Glue | [JSON Schema, Protobuf, Glue](kafka/json-schema-protobuf-glue.md) |
| Log in to a Kafka that needs a password or a certificate | [Connect to Secure Kafka](kafka/connect-to-secure-kafka.md) |
