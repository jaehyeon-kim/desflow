# Generate and Send Data

A model that runs is already a data generator: each thing that happens in it is a record. The pages here shape those records, so that they look like the data your pipeline, table or test expects, and send them to a file, a topic or a database.

If you have sample records or a schema, start with [Records from Samples or Schema](generate-data/payloads-from-your-records.md), which writes the first model for you. If you start from nothing, start with [Choices, Numbers and Nulls](generate-data/choices-and-numbers.md).

For finished data sets to copy, such as payments or taxi rides, see [Ready-Made Data Sets](../gallery/index.md#ready-made-data-sets).

## Fill the Fields

| To | Read |
| --- | --- |
| Copy the shape of records you already have | [Records from Samples or Schema](generate-data/payloads-from-your-records.md) |
| Add names, emails and cities that look real | [Names and Places](generate-data/realistic-fields.md) |
| Pick values with set odds, or draw a number from a range | [Choices, Numbers and Nulls](generate-data/choices-and-numbers.md) |
| Leave some values empty, as real data does | [Choices, Numbers and Nulls](generate-data/choices-and-numbers.md#leave-some-values-out) |
| Put times into records, and vary the gaps between them | [Timestamps and Gaps](generate-data/timestamps-and-gaps.md) |
| Make each value depend on the one before it | [Build on the Last Value](generate-data/build-on-the-last-value.md) |
| Let a few customers make most of the orders | [Busy Customers (Skewed Keys)](generate-data/skewed-keys.md) |
| Add, rename or retype a field at a known time | [Rename or Add Fields Mid-run](generate-data/change-the-schema.md) |

[Generators](../generators/index.md) lists every kind of value a field can have.

## Relate the Records

| To | Read |
| --- | --- |
| Give an order the details of its customer | [Link Orders to Customers](generate-data/look-up-other-records.md) |
| Give an order several items, each a record of its own | [Give an Order Several Items](generate-data/look-up-other-records.md#give-an-order-several-items) |
| Write customers to one place and their orders to another, with ids that match | [Join Across Sinks](generate-data/join-across-sinks.md) |
| Move a record through states, such as paid, shipped and returned | [Change State Over Time](generate-data/change-state-over-time.md) |

## Choose the Size

| To | Read |
| --- | --- |
| Stop after a set number of records | [Stop After a Count](generate-data/stop-after-a-count.md) |
| Write a data set of a size you choose | [Months of Data, Large Files](records-and-kafka/data-at-scale.md) |
| Generate records faster | [Tune Performance](tools/performance-tuning.md) |

To make some records late, double or damaged on purpose, see [Test Your Systems](../testing/index.md).

## Write the Records Out

| To | Read |
| --- | --- |
| Find the right sink, and use several at once | [Choose a Sink (Egress)](../user-guide/live-runs-and-connectors/egress.md) |
| Send records to Kafka, Redis or PostgreSQL | [Kafka, Redis and PostgreSQL](../user-guide/live-runs-and-connectors/message-sinks.md) |
| Send them to a web service or a monitoring system | [HTTP and OpenTelemetry](../user-guide/live-runs-and-connectors/service-sinks.md) |
| Write files, on your disk or in S3 | [Files, S3 and Cloud Storage](storage-and-tables/cloud-storage.md) |
| Fill an Iceberg table | [Write to Iceberg Tables](storage-and-tables/iceberg-tables.md) |
| Read the records in Python, in a test or a notebook | [Keep Records in Memory](storage-and-tables/keep-records-in-memory.md) |
| Send each kind of record to its own topic | [Route Records to Topics](records-and-kafka/complex-routing.md) |
| Write Avro, JSON Schema or Protobuf | [Avro and Schema Registry](records-and-kafka/avro-and-pydantic.md), [JSON Schema, Protobuf, Glue](records-and-kafka/json-schema-and-protobuf.md) |
| Log in to a Kafka that asks for a password or a certificate | [Connect to Secure Kafka](records-and-kafka/kafka-security.md) |
| Reach a system that desflow has no sink for | [Write Your Own Sink or Source](records-and-kafka/write-a-connector.md) |
