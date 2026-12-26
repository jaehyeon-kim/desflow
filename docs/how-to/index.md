# Generate Data

A model that runs is already a data generator: each thing that happens in it is a record. The pages here shape those records, so that they look like the data your pipeline, table or test expects.

If you have sample records or a schema, start with [Payloads from Your Data](generate-data/payloads-from-your-records.md), which writes the first model for you. If you start from nothing, start with [Choices and Numbers](generate-data/choices-and-numbers.md).

## Fill the Fields

| To | Read |
| --- | --- |
| Copy the shape of records you already have | [Payloads from Your Data](generate-data/payloads-from-your-records.md) |
| Add names, emails and cities that look real | [Names and Places](generate-data/realistic-fields.md) |
| Pick values with set odds, or draw a number from a range | [Choices and Numbers](generate-data/choices-and-numbers.md) |
| Put times into records, and vary the gaps between them | [Timestamps and Gaps](generate-data/timestamps-and-gaps.md) |
| Make each value depend on the one before it | [Build on the Last Value](generate-data/build-on-the-last-value.md) |
| Let a few customers make most of the orders | [Skewed Keys](generate-data/skewed-keys.md) |

[Generators](../generators/index.md) lists every kind of value a field can have.

## Relate the Records

| To | Read |
| --- | --- |
| Give an order the details of its customer | [Look Up Other Records](generate-data/look-up-other-records.md) |
| Write customers to one place and their orders to another, with ids that match | [Join Across Sinks](generate-data/join-across-sinks.md) |
| Move a record through states, such as paid, shipped and returned | [Change State Over Time](generate-data/change-state-over-time.md) |
| Add, rename or retype a field at a known time | [Change the Schema](generate-data/change-the-schema.md) |

## Choose the Size and the Faults

| To | Read |
| --- | --- |
| Stop after a set number of records | [Stop After a Count](generate-data/stop-after-a-count.md) |
| Write a data set of a size you choose | [Data at Scale](records-and-kafka/data-at-scale.md) |
| Generate records faster | [Tune Performance](tools/performance-tuning.md) |
| Send some records late, twice, damaged or not at all | [Delivery Faults](../user-guide/live-runs-and-connectors/delivery-faults.md) |
| Check that your pipeline copes with such records | [Test on Faulty Records](analysis/test-on-faulty-records.md) |
| Score a detector against faults you planted | [Score a Fault Detector](analysis/test-a-pipeline.md) |

[Send Data to a Sink](generate-data/send-data-to-a-sink.md) writes the records to a file, Kafka or a database. [Examples](../gallery/index.md) has complete data sets to download.
