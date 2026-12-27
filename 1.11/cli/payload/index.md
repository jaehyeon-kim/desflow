# desflow payload

The help of `desflow payload`, generated from the command's code. [Command Line](https://jaehyeon.me/desflow/latest/cli/#model-an-event-log) uses this one on the shop, and its [What It Is](https://jaehyeon.me/desflow/latest/cli/#what-it-is) lists every command.

```text
Usage: desflow payload [OPTIONS] {FILE}

  Write a blueprint that makes records like those of FILE, with no event log. It
  prints how each field was found.

Arguments:
  FILE <str>  Sample records in a .json, .jsonl, .csv or .parquet file, a JSON
              Schema in a .json file, or an Avro schema in an .avsc file. Each
              can be in cloud storage (s3://, gs://, abfs://). A .yaml file
              describes records in PostgreSQL, Iceberg or Kafka.  [required]

Options:
  --out FILE  Write the blueprint here.  [default: payload.yaml]
  --by FIELD  The field that tells the kinds of record apart. Each kind gets a
              task.
  --force     Write over a file that exists.
  --help      Show this message and exit.

  Examples:

    # Write payload.yaml from sample records

    $ desflow payload orders.jsonl

    # Give each kind of record a task of its own

    $ desflow payload events.jsonl --by event_type --out
    events.yaml

    # Write it from an Avro schema or a JSON Schema

    $ desflow payload order.avsc
```
