# desflow payload

Writes a blueprint that makes records like yours, from a few samples or a schema. `--by` names the field that tells the kinds of record apart. [Records from Sample or Schema](https://jaehyeon.me/desflow/latest/generate-and-send-data/fields-and-values/records-from-sample-or-schema/index.md) shows the file and the result:

```bash
desflow payload order_records.jsonl --by event_type --out orders.yaml
```

It writes YAML, whichever form you work in. To go on in Python, load the file with `SimulationContext.from_yaml("orders.yaml")`. A low-level script cannot load it, so write its records in Python.

A JSON Schema or an Avro schema works too. `--force` writes over a file that exists:

```bash
desflow payload order.schema.json --out orders.yaml --force
```

## Help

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

    $ desflow payload events.jsonl --by event_type --out events.yaml

    # Write it from an Avro schema or a JSON Schema

    $ desflow payload order.avsc
```

## Full Files

Full files

```json
{"event_type": "order_placed", "order_id": "ORD-1001", "customer": {"name": "Mia Moor", "email": "mia@example.com"}, "channel": "web", "items": 2, "total": 41.5, "placed_at": "2026-03-02T09:14:00Z"}
{"event_type": "order_placed", "order_id": "ORD-1002", "customer": {"name": "Joe Dale", "email": "joe@example.com"}, "channel": "app", "items": 1, "total": 18.95, "placed_at": "2026-03-02T09:21:00Z"}
{"event_type": "order_shipped", "order_id": "ORD-1001", "carrier": "post", "weight_kg": 1.4}
{"event_type": "order_placed", "order_id": "ORD-1003", "customer": {"name": "Kim Park", "email": "kim@example.com"}, "channel": "web", "items": 4, "total": 96.2, "placed_at": "2026-03-02T09:40:00Z"}
{"event_type": "order_shipped", "order_id": "ORD-1002", "carrier": "courier", "weight_kg": 0.6}
{"event_type": "order_placed", "order_id": "ORD-1004", "customer": {"name": "Ana Reis", "email": "ana@example.com"}, "channel": "web", "items": 1, "total": 22.0, "placed_at": "2026-03-02T09:52:00Z"}
{"event_type": "order_placed", "order_id": "ORD-1005", "customer": {"name": "Leo Hart", "email": "leo@example.com"}, "channel": "app", "items": 3, "total": 63.75, "placed_at": "2026-03-02T10:03:00Z"}
{"event_type": "order_shipped", "order_id": "ORD-1003", "carrier": "post", "weight_kg": 3.1}
{"event_type": "order_placed", "order_id": "ORD-1006", "customer": {"name": "Eva Lund", "email": "eva@example.com"}, "channel": "web", "items": 2, "total": 37.4, "placed_at": "2026-03-02T10:17:00Z"}
{"event_type": "order_shipped", "order_id": "ORD-1005", "carrier": "courier", "weight_kg": 2.2}
```

```json
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "title": "Order",
  "type": "object",
  "required": ["order_id", "status", "email", "total", "placed_at"],
  "properties": {
    "order_id": {"type": "string", "format": "uuid"},
    "status": {"enum": ["new", "paid", "shipped"]},
    "email": {"type": "string", "format": "email"},
    "total": {"type": "number", "minimum": 5, "maximum": 500},
    "placed_at": {"type": "string", "format": "date-time"},
    "gift_note": {"type": "string"}
  }
}
```
