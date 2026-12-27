# desflow payload

Writes a blueprint that makes records like yours, from a few samples or a schema. `--by` names the field that tells the kinds of record apart. [Records from Samples or Schema](../how-to/generate-data/payloads-from-your-records.md) shows the file and the result:

```bash
desflow payload order_records.jsonl --by event_type --out orders.yaml
```

It writes YAML, whichever form you work in. To go on in Python, load the file with `SimulationContext.from_yaml("orders.yaml")`. A low-level script cannot load it, so write its records in Python.

A JSON Schema or an Avro schema works too. `--force` writes over a file that exists:

```bash
desflow payload order.schema.json --out orders.yaml --force
```

## Help

<!-- help: desflow payload -->
