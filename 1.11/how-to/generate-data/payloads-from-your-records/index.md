# Payloads from Your Data

Write a blueprint whose records look like yours, from a few sample records or from a schema. You need no event log and write no generator by hand.

______________________________________________________________________

## Before You Start

- [Generated Values](https://jaehyeon.me/desflow/latest/user-guide/writing-a-model/blueprints/#generated-values) explains the `gen` keys that the blueprint uses.
- When you have the log of a whole process, start from [Build a Model from a Log](https://jaehyeon.me/desflow/latest/how-to/analysis/build-from-a-log/index.md) instead. It finds the order and the times of the steps too.
- The blueprint invents names and emails, which needs the `fake` extra: `pip install "desflow[fake]"`. With 20 or more records, the numbers are fitted, and with 100 or more, desflow looks for fields that follow another. Both need `fit`. Parquet samples need `parquet`.

______________________________________________________________________

## Steps

### Start From Sample Records

`desflow payload` reads records from a `.json`, `.jsonl`, `.csv` or `.parquet` file. This file holds ten records of two kinds, saved as `order_records.jsonl`:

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

`--by` names the field that tells the kinds apart, and each kind gets a task of its own:

```bash
desflow payload order_records.jsonl --by event_type --out orders.yaml
```

The command prints how it wrote each field:

```text
| Record | Field | Kind | Written as | Note |
| --- | --- | --- | --- | --- |
| order_placed | event_type | constant | the kind of record |  |
| order_placed | order_id | numbered identifier | a counter from 1 |  |
| order_placed | customer.name | personal | invented |  |
| order_placed | customer.email | personal | invented |  |
| order_placed | channel | category | web 66.7%, app 33.3% |  |
| order_placed | items | number | mean 2.167, standard deviation 1.067 |  |
| order_placed | total | number | mean 46.63, standard deviation 26.57 |  |
| order_placed | placed_at | time | the time of the record |  |
| order_shipped | event_type | constant | the kind of record |  |
| order_shipped | order_id | numbered identifier | a counter from 1 |  |
| order_shipped | carrier | category | courier 50.0%, post 50.0% |  |
| order_shipped | weight_kg | number | too few cases to show |  |

order_placed has 6 records. With fewer than 100, no field is found to follow another.

order_shipped has 4 records. With fewer than 100, no field is found to follow another.

Wrote orders.yaml
```

### Read the Blueprint

`orders.yaml` is a complete model that runs as it is:

```text
# Written by desflow payload from order_records.jsonl.
# A record comes about once a second. Change the arrival to what you need.

simulation: {sim_id: Payload, factor: 0, random_seed: 42}

arrivals:
  records: {dist: exponential, mean: 1, spawn: choose}

tasks:
  choose:
    payload: null
    next:
      weights: {order_placed: 6, order_shipped: 4}
  order_placed:
    payload:
      event_type: order_placed
      order_id: {gen: sequence, start: 1, format: 'ORD-{}'}
      customer:
        name: {gen: fake, method: name}
        email: {gen: fake, method: email}
      channel:
        gen: weighted
        options: {app: 2, web: 4}
      items:
        gen: integer
        bounds: [1, 4]
      total: {gen: uniform, low: 18, high: 97, decimals: 2}
      placed_at: {gen: format_time, format: '%Y-%m-%dT%H:%M:%SZ', tz: UTC}
  order_shipped:
    payload:
      event_type: order_shipped
      order_id: {gen: sequence, start: 1, format: 'ORD-{}'}
      carrier:
        gen: weighted
        options: {courier: 2, post: 2}
      weight_kg: {gen: uniform, low: 0.5, high: 3.11, decimals: 1}

run: {until: 1 hour}
```

- **Copied:** a text is written into the file only when at least two records share it, such as the channel and the carrier. Any other text is invented. The name of every field is written, also one that a single record has.
- **Numbers:** fewer than 20 values are too few to fit a distribution, so each number is drawn evenly between rounded limits. Give the command 20 records or more to get a fitted one. The table shows no mean for `weight_kg`, because a mean of fewer than five records says too much about each of them.
- **People:** the names and emails are new ones. No name or email of the sample is in the file.

### Finish the Model

The sample does not say how often a record comes, or how the kinds belong together. Four things are yours to change:

- **Arrivals:** `mean: 1` starts a record about once a second.
- **Links between records:** here, each shipped order has a number of its own. To ship only orders that were placed, read the number with a `lookup`, as [Look Up Other Records](https://jaehyeon.me/desflow/latest/how-to/generate-data/look-up-other-records/index.md) shows.
- **Times:** a time field gets the time of the record. Only a field with much older times, such as a birthday, gets a random time in the past. When two fields are the time of the record, such as an order date and a due date, add the offset between them yourself. The command names such fields.
- **Sinks:** add an `egress` for the place the records go to, as [Egress, Batching and Delivery](https://jaehyeon.me/desflow/latest/user-guide/live-runs-and-connectors/egress/index.md) shows.

### Start From a Schema

A JSON Schema or an Avro schema works too. This one is `order.schema.json`:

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

```bash
desflow payload order.schema.json --out order.yaml
```

```text
| Record | Field | Kind | Written as | Note |
| --- | --- | --- | --- | --- |
| order | order_id | UUID | a new UUID |  |
| order | status | category | one of new, paid, shipped |  |
| order | email | text | invented with email |  |
| order | total | number | from 5 to 500 |  |
| order | placed_at | time | the time of the record |  |
| order | gift_note | text | invented with sentence |  |

The schema has no counts, so these are assumptions: an optional field is left out of 10% of the records, one that can be null is null in 10%, and every value of a list of values is as frequent.

Wrote order.yaml
```

A schema has types and limits and no shares, so the command names what it assumed. It also names each word of the schema that it does not follow, such as `pattern`. Add those rules to the blueprint by hand. A schema that no record can fit, such as one with a minimum above its maximum, is refused. For Avro, give the `.avsc` file. A `.proto` file is not read.

______________________________________________________________________

## Check the Result

Check that the blueprint builds, then print its first records without starting any service:

```bash
desflow check orders.yaml
desflow run orders.yaml --sample 5
```

Compare them with your own. Each record has the fields of its kind, `total` lies between the limits in the file, and no customer is from the sample. When the records must follow a schema, validate a run against it in your tests, as [Test a Pipeline](https://jaehyeon.me/desflow/latest/how-to/analysis/test-a-pipeline/index.md) shows.

______________________________________________________________________

## Full Files

Both input files are shown in full above: `order_records.jsonl` and `order.schema.json`. The command writes the rest, in YAML only. To go on in Python, load the file with `SimulationContext.from_yaml("orders.yaml")`. A blueprint cannot be loaded into a low-level script, so copy the payloads from it.
