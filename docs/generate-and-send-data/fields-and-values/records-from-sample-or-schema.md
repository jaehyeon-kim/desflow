# Records from Sample or Schema

`desflow payload` reads a few sample records or a schema, and writes a blueprint that generates records of the same shape.

---

## Before You Start

- [YAML Blueprints](../../build-a-model/ways-to-write-it/yaml-blueprints.md#generated-values) explains the `gen` keys that you will see in the result.
- For the log of a whole process, with a time for each step, use [Example: Packing Line](../../build-a-model/build-from-your-data/packing-line.md), which also finds the order and the length of the steps.
- Install the library that generates names: `pip install "desflow[fake]"`. For 20 records or more, add `fit`, and for Parquet files `parquet`.

---

## Steps

### Start from Sample Records

`desflow payload` reads records from a `.json`, `.jsonl`, `.csv` or `.parquet` file. This file holds ten records of two kinds, saved as `order_records.jsonl`:

```json title="docs/snippets/guides/order_records.jsonl"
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

<!-- records: payload-fields -->
```report title="Output"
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

<!-- records: payload-blueprint -->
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

- **Copied:** the names of all fields, and a text that at least two records share, such as the channel. Any other text is generated, so the file holds no customer data.
- **Numbers:** ten records are too few to fit a distribution, so each number is drawn evenly between rounded limits. From 20 records on, a distribution is fitted. The table shows no mean for `weight_kg`, because with fewer than five records a mean would reveal them.
- **People:** names and emails are all generated.

### Finish the Model

A sample does not hold the rate of the records or the links between them. Complete these five:

- **Arrivals:** `mean: 1` is one record about every second. Set your own.
- **Number of records:** the run ends after an hour. For a set number, add `max_events` to the arrival, such as `max_events: 1000000`, and take out `until`, as in [Stop After a Count](../size-and-speed/stop-after-a-count.md).
- **Links between records:** a shipped order gets a number of its own. To ship only orders that exist, use a `lookup`, as in [Link Orders to Customers](../related-records/link-orders-to-customers.md).
- **Times:** a time field gets the time of the record, and one with much older times, such as a birthday, a random time in the past. If a record has two times, such as an order date and a due date, add the time between them yourself. The command names such fields.
- **Sinks:** add an [`egress`](../write-records-out/choose-a-sink.md) for where the records should go.

### Start from a Schema

The command also reads a JSON Schema or an Avro schema. This one is `order.schema.json`:

```json title="docs/snippets/guides/order.schema.json"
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

<!-- records: payload-schema -->
```report title="Output"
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

A schema has types and limits, but no frequencies, so the command names what it assumed. It also names rules that it does not follow, such as `pattern`. Add those by hand. An Avro schema is an `.avsc` file. A `.proto` file is not read.

---

## Check the Result

Check the file, then print some records:

=== "YAML"

    ```bash
    desflow check orders.yaml
    desflow run orders.yaml --sample 5
    ```

=== "Builder"

    Load the file in a builder file of your own, and go on in Python:

    ```python title="docs/snippets/guides/shop_from_records.py"
    """The blueprint that desflow payload wrote, as a builder file to go on with in Python.

    Keep it beside orders.yaml. Run it with: desflow run shop_from_records.py --sample 5
    """

    from pathlib import Path

    from desflow import SimulationContext

    app = SimulationContext.from_yaml(Path(__file__).with_name("orders.yaml"))
    ```

    ```bash
    desflow check shop_from_records.py
    desflow run shop_from_records.py --sample 5
    ```

=== "Low-level"

    A blueprint cannot be loaded into a low-level script, so check and run `orders.yaml` as in the YAML tab. Then copy its payloads into your process.

Compare them with the sample. The fields are the same, `total` lies between the limits, and no customer is from your sample.

---

## Full Files

??? example "Full files"

    ```json title="docs/snippets/guides/order_records.jsonl"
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

    ```json title="docs/snippets/guides/order.schema.json"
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

    ```python title="docs/snippets/guides/shop_from_records.py"
    """The blueprint that desflow payload wrote, as a builder file to go on with in Python.

    Keep it beside orders.yaml. Run it with: desflow run shop_from_records.py --sample 5
    """

    from pathlib import Path

    from desflow import SimulationContext

    app = SimulationContext.from_yaml(Path(__file__).with_name("orders.yaml"))
    ```
