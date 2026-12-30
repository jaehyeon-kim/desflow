# row

A whole row of a CSV or Parquet file, such as a product from a price list.

For a record that the simulation made itself, take [`lookup`](https://jaehyeon.me/desflow/latest/generators/related-records/lookup/index.md).

## Example

`product` is one row of `products.csv`, and `shuffle` gives every row once, in a random order.

**YAML:**

```yaml
# Row: one row of a CSV file.
# An order starts every 60 seconds, and the run lasts 200 seconds, so three orders
# start. The file is `products.csv` in this folder.
#
# Run it with: desflow run examples/generators/row.yaml

simulation:
  sim_id: Gen
  factor: 0
  random_seed: 42
  logical_start_time: 2026-01-01T00:00:00

egress:
  - {type: Console}

arrivals:
  orders: {dist: constant, value: 60, spawn: order}

tasks:
  order:
    payload:
      product: {gen: row, file: products.csv, order: shuffle}

run: {until: 200}
```

**Builder:**

```python
app.add_arrival("orders", "constant", value=60, spawn="order")
payload = Template(
    {
        "product": {
            "gen": "row",
            "file": str(Path(__file__).parent / "products.csv"),
            "order": "shuffle",
        }
    },
    name="tasks.order",
)

@app.task(name="order")
def order(task_id):
    """Gives one order."""
    return payload
```

This is the model without the lines round it. [`row_builder.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/row_builder.py) is the whole file.

**Low-level:**

```python
sampler = Sampler(seed=42)
shuffle = sampler.generator("tasks.order.payload.product")
with (Path(__file__).parent / "products.csv").open(newline="") as file:
    rows = [
        {name: _cell(text) for name, text in row.items()}
        for row in csv.DictReader(file)
    ]
order = [int(i) for i in shuffle.permutation(len(rows))]

def orders():
    for number in itertools.count(1):
        yield env.timeout(60)
        payload = {"product": rows[order[number - 1]]}
        env.publish_event(
            f"orders-{number}", payload, task="order", instance=number - 1
        )

env.process(orders())
```

This is the model without the lines round it. [`row_low_level.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/row_low_level.py) is the whole file.

Three orders come, one a minute, and every form prints:

```text
[EVT] {'sim_ts': 60.0, 'timestamp': '...', 'key': 'orders-1', 'task': 'order', 'instance': 0, 'value': {'product': {'sku': 'B-2', 'price': 4, 'weight': 3}}}
[EVT] {'sim_ts': 120.0, 'timestamp': '...', 'key': 'orders-2', 'task': 'order', 'instance': 1, 'value': {'product': {'sku': 'A-1', 'price': 2.5, 'weight': 1}}}
[EVT] {'sim_ts': 180.0, 'timestamp': '...', 'key': 'orders-3', 'task': 'order', 'instance': 2, 'value': {'product': {'sku': 'C-3', 'price': 6, 'weight': 6}}}
```

`where` reads only the rows in stock, and `weight` names the column that says how likely each row is:

```yaml
stocked:
  gen: row
  file: generated_values_products.csv
  where: stock > 0
  weight: share
  on_end: loop
```

## Keys

| Key      | What it does                                                                                                            | Type                                                | Default    |
| -------- | ----------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------- | ---------- |
| `file`   | a CSV or Parquet file                                                                                                   | text                                                | required   |
| `where`  | an [expression](https://jaehyeon.me/desflow/latest/build-a-model/ways-to-write-it/expressions/index.md) that picks rows | text                                                | none       |
| `weight` | the column that says how likely each row is                                                                             | text                                                | none       |
| `order`  | any row, in the order of the file, each once in a random order, or in the order of the file again and again             | `random` or `sequential` or `shuffle` or `circular` | `"random"` |
| `on_end` | what to do when the rows run out, for `sequential` and `shuffle`; `stop` ends the run                                   | `stop` or `loop` or `error`                         | `"error"`  |

`null_rate`, `unique`, `omit_rate` and `omit_when` work on [every kind](https://jaehyeon.me/desflow/latest/generators/#keys-every-kind-accepts).

Exact rules

`row`: one row of a CSV or Parquet file as a mapping, read once at load. A cell of digits is read as a number, so a postal code with leading zeros loses them; write them with `{gen: format, template: "{n:05d}"}`. `where` is an expression over the row's columns that keeps some rows; `weight` names a column of weights; `order` is `random` (the default), `sequential`, `shuffle` (every row once, in a random order) or `circular` (in file order, again from the first); `on_end` says what a `sequential` or `shuffle` order does when the rows run out: `error` (the default), `loop` or `stop`, which ends the run.
