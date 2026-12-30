# lookup

A value from a record that another task already published, such as an existing customer.

For the record just before this one in the same task, take [`previous`](https://jaehyeon.me/desflow/latest/generators/related-records/previous/index.md). For the task that this order came from, take [`upstream`](https://jaehyeon.me/desflow/latest/generators/related-records/upstream/index.md). For a file, take [`row`](https://jaehyeon.me/desflow/latest/generators/files-and-python/row/index.md).

## Example

Three customers start at time 0. Each order picks one of them at random and publishes its `customer_id`.

**YAML:**

```yaml
# Lookup: a value from a finished record of another task.
# Three customers start at time 0, and an order starts every 60 seconds. The run lasts
# 200 seconds, so three orders start.
#
# Run it with: desflow run examples/generators/lookup.yaml

simulation:
  sim_id: Gen
  factor: 0
  random_seed: 42
  logical_start_time: 2026-01-01T00:00:00

egress:
  - {type: Console}

arrivals:
  customers: {initial: 3, dist: constant, value: 3600, spawn: customer}
  orders: {dist: constant, value: 60, spawn: order}

tasks:
  customer:
    payload:
      customer_id: {gen: sequence, start: 100}
  order:
    payload:
      customer_id: {gen: lookup, task: customer, path: customer_id}

run: {until: 200}
```

**Builder:**

```python
app.add_arrival("customers", "constant", value=3600, spawn="customer", initial=3)
app.add_arrival("orders", "constant", value=60, spawn="order")
customer_payload = Template(
    {"customer_id": {"gen": "sequence", "start": 100}}, name="tasks.customer"
)
order_payload = Template(
    {"customer_id": {"gen": "lookup", "task": "customer", "path": "customer_id"}},
    name="tasks.order",
)

@app.task(name="customer", history=1_000_000)
def customer(task_id):
    """Gives one customer."""
    return customer_payload

@app.task(name="order")
def order(task_id):
    """Gives one order."""
    return order_payload
```

This is the model without the lines round it. [`lookup_builder.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/lookup_builder.py) is the whole file.

**Low-level:**

```python
sampler = Sampler(seed=42)
seller = sampler.generator("tasks.order.payload.customer_id")
customers: list = []  # the customer_id of each customer so far, oldest first

def customer_arrivals():
    yield env.timeout(0)
    for number in range(1, 4):
        customers.append(100 + number - 1)
        env.publish_event(
            f"customers-{number}",
            {"customer_id": customers[-1]},
            task="customer",
            instance=number - 1,
        )

def orders():
    for number in itertools.count(1):
        yield env.timeout(60)
        payload = {"customer_id": customers[int(seller.integers(len(customers)))]}
        env.publish_event(
            f"orders-{number}", payload, task="order", instance=number - 1
        )

env.process(customer_arrivals())
env.process(orders())
```

This is the model without the lines round it. [`lookup_low_level.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/lookup_low_level.py) is the whole file.

Three orders come, one a minute, and every form prints:

```text
[EVT] {'sim_ts': 0.0, 'timestamp': '...', 'key': 'customers-1', 'task': 'customer', 'instance': 0, 'value': {'customer_id': 100}}
[EVT] {'sim_ts': 0.0, 'timestamp': '...', 'key': 'customers-2', 'task': 'customer', 'instance': 1, 'value': {'customer_id': 101}}
[EVT] {'sim_ts': 0.0, 'timestamp': '...', 'key': 'customers-3', 'task': 'customer', 'instance': 2, 'value': {'customer_id': 102}}
[EVT] {'sim_ts': 60.0, 'timestamp': '...', 'key': 'orders-1', 'task': 'order', 'instance': 0, 'value': {'customer_id': 102}}
[EVT] {'sim_ts': 120.0, 'timestamp': '...', 'key': 'orders-2', 'task': 'order', 'instance': 1, 'value': {'customer_id': 102}}
[EVT] {'sim_ts': 180.0, 'timestamp': '...', 'key': 'orders-3', 'task': 'order', 'instance': 2, 'value': {'customer_id': 100}}
```

## Keys

| Key         | What it does                                                                                      | Type                                  | Default    |
| ----------- | ------------------------------------------------------------------------------------------------- | ------------------------------------- | ---------- |
| `task`      | the task whose records to look in; its key `history` says how many it keeps, 1,000,000 by default | text                                  | required   |
| `path`      | a part of it, such as `address.city` or `lines.0`; without it, all of it                          | text                                  | none       |
| `strategy`  | which record: any, the oldest or the newest                                                       | `random` or `first` or `last`         | `"random"` |
| `histogram` | make some records more likely, such as the newest                                                 | list of [HistogramBin](#histogrambin) | none       |
| `latest_by` | keep only the newest record for each value of this field, such as each customer's latest address  | text                                  | none       |
| `distinct`  | never pick a record twice within one `repeat`                                                     | boolean                               | `false`    |

`null_rate`, `unique`, `omit_rate` and `omit_when` work on [every kind](https://jaehyeon.me/desflow/latest/generators/#keys-every-kind-accepts).

### HistogramBin

One bin of a `lookup` histogram: `bin` is the share of the rows it covers, in the order they were written, and `frequency` is the chance that a draw falls in it. Both are scaled to add up to 1, so `{bin: 2, frequency: 8}, {bin: 8, frequency: 2}` means the same as 0.2 with 0.8, and 0.8 with 0.2.

| Key         | What it does                                             | Type   | Default  |
| ----------- | -------------------------------------------------------- | ------ | -------- |
| `bin`       | the share of the records in this bin, from the oldest on | number | required |
| `frequency` | how often a draw falls into it                           | number | required |

Exact rules

`lookup`: a row of the finished payloads of the task `task`, or the part of it at `path` (dotted; an integer part indexes a list).

A row is readable from the instant the task's finished record is published. The task keeps its last `history` rows (default 1,000,000).

`strategy` is `random` (the default), `first` (the oldest row kept) or `last` (the newest). `histogram` splits the rows kept, in the order they were written, into bins of the stated shares; a draw picks a bin by its frequency and then a row of the bin at random, so it is for `random` only. A bin that holds no row yet is left out of the draw, and while no bin with a frequency above 0 holds a row (a few rows and a last bin of frequency 0), the draw is over all the rows. `latest_by` keeps only the newest row for each value of that field of the row, so a lookup sees a customer's latest address; `strategy` and `histogram` then choose among those rows, oldest first by the time each was written. `distinct` draws without replacement within one `repeat`, so the items of one order differ.
