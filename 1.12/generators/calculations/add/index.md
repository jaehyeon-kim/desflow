# add

A total, or a time that falls some seconds after another time.

For more than one step, [`expr`](https://jaehyeon.me/desflow/latest/generators/calculations/expr/index.md) is easier to read: `a + b * c`.

## Example

`total` is 10 plus a whole number from 1 to 5.

**YAML:**

```yaml
# Add: the sum of values.
# A task `order` starts every 60 seconds, and the run lasts 200 seconds, so three orders
# start.
#
# Run it with: desflow run examples/generators/add.yaml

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
      total:
        gen: add
        args: [10, {gen: integer, bounds: [1, 5]}]

run: {until: 200}
```

**Builder:**

```python
app.add_arrival("orders", "constant", value=60, spawn="order")
payload = Template(
    {"total": {"gen": "add", "args": [10, {"gen": "integer", "bounds": [1, 5]}]}},
    name="tasks.order",
)

@app.task(name="order")
def order(task_id):
    """Gives one order."""
    return payload
```

This is the model without the lines round it. [`add_builder.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/add_builder.py) is the whole file.

**Low-level:**

```python
sampler = Sampler(seed=42)
extra = sampler.generator("tasks.order.payload.total.args.1")

def make(number):
    """Draws the payload of order `number`."""
    return {"total": 10 + int(extra.integers(1, 5 + 1))}

def orders():
    for number in itertools.count(1):
        yield env.timeout(60)
        env.publish_event(
            f"orders-{number}", make(number), task="order", instance=number - 1
        )

env.process(orders())
```

This is the model without the lines round it. [`add_low_level.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/add_low_level.py) is the whole file.

Three orders come, one a minute, and every form prints:

```text
[EVT] {'sim_ts': 60.0, 'timestamp': '...', 'key': 'orders-1', 'task': 'order', 'instance': 0, 'value': {'total': 13}}
[EVT] {'sim_ts': 120.0, 'timestamp': '...', 'key': 'orders-2', 'task': 'order', 'instance': 1, 'value': {'total': 11}}
[EVT] {'sim_ts': 180.0, 'timestamp': '...', 'key': 'orders-3', 'task': 'order', 'instance': 2, 'value': {'total': 13}}
```

## Keys

| Key        | What it does                                                      | Type          | Default  |
| ---------- | ----------------------------------------------------------------- | ------------- | -------- |
| `args`     | the values to add; if the first is a time, the others are seconds | list of Value | required |
| `decimals` | how many decimals to keep                                         | integer       | none     |

A `Value` is a constant or [another generator](https://jaehyeon.me/desflow/latest/generators/#what-a-generator-is). `null_rate`, `unique`, `omit_rate` and `omit_when` work on [every kind](https://jaehyeon.me/desflow/latest/generators/#keys-every-kind-accepts).

Exact rules

`add`: the sum of `args`. When the first is a time (the text `{gen: now}` gives), the rest are seconds and the result is a time.
