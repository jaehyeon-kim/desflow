# integer

A count or a quantity in which every whole number in the range is as likely as any other.

For a price or a weight, which has decimals, take [`uniform`](https://jaehyeon.me/desflow/latest/generators/random-numbers/uniform/index.md) or [`normal`](https://jaehyeon.me/desflow/latest/generators/random-numbers/normal/index.md).

## Example

`quantity` is a whole number from 1 to 50, and 1 and 50 are both possible.

**YAML:**

```yaml
# Integer: a whole number between two bounds.
# A task `order` starts every 60 seconds, and the run lasts 200 seconds, so three orders
# start.
#
# Run it with: desflow run examples/generators/integer.yaml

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
      quantity: {gen: integer, bounds: [1, 50]}

run: {until: 200}
```

**Builder:**

```python
app.add_arrival("orders", "constant", value=60, spawn="order")
payload = Template(
    {"quantity": {"gen": "integer", "bounds": [1, 50]}},
    name="tasks.order",
)

@app.task(name="order")
def order(task_id):
    """Gives one order."""
    return payload
```

This is the model without the lines round it. [`integer_builder.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/integer_builder.py) is the whole file.

**Low-level:**

```python
sampler = Sampler(seed=42)
quantity = sampler.generator("tasks.order.payload.quantity")

def make(number):
    """Draws the payload of order `number`."""
    return {"quantity": int(quantity.integers(1, 50 + 1))}

def orders():
    for number in itertools.count(1):
        yield env.timeout(60)
        env.publish_event(
            f"orders-{number}", make(number), task="order", instance=number - 1
        )

env.process(orders())
```

This is the model without the lines round it. [`integer_low_level.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/integer_low_level.py) is the whole file.

Three orders come, one a minute, and every form prints:

```text
[EVT] {'sim_ts': 60.0, 'timestamp': '...', 'key': 'orders-1', 'task': 'order', 'instance': 0, 'value': {'quantity': 25}}
[EVT] {'sim_ts': 120.0, 'timestamp': '...', 'key': 'orders-2', 'task': 'order', 'instance': 1, 'value': {'quantity': 43}}
[EVT] {'sim_ts': 180.0, 'timestamp': '...', 'key': 'orders-3', 'task': 'order', 'instance': 2, 'value': {'quantity': 26}}
```

## Keys

| Key      | What it does                                       | Type          | Default  |
| -------- | -------------------------------------------------- | ------------- | -------- |
| `bounds` | the smallest and the largest number; both can come | list of Value | required |

A `Value` is a constant or [another generator](https://jaehyeon.me/desflow/latest/generators/#what-a-generator-is). `null_rate`, `unique`, `omit_rate` and `omit_when` work on [every kind](https://jaehyeon.me/desflow/latest/generators/#keys-every-kind-accepts).

Exact rules

`integer`: a whole number between `bounds[0]` and `bounds[1]`, both included.
