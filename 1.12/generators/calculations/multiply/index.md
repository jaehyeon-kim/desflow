# multiply

A cost, such as a quantity times a price.

For more than one step, [`expr`](https://jaehyeon.me/desflow/latest/generators/calculations/expr/index.md) is easier to read: `a * b + c`.

## Example

`area` is a whole number from 1 to 9 times 2.5, rounded to 1 decimal.

**YAML:**

```yaml
# Multiply: the product of values.
# A task `order` starts every 60 seconds, and the run lasts 200 seconds, so three orders
# start.
#
# Run it with: desflow run examples/generators/multiply.yaml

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
      area:
        gen: multiply
        args: [{gen: integer, bounds: [1, 9]}, 2.5]
        decimals: 1

run: {until: 200}
```

**Builder:**

```python
app.add_arrival("orders", "constant", value=60, spawn="order")
payload = Template(
    {
        "area": {
            "gen": "multiply",
            "args": [{"gen": "integer", "bounds": [1, 9]}, 2.5],
            "decimals": 1,
        }
    },
    name="tasks.order",
)

@app.task(name="order")
def order(task_id):
    """Gives one order."""
    return payload
```

This is the model without the lines round it. [`multiply_builder.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/multiply_builder.py) is the whole file.

**Low-level:**

```python
sampler = Sampler(seed=42)
count = sampler.generator("tasks.order.payload.area.args.0")

def make(number):
    """Draws the payload of order `number`."""
    return {"area": round(int(count.integers(1, 9 + 1)) * 2.5, 1)}

def orders():
    for number in itertools.count(1):
        yield env.timeout(60)
        env.publish_event(
            f"orders-{number}", make(number), task="order", instance=number - 1
        )

env.process(orders())
```

This is the model without the lines round it. [`multiply_low_level.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/multiply_low_level.py) is the whole file.

Three orders come, one a minute, and every form prints:

```text
[EVT] {'sim_ts': 60.0, 'timestamp': '...', 'key': 'orders-1', 'task': 'order', 'instance': 0, 'value': {'area': 10.0}}
[EVT] {'sim_ts': 120.0, 'timestamp': '...', 'key': 'orders-2', 'task': 'order', 'instance': 1, 'value': {'area': 22.5}}
[EVT] {'sim_ts': 180.0, 'timestamp': '...', 'key': 'orders-3', 'task': 'order', 'instance': 2, 'value': {'area': 2.5}}
```

## Keys

| Key        | What it does              | Type          | Default  |
| ---------- | ------------------------- | ------------- | -------- |
| `args`     | the values to multiply    | list of Value | required |
| `decimals` | how many decimals to keep | integer       | none     |

A `Value` is a constant or [another generator](https://jaehyeon.me/desflow/latest/generators/#what-a-generator-is). `null_rate`, `unique`, `omit_rate` and `omit_when` work on [every kind](https://jaehyeon.me/desflow/latest/generators/#keys-every-kind-accepts).

Exact rules

`multiply`: the product of `args`.
