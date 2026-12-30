# uniform

A price or a size in which every value in the range is as likely as any other.

For whole numbers, take [`integer`](https://jaehyeon.me/desflow/latest/generators/random-numbers/integer/index.md). When values near the middle are more likely, take [`normal`](https://jaehyeon.me/desflow/latest/generators/random-numbers/normal/index.md).

## Example

`price` is a number from 1 up to, but not including, 10, rounded to 2 decimals.

**YAML:**

```yaml
# Uniform: a decimal number between two limits.
# A task `order` starts every 60 seconds, and the run lasts 200 seconds, so three orders
# start.
#
# Run it with: desflow run examples/generators/uniform.yaml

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
      price: {gen: uniform, low: 1, high: 10, decimals: 2}

run: {until: 200}
```

**Builder:**

```python
app.add_arrival("orders", "constant", value=60, spawn="order")
payload = Template(
    {"price": {"gen": "uniform", "low": 1, "high": 10, "decimals": 2}},
    name="tasks.order",
)

@app.task(name="order")
def order(task_id):
    """Gives one order."""
    return payload
```

This is the model without the lines round it. [`uniform_builder.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/uniform_builder.py) is the whole file.

**Low-level:**

```python
sampler = Sampler(seed=42)
price = sampler.generator("tasks.order.payload.price")

def make(number):
    """Draws the payload of order `number`."""
    return {"price": round(float(1 + (10 - 1) * price.random()), 2)}

def orders():
    for number in itertools.count(1):
        yield env.timeout(60)
        env.publish_event(
            f"orders-{number}", make(number), task="order", instance=number - 1
        )

env.process(orders())
```

This is the model without the lines round it. [`uniform_low_level.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/uniform_low_level.py) is the whole file.

Three orders come, one a minute, and every form prints:

```text
[EVT] {'sim_ts': 60.0, 'timestamp': '...', 'key': 'orders-1', 'task': 'order', 'instance': 0, 'value': {'price': 8.27}}
[EVT] {'sim_ts': 120.0, 'timestamp': '...', 'key': 'orders-2', 'task': 'order', 'instance': 1, 'value': {'price': 3.15}}
[EVT] {'sim_ts': 180.0, 'timestamp': '...', 'key': 'orders-3', 'task': 'order', 'instance': 2, 'value': {'price': 5.57}}
```

## Keys

| Key        | What it does                                      | Type    | Default  |
| ---------- | ------------------------------------------------- | ------- | -------- |
| `low`      | the smallest value                                | Value   | required |
| `high`     | the upper end, which never comes itself           | Value   | required |
| `decimals` | how many decimals to keep; 0 gives a whole number | integer | none     |

A `Value` is a constant or [another generator](https://jaehyeon.me/desflow/latest/generators/#what-a-generator-is). `null_rate`, `unique`, `omit_rate` and `omit_when` work on [every kind](https://jaehyeon.me/desflow/latest/generators/#keys-every-kind-accepts).

Exact rules

`uniform`: a float in \[low, high), from `low + (high - low) * random()`; `decimals` rounds it, and 0 gives an integer.
