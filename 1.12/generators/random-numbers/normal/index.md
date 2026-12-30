# normal

A measurement that clusters around a mean, such as a weight.

It can give a number below 0. [`sample`](https://jaehyeon.me/desflow/latest/generators/random-numbers/sample/index.md) has `clip` to prevent that, and the distributions that are never negative.

## Example

`weight_g` has a mean of 500 and a standard deviation of 20, rounded to 1 decimal.

**YAML:**

```yaml
# Normal: a number from a bell curve.
# A task `order` starts every 60 seconds, and the run lasts 200 seconds, so three orders
# start.
#
# Run it with: desflow run examples/generators/normal.yaml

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
      weight_g: {gen: normal, mean: 500, std: 20, decimals: 1}

run: {until: 200}
```

**Builder:**

```python
app.add_arrival("orders", "constant", value=60, spawn="order")
payload = Template(
    {"weight_g": {"gen": "normal", "mean": 500, "std": 20, "decimals": 1}},
    name="tasks.order",
)

@app.task(name="order")
def order(task_id):
    """Gives one order."""
    return payload
```

This is the model without the lines round it. [`normal_builder.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/normal_builder.py) is the whole file.

**Low-level:**

```python
sampler = Sampler(seed=42)
weight = sampler.generator("tasks.order.payload.weight_g")

def make(number):
    """Draws the payload of order `number`."""
    return {"weight_g": round(float(weight.normal(500, 20)), 1)}

def orders():
    for number in itertools.count(1):
        yield env.timeout(60)
        env.publish_event(
            f"orders-{number}", make(number), task="order", instance=number - 1
        )

env.process(orders())
```

This is the model without the lines round it. [`normal_low_level.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/normal_low_level.py) is the whole file.

Three orders come, one a minute, and every form prints:

```text
[EVT] {'sim_ts': 60.0, 'timestamp': '...', 'key': 'orders-1', 'task': 'order', 'instance': 0, 'value': {'weight_g': 492.0}}
[EVT] {'sim_ts': 120.0, 'timestamp': '...', 'key': 'orders-2', 'task': 'order', 'instance': 1, 'value': {'weight_g': 477.7}}
[EVT] {'sim_ts': 180.0, 'timestamp': '...', 'key': 'orders-3', 'task': 'order', 'instance': 2, 'value': {'weight_g': 518.3}}
```

## Keys

| Key        | What it does                                                 | Type    | Default  |
| ---------- | ------------------------------------------------------------ | ------- | -------- |
| `mean`     | the middle, where most values are                            | Value   | required |
| `std`      | the spread: two in three values are within it on either side | Value   | required |
| `decimals` | how many decimals to keep                                    | integer | none     |

A `Value` is a constant or [another generator](https://jaehyeon.me/desflow/latest/generators/#what-a-generator-is). `null_rate`, `unique`, `omit_rate` and `omit_when` work on [every kind](https://jaehyeon.me/desflow/latest/generators/#keys-every-kind-accepts).

Exact rules

`normal`: a float from a normal distribution with `mean` and `std`.
