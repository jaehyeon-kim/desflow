# repeat

The items of an order: a list in which each item is drawn on its own.

## Example

`scores` is a list of 3 whole numbers from 1 to 5.

**YAML:**

```yaml
# Repeat: a list of values, each drawn on its own.
# A task `order` starts every 60 seconds, and the run lasts 200 seconds, so three orders
# start.
#
# Run it with: desflow run examples/generators/repeat.yaml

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
      scores:
        gen: repeat
        times: 3
        value: {gen: integer, bounds: [1, 5]}

run: {until: 200}
```

**Builder:**

```python
app.add_arrival("orders", "constant", value=60, spawn="order")
payload = Template(
    {
        "scores": {
            "gen": "repeat",
            "times": 3,
            "value": {"gen": "integer", "bounds": [1, 5]},
        }
    },
    name="tasks.order",
)

@app.task(name="order")
def order(task_id):
    """Gives one order."""
    return payload
```

This is the model without the lines round it. [`repeat_builder.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/repeat_builder.py) is the whole file.

**Low-level:**

```python
sampler = Sampler(seed=42)
score = sampler.generator("tasks.order.payload.scores.value")

def make(number):
    """Draws the payload of order `number`."""
    return {"scores": [int(score.integers(1, 5 + 1)) for _ in range(3)]}

def orders():
    for number in itertools.count(1):
        yield env.timeout(60)
        env.publish_event(
            f"orders-{number}", make(number), task="order", instance=number - 1
        )

env.process(orders())
```

This is the model without the lines round it. [`repeat_low_level.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/repeat_low_level.py) is the whole file.

Three orders come, one a minute, and every form prints:

```text
[EVT] {'sim_ts': 60.0, 'timestamp': '...', 'key': 'orders-1', 'task': 'order', 'instance': 0, 'value': {'scores': [3, 2, 1]}}
[EVT] {'sim_ts': 120.0, 'timestamp': '...', 'key': 'orders-2', 'task': 'order', 'instance': 1, 'value': {'scores': [1, 5, 5]}}
[EVT] {'sim_ts': 180.0, 'timestamp': '...', 'key': 'orders-3', 'task': 'order', 'instance': 2, 'value': {'scores': [1, 1, 4]}}
```

## Keys

| Key     | What it does                          | Type  | Default  |
| ------- | ------------------------------------- | ----- | -------- |
| `times` | how many items; this can be drawn too | Value | required |
| `value` | what to make for each item            | Value | required |

A `Value` is a constant or [another generator](https://jaehyeon.me/desflow/latest/generators/#what-a-generator-is). `null_rate`, `unique`, `omit_rate` and `omit_when` work on [every kind](https://jaehyeon.me/desflow/latest/generators/#keys-every-kind-accepts).

Exact rules

`repeat`: a list of `times` values, each evaluated on its own.
