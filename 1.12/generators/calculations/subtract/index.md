# subtract

A difference, or a time that falls some seconds before another time.

For more than one step, [`expr`](https://jaehyeon.me/desflow/latest/generators/calculations/expr/index.md) is easier to read: `a - b * c`.

## Example

`left` is 100 less a whole number from 1 to 20.

**YAML:**

```yaml
# Subtract: the first value less the others.
# A task `order` starts every 60 seconds, and the run lasts 200 seconds, so three orders
# start.
#
# Run it with: desflow run examples/generators/subtract.yaml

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
      left:
        gen: subtract
        args: [100, {gen: integer, bounds: [1, 20]}]

run: {until: 200}
```

**Builder:**

```python
app.add_arrival("orders", "constant", value=60, spawn="order")
payload = Template(
    {
        "left": {
            "gen": "subtract",
            "args": [100, {"gen": "integer", "bounds": [1, 20]}],
        }
    },
    name="tasks.order",
)

@app.task(name="order")
def order(task_id):
    """Gives one order."""
    return payload
```

This is the model without the lines round it. [`subtract_builder.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/subtract_builder.py) is the whole file.

**Low-level:**

```python
sampler = Sampler(seed=42)
taken = sampler.generator("tasks.order.payload.left.args.1")

def make(number):
    """Draws the payload of order `number`."""
    return {"left": 100 - int(taken.integers(1, 20 + 1))}

def orders():
    for number in itertools.count(1):
        yield env.timeout(60)
        env.publish_event(
            f"orders-{number}", make(number), task="order", instance=number - 1
        )

env.process(orders())
```

This is the model without the lines round it. [`subtract_low_level.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/subtract_low_level.py) is the whole file.

Three orders come, one a minute, and every form prints:

```text
[EVT] {'sim_ts': 60.0, 'timestamp': '...', 'key': 'orders-1', 'task': 'order', 'instance': 0, 'value': {'left': 97}}
[EVT] {'sim_ts': 120.0, 'timestamp': '...', 'key': 'orders-2', 'task': 'order', 'instance': 1, 'value': {'left': 89}}
[EVT] {'sim_ts': 180.0, 'timestamp': '...', 'key': 'orders-3', 'task': 'order', 'instance': 2, 'value': {'left': 83}}
```

## Keys

| Key        | What it does                                                               | Type          | Default  |
| ---------- | -------------------------------------------------------------------------- | ------------- | -------- |
| `args`     | the first, less all others; if the first is a time, the others are seconds | list of Value | required |
| `decimals` | how many decimals to keep                                                  | integer       | none     |

A `Value` is a constant or [another generator](https://jaehyeon.me/desflow/latest/generators/#what-a-generator-is). `null_rate`, `unique`, `omit_rate` and `omit_when` work on [every kind](https://jaehyeon.me/desflow/latest/generators/#keys-every-kind-accepts).

Exact rules

`subtract`: the first of `args` less the others. When the first is a time, the rest are seconds and the result is a time.
