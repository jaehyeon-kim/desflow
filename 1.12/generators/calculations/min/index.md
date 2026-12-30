# min

A cap: the smaller of a drawn value and a limit.

To keep a value between two limits, take `clamp` in [`expr`](https://jaehyeon.me/desflow/latest/generators/calculations/expr/index.md).

## Example

`lowest` is the smallest of two whole numbers from 1 to 9 and the number 5.

**YAML:**

```yaml
# Min: the smallest of values.
# A task `order` starts every 60 seconds, and the run lasts 200 seconds, so three orders
# start.
#
# Run it with: desflow run examples/generators/min.yaml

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
      lowest:
        gen: min
        args: [{gen: integer, bounds: [1, 9]}, {gen: integer, bounds: [1, 9]}, 5]

run: {until: 200}
```

**Builder:**

```python
app.add_arrival("orders", "constant", value=60, spawn="order")
payload = Template(
    {
        "lowest": {
            "gen": "min",
            "args": [
                {"gen": "integer", "bounds": [1, 9]},
                {"gen": "integer", "bounds": [1, 9]},
                5,
            ],
        }
    },
    name="tasks.order",
)

@app.task(name="order")
def order(task_id):
    """Gives one order."""
    return payload
```

This is the model without the lines round it. [`min_builder.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/min_builder.py) is the whole file.

**Low-level:**

```python
sampler = Sampler(seed=42)
first = sampler.generator("tasks.order.payload.lowest.args.0")
second = sampler.generator("tasks.order.payload.lowest.args.1")

def make(number):
    """Draws the payload of order `number`."""
    return {
        "lowest": min(
            int(first.integers(1, 9 + 1)), int(second.integers(1, 9 + 1)), 5
        )
    }

def orders():
    for number in itertools.count(1):
        yield env.timeout(60)
        env.publish_event(
            f"orders-{number}", make(number), task="order", instance=number - 1
        )

env.process(orders())
```

This is the model without the lines round it. [`min_low_level.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/min_low_level.py) is the whole file.

Three orders come, one a minute, and every form prints:

```text
[EVT] {'sim_ts': 60.0, 'timestamp': '...', 'key': 'orders-1', 'task': 'order', 'instance': 0, 'value': {'lowest': 5}}
[EVT] {'sim_ts': 120.0, 'timestamp': '...', 'key': 'orders-2', 'task': 'order', 'instance': 1, 'value': {'lowest': 2}}
[EVT] {'sim_ts': 180.0, 'timestamp': '...', 'key': 'orders-3', 'task': 'order', 'instance': 2, 'value': {'lowest': 5}}
```

## Keys

| Key        | What it does              | Type          | Default  |
| ---------- | ------------------------- | ------------- | -------- |
| `args`     | the values to compare     | list of Value | required |
| `decimals` | how many decimals to keep | integer       | none     |

A `Value` is a constant or [another generator](https://jaehyeon.me/desflow/latest/generators/#what-a-generator-is). `null_rate`, `unique`, `omit_rate` and `omit_when` work on [every kind](https://jaehyeon.me/desflow/latest/generators/#keys-every-kind-accepts).

Exact rules

`min`: the smallest of `args`.
