# divide

A ratio, such as a total divided by a count.

For more than one step, [`expr`](https://jaehyeon.me/desflow/latest/generators/calculations/expr/index.md) is easier to read: `(a + b) / c`.

## Example

`share` is a whole number from 1 to 9 divided by 4, rounded to 2 decimals.

**YAML:**

```yaml
# Divide: the first value divided by the others.
# A task `order` starts every 60 seconds, and the run lasts 200 seconds, so three orders
# start.
#
# Run it with: desflow run examples/generators/divide.yaml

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
      share:
        gen: divide
        args: [{gen: integer, bounds: [1, 9]}, 4]
        decimals: 2

run: {until: 200}
```

**Builder:**

```python
app.add_arrival("orders", "constant", value=60, spawn="order")
payload = Template(
    {
        "share": {
            "gen": "divide",
            "args": [{"gen": "integer", "bounds": [1, 9]}, 4],
            "decimals": 2,
        }
    },
    name="tasks.order",
)

@app.task(name="order")
def order(task_id):
    """Gives one order."""
    return payload
```

This is the model without the lines round it. [`divide_builder.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/divide_builder.py) is the whole file.

**Low-level:**

```python
sampler = Sampler(seed=42)
count = sampler.generator("tasks.order.payload.share.args.0")

def make(number):
    """Draws the payload of order `number`."""
    return {"share": round(int(count.integers(1, 9 + 1)) / 4, 2)}

def orders():
    for number in itertools.count(1):
        yield env.timeout(60)
        env.publish_event(
            f"orders-{number}", make(number), task="order", instance=number - 1
        )

env.process(orders())
```

This is the model without the lines round it. [`divide_low_level.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/divide_low_level.py) is the whole file.

Three orders come, one a minute, and every form prints:

```text
[EVT] {'sim_ts': 60.0, 'timestamp': '...', 'key': 'orders-1', 'task': 'order', 'instance': 0, 'value': {'share': 0.5}}
[EVT] {'sim_ts': 120.0, 'timestamp': '...', 'key': 'orders-2', 'task': 'order', 'instance': 1, 'value': {'share': 1.0}}
[EVT] {'sim_ts': 180.0, 'timestamp': '...', 'key': 'orders-3', 'task': 'order', 'instance': 2, 'value': {'share': 2.25}}
```

## Keys

| Key        | What it does                             | Type          | Default  |
| ---------- | ---------------------------------------- | ------------- | -------- |
| `args`     | the first, divided by each of the others | list of Value | required |
| `decimals` | how many decimals to keep                | integer       | none     |

A `Value` is a constant or [another generator](https://jaehyeon.me/desflow/latest/generators/#what-a-generator-is). `null_rate`, `unique`, `omit_rate` and `omit_when` work on [every kind](https://jaehyeon.me/desflow/latest/generators/#keys-every-kind-accepts).

Exact rules

`divide`: the first of `args` divided by each of the others in turn (`/`).
