# pick

Several different values out of a list, such as optional extras.

For one value, take [`one_of`](https://jaehyeon.me/desflow/latest/generators/choices/one-of/index.md).

## Example

`extras` is a list of 2 different extras out of 4, in the order drawn.

**YAML:**

```yaml
# Pick: several different choices out of a list.
# A task `order` starts every 60 seconds, and the run lasts 200 seconds, so three orders
# start.
#
# Run it with: desflow run examples/generators/pick.yaml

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
      extras: {gen: pick, choices: [card, ribbon, box, tag], count: 2}

run: {until: 200}
```

**Builder:**

```python
app.add_arrival("orders", "constant", value=60, spawn="order")
payload = Template(
    {
        "extras": {
            "gen": "pick",
            "choices": ["card", "ribbon", "box", "tag"],
            "count": 2,
        }
    },
    name="tasks.order",
)

@app.task(name="order")
def order(task_id):
    """Gives one order."""
    return payload
```

This is the model without the lines round it. [`pick_builder.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/pick_builder.py) is the whole file.

**Low-level:**

```python
sampler = Sampler(seed=42)
extras = sampler.generator("tasks.order.payload.extras")
choices = ["card", "ribbon", "box", "tag"]

def make(number):
    """Draws the payload of order `number`."""
    picked = extras.choice(len(choices), size=2, replace=False)
    return {"extras": [choices[int(i)] for i in picked]}

def orders():
    for number in itertools.count(1):
        yield env.timeout(60)
        env.publish_event(
            f"orders-{number}", make(number), task="order", instance=number - 1
        )

env.process(orders())
```

This is the model without the lines round it. [`pick_low_level.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/pick_low_level.py) is the whole file.

Three orders come, one a minute, and every form prints:

```text
[EVT] {'sim_ts': 60.0, 'timestamp': '...', 'key': 'orders-1', 'task': 'order', 'instance': 0, 'value': {'extras': ['card', 'ribbon']}}
[EVT] {'sim_ts': 120.0, 'timestamp': '...', 'key': 'orders-2', 'task': 'order', 'instance': 1, 'value': {'extras': ['tag', 'box']}}
[EVT] {'sim_ts': 180.0, 'timestamp': '...', 'key': 'orders-3', 'task': 'order', 'instance': 2, 'value': {'extras': ['tag', 'box']}}
```

## Keys

| Key       | What it does                    | Type          | Default  |
| --------- | ------------------------------- | ------------- | -------- |
| `choices` | the list to pick from           | list of Value | required |
| `count`   | how many to pick, all different | Value         | `1`      |

A `Value` is a constant or [another generator](https://jaehyeon.me/desflow/latest/generators/#what-a-generator-is). `null_rate`, `unique`, `omit_rate` and `omit_when` work on [every kind](https://jaehyeon.me/desflow/latest/generators/#keys-every-kind-accepts).

Exact rules

`pick`: a list of `count` different `choices`, drawn without replacement, in the order drawn. Only the choices picked are evaluated.
