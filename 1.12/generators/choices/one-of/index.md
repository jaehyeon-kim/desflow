# one_of

One value out of a list, each equally likely, such as a colour.

When some values are more likely, take [`weighted`](https://jaehyeon.me/desflow/latest/generators/choices/weighted/index.md). For several at once, take [`pick`](https://jaehyeon.me/desflow/latest/generators/choices/pick/index.md).

## Example

`colour` is red, green or blue, each with a chance of one in three.

**YAML:**

```yaml
# One Of: one choice out of a list, each equally likely.
# A task `order` starts every 60 seconds, and the run lasts 200 seconds, so three orders
# start.
#
# Run it with: desflow run examples/generators/one_of.yaml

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
      colour: {gen: one_of, choices: [red, green, blue]}

run: {until: 200}
```

**Builder:**

```python
app.add_arrival("orders", "constant", value=60, spawn="order")
payload = Template(
    {"colour": {"gen": "one_of", "choices": ["red", "green", "blue"]}},
    name="tasks.order",
)

@app.task(name="order")
def order(task_id):
    """Gives one order."""
    return payload
```

This is the model without the lines round it. [`one_of_builder.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/one_of_builder.py) is the whole file.

**Low-level:**

```python
sampler = Sampler(seed=42)
colour = sampler.generator("tasks.order.payload.colour")
colours = ["red", "green", "blue"]

def make(number):
    """Draws the payload of order `number`."""
    return {"colour": colours[int(colour.integers(len(colours)))]}

def orders():
    for number in itertools.count(1):
        yield env.timeout(60)
        env.publish_event(
            f"orders-{number}", make(number), task="order", instance=number - 1
        )

env.process(orders())
```

This is the model without the lines round it. [`one_of_low_level.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/one_of_low_level.py) is the whole file.

Three orders come, one a minute, and every form prints:

```text
[EVT] {'sim_ts': 60.0, 'timestamp': '...', 'key': 'orders-1', 'task': 'order', 'instance': 0, 'value': {'colour': 'blue'}}
[EVT] {'sim_ts': 120.0, 'timestamp': '...', 'key': 'orders-2', 'task': 'order', 'instance': 1, 'value': {'colour': 'red'}}
[EVT] {'sim_ts': 180.0, 'timestamp': '...', 'key': 'orders-3', 'task': 'order', 'instance': 2, 'value': {'colour': 'green'}}
```

## Keys

| Key       | What it does                                      | Type          | Default  |
| --------- | ------------------------------------------------- | ------------- | -------- |
| `choices` | the list to pick from; an item can be a generator | list of Value | required |

A `Value` is a constant or [another generator](https://jaehyeon.me/desflow/latest/generators/#what-a-generator-is). `null_rate`, `unique`, `omit_rate` and `omit_when` work on [every kind](https://jaehyeon.me/desflow/latest/generators/#keys-every-kind-accepts).

Exact rules

`one_of`: one of `choices`, each equally likely. Only the choice picked is evaluated.
