# literal

A value that must be kept as written, even when it looks like a generator.

## Example

`template` is the mapping `{gen: not_evaluated}`, published as it is.

**YAML:**

```yaml
# Literal: a value kept as written, not evaluated.
# A task `order` starts every 60 seconds, and the run lasts 200 seconds, so three orders
# start.
#
# Run it with: desflow run examples/generators/literal.yaml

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
      template:
        gen: literal
        value: {gen: not_evaluated}

run: {until: 200}
```

**Builder:**

```python
app.add_arrival("orders", "constant", value=60, spawn="order")
payload = Template(
    {"template": {"gen": "literal", "value": {"gen": "not_evaluated"}}},
    name="tasks.order",
)

@app.task(name="order")
def order(task_id):
    """Gives one order."""
    return payload
```

This is the model without the lines round it. [`literal_builder.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/literal_builder.py) is the whole file.

**Low-level:**

```python
def make(number):
    """Draws the payload of order `number`."""
    return {"template": {"gen": "not_evaluated"}}

def orders():
    for number in itertools.count(1):
        yield env.timeout(60)
        env.publish_event(
            f"orders-{number}", make(number), task="order", instance=number - 1
        )

env.process(orders())
```

This is the model without the lines round it. [`literal_low_level.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/literal_low_level.py) is the whole file.

Three orders come, one a minute, and every form prints:

```text
[EVT] {'sim_ts': 60.0, 'timestamp': '...', 'key': 'orders-1', 'task': 'order', 'instance': 0, 'value': {'template': {'gen': 'not_evaluated'}}}
[EVT] {'sim_ts': 120.0, 'timestamp': '...', 'key': 'orders-2', 'task': 'order', 'instance': 1, 'value': {'template': {'gen': 'not_evaluated'}}}
[EVT] {'sim_ts': 180.0, 'timestamp': '...', 'key': 'orders-3', 'task': 'order', 'instance': 2, 'value': {'template': {'gen': 'not_evaluated'}}}
```

## Keys

| Key     | What it does                        | Type      | Default |
| ------- | ----------------------------------- | --------- | ------- |
| `value` | what to publish, exactly as written | any value | none    |

`null_rate`, `unique`, `omit_rate` and `omit_when` work on [every kind](https://jaehyeon.me/desflow/latest/generators/#keys-every-kind-accepts).

Exact rules

`literal`: `value` as written, not evaluated, so a mapping that has a `gen` key can be a payload field.
