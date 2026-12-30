# switch

One value out of several, chosen by an exact match or by a range.

For one condition with two results, take [`when`](https://jaehyeon.me/desflow/latest/generators/conditions/when/index.md).

## Example

`band` is small below 18, medium from 18 up to, but not including, 25, and large otherwise.

**YAML:**

```yaml
# Switch: the value of the first case that matches.
# A task `order` starts every 60 seconds, and the run lasts 200 seconds, so three orders
# start.
#
# Run it with: desflow run examples/generators/switch.yaml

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
    vars:
      quantity: {gen: integer, bounds: [1, 30]}
    payload:
      quantity: {gen: var, name: quantity}
      band:
        gen: switch
        on: {gen: var, name: quantity}
        cases:
          - {max: 18, value: small}
          - {min: 18, max: 25, value: medium}
        default: large

run: {until: 200}
```

**Builder:**

```python
app.add_arrival("orders", "constant", value=60, spawn="order")
payload = Template(
    {
        "quantity": {"gen": "var", "name": "quantity"},
        "band": {
            "gen": "switch",
            "on": {"gen": "var", "name": "quantity"},
            "cases": [
                {"max": 18, "value": "small"},
                {"min": 18, "max": 25, "value": "medium"},
            ],
            "default": "large",
        },
    },
    vars={"quantity": {"gen": "integer", "bounds": [1, 30]}},
    name="tasks.order",
)

@app.task(name="order")
def order(task_id):
    """Gives one order."""
    return payload
```

This is the model without the lines round it. [`switch_builder.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/switch_builder.py) is the whole file.

**Low-level:**

```python
sampler = Sampler(seed=42)
quantity = sampler.generator("tasks.order.vars.quantity")

def make(number):
    """Draws the payload of order `number`."""
    count = int(quantity.integers(1, 30 + 1))
    if count < 18:
        band = "small"
    elif count < 25:
        band = "medium"
    else:
        band = "large"
    return {"quantity": count, "band": band}

def orders():
    for number in itertools.count(1):
        yield env.timeout(60)
        env.publish_event(
            f"orders-{number}", make(number), task="order", instance=number - 1
        )

env.process(orders())
```

This is the model without the lines round it. [`switch_low_level.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/switch_low_level.py) is the whole file.

Three orders come, one a minute, and every form prints:

```text
[EVT] {'sim_ts': 60.0, 'timestamp': '...', 'key': 'orders-1', 'task': 'order', 'instance': 0, 'value': {'quantity': 17, 'band': 'small'}}
[EVT] {'sim_ts': 120.0, 'timestamp': '...', 'key': 'orders-2', 'task': 'order', 'instance': 1, 'value': {'quantity': 19, 'band': 'medium'}}
[EVT] {'sim_ts': 180.0, 'timestamp': '...', 'key': 'orders-3', 'task': 'order', 'instance': 2, 'value': {'quantity': 19, 'band': 'medium'}}
```

## Keys

| Key       | What it does                                 | Type                                                             | Default  |
| --------- | -------------------------------------------- | ---------------------------------------------------------------- | -------- |
| `on`      | the value to look at                         | Value                                                            | required |
| `cases`   | a result for each value, or a list of ranges | mapping of names to Value or list of [SwitchRange](#switchrange) | required |
| `default` | the result if no case fits                   | Value                                                            | none     |

A `Value` is a constant or [another generator](https://jaehyeon.me/desflow/latest/generators/#what-a-generator-is). `null_rate`, `unique`, `omit_rate` and `omit_when` work on [every kind](https://jaehyeon.me/desflow/latest/generators/#keys-every-kind-accepts).

### SwitchRange

One range case of `switch`: the first case whose `min` is at or below `on` and whose `max`, when given, is above it.

| Key     | What it does              | Type              | Default  |
| ------- | ------------------------- | ----------------- | -------- |
| `min`   | the range starts here     | integer or number | none     |
| `max`   | and ends just before this | integer or number | none     |
| `value` | the result in this range  | Value             | required |

Exact rules

`switch`: the value of the first case that matches `on`, evaluated only when picked. `cases` is a mapping from a value to its result, or a list of ranges; `default` is used when none matches (null when it is left out). In a blueprint, a key written `yes`, `no`, `on` or `off` is that text, not a boolean.
