# weighted

One value out of a list in which some values are more likely, such as a region.

When all are equally likely, [`one_of`](https://jaehyeon.me/desflow/latest/generators/choices/one-of/index.md) is shorter.

## Example

`region` is north with weight 3, south with weight 1 or east with weight 2, so north has a chance of one in two.

**YAML:**

```yaml
# Weighted: one choice by weight.
# A task `order` starts every 60 seconds, and the run lasts 200 seconds, so three orders
# start.
#
# Run it with: desflow run examples/generators/weighted.yaml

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
      region:
        gen: weighted
        options: {north: 3, south: 1, east: 2}

run: {until: 200}
```

**Builder:**

```python
app.add_arrival("orders", "constant", value=60, spawn="order")
payload = Template(
    {"region": {"gen": "weighted", "options": {"north": 3, "south": 1, "east": 2}}},
    name="tasks.order",
)

@app.task(name="order")
def order(task_id):
    """Gives one order."""
    return payload
```

This is the model without the lines round it. [`weighted_builder.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/weighted_builder.py) is the whole file.

**Low-level:**

```python
sampler = Sampler(seed=42)
region = sampler.generator("tasks.order.payload.region")
options = {"north": 3, "south": 1, "east": 2}

def make(number):
    """Draws the payload of order `number`."""
    point = region.random() * sum(options.values())
    running = 0.0
    for name, weight in options.items():
        running += weight
        if point < running:
            break
    return {"region": name}

def orders():
    for number in itertools.count(1):
        yield env.timeout(60)
        env.publish_event(
            f"orders-{number}", make(number), task="order", instance=number - 1
        )

env.process(orders())
```

This is the model without the lines round it. [`weighted_low_level.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/weighted_low_level.py) is the whole file.

Three orders come, one a minute, and every form prints:

```text
[EVT] {'sim_ts': 60.0, 'timestamp': '...', 'key': 'orders-1', 'task': 'order', 'instance': 0, 'value': {'region': 'east'}}
[EVT] {'sim_ts': 120.0, 'timestamp': '...', 'key': 'orders-2', 'task': 'order', 'instance': 1, 'value': {'region': 'north'}}
[EVT] {'sim_ts': 180.0, 'timestamp': '...', 'key': 'orders-3', 'task': 'order', 'instance': 2, 'value': {'region': 'south'}}
```

## Keys

| Key       | What it does                                                   | Type                                      | Default |
| --------- | -------------------------------------------------------------- | ----------------------------------------- | ------- |
| `options` | each value with its weight, such as `{north: 3, south: 1}`     | mapping of names to Value                 | none    |
| `choices` | the same as a list, for values that are mappings or generators | list of [WeightedChoice](#weightedchoice) | none    |

A `Value` is a constant or [another generator](https://jaehyeon.me/desflow/latest/generators/#what-a-generator-is). `null_rate`, `unique`, `omit_rate` and `omit_when` work on [every kind](https://jaehyeon.me/desflow/latest/generators/#keys-every-kind-accepts).

### WeightedChoice

One entry of `weighted` `choices`: a value and its weight.

| Key      | What it does                               | Type  | Default  |
| -------- | ------------------------------------------ | ----- | -------- |
| `value`  | the value                                  | Value | required |
| `weight` | how likely it is, compared with the others | Value | required |

Exact rules

`weighted`: one choice, by weight. `options` maps each value to its weight, or `choices` lists `{value, weight}` for values that are mappings or generators. Each weight is 0 or more and at least one is above 0; weights are divided by their sum. Only the value picked is evaluated. In a blueprint, an option key written `yes`, `no`, `on` or `off` is that text, not a boolean.
