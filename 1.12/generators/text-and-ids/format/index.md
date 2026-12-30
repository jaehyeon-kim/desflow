# format

Text built from parts, such as a label made of a region and a number.

## Example

`label` joins a region and a number, each from its own generator, with a dash.

**YAML:**

```yaml
# Format: text built from a template and named parts.
# A task `order` starts every 60 seconds, and the run lasts 200 seconds, so three orders
# start.
#
# Run it with: desflow run examples/generators/format.yaml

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
      label:
        gen: format
        template: "{region}-{number}"
        names:
          region: {gen: one_of, choices: [north, south]}
          number: {gen: integer, bounds: [10, 99]}

run: {until: 200}
```

**Builder:**

```python
app.add_arrival("orders", "constant", value=60, spawn="order")
payload = Template(
    {
        "label": {
            "gen": "format",
            "template": "{region}-{number}",
            "names": {
                "region": {"gen": "one_of", "choices": ["north", "south"]},
                "number": {"gen": "integer", "bounds": [10, 99]},
            },
        }
    },
    name="tasks.order",
)

@app.task(name="order")
def order(task_id):
    """Gives one order."""
    return payload
```

This is the model without the lines round it. [`format_builder.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/format_builder.py) is the whole file.

**Low-level:**

```python
sampler = Sampler(seed=42)
region = sampler.generator("tasks.order.payload.label.names.region")
digits = sampler.generator("tasks.order.payload.label.names.number")
regions = ["north", "south"]

def make(number):
    """Draws the payload of order `number`."""
    name = regions[int(region.integers(len(regions)))]
    return {"label": f"{name}-{int(digits.integers(10, 99 + 1))}"}

def orders():
    for number in itertools.count(1):
        yield env.timeout(60)
        env.publish_event(
            f"orders-{number}", make(number), task="order", instance=number - 1
        )

env.process(orders())
```

This is the model without the lines round it. [`format_low_level.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/format_low_level.py) is the whole file.

Three orders come, one a minute, and every form prints:

```text
[EVT] {'sim_ts': 60.0, 'timestamp': '...', 'key': 'orders-1', 'task': 'order', 'instance': 0, 'value': {'label': 'north-28'}}
[EVT] {'sim_ts': 120.0, 'timestamp': '...', 'key': 'orders-2', 'task': 'order', 'instance': 1, 'value': {'label': 'north-21'}}
[EVT] {'sim_ts': 180.0, 'timestamp': '...', 'key': 'orders-3', 'task': 'order', 'instance': 2, 'value': {'label': 'north-14'}}
```

## Keys

| Key        | What it does                                                      | Type                      | Default  |
| ---------- | ----------------------------------------------------------------- | ------------------------- | -------- |
| `template` | the text, with names in braces, such as `{region}-{n}`            | text                      | required |
| `names`    | the values of these names; the vars of the task are known already | mapping of names to Value |          |

A `Value` is a constant or [another generator](https://jaehyeon.me/desflow/latest/generators/#what-a-generator-is). `null_rate`, `unique`, `omit_rate` and `omit_when` work on [every kind](https://jaehyeon.me/desflow/latest/generators/#keys-every-kind-accepts).

Exact rules

`format`: `template.format_map(...)` over `names`, then the vars of the task. A name in the template is a var, or an entry of `names`, which wins. `{attr.<name>}` reads an attribute of the entity, as `attr.<name>` does in an expression, and `{attr.pair[0]}` an item of one; a place that runs before the entity has attributes, such as an arrival's `vars`, `key` or `count`, refuses it.
