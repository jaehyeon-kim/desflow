# attr

A value the entity has carried since it started, such as a size the arrival gave it.

For a value that only this task needs, take [`var`](https://jaehyeon.me/desflow/latest/generators/model-state/var/index.md).

## Example

Each order starts with a `size` attribute from its arrival, and the payload publishes it.

**YAML:**

```yaml
# Attr: an attribute of the entity.
# An entity `orders-N` starts every 60 seconds with a `size`, and the run lasts 200
# seconds, so three orders start.
#
# Run it with: desflow run examples/generators/attr.yaml

simulation:
  sim_id: Gen
  factor: 0
  random_seed: 42
  logical_start_time: 2026-01-01T00:00:00

egress:
  - {type: Console}

arrivals:
  orders:
    dist: constant
    value: 60
    spawn: order
    attributes:
      size: {gen: integer, bounds: [1, 50]}

tasks:
  order:
    payload:
      size: {gen: attr, name: size}

run: {until: 200}
```

**Builder:**

```python
app.add_arrival(
    "orders",
    "constant",
    value=60,
    spawn="order",
    attributes={"size": generator({"gen": "integer", "bounds": [1, 50]})},
)
payload = Template({"size": {"gen": "attr", "name": "size"}}, name="tasks.order")

@app.task(name="order")
def order(task_id):
    """Gives one order."""
    return payload
```

This is the model without the lines round it. [`attr_builder.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/attr_builder.py) is the whole file.

**Low-level:**

```python
sampler = Sampler(seed=42)
size = sampler.generator("arrivals.orders.attributes.size")

def orders():
    for number in itertools.count(1):
        yield env.timeout(60)
        attributes = {"size": int(size.integers(1, 50 + 1))}
        env.publish_event(
            f"orders-{number}",
            {"size": attributes["size"]},
            task="order",
            instance=number - 1,
        )

env.process(orders())
```

This is the model without the lines round it. [`attr_low_level.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/attr_low_level.py) is the whole file.

Three orders come, one a minute, and every form prints:

```text
[EVT] {'sim_ts': 60.0, 'timestamp': '...', 'key': 'orders-1', 'task': 'order', 'instance': 0, 'value': {'size': 7}}
[EVT] {'sim_ts': 120.0, 'timestamp': '...', 'key': 'orders-2', 'task': 'order', 'instance': 1, 'value': {'size': 21}}
[EVT] {'sim_ts': 180.0, 'timestamp': '...', 'key': 'orders-3', 'task': 'order', 'instance': 2, 'value': {'size': 29}}
```

## Keys

| Key    | What it does                                                             | Type | Default  |
| ------ | ------------------------------------------------------------------------ | ---- | -------- |
| `name` | the name of the attribute                                                | text | required |
| `path` | a part of it, such as `address.city` or `lines.0`; without it, all of it | text | none     |

`null_rate`, `unique`, `omit_rate` and `omit_when` work on [every kind](https://jaehyeon.me/desflow/latest/generators/#keys-every-kind-accepts).

Exact rules

`attr`: the entity's attribute `name`, or the part of it at `path`.
