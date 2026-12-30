# object

A nested record that is sometimes null or left out as a whole.

## Example

`address` is a mapping of a city and a postcode. With `null_rate: 0.4`, about 4 of 10 orders have no address (`null`).

**YAML:**

```yaml
# Object: a mapping that a modifier can apply to as a whole.
# A task `order` starts every 60 seconds, and the run lasts 200 seconds, so three orders
# start.
#
# Run it with: desflow run examples/generators/object.yaml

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
      address:
        gen: object
        null_rate: 0.4
        fields:
          city: {gen: one_of, choices: [Perth, Hobart]}
          postcode: {gen: integer, bounds: [1000, 9999]}

run: {until: 200}
```

**Builder:**

```python
app.add_arrival("orders", "constant", value=60, spawn="order")
payload = Template(
    {
        "address": {
            "gen": "object",
            "null_rate": 0.4,
            "fields": {
                "city": {"gen": "one_of", "choices": ["Perth", "Hobart"]},
                "postcode": {"gen": "integer", "bounds": [1000, 9999]},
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

This is the model without the lines round it. [`object_builder.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/object_builder.py) is the whole file.

**Low-level:**

```python
sampler = Sampler(seed=42)
missing = sampler.generator("tasks.order.payload.address#null")
city = sampler.generator("tasks.order.payload.address.fields.city")
postcode = sampler.generator("tasks.order.payload.address.fields.postcode")
cities = ["Perth", "Hobart"]

def make(number):
    """Draws the payload of order `number`."""
    if missing.random() < 0.4:
        return {"address": None}
    return {
        "address": {
            "city": cities[int(city.integers(len(cities)))],
            "postcode": int(postcode.integers(1000, 9999 + 1)),
        }
    }

def orders():
    for number in itertools.count(1):
        yield env.timeout(60)
        env.publish_event(
            f"orders-{number}", make(number), task="order", instance=number - 1
        )

env.process(orders())
```

This is the model without the lines round it. [`object_low_level.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/object_low_level.py) is the whole file.

Three orders come, one a minute, and every form prints:

```text
[EVT] {'sim_ts': 60.0, 'timestamp': '...', 'key': 'orders-1', 'task': 'order', 'instance': 0, 'value': {'address': None}}
[EVT] {'sim_ts': 120.0, 'timestamp': '...', 'key': 'orders-2', 'task': 'order', 'instance': 1, 'value': {'address': {'city': 'Perth', 'postcode': 6403}}}
[EVT] {'sim_ts': 180.0, 'timestamp': '...', 'key': 'orders-3', 'task': 'order', 'instance': 2, 'value': {'address': None}}
```

## Keys

| Key      | What it does                                             | Type                      | Default  |
| -------- | -------------------------------------------------------- | ------------------------- | -------- |
| `fields` | the fields of the record, each a constant or a generator | mapping of names to Value | required |

A `Value` is a constant or [another generator](https://jaehyeon.me/desflow/latest/generators/#what-a-generator-is). `null_rate`, `unique`, `omit_rate` and `omit_when` work on [every kind](https://jaehyeon.me/desflow/latest/generators/#keys-every-kind-accepts).

Exact rules

`object`: the mapping `fields`, each evaluated as a plain mapping is. It lets a modifier such as `null_rate` or `omit_rate` apply to the whole mapping.
