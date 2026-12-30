# boolean

A flag that is true for a share of the orders, such as a gift.

## Example

`gift` is true for about half of the orders.

**YAML:**

```yaml
# Boolean: true or false, with a chance of true.
# A task `order` starts every 60 seconds, and the run lasts 200 seconds, so three orders
# start.
#
# Run it with: desflow run examples/generators/boolean.yaml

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
      gift: {gen: boolean, p: 0.5}

run: {until: 200}
```

**Builder:**

```python
app.add_arrival("orders", "constant", value=60, spawn="order")
payload = Template(
    {"gift": {"gen": "boolean", "p": 0.5}},
    name="tasks.order",
)

@app.task(name="order")
def order(task_id):
    """Gives one order."""
    return payload
```

This is the model without the lines round it. [`boolean_builder.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/boolean_builder.py) is the whole file.

**Low-level:**

```python
sampler = Sampler(seed=42)
gift = sampler.generator("tasks.order.payload.gift")

def make(number):
    """Draws the payload of order `number`."""
    return {"gift": bool(gift.random() < 0.5)}

def orders():
    for number in itertools.count(1):
        yield env.timeout(60)
        env.publish_event(
            f"orders-{number}", make(number), task="order", instance=number - 1
        )

env.process(orders())
```

This is the model without the lines round it. [`boolean_low_level.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/boolean_low_level.py) is the whole file.

Three orders come, one a minute, and every form prints:

```text
[EVT] {'sim_ts': 60.0, 'timestamp': '...', 'key': 'orders-1', 'task': 'order', 'instance': 0, 'value': {'gift': False}}
[EVT] {'sim_ts': 120.0, 'timestamp': '...', 'key': 'orders-2', 'task': 'order', 'instance': 1, 'value': {'gift': True}}
[EVT] {'sim_ts': 180.0, 'timestamp': '...', 'key': 'orders-3', 'task': 'order', 'instance': 2, 'value': {'gift': False}}
```

## Keys

| Key | What it does                    | Type  | Default |
| --- | ------------------------------- | ----- | ------- |
| `p` | the chance of true, from 0 to 1 | Value | `0.5`   |

A `Value` is a constant or [another generator](https://jaehyeon.me/desflow/latest/generators/#what-a-generator-is). `null_rate`, `unique`, `omit_rate` and `omit_when` work on [every kind](https://jaehyeon.me/desflow/latest/generators/#keys-every-kind-accepts).

Exact rules

`boolean`: true with probability `p` (0.5 when not given).
