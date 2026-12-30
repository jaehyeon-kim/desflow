# uuid

A unique identifier, such as an order id.

## Example

`order_id` is a version 4 UUID, and the same seed gives the same UUIDs.

**YAML:**

```yaml
# UUID: a version 4 UUID that repeats with the seed.
# A task `order` starts every 60 seconds, and the run lasts 200 seconds, so three orders
# start.
#
# Run it with: desflow run examples/generators/uuid.yaml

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
      order_id: {gen: uuid}

run: {until: 200}
```

**Builder:**

```python
app.add_arrival("orders", "constant", value=60, spawn="order")
payload = Template(
    {"order_id": {"gen": "uuid"}},
    name="tasks.order",
)

@app.task(name="order")
def order(task_id):
    """Gives one order."""
    return payload
```

This is the model without the lines round it. [`uuid_builder.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/uuid_builder.py) is the whole file.

**Low-level:**

```python
sampler = Sampler(seed=42)
order_id = sampler.generator("tasks.order.payload.order_id")

def make(number):
    """Draws the payload of order `number`."""
    return {"order_id": str(uuid.UUID(bytes=order_id.bytes(16), version=4))}

def orders():
    for number in itertools.count(1):
        yield env.timeout(60)
        env.publish_event(
            f"orders-{number}", make(number), task="order", instance=number - 1
        )

env.process(orders())
```

This is the model without the lines round it. [`uuid_low_level.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/uuid_low_level.py) is the whole file.

Three orders come, one a minute, and every form prints:

```text
[EVT] {'sim_ts': 60.0, 'timestamp': '...', 'key': 'orders-1', 'task': 'order', 'instance': 0, 'value': {'order_id': 'e770f19e-f419-4749-9cf9-9551739f102d'}}
[EVT] {'sim_ts': 120.0, 'timestamp': '...', 'key': 'orders-2', 'task': 'order', 'instance': 1, 'value': {'order_id': 'a3b69289-469e-4be2-b8ec-41e32b1d0fed'}}
[EVT] {'sim_ts': 180.0, 'timestamp': '...', 'key': 'orders-3', 'task': 'order', 'instance': 2, 'value': {'order_id': '97215c05-1e3e-4ff7-b54a-b0380a902655'}}
```

Version 7 starts with the time, so the ids sort by age:

```yaml
reference: {gen: uuid, version: 7}
```

## Keys

| Key       | What it does                                            | Type       | Default |
| --------- | ------------------------------------------------------- | ---------- | ------- |
| `version` | 4 is random; 7 starts with the time, so ids sort by age | `4` or `7` | `4`     |

`null_rate`, `unique`, `omit_rate` and `omit_when` work on [every kind](https://jaehyeon.me/desflow/latest/generators/#keys-every-kind-accepts).

Exact rules

`uuid`: a version 4 UUID from the generator's random sequence, so it repeats with the seed, or a version 7 UUID whose 48-bit millisecond field comes from the logical time.
