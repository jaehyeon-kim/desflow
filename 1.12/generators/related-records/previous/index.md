# previous

A value from the last finished record of the same task, such as the previous reading.

For a record of another task, take [`lookup`](https://jaehyeon.me/desflow/latest/generators/related-records/lookup/index.md).

## Example

`before` is the `reading` of the order before, and 0 for the first order.

**YAML:**

```yaml
# Previous: a value from the last finished record of the same task.
# An order starts every 60 seconds, and the run lasts 200 seconds, so three orders
# start.
#
# Run it with: desflow run examples/generators/previous.yaml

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
      reading: {gen: integer, bounds: [10, 20]}
      before: {gen: previous, path: reading, default: 0}

run: {until: 200}
```

**Builder:**

```python
app.add_arrival("orders", "constant", value=60, spawn="order")
payload = Template(
    {
        "reading": {"gen": "integer", "bounds": [10, 20]},
        "before": {"gen": "previous", "path": "reading", "default": 0},
    },
    name="tasks.order",
)

@app.task(name="order")
def order(task_id):
    """Gives one order."""
    return payload
```

This is the model without the lines round it. [`previous_builder.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/previous_builder.py) is the whole file.

**Low-level:**

```python
sampler = Sampler(seed=42)
reading = sampler.generator("tasks.order.payload.reading")

def orders():
    before = 0  # the default, until there is a finished record
    for number in itertools.count(1):
        yield env.timeout(60)
        payload = {"reading": int(reading.integers(10, 20 + 1)), "before": before}
        before = payload["reading"]
        env.publish_event(
            f"orders-{number}", payload, task="order", instance=number - 1
        )

env.process(orders())
```

This is the model without the lines round it. [`previous_low_level.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/previous_low_level.py) is the whole file.

Three orders come, one a minute, and every form prints:

```text
[EVT] {'sim_ts': 60.0, 'timestamp': '...', 'key': 'orders-1', 'task': 'order', 'instance': 0, 'value': {'reading': 14, 'before': 0}}
[EVT] {'sim_ts': 120.0, 'timestamp': '...', 'key': 'orders-2', 'task': 'order', 'instance': 1, 'value': {'reading': 17, 'before': 14}}
[EVT] {'sim_ts': 180.0, 'timestamp': '...', 'key': 'orders-3', 'task': 'order', 'instance': 2, 'value': {'reading': 10, 'before': 17}}
```

## Keys

| Key       | What it does                                                             | Type  | Default |
| --------- | ------------------------------------------------------------------------ | ----- | ------- |
| `path`    | a part of it, such as `address.city` or `lines.0`; without it, all of it | text  | none    |
| `default` | the value for the first record, which has none before it                 | Value | none    |

A `Value` is a constant or [another generator](https://jaehyeon.me/desflow/latest/generators/#what-a-generator-is). `null_rate`, `unique`, `omit_rate` and `omit_when` work on [every kind](https://jaehyeon.me/desflow/latest/generators/#keys-every-kind-accepts).

Exact rules

`previous`: the last finished payload of the same task for the same stream, or the part of it at `path`. The stream is the arrival, so all the entities it starts share one, except for an arrival with `count` or `keys`, where each entity has its own. `default` is evaluated only when the stream has no finished payload yet, and without one the first reading is null.
