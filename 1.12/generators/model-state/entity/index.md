# entity

A payload field that names the entity the record belongs to.

## Example

`order_key` is the key of the order, such as `orders-1`.

**YAML:**

```yaml
# Entity: the key of the entity.
# An entity `orders-N` starts every 60 seconds, and the run lasts 200 seconds, so three
# orders start.
#
# Run it with: desflow run examples/generators/entity.yaml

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
      order_key: {gen: entity}

run: {until: 200}
```

**Builder:**

```python
app.add_arrival("orders", "constant", value=60, spawn="order")
payload = Template({"order_key": {"gen": "entity"}}, name="tasks.order")

@app.task(name="order")
def order(task_id):
    """Gives one order."""
    return payload
```

This is the model without the lines round it. [`entity_builder.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/entity_builder.py) is the whole file.

**Low-level:**

```python
def orders():
    for number in itertools.count(1):
        yield env.timeout(60)
        key = f"orders-{number}"
        env.publish_event(
            key, {"order_key": key}, task="order", instance=number - 1
        )

env.process(orders())
```

This is the model without the lines round it. [`entity_low_level.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/entity_low_level.py) is the whole file.

Three orders come, one a minute, and every form prints:

```text
[EVT] {'sim_ts': 60.0, 'timestamp': '...', 'key': 'orders-1', 'task': 'order', 'instance': 0, 'value': {'order_key': 'orders-1'}}
[EVT] {'sim_ts': 120.0, 'timestamp': '...', 'key': 'orders-2', 'task': 'order', 'instance': 1, 'value': {'order_key': 'orders-2'}}
[EVT] {'sim_ts': 180.0, 'timestamp': '...', 'key': 'orders-3', 'task': 'order', 'instance': 2, 'value': {'order_key': 'orders-3'}}
```

## Keys

`entity` has no key but `gen`. `null_rate`, `unique`, `omit_rate` and `omit_when` work on [every kind](https://jaehyeon.me/desflow/latest/generators/#keys-every-kind-accepts).

Exact rules

`entity`: the key of the entity the task runs for, such as `sensor-1`. It is given only inside a task, so an arrival's `attributes`, `vars` and `key` refuse it.
