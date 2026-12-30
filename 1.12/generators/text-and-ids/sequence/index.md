# sequence

An order number or a label that counts up.

## Example

`order_id` counts up from 1000 and is written as `ord-1000`, `ord-1001` and so on.

**YAML:**

```yaml
# Sequence: the next number of a counter, as text.
# A task `order` starts every 60 seconds, and the run lasts 200 seconds, so three orders
# start.
#
# Run it with: desflow run examples/generators/sequence.yaml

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
      order_id: {gen: sequence, start: 1000, format: "ord-{}"}

run: {until: 200}
```

**Builder:**

```python
app.add_arrival("orders", "constant", value=60, spawn="order")
payload = Template(
    {"order_id": {"gen": "sequence", "start": 1000, "format": "ord-{}"}},
    name="tasks.order",
)

@app.task(name="order")
def order(task_id):
    """Gives one order."""
    return payload
```

This is the model without the lines round it. [`sequence_builder.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/sequence_builder.py) is the whole file.

**Low-level:**

```python
def make(number):
    """Draws the payload of order `number`."""
    return {"order_id": f"ord-{1000 + (number - 1)}"}

def orders():
    for number in itertools.count(1):
        yield env.timeout(60)
        env.publish_event(
            f"orders-{number}", make(number), task="order", instance=number - 1
        )

env.process(orders())
```

This is the model without the lines round it. [`sequence_low_level.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/sequence_low_level.py) is the whole file.

Three orders come, one a minute, and every form prints:

```text
[EVT] {'sim_ts': 60.0, 'timestamp': '...', 'key': 'orders-1', 'task': 'order', 'instance': 0, 'value': {'order_id': 'ord-1000'}}
[EVT] {'sim_ts': 120.0, 'timestamp': '...', 'key': 'orders-2', 'task': 'order', 'instance': 1, 'value': {'order_id': 'ord-1001'}}
[EVT] {'sim_ts': 180.0, 'timestamp': '...', 'key': 'orders-3', 'task': 'order', 'instance': 2, 'value': {'order_id': 'ord-1002'}}
```

`step` counts in larger steps, and `loop_after` starts the count again after so many numbers:

```yaml
number: {gen: sequence, start: 1000, step: 5, loop_after: 1000, format: "ord-{}"}
```

## Keys

| Key          | What it does                               | Type    | Default |
| ------------ | ------------------------------------------ | ------- | ------- |
| `start`      | the first number                           | integer | `0`     |
| `step`       | how much to add each time                  | integer | `1`     |
| `loop_after` | start again after so many numbers          | integer | none    |
| `format`     | text around the number, such as `"ord-{}"` | text    | none    |

`null_rate`, `unique`, `omit_rate` and `omit_when` work on [every kind](https://jaehyeon.me/desflow/latest/generators/#keys-every-kind-accepts).

Exact rules

`sequence`: the next integer of a counter, `start` plus `step` times the count of calls so far, restarting after `loop_after` calls. With `format`, the text `format.format(n)`, such as `"sensor-{}"`. There is one counter for the run, shared by every entity, so ids stay unique.
