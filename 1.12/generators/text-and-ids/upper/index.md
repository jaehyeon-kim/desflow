# upper

Text that must be in upper case, whatever case it was drawn in, such as a country code.

## Example

`code` is a code from a list, written in upper case.

**YAML:**

```yaml
# Upper: the upper case of a text.
# A task `order` starts every 60 seconds, and the run lasts 200 seconds, so three orders
# start.
#
# Run it with: desflow run examples/generators/upper.yaml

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
      code:
        gen: upper
        value: {gen: one_of, choices: [ab-1, cd-2]}

run: {until: 200}
```

**Builder:**

```python
app.add_arrival("orders", "constant", value=60, spawn="order")
payload = Template(
    {
        "code": {
            "gen": "upper",
            "value": {"gen": "one_of", "choices": ["ab-1", "cd-2"]},
        }
    },
    name="tasks.order",
)

@app.task(name="order")
def order(task_id):
    """Gives one order."""
    return payload
```

This is the model without the lines round it. [`upper_builder.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/upper_builder.py) is the whole file.

**Low-level:**

```python
sampler = Sampler(seed=42)
code = sampler.generator("tasks.order.payload.code.value")
codes = ["ab-1", "cd-2"]

def make(number):
    """Draws the payload of order `number`."""
    return {"code": codes[int(code.integers(len(codes)))].upper()}

def orders():
    for number in itertools.count(1):
        yield env.timeout(60)
        env.publish_event(
            f"orders-{number}", make(number), task="order", instance=number - 1
        )

env.process(orders())
```

This is the model without the lines round it. [`upper_low_level.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/upper_low_level.py) is the whole file.

Three orders come, one a minute, and every form prints:

```text
[EVT] {'sim_ts': 60.0, 'timestamp': '...', 'key': 'orders-1', 'task': 'order', 'instance': 0, 'value': {'code': 'AB-1'}}
[EVT] {'sim_ts': 120.0, 'timestamp': '...', 'key': 'orders-2', 'task': 'order', 'instance': 1, 'value': {'code': 'CD-2'}}
[EVT] {'sim_ts': 180.0, 'timestamp': '...', 'key': 'orders-3', 'task': 'order', 'instance': 2, 'value': {'code': 'CD-2'}}
```

## Keys

| Key     | What it does       | Type  | Default  |
| ------- | ------------------ | ----- | -------- |
| `value` | the text to change | Value | required |

A `Value` is a constant or [another generator](https://jaehyeon.me/desflow/latest/generators/#what-a-generator-is). `null_rate`, `unique`, `omit_rate` and `omit_when` work on [every kind](https://jaehyeon.me/desflow/latest/generators/#keys-every-kind-accepts).

Exact rules

`upper`: the text of `value` in upper case.
