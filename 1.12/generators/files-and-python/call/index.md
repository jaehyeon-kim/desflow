# call

A value that your own Python function computes.

Try [`expr`](https://jaehyeon.me/desflow/latest/generators/calculations/expr/index.md) first: it needs no Python file.

## Example

`total` is a price from 10 to 50 plus a tax of 10 per cent, added by `with_tax` in `call_helpers.py`.

**YAML:**

```yaml
# Call: what a Python function returns.
# An order starts every 60 seconds, and the run lasts 200 seconds, so three orders
# start. The function is in `call_helpers.py` in this folder.
#
# Run it with: desflow run examples/generators/call.yaml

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
      total:
        gen: call
        function: !python call_helpers.with_tax
        kwargs:
          price: {gen: integer, bounds: [10, 50]}

run: {until: 200}
```

**Builder:**

```python
app.add_arrival("orders", "constant", value=60, spawn="order")
payload = Template(
    {
        "total": {
            "gen": "call",
            "function": with_tax,
            "kwargs": {"price": {"gen": "integer", "bounds": [10, 50]}},
        }
    },
    name="tasks.order",
)

@app.task(name="order")
def order(task_id):
    """Gives one order."""
    return payload
```

This is the model without the lines round it. [`call_builder.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/call_builder.py) is the whole file.

**Low-level:**

```python
sampler = Sampler(seed=42)
price = sampler.generator("tasks.order.payload.total.kwargs.price")

def orders():
    for number in itertools.count(1):
        yield env.timeout(60)
        total = with_tax(None, int(price.integers(10, 50 + 1)))
        env.publish_event(
            f"orders-{number}", {"total": total}, task="order", instance=number - 1
        )

env.process(orders())
```

This is the model without the lines round it. [`call_low_level.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/call_low_level.py) is the whole file.

Three orders come, one a minute, and every form prints:

```text
[EVT] {'sim_ts': 60.0, 'timestamp': '...', 'key': 'orders-1', 'task': 'order', 'instance': 0, 'value': {'total': 41.8}}
[EVT] {'sim_ts': 120.0, 'timestamp': '...', 'key': 'orders-2', 'task': 'order', 'instance': 1, 'value': {'total': 26.4}}
[EVT] {'sim_ts': 180.0, 'timestamp': '...', 'key': 'orders-3', 'task': 'order', 'instance': 2, 'value': {'total': 53.9}}
```

## Keys

| Key        | What it does                                                           | Type                      | Default  |
| ---------- | ---------------------------------------------------------------------- | ------------------------- | -------- |
| `function` | your function, such as `!python shop.price`; it gets the context first | !python reference         | required |
| `kwargs`   | the values that it gets by name                                        | mapping of names to Value |          |

A `Value` is a constant or [another generator](https://jaehyeon.me/desflow/latest/generators/#what-a-generator-is). `null_rate`, `unique`, `omit_rate` and `omit_when` work on [every kind](https://jaehyeon.me/desflow/latest/generators/#keys-every-kind-accepts).

Exact rules

`call`: what a `!python` function returns, called as `function(context, **kwargs)` with the kwargs evaluated first.
