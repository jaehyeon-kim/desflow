# when

A value that changes with one condition, such as a discount for a large order.

For more than two results, take [`switch`](https://jaehyeon.me/desflow/latest/generators/conditions/switch/index.md).

## Example

`quantity` is a var, a whole number from 1 to 9. `size` is large when `quantity` is above 5, and small otherwise.

**YAML:**

```yaml
# When: one of two values, by a condition.
# A task `order` starts every 60 seconds, and the run lasts 200 seconds, so three orders
# start.
#
# Run it with: desflow run examples/generators/when.yaml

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
    vars:
      quantity: {gen: integer, bounds: [1, 9]}
    payload:
      quantity: {gen: var, name: quantity}
      size: {gen: when, condition: "quantity > 5", then: large, else: small}

run: {until: 200}
```

**Builder:**

```python
app.add_arrival("orders", "constant", value=60, spawn="order")
payload = Template(
    {
        "quantity": {"gen": "var", "name": "quantity"},
        "size": {
            "gen": "when",
            "condition": "quantity > 5",
            "then": "large",
            "else": "small",
        },
    },
    vars={"quantity": {"gen": "integer", "bounds": [1, 9]}},
    name="tasks.order",
)

@app.task(name="order")
def order(task_id):
    """Gives one order."""
    return payload
```

This is the model without the lines round it. [`when_builder.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/when_builder.py) is the whole file.

**Low-level:**

```python
sampler = Sampler(seed=42)
quantity = sampler.generator("tasks.order.vars.quantity")

def make(number):
    """Draws the payload of order `number`."""
    count = int(quantity.integers(1, 9 + 1))
    return {"quantity": count, "size": "large" if count > 5 else "small"}

def orders():
    for number in itertools.count(1):
        yield env.timeout(60)
        env.publish_event(
            f"orders-{number}", make(number), task="order", instance=number - 1
        )

env.process(orders())
```

This is the model without the lines round it. [`when_low_level.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/when_low_level.py) is the whole file.

Three orders come, one a minute, and every form prints:

```text
[EVT] {'sim_ts': 60.0, 'timestamp': '...', 'key': 'orders-1', 'task': 'order', 'instance': 0, 'value': {'quantity': 5, 'size': 'small'}}
[EVT] {'sim_ts': 120.0, 'timestamp': '...', 'key': 'orders-2', 'task': 'order', 'instance': 1, 'value': {'quantity': 6, 'size': 'large'}}
[EVT] {'sim_ts': 180.0, 'timestamp': '...', 'key': 'orders-3', 'task': 'order', 'instance': 2, 'value': {'quantity': 6, 'size': 'large'}}
```

## Keys

| Key         | What it does                                                                                                                    | Type  | Default  |
| ----------- | ------------------------------------------------------------------------------------------------------------------------------- | ----- | -------- |
| `condition` | an [expression](https://jaehyeon.me/desflow/latest/build-a-model/ways-to-write-it/expressions/index.md), such as `quantity > 5` | text  | required |
| `then`      | the value if it is true                                                                                                         | Value | required |
| `else`      | the value if it is not                                                                                                          | Value | none     |

A `Value` is a constant or [another generator](https://jaehyeon.me/desflow/latest/generators/#what-a-generator-is). `null_rate`, `unique`, `omit_rate` and `omit_when` work on [every kind](https://jaehyeon.me/desflow/latest/generators/#keys-every-kind-accepts).

Exact rules

`when`: `then` when the `condition` (an expression) holds, else `else`. Only the branch taken is evaluated.
