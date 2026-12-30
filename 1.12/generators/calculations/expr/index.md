# expr

Any value that you can write as a formula: arithmetic, rounding, a choice with `if` and `else`, text or a list.

For one step, such as a price times a quantity, [`multiply`](https://jaehyeon.me/desflow/latest/generators/calculations/multiply/index.md) and its neighbours are enough, and they take a generator directly. For a choice between a few values, [`when`](https://jaehyeon.me/desflow/latest/generators/conditions/when/index.md) and [`switch`](https://jaehyeon.me/desflow/latest/generators/conditions/switch/index.md) are easier to read.

## Example

`total` is the var `quantity` times a `price` of 2.5, rounded to 2 decimals.

**YAML:**

```yaml
# Expr: the value of an expression over the task's vars.
# A task `order` starts every 60 seconds, and the run lasts 200 seconds, so three orders
# start.
#
# Run it with: desflow run examples/generators/expr.yaml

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
      total:
        gen: expr
        expr: "quantity * price"
        names: {price: 2.5}
        decimals: 2

run: {until: 200}
```

**Builder:**

```python
app.add_arrival("orders", "constant", value=60, spawn="order")
payload = Template(
    {
        "quantity": {"gen": "var", "name": "quantity"},
        "total": {
            "gen": "expr",
            "expr": "quantity * price",
            "names": {"price": 2.5},
            "decimals": 2,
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

This is the model without the lines round it. [`expr_builder.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/expr_builder.py) is the whole file.

**Low-level:**

```python
sampler = Sampler(seed=42)
quantity = sampler.generator("tasks.order.vars.quantity")

def make(number):
    """Draws the payload of order `number`."""
    count = int(quantity.integers(1, 9 + 1))
    return {"quantity": count, "total": round(count * 2.5, 2)}

def orders():
    for number in itertools.count(1):
        yield env.timeout(60)
        env.publish_event(
            f"orders-{number}", make(number), task="order", instance=number - 1
        )

env.process(orders())
```

This is the model without the lines round it. [`expr_low_level.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/expr_low_level.py) is the whole file.

Three orders come, one a minute, and every form prints:

```text
[EVT] {'sim_ts': 60.0, 'timestamp': '...', 'key': 'orders-1', 'task': 'order', 'instance': 0, 'value': {'quantity': 5, 'total': 12.5}}
[EVT] {'sim_ts': 120.0, 'timestamp': '...', 'key': 'orders-2', 'task': 'order', 'instance': 1, 'value': {'quantity': 6, 'total': 15.0}}
[EVT] {'sim_ts': 180.0, 'timestamp': '...', 'key': 'orders-3', 'task': 'order', 'instance': 2, 'value': {'quantity': 6, 'total': 15.0}}
```

## Keys

| Key        | What it does                                                                                                                                                | Type                      | Default  |
| ---------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------- | -------- |
| `expr`     | the [expression](https://jaehyeon.me/desflow/latest/build-a-model/ways-to-write-it/expressions/index.md), which knows the vars of the task and the time `t` | text                      | required |
| `names`    | more names for it, each with a value. A var that holds a row of a file gives one column with `{price: {gen: var, name: product, path: price}}`              | mapping of names to Value |          |
| `decimals` | how many decimals to keep                                                                                                                                   | integer                   | none     |

A `Value` is a constant or [another generator](https://jaehyeon.me/desflow/latest/generators/#what-a-generator-is). `null_rate`, `unique`, `omit_rate` and `omit_when` work on [every kind](https://jaehyeon.me/desflow/latest/generators/#keys-every-kind-accepts).

Exact rules

`expr`: the value of an expression, with the names of the language, the vars of the task and the entries of `names` (evaluated first) as bare names, `t` for the simulation time, and `pi` and `e` where no var or name hides them. It can give any type; a number is rounded to `decimals`.
