# var

A value drawn once for the task and used in several places.

For a value that later tasks need too, give the order an attribute and read it with [`attr`](https://jaehyeon.me/desflow/latest/generators/model-state/attr/index.md).

## Example

`quantity` is drawn once for each order, so `first` and `second` are equal.

**YAML:**

```yaml
# Var: a var of the task, the same everywhere in one event.
# A task `order` starts every 60 seconds, and the run lasts 200 seconds, so three orders
# start.
#
# Run it with: desflow run examples/generators/var.yaml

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
      quantity: {gen: integer, bounds: [1, 6]}
    payload:
      first: {gen: var, name: quantity}
      second: {gen: var, name: quantity}

run: {until: 200}
```

**Builder:**

```python
app.add_arrival("orders", "constant", value=60, spawn="order")
payload = Template(
    {
        "first": {"gen": "var", "name": "quantity"},
        "second": {"gen": "var", "name": "quantity"},
    },
    vars={"quantity": {"gen": "integer", "bounds": [1, 6]}},
    name="tasks.order",
)

@app.task(name="order")
def order(task_id):
    """Gives one order."""
    return payload
```

This is the model without the lines round it. [`var_builder.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/var_builder.py) is the whole file.

**Low-level:**

```python
sampler = Sampler(seed=42)
quantity = sampler.generator("tasks.order.vars.quantity")

def make(number):
    """Draws the payload of order `number`."""
    count = int(quantity.integers(1, 6 + 1))
    return {"first": count, "second": count}

def orders():
    for number in itertools.count(1):
        yield env.timeout(60)
        env.publish_event(
            f"orders-{number}", make(number), task="order", instance=number - 1
        )

env.process(orders())
```

This is the model without the lines round it. [`var_low_level.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/var_low_level.py) is the whole file.

Three orders come, one a minute, and every form prints:

```text
[EVT] {'sim_ts': 60.0, 'timestamp': '...', 'key': 'orders-1', 'task': 'order', 'instance': 0, 'value': {'first': 4, 'second': 4}}
[EVT] {'sim_ts': 120.0, 'timestamp': '...', 'key': 'orders-2', 'task': 'order', 'instance': 1, 'value': {'first': 4, 'second': 4}}
[EVT] {'sim_ts': 180.0, 'timestamp': '...', 'key': 'orders-3', 'task': 'order', 'instance': 2, 'value': {'first': 4, 'second': 4}}
```

## Keys

| Key    | What it does                                                             | Type | Default  |
| ------ | ------------------------------------------------------------------------ | ---- | -------- |
| `name` | the name of the var                                                      | text | required |
| `path` | a part of it, such as `address.city` or `lines.0`; without it, all of it | text | none     |

`null_rate`, `unique`, `omit_rate` and `omit_when` work on [every kind](https://jaehyeon.me/desflow/latest/generators/#keys-every-kind-accepts).

Exact rules

`var`: a var of the task, or the part of it at `path` (dotted; an integer part indexes a list). Every reference to a var in one event gives the same value.
