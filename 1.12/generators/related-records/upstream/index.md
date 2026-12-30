# upstream

A value from the record of the task that routed to this one.

For any other record of a task, take [`lookup`](https://jaehyeon.me/desflow/latest/generators/related-records/lookup/index.md).

## Example

The task `order` routes to the task `invoice`, which publishes the amount of the order.

**YAML:**

```yaml
# Upstream: a value from the record of the task that routed here.
# An order starts every 60 seconds and routes to an invoice. The run lasts 200 seconds,
# so three orders start.
#
# Run it with: desflow run examples/generators/upstream.yaml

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
      amount: {gen: integer, bounds: [10, 20]}
    next: invoice
  invoice:
    payload:
      amount: {gen: upstream, path: amount}

run: {until: 200}
```

**Builder:**

```python
app.add_arrival("orders", "constant", value=60, spawn="order")
order_payload = Template(
    {"amount": {"gen": "integer", "bounds": [10, 20]}}, name="tasks.order"
)
invoice_payload = Template(
    {"amount": {"gen": "upstream", "path": "amount"}}, name="tasks.invoice"
)

@app.task(name="order", next="invoice")
def order(task_id):
    """Gives one order."""
    return order_payload

@app.task(name="invoice")
def invoice(task_id):
    """Gives the invoice of one order."""
    return invoice_payload
```

This is the model without the lines round it. [`upstream_builder.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/upstream_builder.py) is the whole file.

**Low-level:**

```python
sampler = Sampler(seed=42)
amount = sampler.generator("tasks.order.payload.amount")

def orders():
    for number in itertools.count(1):
        yield env.timeout(60)
        key, instance = f"orders-{number}", number - 1
        order = {"amount": int(amount.integers(10, 20 + 1))}
        env.publish_event(key, order, task="order", instance=instance)
        env.publish_event(
            key, {"amount": order["amount"]}, task="invoice", instance=instance
        )

env.process(orders())
```

This is the model without the lines round it. [`upstream_low_level.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/upstream_low_level.py) is the whole file.

Three orders come, one a minute, and every form prints:

```text
[EVT] {'sim_ts': 60.0, 'timestamp': '...', 'key': 'orders-1', 'task': 'order', 'instance': 0, 'value': {'amount': 18}}
[EVT] {'sim_ts': 60.0, 'timestamp': '...', 'key': 'orders-1', 'task': 'invoice', 'instance': 0, 'value': {'amount': 18}}
[EVT] {'sim_ts': 120.0, 'timestamp': '...', 'key': 'orders-2', 'task': 'order', 'instance': 1, 'value': {'amount': 15}}
[EVT] {'sim_ts': 120.0, 'timestamp': '...', 'key': 'orders-2', 'task': 'invoice', 'instance': 1, 'value': {'amount': 15}}
[EVT] {'sim_ts': 180.0, 'timestamp': '...', 'key': 'orders-3', 'task': 'order', 'instance': 2, 'value': {'amount': 12}}
[EVT] {'sim_ts': 180.0, 'timestamp': '...', 'key': 'orders-3', 'task': 'invoice', 'instance': 2, 'value': {'amount': 12}}
```

## Keys

| Key    | What it does                                                             | Type | Default |
| ------ | ------------------------------------------------------------------------ | ---- | ------- |
| `path` | a part of it, such as `address.city` or `lines.0`; without it, all of it | text | none    |

`null_rate`, `unique`, `omit_rate` and `omit_when` work on [every kind](https://jaehyeon.me/desflow/latest/generators/#keys-every-kind-accepts).

Exact rules

`upstream`: the finished payload of the task that routed to this one with `next`, or the part of it at `path`. A start by an arrival has no upstream, and a task that `on_fail` or `on_interrupt_next` reaches is handed a failure or an interrupted record, so a blueprint refuses `upstream` there.
