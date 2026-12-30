# now

A time field of a record, with an offset when it is dated before or after the clock.

To write the time in another form, take [`format_time`](https://jaehyeon.me/desflow/latest/generators/time/format-time/index.md).

## Example

`placed_at` is the time of the order, and `due_at` is one hour later.

**YAML:**

```yaml
# Now: the simulation time, with an offset.
# A task `order` starts every 60 seconds, and the run lasts 200 seconds, so three orders
# start.
#
# Run it with: desflow run examples/generators/now.yaml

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
      placed_at: {gen: now}
      due_at: {gen: now, offset: 1 hour}

run: {until: 200}
```

**Builder:**

```python
app.add_arrival("orders", "constant", value=60, spawn="order")
payload = Template(
    {"placed_at": {"gen": "now"}, "due_at": {"gen": "now", "offset": "1 hour"}},
    name="tasks.order",
)

@app.task(name="order")
def order(task_id):
    """Gives one order."""
    return payload
```

This is the model without the lines round it. [`now_builder.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/now_builder.py) is the whole file.

**Low-level:**

```python
def make(number):
    """Draws the payload of order `number`."""

    def iso(offset=0):
        """The simulation time plus `offset` seconds, as ISO text."""
        moment = START + timedelta(seconds=env.now + offset)
        return moment.isoformat(timespec="milliseconds")

    return {"placed_at": iso(), "due_at": iso(3600)}

def orders():
    for number in itertools.count(1):
        yield env.timeout(60)
        env.publish_event(
            f"orders-{number}", make(number), task="order", instance=number - 1
        )

env.process(orders())
```

This is the model without the lines round it. [`now_low_level.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/now_low_level.py) is the whole file.

Three orders come, one a minute, and every form prints:

```text
[EVT] {'sim_ts': 60.0, 'timestamp': '...', 'key': 'orders-1', 'task': 'order', 'instance': 0, 'value': {'placed_at': '2026-01-01T00:01:00.000+00:00', 'due_at': '2026-01-01T01:01:00.000+00:00'}}
[EVT] {'sim_ts': 120.0, 'timestamp': '...', 'key': 'orders-2', 'task': 'order', 'instance': 1, 'value': {'placed_at': '2026-01-01T00:02:00.000+00:00', 'due_at': '2026-01-01T01:02:00.000+00:00'}}
[EVT] {'sim_ts': 180.0, 'timestamp': '...', 'key': 'orders-3', 'task': 'order', 'instance': 2, 'value': {'placed_at': '2026-01-01T00:03:00.000+00:00', 'due_at': '2026-01-01T01:03:00.000+00:00'}}
```

## Keys

| Key      | What it does                                            | Type  | Default |
| -------- | ------------------------------------------------------- | ----- | ------- |
| `offset` | seconds or a duration to add, such as `1 h` or `-5 min` | Value | `0`     |

A `Value` is a constant or [another generator](https://jaehyeon.me/desflow/latest/generators/#what-a-generator-is). `null_rate`, `unique`, `omit_rate` and `omit_when` work on [every kind](https://jaehyeon.me/desflow/latest/generators/#keys-every-kind-accepts).

Exact rules

`now`: the logical time plus `offset` (seconds or a duration, signed), as the ISO text a record's `timestamp` uses. It reads the simulation clock, never the wall clock.
