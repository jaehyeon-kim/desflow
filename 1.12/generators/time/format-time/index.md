# format_time

A time in the form another system expects, such as epoch milliseconds or a local time zone.

## Example

`day` is the time of the order as year, month, day, hour and minute. `epoch_s` is the same time as seconds since 1 January 1970.

**YAML:**

```yaml
# Format Time: the simulation time in a chosen format.
# A task `order` starts every 60 seconds, and the run lasts 200 seconds, so three orders
# start.
#
# Run it with: desflow run examples/generators/format_time.yaml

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
      day: {gen: format_time, format: "%Y-%m-%d %H:%M"}
      epoch_s: {gen: format_time, format: epoch_s}

run: {until: 200}
```

**Builder:**

```python
app.add_arrival("orders", "constant", value=60, spawn="order")
payload = Template(
    {
        "day": {"gen": "format_time", "format": "%Y-%m-%d %H:%M"},
        "epoch_s": {"gen": "format_time", "format": "epoch_s"},
    },
    name="tasks.order",
)

@app.task(name="order")
def order(task_id):
    """Gives one order."""
    return payload
```

This is the model without the lines round it. [`format_time_builder.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/format_time_builder.py) is the whole file.

**Low-level:**

```python
def make(number):
    """Draws the payload of order `number`."""
    moment = START + timedelta(seconds=env.now)
    return {
        "day": moment.strftime("%Y-%m-%d %H:%M"),
        "epoch_s": int(moment.timestamp()),
    }

def orders():
    for number in itertools.count(1):
        yield env.timeout(60)
        env.publish_event(
            f"orders-{number}", make(number), task="order", instance=number - 1
        )

env.process(orders())
```

This is the model without the lines round it. [`format_time_low_level.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/format_time_low_level.py) is the whole file.

Three orders come, one a minute, and every form prints:

```text
[EVT] {'sim_ts': 60.0, 'timestamp': '...', 'key': 'orders-1', 'task': 'order', 'instance': 0, 'value': {'day': '2026-01-01 00:01', 'epoch_s': 1767225660}}
[EVT] {'sim_ts': 120.0, 'timestamp': '...', 'key': 'orders-2', 'task': 'order', 'instance': 1, 'value': {'day': '2026-01-01 00:02', 'epoch_s': 1767225720}}
[EVT] {'sim_ts': 180.0, 'timestamp': '...', 'key': 'orders-3', 'task': 'order', 'instance': 2, 'value': {'day': '2026-01-01 00:03', 'epoch_s': 1767225780}}
```

With `time` and `tz`, it writes another time, or the clock of another place:

```yaml
placed_at:
  gen: format_time
  time: {gen: now, offset: -1 h}
  format: "%H:%M"
  tz: Australia/Sydney
```

## Keys

| Key      | What it does                                                             | Type  | Default |
| -------- | ------------------------------------------------------------------------ | ----- | ------- |
| `time`   | the time to write; without it, now                                       | Value | none    |
| `format` | `iso`, `iso_utc`, `epoch_s`, `epoch_ms`, or a pattern such as `%Y-%m-%d` | text  | `"iso"` |
| `tz`     | a time zone, such as `Europe/Paris`; without it, the one of the run      | text  | none    |

A `Value` is a constant or [another generator](https://jaehyeon.me/desflow/latest/generators/#what-a-generator-is). `null_rate`, `unique`, `omit_rate` and `omit_when` work on [every kind](https://jaehyeon.me/desflow/latest/generators/#keys-every-kind-accepts).

Exact rules

`format_time`: a time as text or a number. `time` is the text `{gen: now}` gives, or seconds of simulation time (default: now). `format` is a `strftime` pattern, `iso`, `iso_utc` (milliseconds and a `Z`), `epoch_s` or `epoch_ms` (integers). `tz` is an IANA name and defaults to the run's time zone.
