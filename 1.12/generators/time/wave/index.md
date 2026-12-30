# wave

A value that follows the time of day or another cycle, such as demand or temperature.

## Example

`demand` starts at 100 and changes by up to 20 either way in a cycle of 4 minutes, so it is highest at 60 seconds and lowest at 180 seconds.

**YAML:**

```yaml
# Wave: a value that rises and falls with the simulation clock.
# A task `order` starts every 60 seconds, and the run lasts 200 seconds, so three orders
# start.
#
# Run it with: desflow run examples/generators/wave.yaml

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
      demand: {gen: wave, base: 100, amplitude: 20, period: 4 minutes, decimals: 1}

run: {until: 200}
```

**Builder:**

```python
app.add_arrival("orders", "constant", value=60, spawn="order")
payload = Template(
    {
        "demand": {
            "gen": "wave",
            "base": 100,
            "amplitude": 20,
            "period": "4 minutes",
            "decimals": 1,
        }
    },
    name="tasks.order",
)

@app.task(name="order")
def order(task_id):
    """Gives one order."""
    return payload
```

This is the model without the lines round it. [`wave_builder.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/wave_builder.py) is the whole file.

**Low-level:**

```python
period = 4 * 60

def make(number):
    """Gives the payload of order `number`."""
    turn = math.sin(2 * math.pi * env.now / period)
    return {"demand": round(100 + 20 * turn, 1)}

def orders():
    for number in itertools.count(1):
        yield env.timeout(60)
        env.publish_event(
            f"orders-{number}", make(number), task="order", instance=number - 1
        )

env.process(orders())
```

This is the model without the lines round it. [`wave_low_level.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/wave_low_level.py) is the whole file.

Three orders come, one a minute, and every form prints:

```text
[EVT] {'sim_ts': 60.0, 'timestamp': '...', 'key': 'orders-1', 'task': 'order', 'instance': 0, 'value': {'demand': 120.0}}
[EVT] {'sim_ts': 120.0, 'timestamp': '...', 'key': 'orders-2', 'task': 'order', 'instance': 1, 'value': {'demand': 100.0}}
[EVT] {'sim_ts': 180.0, 'timestamp': '...', 'key': 'orders-3', 'task': 'order', 'instance': 2, 'value': {'demand': 80.0}}
```

## Keys

| Key         | What it does                              | Type    | Default  |
| ----------- | ----------------------------------------- | ------- | -------- |
| `base`      | the middle, and the value at time 0       | Value   | required |
| `amplitude` | how far it goes up and down from there    | Value   | required |
| `period`    | how long one cycle takes, such as `1 day` | Value   | required |
| `decimals`  | how many decimals to keep                 | integer | none     |

A `Value` is a constant or [another generator](https://jaehyeon.me/desflow/latest/generators/#what-a-generator-is). `null_rate`, `unique`, `omit_rate` and `omit_when` work on [every kind](https://jaehyeon.me/desflow/latest/generators/#keys-every-kind-accepts).

Exact rules

`wave`: a value that rises and falls with the simulation clock, such as a daily demand: `base + amplitude * sin(2 * pi * t / period)`. It is `base` at time 0, highest after a quarter of the `period` and lowest after three quarters. `period` is seconds or a duration such as `1 day`.
