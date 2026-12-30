# sample

A duration or a size whose shape you know, such as exponential gaps, or one that follows the live distribution of a service.

## Example

`wait_s` is a draw from an exponential distribution with a rate of 0.5, so its mean is 2 seconds, rounded to 2 decimals. `distance_km` is a draw from a normal distribution that `clip` keeps between 1 and 30.

**YAML:**

```yaml
# Sample: a draw from a distribution family.
# A task `order` starts every 60 seconds, and the run lasts 200 seconds, so three orders
# start.
#
# Run it with: desflow run examples/generators/sample.yaml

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
      wait_s: {gen: sample, dist: exponential, rate: 0.5, decimals: 2}
      distance_km:
        gen: sample
        dist: normal
        mean: 12
        std: 15
        clip: [1, 30]
        decimals: 1

run: {until: 200}
```

**Builder:**

```python
app.add_arrival("orders", "constant", value=60, spawn="order")
payload = Template(
    {
        "wait_s": {
            "gen": "sample",
            "dist": "exponential",
            "rate": 0.5,
            "decimals": 2,
        },
        "distance_km": {
            "gen": "sample",
            "dist": "normal",
            "mean": 12,
            "std": 15,
            "clip": [1, 30],
            "decimals": 1,
        },
    },
    name="tasks.order",
)

@app.task(name="order")
def order(task_id):
    """Gives one order."""
    return payload
```

This is the model without the lines round it. [`sample_builder.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/sample_builder.py) is the whole file.

**Low-level:**

```python
sampler = Sampler(seed=42)
wait = sampler.generator("tasks.order.payload.wait_s")
distance = sampler.generator("tasks.order.payload.distance_km")

def make(number):
    """Draws the payload of order `number`."""
    return {
        "wait_s": round(float(wait.exponential(1 / 0.5)), 2),
        "distance_km": round(min(max(float(distance.normal(12, 15)), 1), 30), 1),
    }

def orders():
    for number in itertools.count(1):
        yield env.timeout(60)
        env.publish_event(
            f"orders-{number}", make(number), task="order", instance=number - 1
        )

env.process(orders())
```

This is the model without the lines round it. [`sample_low_level.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/sample_low_level.py) is the whole file.

Three orders come, one a minute, and every form prints:

```text
[EVT] {'sim_ts': 60.0, 'timestamp': '...', 'key': 'orders-1', 'task': 'order', 'instance': 0, 'value': {'wait_s': 0.37, 'distance_km': 12.8}}
[EVT] {'sim_ts': 120.0, 'timestamp': '...', 'key': 'orders-2', 'task': 'order', 'instance': 1, 'value': {'wait_s': 0.72, 'distance_km': 1}}
[EVT] {'sim_ts': 180.0, 'timestamp': '...', 'key': 'orders-3', 'task': 'order', 'instance': 2, 'value': {'wait_s': 2.37, 'distance_km': 1}}
```

With `service`, the value comes from a service of the model, here `packing`. `geometric` gives whole numbers, and `constant` always gives the same value:

```yaml
wait: {gen: sample, service: packing, decimals: 1}
retries: {gen: sample, dist: geometric, p: 0.5}
fixed: {gen: sample, dist: constant, value: 3}
```

## Keys

| Key        | What it does                                                      | Type                              | Default |
| ---------- | ----------------------------------------------------------------- | --------------------------------- | ------- |
| `dist`     | the name of a distribution, such as `exponential`                 | text                              | none    |
| `service`  | the name of a service, to draw from its distribution as it is now | text                              | none    |
| `rate`     | how many in a second, for `exponential`                           | Value                             | none    |
| `mean`     | the average                                                       | Value                             | none    |
| `std`      | the spread                                                        | Value                             | none    |
| `low`      | the lower end of the distribution                                 | Value                             | none    |
| `value`    | the number that `constant` always gives                           | Value                             | none    |
| `high`     | the upper end of the distribution                                 | Value                             | none    |
| `mode`     | the most likely value, for `triangular`                           | Value                             | none    |
| `shape`    | the form of the curve, such as for `gamma`                        | Value                             | none    |
| `scale`    | how far the curve is stretched, such as for `gamma`               | Value                             | none    |
| `p`        | the probability, for a distribution that takes one                | Value                             | none    |
| `values`   | the values to draw from, for `empirical`                          | list of integer or number or text | none    |
| `weights`  | how likely each of `values` is                                    | list of number                    | none    |
| `edges`    | the ends of the bins of a histogram                               | list of integer or number or text | none    |
| `counts`   | how many values fell into each bin                                | list of number                    | none    |
| `clip`     | `[low, high]`: a draw outside is moved to the nearer end          | list of Value                     | none    |
| `decimals` | how many decimals to keep                                         | integer                           | none    |

A `Value` is a constant or [another generator](https://jaehyeon.me/desflow/latest/generators/#what-a-generator-is). `null_rate`, `unique`, `omit_rate` and `omit_when` work on [every kind](https://jaehyeon.me/desflow/latest/generators/#keys-every-kind-accepts).

Exact rules

`sample`: one draw from a distribution family with its parameters, or from the live distribution of a service. An `exponential` takes `mean`, the average gap, in place of `rate`. `clip: [low, high]` bounds the draw: one below `low` becomes `low`, and one above `high` becomes `high`. The keys `low` and `high` are parameters of a distribution and bound nothing else.
