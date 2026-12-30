# aggregate

A mean, sum, minimum, maximum or count over earlier records of another task.

For one record and not a summary of several, take [`lookup`](https://jaehyeon.me/desflow/latest/generators/related-records/lookup/index.md).

## Example

Three readings start at time 0. Each order publishes the mean of the last 3 levels.

**YAML:**

```yaml
# Aggregate: a mean, sum, minimum, maximum or count over the finished records of another
# task. Three readings start at time 0, and an order starts every 60 seconds. The run
# lasts 200 seconds, so three orders start.
#
# Run it with: desflow run examples/generators/aggregate.yaml

simulation:
  sim_id: Gen
  factor: 0
  random_seed: 42
  logical_start_time: 2026-01-01T00:00:00

egress:
  - {type: Console}

arrivals:
  readings: {initial: 3, dist: constant, value: 3600, spawn: reading}
  orders: {dist: constant, value: 60, spawn: order}

tasks:
  reading:
    payload:
      level: {gen: integer, bounds: [10, 20]}
  order:
    payload:
      average: {gen: aggregate, task: reading, path: level, last: 3, function: mean}

run: {until: 200}
```

**Builder:**

```python
app.add_arrival("readings", "constant", value=3600, spawn="reading", initial=3)
app.add_arrival("orders", "constant", value=60, spawn="order")
reading_payload = Template(
    {"level": {"gen": "integer", "bounds": [10, 20]}}, name="tasks.reading"
)
order_payload = Template(
    {
        "average": {
            "gen": "aggregate",
            "task": "reading",
            "path": "level",
            "last": 3,
            "function": "mean",
        }
    },
    name="tasks.order",
)

@app.task(name="reading", history=1_000_000)
def reading(task_id):
    """Gives one reading."""
    return reading_payload

@app.task(name="order")
def order(task_id):
    """Gives one order."""
    return order_payload
```

This is the model without the lines round it. [`aggregate_builder.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/aggregate_builder.py) is the whole file.

**Low-level:**

```python
sampler = Sampler(seed=42)
level = sampler.generator("tasks.reading.payload.level")
levels: list = []  # the level of each reading so far, oldest first

def reading_arrivals():
    yield env.timeout(0)
    for number in range(1, 4):
        levels.append(int(level.integers(10, 20 + 1)))
        env.publish_event(
            f"readings-{number}",
            {"level": levels[-1]},
            task="reading",
            instance=number - 1,
        )

def orders():
    for number in itertools.count(1):
        yield env.timeout(60)
        last = levels[-3:]
        env.publish_event(
            f"orders-{number}",
            {"average": sum(last) / len(last)},
            task="order",
            instance=number - 1,
        )

env.process(reading_arrivals())
env.process(orders())
```

This is the model without the lines round it. [`aggregate_low_level.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/aggregate_low_level.py) is the whole file.

Three orders come, one a minute, and every form prints:

```text
[EVT] {'sim_ts': 0.0, 'timestamp': '...', 'key': 'readings-1', 'task': 'reading', 'instance': 0, 'value': {'level': 15}}
[EVT] {'sim_ts': 0.0, 'timestamp': '...', 'key': 'readings-2', 'task': 'reading', 'instance': 1, 'value': {'level': 18}}
[EVT] {'sim_ts': 0.0, 'timestamp': '...', 'key': 'readings-3', 'task': 'reading', 'instance': 2, 'value': {'level': 13}}
[EVT] {'sim_ts': 60.0, 'timestamp': '...', 'key': 'orders-1', 'task': 'order', 'instance': 0, 'value': {'average': 15.333333333333334}}
[EVT] {'sim_ts': 120.0, 'timestamp': '...', 'key': 'orders-2', 'task': 'order', 'instance': 1, 'value': {'average': 15.333333333333334}}
[EVT] {'sim_ts': 180.0, 'timestamp': '...', 'key': 'orders-3', 'task': 'order', 'instance': 2, 'value': {'average': 15.333333333333334}}
```

## Keys

| Key        | What it does                                                                                                                                         | Type                                         | Default  |
| ---------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------- | -------- |
| `task`     | the task whose records to look at; its key `history` says how many it keeps, 1,000,000 by default                                                    | text                                         | required |
| `path`     | the number to read in each record; `count` needs none                                                                                                | text                                         | none     |
| `last`     | how many of the newest records to use                                                                                                                | integer                                      | required |
| `function` | what to work out                                                                                                                                     | `mean` or `sum` or `min` or `max` or `count` | required |
| `where`    | an [expression](https://jaehyeon.me/desflow/latest/build-a-model/ways-to-write-it/expressions/index.md) that picks records, such as `lead_days == 3` | text                                         | none     |

`null_rate`, `unique`, `omit_rate` and `omit_when` work on [every kind](https://jaehyeon.me/desflow/latest/generators/#keys-every-kind-accepts).

Exact rules

`aggregate`: `mean`, `sum`, `min`, `max` or `count` over the last `last` rows of the task `task` that `where` keeps. `where` is an expression over the row's own fields, such as `lead_days == 3 and precipitation > 0`; without it every row counts. `count` counts rows and takes no `path`; the others read the number at `path`. A reading looks back through the rows the task keeps (its `history`) until `last` rows are kept, and takes the rows there are when `where` keeps fewer.
