# param

A live setting of the simulation, which a scenario step or an ingress update can change.

## Example

`tax_rate` is the variable `tax_rate` of the simulation `Gen`, read when each order is published.

**YAML:**

```yaml
# Param: the live value of a variable.
# An order starts every 60 seconds, and the run lasts 200 seconds, so three orders
# start.
#
# Run it with: desflow run examples/generators/param.yaml

simulation:
  sim_id: Gen
  factor: 0
  random_seed: 42
  logical_start_time: 2026-01-01T00:00:00

egress:
  - {type: Console}

variables: {tax_rate: 0.2}

arrivals:
  orders: {dist: constant, value: 60, spawn: order}

tasks:
  order:
    payload:
      tax_rate: {gen: param, path: Gen.variables.tax_rate}

run: {until: 200}
```

**Builder:**

```python
app.add_variable("tax_rate", 0.2)
app.add_arrival("orders", "constant", value=60, spawn="order")
payload = Template(
    {"tax_rate": {"gen": "param", "path": "Gen.variables.tax_rate"}},
    name="tasks.order",
)

@app.task(name="order")
def order(task_id):
    """Gives one order."""
    return payload
```

This is the model without the lines round it. [`param_builder.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/param_builder.py) is the whole file.

**Low-level:**

```python
env.registry.register_sim_parameter(
    SimParameter(sim_id="Gen", variables={"tax_rate": 0.2})
)

def orders():
    for number in itertools.count(1):
        yield env.timeout(60)
        rate = env.registry.get("Gen.variables.tax_rate").value
        env.publish_event(
            f"orders-{number}",
            {"tax_rate": rate},
            task="order",
            instance=number - 1,
        )

env.process(orders())
```

This is the model without the lines round it. [`param_low_level.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/param_low_level.py) is the whole file.

Three orders come, one a minute, and every form prints:

```text
[EVT] {'sim_ts': 60.0, 'timestamp': '...', 'key': 'orders-1', 'task': 'order', 'instance': 0, 'value': {'tax_rate': 0.2}}
[EVT] {'sim_ts': 120.0, 'timestamp': '...', 'key': 'orders-2', 'task': 'order', 'instance': 1, 'value': {'tax_rate': 0.2}}
[EVT] {'sim_ts': 180.0, 'timestamp': '...', 'key': 'orders-3', 'task': 'order', 'instance': 2, 'value': {'tax_rate': 0.2}}
```

## Keys

| Key     | What it does                                                                                                                                  | Type  | Default  |
| ------- | --------------------------------------------------------------------------------------------------------------------------------------------- | ----- | -------- |
| `path`  | the [path](https://jaehyeon.me/desflow/latest/run-live/change-values-live/#find-the-path) of the setting, such as `Shop.variables.error_rate` | text  | required |
| `field` | one key of it, if the setting is a mapping                                                                                                    | Value | none     |

A `Value` is a constant or [another generator](https://jaehyeon.me/desflow/latest/generators/#what-a-generator-is). `null_rate`, `unique`, `omit_rate` and `omit_when` work on [every kind](https://jaehyeon.me/desflow/latest/generators/#keys-every-kind-accepts).

Exact rules

`param`: the live registry value at `path` (a full registry path, such as `Shop.variables.error_rate`) at the moment of the call, or the `field` key of a mapping value. A scenario step or an ingress update shows in the next call.
