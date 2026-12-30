# fake

Names, addresses and other realistic text, when invented values are enough.

## Example

`customer` is a made-up person's name.

**YAML:**

```yaml
# Fake: a made-up name from Faker.
# A task `order` starts every 60 seconds, and the run lasts 200 seconds, so three orders
# start.
#
# Run it with: desflow run examples/generators/fake.yaml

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
      customer: {gen: fake, method: name}

run: {until: 200}
```

**Builder:**

```python
app.add_arrival("orders", "constant", value=60, spawn="order")
payload = Template(
    {"customer": {"gen": "fake", "method": "name"}},
    name="tasks.order",
)

@app.task(name="order")
def order(task_id):
    """Gives one order."""
    return payload
```

This is the model without the lines round it. [`fake_builder.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/fake_builder.py) is the whole file.

**Low-level:**

```python
sampler = Sampler(seed=42)
customer = sampler.generator("tasks.order.payload.customer#fake")
faker = Faker("en_US")
faker.seed_instance(int(customer.integers(2**32)))

def make(number):
    """Draws the payload of order `number`."""
    return {"customer": faker.name()}

def orders():
    for number in itertools.count(1):
        yield env.timeout(60)
        env.publish_event(
            f"orders-{number}", make(number), task="order", instance=number - 1
        )

env.process(orders())
```

This is the model without the lines round it. [`fake_low_level.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/fake_low_level.py) is the whole file.

Three orders come, one a minute, and every form prints:

```text
[EVT] {'sim_ts': 60.0, 'timestamp': '...', 'key': 'orders-1', 'task': 'order', 'instance': 0, 'value': {'customer': 'Amanda Rose'}}
[EVT] {'sim_ts': 120.0, 'timestamp': '...', 'key': 'orders-2', 'task': 'order', 'instance': 1, 'value': {'customer': 'Noah Boone'}}
[EVT] {'sim_ts': 180.0, 'timestamp': '...', 'key': 'orders-3', 'task': 'order', 'instance': 2, 'value': {'customer': 'James Walker'}}
```

## Keys

| Key      | What it does                                                         | Type                      | Default   |
| -------- | -------------------------------------------------------------------- | ------------------------- | --------- |
| `method` | what to invent: `name`, `email`, `city` or any other method of Faker | text                      | required  |
| `args`   | values for the method, by position                                   | list of Value             |           |
| `kwargs` | values for the method, by name                                       | mapping of names to Value |           |
| `locale` | the language and country, such as `de_DE`                            | text                      | `"en_US"` |

A `Value` is a constant or [another generator](https://jaehyeon.me/desflow/latest/generators/#what-a-generator-is). `null_rate`, `unique`, `omit_rate` and `omit_when` work on [every kind](https://jaehyeon.me/desflow/latest/generators/#keys-every-kind-accepts).

Exact rules

`fake`: a value from the Faker library. `method` names any method of Faker's providers, such as `name`, `email`, `isbn13` or `credit_card_number`, and `args` and `kwargs` are passed to it. `locale` picks the language and country, `en_US` by default. It needs the `fake` extra.

Each `fake` generator has a Faker of its own, seeded from the run's seed and its place in the file, so the same seed gives the same values and adding a field changes no other. With no seed, the values change on every run. A date, a time or a decimal result is written as text or a float.
