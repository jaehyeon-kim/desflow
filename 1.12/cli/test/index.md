# desflow test

Runs the tests that a file holds, and reports each statistic that differs. A test names a seed, an end time and the statistics that the run must give. It needs no service, because the model runs with no sinks and no ingress.

**YAML:**

The `shop.yaml` of [desflow check](https://jaehyeon.me/desflow/latest/cli/check/index.md) holds one test:

```bash
desflow test shop.yaml
desflow test shop.yaml --fix --var PACKERS=2
```

It prints `ok shop.yaml: two packers`.

**Builder:**

The tests of a builder file stand beside it, in a file named `tests.yaml`. This one is for the [`shop.py`](https://jaehyeon.me/desflow/latest/cli/#example-model):

```yaml
tests:
  # A Python file has no run.until, so each test names its end
  - name: two packers
    until: 10 min
    expect:
      tasks.pack.finished: 224
      tasks.pack.wait_mean: {value: 2.299, within: 0.001}
```

```bash
desflow test shop.py
```

It prints `ok tests.yaml: two packers`.

**Low-level:**

The same `tests.yaml` stands beside [`shop_low_level.py`](https://jaehyeon.me/desflow/latest/cli/#example-model):

```yaml
tests:
  # A Python file has no run.until, so each test names its end
  - name: two packers
    until: 10 min
    expect:
      tasks.pack.finished: 224
      tasks.pack.wait_mean: {value: 2.299, within: 0.001}
```

```bash
desflow test shop_low_level.py
```

It prints `ok tests.yaml: two packers`.

The command exits with 1 when a test fails.

`--fix` writes the measured statistics into the file, for a new test or after a change that you meant. Read what it wrote before you keep it.

[Test a Model](https://jaehyeon.me/desflow/latest/run-a-study/check-the-model/test-a-model/index.md) writes tests step by step.

## Help

```text
Usage: desflow test [OPTIONS] {FILE...}...

  Run the tests of each file in FILE... and report the statistics that differ.

  A test names a seed, an end time and the statistics its run must give, such as
  tasks.pack_order.finished. It runs the model once, unpaced, with no ingress
  and no egress, so a test contacts no service. A test states its measures at
  one seed in one version of desflow: a new release may draw its random numbers
  differently, so exact seeded values are not promised across versions. Run it
  with --fix after an upgrade or a deliberate change and read the changes. A
  Python file reads its tests from a tests.yaml in its folder.

  Prints ok for each passing test, and each difference of a failing one. Exits 1
  if any test fails.

Arguments:
  FILE... <list[Path]>  The simulations: YAML blueprints, or builder or low-
                        level Python files with a tests.yaml beside them.
                        [required]

Options:
  --fix             Write the statistics the runs gave into the expect values
                    that differ, and into a test with none, instead of reporting
                    differences. Read the changes before you keep them.
  --var NAME=VALUE  Fill ${NAME} in a blueprint and in the files it includes,
                    before the environment does. A Python file reads it with
                    os.environ. Repeat it for more.
  --help            Show this message and exit.

  Examples:

    # Check the tests in a blueprint

    $ desflow test shop.yaml

    # Write the statistics the runs gave into the expect values, then read them

    $ desflow test shop.yaml --fix
```

## Full Files

Full files

**YAML:**

Save it as `shop.yaml`.

```yaml
# A small shop for the commands of the Command Line page that need a file with a
# variable and a test. The packers come from PACKERS, 2 when it is not set.
# Run it with: desflow run shop.yaml --sample 5
simulation: {sim_id: Shop, factor: 0, random_seed: 42}

resources:
  packers: {current_cap: "${PACKERS:-2}", max_cap: 5}

services:
  packing: {dist: gamma, shape: 4, scale: 1 s}

arrivals:
  orders: {dist: exponential, rate: 0.4, spawn: pack}

tasks:
  pack:
    service: packing
    resource: packers
    payload: {event_type: order_packed}

stats: basic

run: {until: 10 min}

# desflow test runs the model once at the seed and compares these statistics
tests:
  - name: two packers
    expect:
      tasks.pack.finished: 224
      tasks.pack.wait_mean: {value: 2.299, within: 0.001}
```

**Builder:**

```python
"""The shop of the Command Line pages, builder API: two packers, 4 seconds an order."""

from desflow import ConsoleEgress, SimulationContext


def shop() -> SimulationContext:
    """A new shop: two packers, and an order every 2.5 seconds on average."""
    app = (
        SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        .add_resource("packers", current_cap=2, max_cap=4)
        # A mean of 4 seconds (shape times scale)
        .add_service("packing", dist="gamma", shape=4, scale=1)
        .add_arrival("orders", dist="exponential", rate=0.4, spawn="pack")
    )

    @app.task(service_id="packing", resource_id="packers")
    def pack(task_id):
        return {"event_type": "order_packed"}

    return app


# The desflow commands read this context
app = shop()

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="10 min")
```

```yaml
tests:
  # A Python file has no run.until, so each test names its end
  - name: two packers
    until: 10 min
    expect:
      tasks.pack.finished: 224
      tasks.pack.wait_mean: {value: 2.299, within: 0.001}
```

**Low-level:**

```python
"""The shop of the Command Line pages, low-level API: two packers, 4 seconds an order."""

import itertools

from desflow import (
    CapacityConfig,
    ConsoleEgress,
    DistributionConfig,
    DynamicResource,
    SimParameter,
    SimulationContext,
)

PARAMS = SimParameter(
    sim_id="Shop",
    arrival={"orders": DistributionConfig(dist="exponential", rate=0.4)},
    # A mean of 4 seconds (shape times scale)
    service={"packing": DistributionConfig(dist="gamma", shape=4, scale=1)},
    resources={"packers": CapacityConfig(current_cap=2, max_cap=4)},
)
SERVICE = "Shop.service.packing"


def pack(env, sampler, packers, task_id):
    """One order. It publishes its records and reports each step to the statistics."""

    def publish(value):
        env.publish_event(f"orders-{task_id + 1}", value, task="pack", instance=task_id)

    step = {"path_id": SERVICE, "sim_id": "Shop", "service": "packing"}
    publish({**step, "status": "queued"})
    env.stats.flow_started("orders")
    env.stats.task_queued("pack", task_id)
    with packers.request() as request:
        yield request
        publish({**step, "status": "started"})
        env.stats.task_started("pack", task_id)
        yield env.timeout(sampler.sample(env.registry.get_config(SERVICE)))
        publish({"event_type": "order_packed"})
        env.stats.task_finished("pack", task_id)
    env.stats.flow_finished("orders")


def orders(env, sampler, packers):
    gap = env.registry.get_config("Shop.arrival.orders")
    for task_id in itertools.count():
        yield env.timeout(sampler.sample(gap))
        env.process(pack(env, sampler, packers, task_id))


def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its arrivals."""
    env.registry.register_sim_parameter(PARAMS)
    packers = DynamicResource(env, "Shop", "packers")
    return [env.process(orders(env, sampler, packers))]


def shop() -> SimulationContext:
    """A new shop, for the commands and for functions such as replicate."""
    app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
    return app.add_low_level(model)


# The desflow commands read this context
app = shop()

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="10 min")
```

```yaml
tests:
  # A Python file has no run.until, so each test names its end
  - name: two packers
    until: 10 min
    expect:
      tasks.pack.finished: 224
      tasks.pack.wait_mean: {value: 2.299, within: 0.001}
```
