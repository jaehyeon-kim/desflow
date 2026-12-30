# desflow check

Builds each file without running it, and reports its mistakes: a YAML error, an unknown key, a missing name, an unset variable, or a connector whose extra is not installed. It first reports all wrong keys and values together. When these are right, it builds the model and stops at the first name that is missing, so correct that and check again. It contacts no broker or database.

This small shop has two packers:

**YAML:**

It takes the number of packers from a variable and holds one test. Save it as `shop.yaml`:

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

Its values are Python, so it needs no variables. Save it as `shop.py`:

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

**Low-level:**

The [low-level shop](https://jaehyeon.me/desflow/latest/cli/#example-model) of these pages, `shop_low_level.py`. `check` builds its parameters and resources, but its processes do not start.

Give it one file or several, in any form. `--var` sets a variable, and is repeated for more:

```bash
desflow check shop.yaml
desflow check shop.py
desflow check shop_low_level.py
desflow check shop.yaml experiment/yaml/experiment_shop.yaml --var PACKERS=3
```

It prints `ok shop.yaml (sim_id Shop)` for a valid file and every error of an invalid one. It exits with 1 when a file is invalid. `experiment_shop.yaml` also gets a warning, because nothing in it ends the run.

A Python file is imported, so the code at its top level runs. The same holds for a module that `!python` names in a blueprint.

To check the models before each commit, see [Test a Model](https://jaehyeon.me/desflow/latest/run-a-study/check-the-model/test-a-model/#run-the-tests-on-every-change).

## Help

```text
Usage: desflow check [OPTIONS] {FILE...}...

  Check that each simulation in FILE... builds, without running it.

  It reports what `desflow run` reports before the clock starts: YAML errors,
  unknown keys, missing names, unset variables, `!python` references that cannot
  be imported, and connectors whose extra is missing or whose settings are
  refused. A Parquet, Jsonl or Iceberg connector, in a blueprint or a Python
  file, is refused when its extra is not installed. It also reports a `tests`
  entry with no seed in a file with none, as `desflow test` does, and an
  expression with a part that always fails, such as text added to a number,
  which a run finds only when it reaches it. It warns about an expression with
  more than 5 operations, which is easier to read as several vars. It warns
  about a run with no end: an arrival with a `dist` or a `gap` and no
  `max_events`, in a file with no `run.until`, `run.stop` or `run.segments`. It
  does not call `run.before`, contact a broker, a database or a catalog, or run
  a `!python` function. Importing a `!python` module runs its top-level code, as
  `desflow run` does. A Python file has a module-level `SimulationContext` or
  `LowLevelModel`. It is imported as `desflow run` imports it, so an import
  whose extra is missing is reported; its `if __name__ == "__main__":` block
  does not run. The function of a low-level model is called, and none of its
  processes runs. An error or a `sys.exit` of the file's code is one line, with
  the file, its line and the error's type. Prints `ok FILE (sim_id ID)` for each
  valid file and every error of an invalid one, and exits 1 if any file is
  invalid.

Arguments:
  FILE... <list[Path]>  The simulations: YAML blueprints, or builder or low-
                        level Python files.  [required]

Options:
  --var NAME=VALUE  Fill ${NAME} in the files and in the files they include,
                    before the environment does. A Python file reads it with
                    os.environ. Repeat it for more.
  --help            Show this message and exit.

  Examples:

    # Check one blueprint without running it

    $ desflow check shop.yaml

    # Check every blueprint in a folder, as a pre-commit hook does

    $ desflow check examples/*.yaml

    # Check a Python file, in the builder or the low-level form

    $ desflow check shop.py
```

## Full Files

Full files

**YAML:**

Save the second file as `shop.yaml`.

```yaml
# The model of the experiment in experiment.yaml: one hour of the shop.
#
# The YAML version of the shop function in experiment_example.py, which --api builder
# downloads. Two packers, orders every 2.5 seconds on average and a packing time of 4
# seconds on average. It has no sinks and no statistics level: the experiment runs it
# without sinks and keeps the statistics its measures need.
#
# Needs no containers.
# Run the experiment with: desflow experiment experiment.yaml

simulation:
  sim_id: Shop
  factor: 0
  # The experiment gives each run its own seed; 42 is for a run on its own.
  random_seed: 42

resources:
  packers: {current_cap: 2, max_cap: 4}

services:
  # A mean of 4 seconds (shape times scale).
  packing: {dist: gamma, shape: 4, scale: 1}

arrivals:
  # An order every 2.5 s on average (rate 0.4)
  orders: {dist: exponential, rate: 0.4, spawn: pack}

tasks:
  pack:
    service: packing
    resource: packers
    payload: {event_type: order_packed}
```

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
