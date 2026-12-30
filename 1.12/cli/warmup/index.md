# desflow warmup

Says how long a model takes to settle, so that you can leave the empty start out of the statistics. The examples use the [shop in three forms](https://jaehyeon.me/desflow/latest/cli/#example-model): two packers, an order every 2.5 seconds on average, and 4 seconds of packing on average.

**YAML:**

```bash
desflow warmup experiment/yaml/experiment_shop.yaml --measure tasks.pack.wait_mean --until 8h --replications 10 --windows 100 --seed 42 --workers 2 --plot warmup.png
```

`--var NAME=VALUE` fills `${NAME}` in a blueprint. This uses the `shop.yaml` of [desflow check](https://jaehyeon.me/desflow/latest/cli/check/index.md):

```bash
desflow warmup shop.yaml --var PACKERS=2 --measure tasks.pack.wait_mean --until 8h
```

**Builder:**

```bash
desflow warmup shop.py --measure tasks.pack.wait_mean --until 8h --replications 10 --windows 100 --seed 42 --workers 2 --plot warmup.png
```

**Low-level:**

```bash
desflow warmup shop_low_level.py --measure tasks.pack.wait_mean --until 8h --replications 10 --windows 100 --seed 42 --workers 2 --plot warmup.png
```

```text
10 replications of 28800 s, in windows of 288 s
measure                    level  settled from
tasks.pack.wait_mean       4.399         288 s
Suggested warm-up: 288 s
Seed 42
Wrote warmup.png
```

It ran the shop from empty with ten seeds and cut each run into 100 windows. `--plot` draws the curve. [Number of Runs and Warm-up](https://jaehyeon.me/desflow/latest/run-a-study/repeat-the-run/number-of-runs-and-warm-up/#find-the-warm-up) explains the rule, and when a model needs no warm-up.

## Help

```text
Usage: desflow warmup [OPTIONS] {FILE}

  Suggest a warm-up: the time from which each measure has settled.

  Runs FILE from empty with several seeds and averages each measure over equal
  windows. Exits 1 when a measure has not settled by half of the run.

Arguments:
  FILE <file>  The simulation: a YAML blueprint, or a builder or low-level
               Python file.  [required]

Options:
  --measure NAME    A statistic the study reports, such as tasks.pack.wait_mean;
                    repeat it for more.  [required]
  --until TIME      The end of each run, in seconds or as a duration such as '40
                    h'. Take many times the warm-up you expect. Overrides
                    run.until in the file.
  --replications N  How many runs to average.  [default: 10; x>=5]
  --windows N       How many windows to cut a run into.  [default: 100; x>=20]
  --seed N          The random seed. Overrides simulation.random_seed in the
                    file.  [x>=0]
  --workers N       Runs at once, each in its own process.  [default: 1; x>=1]
  --var NAME=VALUE  Fill ${NAME} in the file, before the environment does. A
                    Python file reads it with os.environ. Repeat it for more.
  --plot FILE       Draw the curve of each measure, as a PNG. Needs the fit
                    extra.
  --help            Show this message and exit.

  Examples:

    # When does the mean wait settle?

    $ desflow warmup shop.yaml --until '40 h' --measure tasks.pack.wait_mean

    # Draw the curve as well

    $ desflow warmup shop.yaml --until '40 h' --measure tasks.pack.wait_mean
    --plot warmup.png
```

## Full Files

Full files

**YAML:**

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
