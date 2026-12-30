# Command Line

The `desflow` command runs, checks and studies a model from a terminal. It also compares designs, fits measured times and builds a model from an event log. It comes with the package: `uv tool install desflow`, or `pip install desflow`.

## Commands

Each command has a page with an example, its output and every option:

| Command                                                                                                 | What it does                                                                                                                                            |
| ------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Run and Check**                                                                                       |                                                                                                                                                         |
| [`desflow run`](https://jaehyeon.me/desflow/latest/cli/run/index.md)                                    | Build the simulation in FILE and run it, or run replications of it.                                                                                     |
| [`desflow check`](https://jaehyeon.me/desflow/latest/cli/check/index.md)                                | Check that each simulation in FILE... builds, without running it.                                                                                       |
| [`desflow test`](https://jaehyeon.me/desflow/latest/cli/test/index.md)                                  | Run the tests of each file in FILE... and report the statistics that differ.                                                                            |
| [`desflow explain`](https://jaehyeon.me/desflow/latest/cli/explain/index.md)                            | Show the model in SOURCE as a graph, with its utilisation, status, waits and tuning hints where the queueing formulas apply, and why where they do not. |
| **Studies**                                                                                             |                                                                                                                                                         |
| [`desflow experiment`](https://jaehyeon.me/desflow/latest/cli/experiment/index.md)                      | Run the experiment in FILE and write its artifacts and report.                                                                                          |
| [`desflow report`](https://jaehyeon.me/desflow/latest/cli/report/index.md)                              | Build the report of an experiment again from the artifacts in FOLDER.                                                                                   |
| [`desflow warmup`](https://jaehyeon.me/desflow/latest/cli/warmup/index.md)                              | Suggest a warm-up: the time from which each measure has settled.                                                                                        |
| **Inputs**                                                                                              |                                                                                                                                                         |
| [`desflow fit`](https://jaehyeon.me/desflow/latest/cli/fit/index.md)                                    | Fit a column of FILE to the distribution families, and exit 1 if none is usable.                                                                        |
| [`desflow dist`](https://jaehyeon.me/desflow/latest/cli/dist/index.md)                                  | List the distribution families, or convert parameters to a mean and std and back.                                                                       |
| **Event Logs**                                                                                          |                                                                                                                                                         |
| [`desflow discover`](https://jaehyeon.me/desflow/latest/cli/discover/index.md)                          | Write a blueprint from LOG: its tasks, routes, service times, arrivals, resources, opening hours and the fields of its records.                         |
| [`desflow payload`](https://jaehyeon.me/desflow/latest/cli/payload/index.md)                            | Write a blueprint that makes records like those of FILE, with no event log. It prints how each field was found.                                         |
| [`desflow compare`](https://jaehyeon.me/desflow/latest/cli/compare/index.md)                            | Compare LOG with SIMULATED: the order of activities, arrivals, cycle times, resource use and the fields of the payloads. A distance of 0 means equal.   |
| **Files**                                                                                               |                                                                                                                                                         |
| [`desflow schema`](https://jaehyeon.me/desflow/latest/cli/schema/index.md)                              | Print the blueprint JSON Schema.                                                                                                                        |
| [`desflow examples`](https://jaehyeon.me/desflow/latest/cli/examples/index.md)                          | List the examples, or download one at the version you have installed.                                                                                   |
| [`desflow examples list`](https://jaehyeon.me/desflow/latest/cli/examples/#desflow-examples-list)       | List the examples, with what each shows and what it needs.                                                                                              |
| [`desflow examples get`](https://jaehyeon.me/desflow/latest/cli/examples/#desflow-examples-get)         | Download an example into <dest>/<name>/<api>/, at the installed release.                                                                                |
| **Server**                                                                                              |                                                                                                                                                         |
| [`desflow serve`](https://jaehyeon.me/desflow/latest/cli/serve/index.md)                                | Run the simulation server, with its pages and its REST API.                                                                                             |
| [`desflow worker`](https://jaehyeon.me/desflow/latest/cli/worker/index.md)                              | Run simulations for a desflow server, on this machine or another.                                                                                       |
| [`desflow clean`](https://jaehyeon.me/desflow/latest/cli/clean/index.md)                                | Delete old runs of the server, with their logs, telemetry and files.                                                                                    |
| [`desflow remote`](https://jaehyeon.me/desflow/latest/cli/remote/index.md)                              | Use a running desflow server: upload simulations, run them, change them.                                                                                |
| [`desflow remote status`](https://jaehyeon.me/desflow/latest/cli/remote/#desflow-remote-status)         | Show whether the server works, and how many runs it has.                                                                                                |
| [`desflow remote sim`](https://jaehyeon.me/desflow/latest/cli/remote/#desflow-remote-sim)               | List, show, upload or delete simulations.                                                                                                               |
| [`desflow remote run`](https://jaehyeon.me/desflow/latest/cli/remote/#desflow-remote-run)               | Start, list, follow, change or stop runs.                                                                                                               |
| [`desflow remote schedule`](https://jaehyeon.me/desflow/latest/cli/remote/#desflow-remote-schedule)     | List, show, add, change or delete schedules.                                                                                                            |
| [`desflow remote secret`](https://jaehyeon.me/desflow/latest/cli/remote/#desflow-remote-secret)         | List, save or delete secrets.                                                                                                                           |
| [`desflow remote evaluation`](https://jaehyeon.me/desflow/latest/cli/remote/#desflow-remote-evaluation) | List, show or start evaluations of an AI agent.                                                                                                         |
| **Assistants**                                                                                          |                                                                                                                                                         |
| [`desflow mcp`](https://jaehyeon.me/desflow/latest/cli/mcp/index.md)                                    | Serve the desflow commands as MCP tools to an AI assistant on this machine.                                                                             |

The help of `desflow`

```text
Usage: desflow [OPTIONS] COMMAND [ARGS]...

  Run, explain and analyse desflow simulations, fit their inputs, and download
  the examples.

Options:
  --version  Print the installed version and exit.
  --help     Show this message and exit.

Commands:
  run         Build the simulation in FILE and run it, or run replications...
  check       Check that each simulation in FILE...
  test        Run the tests of each file in FILE...
  explain     Show the model in SOURCE as a graph, with its utilisation,...
  experiment  Run the experiment in FILE and write its artifacts and report.
  report      Build the report of an experiment again from the artifacts in...
  warmup      Suggest a warm-up: the time from which each measure has settled.
  fit         Fit a column of FILE to the distribution families, and exit 1...
  dist        List the distribution families, or convert parameters to a...
  discover    Write a blueprint from LOG: its tasks, routes, service times,...
  payload     Write a blueprint that makes records like those of FILE, with...
  compare     Compare LOG with SIMULATED: the order of activities,...
  schema      Print the blueprint JSON Schema.
  serve       Run the simulation server, with its pages and its REST API.
  worker      Run simulations for a desflow server, on this machine or...
  clean       Delete old runs of the server, with their logs, telemetry and...
  mcp         Serve the desflow commands as MCP tools to an AI assistant on...
  examples    List the examples, or download one at the version you have...
  remote      Use a running desflow server: upload simulations, run them,...

  Examples:

    # Run a blueprint, sending its records to its sinks

    $ desflow run shop.yaml

    # Print the first five events, with no services

    $ desflow run shop.yaml --sample 5

    # Find the bottleneck before running

    $ desflow explain shop.yaml

    # List the examples, then download one

    $ desflow examples list

    $ desflow examples get local
```

## Commands and Model Forms

Only `desflow explain` cannot read a low-level model. [Its page](https://jaehyeon.me/desflow/latest/cli/explain/index.md) says why, and what to use instead.

| Command                                                                                                                                                                                                                                                                        | YAML                   | Builder                       | Low-level                     |
| ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ---------------------- | ----------------------------- | ----------------------------- |
| [`run`](https://jaehyeon.me/desflow/latest/cli/run/index.md), [`check`](https://jaehyeon.me/desflow/latest/cli/check/index.md), [`warmup`](https://jaehyeon.me/desflow/latest/cli/warmup/index.md), [`experiment`](https://jaehyeon.me/desflow/latest/cli/experiment/index.md) | yes                    | yes                           | yes                           |
| [`test`](https://jaehyeon.me/desflow/latest/cli/test/index.md)                                                                                                                                                                                                                 | yes, its `tests` block | yes, a `tests.yaml` beside it | yes, a `tests.yaml` beside it |
| [`explain`](https://jaehyeon.me/desflow/latest/cli/explain/index.md)                                                                                                                                                                                                           | yes                    | yes                           | **no**                        |
| [`serve`](https://jaehyeon.me/desflow/latest/cli/serve/index.md), [`remote`](https://jaehyeon.me/desflow/latest/cli/remote/index.md)                                                                                                                                           | yes                    | yes                           | yes                           |

A command imports a Python file and looks for the simulation at its top level: a `SimulationContext`, or a [`LowLevelModel`](https://jaehyeon.me/desflow/latest/build-a-model/ways-to-write-it/low-level-api/index.md). Keep `app.run()` under `if __name__ == "__main__":`, so that the import does not start a run. A file with several of them names one with `DESFLOW_APP = "app"`.

[`fit`](https://jaehyeon.me/desflow/latest/cli/fit/index.md) and [`dist`](https://jaehyeon.me/desflow/latest/cli/dist/index.md) work on numbers, and [`compare`](https://jaehyeon.me/desflow/latest/cli/compare/index.md) and [`report`](https://jaehyeon.me/desflow/latest/cli/report/index.md) on the results of a run, so they serve every form. [`discover`](https://jaehyeon.me/desflow/latest/cli/discover/index.md) and [`payload`](https://jaehyeon.me/desflow/latest/cli/payload/index.md) write YAML, which the builder can load.

## Example Model

Most examples of this section use one small shop. Two packers pack an order every 2.5 seconds on average, and each order takes 4 seconds on average:

**YAML:**

Download it with `desflow examples get experiment --api yaml`:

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

**Builder:**

Save it as `shop.py`:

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

Save it as `shop_low_level.py`:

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

## Exit Codes

| Exit code | When                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| --------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 0         | the command did its work. A `run` that you stop with Ctrl+C also ends with 0, after its sinks have written their records                                                                                                                                                                                                                                                                                                                                                                            |
| 1         | the file cannot be loaded, a `run` fails on the way, a test or a check of an experiment fails, a search finds no setting that keeps the limits, `warmup` finds no warm-up because the measure does not settle, no distribution fits, `dist` has no formula for the family, `remote status` finds a part of the server that does not work, or a sink of a `run` [lost records](https://jaehyeon.me/desflow/latest/generate-and-send-data/write-records-out/choose-a-sink/#backpressure-and-failures) |
| 2         | an option or a file name is wrong, or a file that exists would be written over                                                                                                                                                                                                                                                                                                                                                                                                                      |

`desflow remote` has [exit codes of its own](https://jaehyeon.me/desflow/latest/server/from-a-terminal/#use-the-output-in-a-script).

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
