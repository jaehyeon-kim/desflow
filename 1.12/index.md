# desflow

**Realistic event streams from a simulation you can steer while it runs.**

desflow simulates a place where people or things wait for each other, such as a shop, a clinic or a support desk. It answers how many people the place needs, and it writes the events of that place as data. Most test data generators write random rows. Here, orders queue for packers, waits grow at busy times, and a backlog builds when orders arrive faster than they can be packed. Each change in the data has a cause in the model, as in a real system. [Why desflow](https://jaehyeon.me/desflow/latest/about/why-desflow/index.md) tells how it began.

This shop runs on the desflow server. Orders wait for two packers, a third is added in the browser, and the queue clears.

If you need only a table of plausible names and numbers, with no process behind them, a library such as [Faker](https://faker.readthedocs.io/) is simpler. desflow is for data in which one thing causes another.

## A First Look

This model is a shop with one packer. An order arrives about every 2 seconds and takes 1.5 seconds to pack:

**YAML:**

```yaml
# First Simulation tutorial: the shop as a blueprint.
# Run it with: desflow run first_shop.yaml
simulation:
  sim_id: Shop
  factor: 1.0  # 1 simulated second takes 1 real second
  random_seed: 42  # the same arrival times on every run

resources:
  packers: {current_cap: 1, max_cap: 1}

services:
  # Every order takes exactly 1.5 seconds to pack
  packing: {dist: constant, value: 1.5}

arrivals:
  # One order every 2 seconds on average; each arrival spawns pack_order
  orders: {dist: exponential, rate: 0.5, spawn: pack_order}

tasks:
  pack_order:
    service: packing
    resource: packers
    # The value of the finished event
    payload: {event_type: order_packed}

egress:
  - {type: Console}

run: {until: 20}

tests:
  # Run with: desflow test first_shop.yaml
  - name: seven_orders_in_20_seconds
    expect: {tasks.pack_order.finished: 7}
```

**Builder:**

```python
"""The First Simulation tutorial: the shop, with the SimulationContext builder.

One packer, orders arriving about every 2 seconds, and 1.5 seconds of packing per
order. Every record is printed to the terminal.
"""

import logging

from desflow import ConsoleEgress, SimulationContext

logging.basicConfig(
    level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
)

app = (
    # 1 simulated second = 1 real second; a seed gives the same arrivals every run
    SimulationContext(sim_id="Shop", factor=1.0, random_seed=42)
    .add_resource("packers", current_cap=1, max_cap=1)
    # Every order takes exactly 1.5 seconds to pack
    .add_service("packing", dist="constant", value=1.5)
    # One order every 2 seconds on average; each arrival spawns pack_order
    .add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")
)


@app.task(service_id="packing", resource_id="packers")
def pack_order(task_id: int):
    # Requests a packer, waits the packing time, releases the packer.
    # The returned dictionary is the value of the finished event.
    return {"event_type": "order_packed"}


app.add_egress(ConsoleEgress())

if __name__ == "__main__":
    app.run(until=20)
```

**Low-level:**

```python
"""The First Simulation tutorial: the shop, on the low-level API.

One packer, orders arriving about every 2 seconds, and 1.5 seconds of packing per
order. Every record is printed to the terminal.
"""

import logging

from desflow import (
    CapacityConfig,
    ConsoleEgress,
    DistributionConfig,
    DynamicRealtimeEnvironment,
    DynamicResource,
    Sampler,
    SimParameter,
)

logging.basicConfig(
    level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
)

PARAMS = SimParameter(
    sim_id="Shop",
    arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
    service={"packing": DistributionConfig(dist="constant", value=1.5)},
    resources={"packers": CapacityConfig(current_cap=1, max_cap=1)},
)
SEED = 42  # the same arrival times on every run


def pack_order(env, sampler, packers, key, task_id):
    """One order: wait for a packer, pack it, release the packer."""
    path_id = "Shop.service.packing"

    def publish(value):
        env.publish_event(key, value, task="pack_order", instance=task_id)

    publish(
        {"path_id": path_id, "sim_id": "Shop", "service": "packing", "status": "queued"}
    )
    with packers.request() as request:
        yield request
        publish(
            {
                "path_id": path_id,
                "sim_id": "Shop",
                "service": "packing",
                "status": "started",
            }
        )
        service = env.registry.get_config(path_id)
        yield env.timeout(sampler.sample(service))
        publish({"event_type": "order_packed"})


def order_generator(env, sampler, packers):
    """Starts one pack_order for every arrival, keyed orders-1, orders-2, ..."""
    arrival = env.registry.get_config("Shop.arrival.orders")
    task_id = 0
    while True:
        yield env.timeout(sampler.sample(arrival))
        key = f"orders-{task_id + 1}"
        env.process(pack_order(env, sampler, packers, key, task_id))
        task_id += 1


SINKS = [ConsoleEgress()]  # passed to env.setup_egress in run below


def run(until=20, factor=1.0):
    env = DynamicRealtimeEnvironment(factor=factor, strict=False)
    env.registry.register_sim_parameter(PARAMS)
    env.setup_egress(SINKS)

    packers = DynamicResource(env, "Shop", "packers")
    sampler = Sampler(seed=SEED)

    env.process(order_generator(env, sampler, packers))
    try:
        env.run(until=until)
    finally:
        env.teardown()
    return env


if __name__ == "__main__":
    run()
```

Save the YAML file as `first_shop.yaml`, and `desflow run first_shop.yaml` runs it. It prints a record each time something happens to an order. The third order arrives while the packer is busy, so it waits:

```text
sim_ts 5.024  orders-3  queued
sim_ts 6.434  orders-3  started
sim_ts 7.934  orders-3  order_packed
```

`sim_ts` is the time in the simulation, in seconds, and the records are shortened here. [First Simulation](https://jaehyeon.me/desflow/latest/learn/first-model/first-simulation/index.md) builds this shop step by step.

## What You Can Do

### Describe a Process

A model names what arrives, what is done to it and who does it. Write it as a YAML file with no Python, called a **blueprint**, as a Python script, or as [SimPy](https://simpy.readthedocs.io/) code. [All three](https://jaehyeon.me/desflow/latest/get-started/yaml-or-python/index.md) publish the same records. The [model parts](https://jaehyeon.me/desflow/latest/build-a-model/index.md) cover what a real process has: routing and rework, priorities, batches, breakdowns, stock that runs out, and customers who leave a queue.

### Build a Model from an Event Log

A process that already runs leaves an event log, such as the records of a ticket system. `desflow discover` reads it, from a file, cloud storage, PostgreSQL, Iceberg or Kafka, and writes the model: the order of the steps, how long each takes, who does the work, and the fields of the records. This is the model it found in ten days of a shop's packing line:

The model then answers what the log cannot. With three packers, an order waits 4 minutes to be sorted. With two, it waits hours, and the queue keeps growing. [Example: Packing Line](https://jaehyeon.me/desflow/latest/build-a-model/build-from-your-data/packing-line/index.md) goes from the log to this answer, and shows how close the model is to cases it has not seen. [Discover a Model](https://jaehyeon.me/desflow/latest/build-a-model/build-from-your-data/discover-a-model/index.md) covers harder processes: work done in batches, orders with items of their own, workers who differ, and a model that starts from the cases that are open now. With no log, [Records from Sample or Schema](https://jaehyeon.me/desflow/latest/generate-and-send-data/fields-and-values/records-from-sample-or-schema/index.md) starts from a few sample records or a schema.

### Choose Between Designs

`desflow explain` finds the bottleneck of a model before any run. `desflow experiment` then runs each design many times on the same random orders, and gives each result with a 95% interval, which shows how far chance alone could move it. For a shop that asks whether to add a third packer:

| Design        | Mean wait, 95% interval   | Packers busy |
| ------------- | ------------------------- | ------------ |
| two packers   | 4.52 s, from 3.95 to 5.10 | 80%          |
| three packers | 0.53 s, from 0.49 to 0.58 | 53%          |

[Run Experiments](https://jaehyeon.me/desflow/latest/run-a-study/compare-designs/run-experiments/#example-an-experiment) has the files of this study, and [Experiment Results](https://jaehyeon.me/desflow/latest/run-a-study/compare-designs/experiment-results/index.md) explains its report. [Comparing Designs](https://jaehyeon.me/desflow/latest/learn/studies/comparing-designs/index.md) teaches the method step by step, on a busier shop.

### Run Simulations on a Server

[The server](https://jaehyeon.me/desflow/latest/server/index.md) gives a team one place for its simulations, and needs no other service. [First Run](https://jaehyeon.me/desflow/latest/server/first-run/index.md) installs and starts it. The recording at the top of this page is a run on this server.

Upload a model, start it from the browser or the REST API, and change its rates and capacities while its graph and charts follow. A [schedule](https://jaehyeon.me/desflow/latest/server/schedules/index.md) writes a dataset every night, and each run keeps the version, the values and the seed it used. For a team, PostgreSQL holds the state and [workers](https://jaehyeon.me/desflow/latest/server/team-access-and-workers/index.md) on other machines take the runs, and [Grafana](https://jaehyeon.me/desflow/latest/server/backup-upgrade-monitoring/#metrics-in-grafana) can show them beside your other systems.

### Feed a Data Pipeline

One run writes to several places at once, each with its own filter: Kafka, Redis, PostgreSQL, Iceberg tables, an HTTP address, an OpenTelemetry receiver, and Parquet or JSONL files on local disk or in cloud storage. It can write months of history at full speed and then [carry on live](https://jaehyeon.me/desflow/latest/examples/complete-models/parquet-history-kafka-live/index.md). [Choose a Sink (Egress)](https://jaehyeon.me/desflow/latest/generate-and-send-data/write-records-out/choose-a-sink/index.md) shows each sink. The diagram shows how a model, its live parameters and its connectors fit together:

### Test a Detector or a Model Against Known Answers

A scenario plants a fault at a set time, such as a surge of orders, and a separate sink receives the [ground truth](https://jaehyeon.me/desflow/latest/test-your-systems/test-an-alert/index.md): what changed, when and why. An alert or a machine learning model can then be scored on data whose answer is known.

The fault can also be in the delivery. [Delivery faults](https://jaehyeon.me/desflow/latest/test-your-systems/all-delivery-faults/index.md) make one sink receive records late, twice, damaged or not at all, while another sink holds what was really sent. So a test can check that a pipeline still gives the right result.

A task can also [ask a system outside the model](https://jaehyeon.me/desflow/latest/build-a-model/custom-logic-in-code/external-decisions/index.md) for a decision, such as a recommender, and the simulation shows what its answers do to the queues.

### Test an AI Agent

The server [hides a fault in a simulation](https://jaehyeon.me/desflow/latest/test-your-systems/test-an-ai-agent/index.md) and lets an AI agent look for it. The agent runs the simulation on, reads it and changes it with MCP tools, then says what is wrong. The score compares its answer with the fault that was planted, with no language model as a judge, and the same seed gives the same test. This is the result of a simple agent on a shop whose orders have become slow:

```text
seed 1: slow_packing, score 1.0, {'fault': 1.0, 'began_at': 1.0, 'goal': 1.0}
seed 2: none, score 1.0, {'fault': 1.0}
```

An agent can also [operate a run](https://jaehyeon.me/desflow/latest/server/ai-agents/index.md) that is not a test, within the limits that the model sets.

### Work with an AI Assistant

The [plugin](https://jaehyeon.me/desflow/latest/ai/plugin/index.md) for Claude Code, Codex and Antigravity gives the assistant the desflow skill and the desflow commands as tools. It then writes a model from your description, checks it and runs it.

## Where to Start

If you are new to simulation, follow one path: [Installation](https://jaehyeon.me/desflow/latest/get-started/installation/index.md), then [What Is Discrete-Event Simulation?](https://jaehyeon.me/desflow/latest/learn/what-is-des/index.md), then the [tutorial](https://jaehyeon.me/desflow/latest/learn/first-model/first-simulation/index.md), which builds one shop page by page.

| To                                                         | Read                                                                                                                |
| ---------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------- |
| Learn simulation from the start                            | [Learn](https://jaehyeon.me/desflow/latest/learn/index.md)                                                          |
| Move a SimPy model to desflow                              | [Coming from SimPy](https://jaehyeon.me/desflow/latest/reference/simpy/coming-from-simpy/index.md)                  |
| Describe a process as a model                              | [Build a Model](https://jaehyeon.me/desflow/latest/build-a-model/index.md)                                          |
| Answer a question, such as how many people you need        | [Run a Study](https://jaehyeon.me/desflow/latest/run-a-study/index.md)                                              |
| Make records and send them to Kafka, files or a database   | [Generate and Send Data](https://jaehyeon.me/desflow/latest/generate-and-send-data/index.md)                        |
| Keep a model running in real time and change it as it runs | [Run Live](https://jaehyeon.me/desflow/latest/run-live/index.md)                                                    |
| Test a pipeline, an alert or an AI agent                   | [Test Your Systems](https://jaehyeon.me/desflow/latest/test-your-systems/index.md)                                  |
| Copy a finished model or data set                          | [Examples](https://jaehyeon.me/desflow/latest/examples/index.md)                                                    |
| Run simulations from a browser, a schedule or a REST API   | [Server](https://jaehyeon.me/desflow/latest/server/index.md)                                                        |
| Start a study from Airflow, Dagster, Prefect or Kestra     | [Integrations](https://jaehyeon.me/desflow/latest/integrations/index.md)                                            |
| Let an AI assistant write and run models                   | [AI Assistants](https://jaehyeon.me/desflow/latest/ai/index.md)                                                     |
| Find out what an error message means                       | [Error Messages](https://jaehyeon.me/desflow/latest/build-a-model/ways-to-write-it/yaml-blueprints/#error-messages) |

## Commands

The package comes with the `desflow` command. It runs, checks, compares and fits models with no Python to write, and it starts the server. Each command has a page with an example and its output, and [Command Line](https://jaehyeon.me/desflow/latest/cli/index.md) says in which order to use them.
