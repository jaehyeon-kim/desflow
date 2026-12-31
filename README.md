# desflow

**Realistic event streams from a simulation you can steer while it runs.**

[![CI Pipeline](https://github.com/jaehyeon-kim/desflow/actions/workflows/pipeline.yml/badge.svg)](https://github.com/jaehyeon-kim/desflow/actions/workflows/pipeline.yml) [![Documentation](https://img.shields.io/badge/docs-latest-blue.svg)](https://jaehyeon.me/desflow/) [![PyPI version](https://badge.fury.io/py/desflow.svg)](https://badge.fury.io/py/desflow) [![Python Versions](https://img.shields.io/pypi/pyversions/desflow.svg)](https://pypi.org/project/desflow/) [![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

desflow simulates a working system, such as a shop, a factory or a help desk, and writes each step as an event. Orders queue for the packers, waits grow at busy times, and a backlog builds when orders arrive faster than they can be packed. Each change in the data has a cause in the model, as in a real system, which rows drawn at random do not have.

<div align="center">
  <img src="https://raw.githubusercontent.com/jaehyeon-kim/desflow/main/docs/assets/server/live-change.gif" alt="A run on the desflow server: the queue for two packers grows, a third packer is added in the browser, and the queue clears" width="700" />
</div>

This shop runs on the desflow server. Orders wait for two packers, a third is added in the browser, and the queue clears. [Run Simulations on a Server](#run-simulations-on-a-server) shows how to start it.

desflow is a Python library, a command and a server, built on [SimPy](https://simpy.readthedocs.io/). People use it to:

- test a batch or streaming pipeline on data that behaves like production;
- train and check a machine learning model on data whose changes are known;
- score an anomaly detector or an AI agent against a known answer;
- decide how many workers or machines a system needs.

## Quick Start

```bash
uv tool install desflow
```

This is a shop with one packer. An order arrives about every 2 seconds and takes 1.5 seconds to pack:

```yaml title="docs/snippets/yaml/first_shop.yaml"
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

Save it as `first_shop.yaml` and run it. Each order gives an event when it is queued, when packing starts and when it is packed:

```bash
desflow run first_shop.yaml
```

```text
[EVT] {'sim_ts': 0.6283113312939436, 'timestamp': '...', 'key': 'orders-1', 'task': 'pack_order', 'instance': 0, 'value': {'path_id': 'Shop.service.packing', 'sim_id': 'Shop', 'service': 'packing', 'status': 'queued'}}
[EVT] {'sim_ts': 0.6283113312939436, 'timestamp': '...', 'key': 'orders-1', 'task': 'pack_order', 'instance': 0, 'value': {'path_id': 'Shop.service.packing', 'sim_id': 'Shop', 'service': 'packing', 'status': 'started'}}
[EVT] {'sim_ts': 2.1283113312939435, 'timestamp': '...', 'key': 'orders-1', 'task': 'pack_order', 'instance': 0, 'value': {'event_type': 'order_packed'}}
```

These are the events of the first order. The run also prints `[TEL]` lines, which are telemetry.

The same model can be written in Python, with the builder API or as SimPy code, and gives the same records. [First Simulation](https://jaehyeon.me/desflow/latest/learn/first-model/first-simulation/) builds this one step by step, and the [Examples](https://jaehyeon.me/desflow/latest/examples/) have larger models to download and run.

## Installation

With uv:

```bash
# desflow command
uv tool install desflow

# Or the library, in a uv project
uv add desflow
```

With pip:

```bash
pip install desflow
```

Connectors and input fitting are optional extras. For example, `uv add "desflow[kafka,parquet]"` or `pip install "desflow[kafka,parquet]"`, and `uv tool install "desflow[kafka,parquet]"` for the `desflow` command.

[Installation](https://jaehyeon.me/desflow/latest/get-started/installation/#add-connectors-and-tools) lists every extra and what it adds.

## Send Events to Your Data Stack

One run can write to several places at once. This one writes the history to Parquet at full speed, then goes live and streams to Kafka in real time:

```yaml title="examples/yaml/backfill_live.yaml:split"
egress:
  - type: Parquet
    config: {default_path: data/backfill/events.parquet}
    # Records stamped before go_live_at.
    when: history
  - type: Kafka
    config:
      event_topic: sim-events
      telemetry_topic: sim-telemetry
      bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}
    # Records stamped at or after go_live_at.
    when: live
```

The [sinks](https://jaehyeon.me/desflow/latest/generate-and-send-data/write-records-out/choose-a-sink/) are Kafka, Redis, PostgreSQL, Iceberg tables, any HTTP address, an OpenTelemetry receiver, and Parquet or JSONL files on local disk or in cloud storage. A Python program can keep the records in memory with `InMemoryEgress`. Records are JSON, or Avro, JSON Schema and Protobuf through a schema registry.

## Use Several Cores for a Large Job

One run uses one processor core. `split` divides a job into runs that use one core each and go on together. They see each other's changes, so all orders below take from one stock, and each order reads the newest status of its customer, whichever run changed it:

```yaml title="docs/snippets/yaml/runs_in_step.yaml:split"
simulation:
  sim_id: Shop
  factor: 0
  random_seed: 42
  timezone: UTC
  logical_start_time: "2026-01-01T00:00:00+00:00"

run:
  until: "${DAYS:-10} days"
  split:
    runs: 4
    # A run sees the changes of the others after each simulated hour
    window: 1 hour
    # The newest review of a customer holds, whichever run made it
    share: [tasks.review]
    # The orders of all runs are taken from one stock
    add: [variables.stock]
```

`desflow run runs_in_step.yaml` starts the four runs, and `--split 8` makes them eight. The runs of one job can also be on several computers, with Redis between them. [Runs That Share Data](https://jaehyeon.me/desflow/latest/generate-and-send-data/size-and-speed/runs-that-share-data/) explains the method and its limits, and [Speed Figures](https://jaehyeon.me/desflow/latest/reference/performance/speed-figures/#runs-that-share-data) has the speeds. [`desflow profile`](https://jaehyeon.me/desflow/latest/reference/performance/read-a-profile/) shows where the time of a run goes.

## Test a Pipeline, a Detector or an AI Agent

A test needs the right answer, and with real data nobody wrote it down. desflow plants the fault itself, so it knows. This scenario triples the rate of orders at second 30, and records why:

```yaml title="docs/snippets/yaml/ground_truth.yaml:record"
scenario:
  # Changes the rate and publishes a ground-truth record of the change
  - at: 30
    path: Shop.arrival.orders.rate
    value: 1.5
    record: {fault: order_surge, cause: flash sale}
  # A record with no change, such as a fault planted outside the model
  - at: 45
    record: {fault: label_printer_offline}
```

The changed data goes to the system under test, and the answer goes to a sink of its own:

```text
{"stream_type":"label","sim_ts":30.0,"timestamp":"...","path":"Shop.arrival.orders.rate","old":0.5,"new":1.5,"label":{"fault":"order_surge","cause":"flash sale"}}
```

Use it to test a [data pipeline](https://jaehyeon.me/desflow/latest/test-your-systems/test-a-data-pipeline/) on lost, repeated or damaged records, an [alert](https://jaehyeon.me/desflow/latest/test-your-systems/test-an-alert/), a [machine learning model](https://jaehyeon.me/desflow/latest/examples/ready-made-data-sets/training-and-test-data/) or an [AI agent](https://jaehyeon.me/desflow/latest/test-your-systems/test-an-ai-agent/) that has to find the fault.

Values can also be [changed from outside](https://jaehyeon.me/desflow/latest/run-live/change-values-live/) while the model runs: from the server, a local schedule, a file you edit, Kafka, Redis or PostgreSQL.

## Decide How Many Workers You Need

`desflow explain` works out how busy each resource will be, with no run:

```bash
desflow explain first_shop.yaml
```

```text
| resource |   λ |      μ | c |    ρ |   Wq |     L | status |
|----------+-----+--------+---+------+------+-------+--------|
| packers  | 0.5 | 0.6667 | 1 | 0.75 | 2.25 | 1.875 | OK     |

Bottleneck: packers
```

The packer is busy 75% of the time (ρ), and an order waits 2.25 seconds on average (Wq).

`desflow experiment` compares designs. It repeats each one many times, on the same random orders, and gives every result with its margin of error. This experiment asks whether a busier shop needs a third packer:

```bash
desflow examples get experiment --api yaml
desflow experiment experiment/yaml/experiment.yaml
```

| Design | Mean wait, 95% interval | Packers busy |
|---|---|---|
| two packers | 4.52 s, from 3.95 to 5.10 | 80% |
| three packers | 0.53 s, from 0.49 to 0.58 | 53% |

[Comparing Designs](https://jaehyeon.me/desflow/latest/learn/studies/comparing-designs/) shows how to read the result. desflow can also [search](https://jaehyeon.me/desflow/latest/run-a-study/compare-designs/search-and-calibrate/) for the best design by itself.

## Build a Model from an Event Log

Many systems already record which step a process did, for which case and when. `desflow discover` reads such a log and writes the model, so you do not start from an empty file. Here the log is ten days of a shop's packing line:

```bash
uv tool install "desflow[fit,fake]"
desflow discover packing_log --tune --out found.yaml --report found.md
```

<div align="center">
  <img src="https://raw.githubusercontent.com/jaehyeon-kim/desflow/main/docs/assets/diagrams/packing-line-model.png" alt="The model found in the log of a packing line: orders are picked and sorted, and either packed and checked or sent as they are, by one picker and three packers" width="640" />
</div>

From the log alone, desflow found the order of the steps, how often orders arrive, how long each step takes, and that one picker and three packers do the work. `found.yaml` is an ordinary blueprint, so you can now ask what happens with one packer fewer. `desflow fit` does the same for a single step. [Discover a Model](https://jaehyeon.me/desflow/latest/build-a-model/build-from-your-data/discover-a-model/) goes from a log that you can download to such an answer, and compares a model with a real log.

## Run Simulations on a Server

`desflow serve` gives a team one place for its simulations. It needs no other service:

```bash
uv tool install "desflow[server]"
desflow serve
```

Open `http://127.0.0.1:8090` and log in with the user `user` and the password `password`.

<div align="center">
  <img src="https://raw.githubusercontent.com/jaehyeon-kim/desflow/main/docs/assets/server/overview.png" alt="The Overview page of the desflow server: two running simulations, the next scheduled runs and the list of simulations" width="700" />
</div>

Upload a model and start it. The page of the run draws the model as a graph, shows each queue as it grows, and lets you change values while it runs. Models also run on a [schedule](https://jaehyeon.me/desflow/latest/server/schedules/), from a [terminal](https://jaehyeon.me/desflow/latest/server/from-a-terminal/) and through a [Server REST API](https://jaehyeon.me/desflow/latest/server/api/). [First Run](https://jaehyeon.me/desflow/latest/server/first-run/) shows the first steps, and [Docker](https://jaehyeon.me/desflow/latest/server/docker/) sets the server up for a team.

## Work with an AI Assistant

The desflow plugin gives Claude Code, Codex or Antigravity the desflow skill and the desflow commands as tools, so the assistant can write a model from your description, check it and run it. Install desflow with the `mcp` extra, `uv tool install "desflow[mcp]"`, then the plugin:

```bash
claude plugin marketplace add jaehyeon-kim/desflow && claude plugin install desflow@desflow   # Claude Code
codex plugin marketplace add jaehyeon-kim/desflow && codex plugin add desflow@desflow         # Codex
agy plugin install https://github.com/jaehyeon-kim/desflow                                    # Antigravity
```

[Plugin](https://jaehyeon.me/desflow/latest/ai/plugin/) checks the install and copies the skill for another assistant. `desflow mcp` serves the tools to any MCP client, as [MCP Server](https://jaehyeon.me/desflow/latest/ai/mcp-server/) shows.

## More Features

- [Tasks and resources](https://jaehyeon.me/desflow/latest/build-a-model/): routing, priorities, breakdowns, shifts, named workers, stock and signals.
- [Generated values](https://jaehyeon.me/desflow/latest/generators/): names, ids, times, choices and values from earlier records.
- [Decisions](https://jaehyeon.me/desflow/latest/build-a-model/custom-logic-in-code/external-decisions/): a task that asks a fraud model, a recommender or an AI agent what to do, and waits for the answer.
- [Integrations](https://jaehyeon.me/desflow/latest/integrations/): a study as a task of Airflow, Dagster, Prefect or Kestra.
- [Testing](https://jaehyeon.me/desflow/latest/run-a-study/check-the-model/test-a-model/): models that are tested in CI like other code.

## Projects Using desflow

Six public projects generate their data with desflow: four data engineering and MLOps demos in [benchtop](https://github.com/jaehyeon-kim/benchtop), the [Agentic Analytics System](https://github.com/jaehyeon-kim/agentic-analytics-system) and a [hot strip mill digital twin](https://github.com/jaehyeon-kim/oml-digital-twin-hotrolling). [Projects Using desflow](https://jaehyeon.me/desflow/latest/examples/projects-using-desflow/) says what desflow simulates in each.

## Learn More

- The [documentation](https://jaehyeon.me/desflow/) covers every part of desflow.
- [Learn](https://jaehyeon.me/desflow/latest/learn/) teaches discrete-event simulation from the start, then builds one shop through a whole study.
- Blog posts about desflow are tagged [desflow](https://jaehyeon.me/tags/desflow/) on jaehyeon.me.

## Contributing

[CONTRIBUTING.md](https://github.com/jaehyeon-kim/desflow/blob/main/CONTRIBUTING.md) explains how to set up the repository, run the tests, add a connector or a distribution, and write the docs.

## License

MIT
