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

The same model can be written in Python, with the builder API or as SimPy code, and gives the same records. [First Simulation](https://jaehyeon.me/desflow/latest/learn/first-model/first-simulation/) builds this one step by step, and the [Gallery](https://jaehyeon.me/desflow/latest/gallery/) has larger models to download and run.

## Find the Bottleneck Before a Run

`desflow explain` reads the model and works out how busy each resource will be, with no run:

```bash
desflow explain first_shop.yaml
```

```text
| resource |   λ |      μ | c |    ρ |   Wq |     L | status |
|----------+-----+--------+---+------+------+-------+--------|
| packers  | 0.5 | 0.6667 | 1 | 0.75 | 2.25 | 1.875 | OK     |

Bottleneck: packers
```

The packer is busy 75% of the time (ρ), and an order waits 2.25 seconds on average (Wq). [Queues and Capacity](https://jaehyeon.me/desflow/latest/learn/first-model/queues-and-capacity/) explains each column.

## Compare Designs with Evidence

One run shows one possible result, and the next seed gives another. `desflow experiment` repeats each design many times, on the same random orders, and gives every result with its margin of error. This experiment asks whether a busier shop needs a third packer:

```bash
desflow examples get experiment --api yaml
desflow experiment experiment/yaml/experiment.yaml
```

| Design | Mean wait, 95% interval | Packers busy |
|---|---|---|
| two packers | 4.52 s, from 3.95 to 5.10 | 80% |
| three packers | 0.53 s, from 0.49 to 0.58 | 53% |

The command also writes a report, and exits with an error when a limit you set is not met, so a CI job can run it. [Comparing Designs](https://jaehyeon.me/desflow/latest/learn/studies/comparing-designs/) shows how to read the result.

When you do not know which designs to compare, let the experiment search for one. This part of an experiment file asks for the fewest packers that keep the mean wait below 2 seconds:

```yaml title="docs/snippets/yaml/search_experiment.yaml:search"
search:
  # A measure, or measures and controls with a weight each
  minimize: {Shop.resources.packers.current_cap: 1}
  # Limits every setting has to keep, in the form of checks
  keep:
    - {measure: tasks.pack_order.wait_mean, max: 2}
  controls:
    Shop.resources.packers.current_cap: {low: 2, high: 8, step: 1}
  trials: 20
```

The same search finds the values that nobody measured: it changes them until the model gives the figures you observed. An experiment can also say which uncertain input moves the result most. [Experiments](https://jaehyeon.me/desflow/latest/user-guide/results/experiments/) shows all three.

## Build a Model from an Event Log

Many systems already record what a process did: which step, for which case, when, and by whom. `desflow discover` reads such a log and writes the model of the process, so you do not start from an empty file. The log can be a file, on your machine or in cloud storage, a PostgreSQL query, an Iceberg table or a Kafka topic. Here it is `repair_log`, four weeks of a repair desk, which the first step of [Build a Model from a Log](https://jaehyeon.me/desflow/latest/how-to/analysis/build-from-a-log/) writes on your machine:

```bash
uv tool install "desflow[fit,fake]"
desflow discover repair_log --tune --out desk.yaml --report desk.md
```

<div align="center">
  <img src="https://raw.githubusercontent.com/jaehyeon-kim/desflow/main/docs/assets/diagrams/repair-desk-model.png" alt="The model found in the log of a repair desk: devices are received, inspected, and either repaired and tested or handed back, by one clerk and three technicians" width="640" />
</div>

`desk.yaml` is an ordinary blueprint. From the log alone, desflow found:

- the order of the steps, and that about one repair in nine fails its test and is done again;
- how often devices arrive, how long each step takes, and that one clerk and three technicians do the work;
- the fields of the records: the parts of a laptop cost more than those of a phone, and the inspection's verdict decides whether a device is repaired. Names of customers are invented, not copied.

`--tune` tries several settings and keeps those that bring the model closer to the log. The report then scores the model on the last fifth of the cases, which it has not seen.

Now the model can answer what the log cannot, such as what happens with one technician fewer:

| Technicians | Mean wait for an inspection, 95% interval | Technicians busy |
|---|---|---|
| three | 8.3 minutes, from 6.7 to 9.8 | 64% |
| two | 3.6 hours, from 2.0 to 5.1 | 95% |

The same page goes through this example in full. `desflow compare` measures how far any two logs are apart. With only a few sample records, or a JSON or Avro schema, `desflow payload` writes a blueprint that makes [records like yours](https://jaehyeon.me/desflow/latest/how-to/generate-data/payloads-from-your-records/).

## Find Out When Open Work Will End

At any moment some work is still open, and somebody asks when it will be done. A model can start with that work. Here two orders are being approved and two wait, and the clerks are named, because Ana works faster than Ben:

```yaml title="examples/yaml/open_orders.yaml:open"
resources:
  clerks:
    units:
      ana: {speed: 1.25}  # does 10 minutes of work in 8
      ben: {speed: 0.8}
      cy: {on_duty: false}

start_state:
  entities:
    - {key: open-1, task: approve, in_service: 2 min, unit: ana}
    - {key: open-2, task: approve, in_service: 4 min, unit: ben}
    - {key: open-3, task: approve, waiting: 20 min}
    - {key: open-4, task: approve, waiting: 5 min}
```

`desflow examples get open-orders --api yaml` downloads the model. Its run approves the last of the four after 21 minutes, and each approval names the clerk who gave it. [Named Units](https://jaehyeon.me/desflow/latest/user-guide/resources/units-and-queues/#named-units) shows how a clerk starts and stops work during a run, and how clerks with different skills share a queue.

With an event log, desflow finds the open work itself. For the repair desk above, `--open-at` starts the model with the devices that are in the shop at that time, each at its own step:

```bash
desflow discover repair_log --open-at 2026-03-17T11:00 --out open.yaml --report open.md
```

The report gives the expected end of each device, which is the mean of 10 runs, with the earliest and the latest:

| Case | At | Expected End | Earliest | Latest |
| --- | --- | --- | --- | --- |
| devices-740 | Repair | 2026-03-17 11:26 | 2026-03-17 11:10 | 2026-03-17 12:09 |
| devices-743 | Hand Back | 2026-03-17 11:04 | 2026-03-17 11:00 | 2026-03-17 11:11 |
| devices-745 | Repair | 2026-03-17 11:58 | 2026-03-17 11:14 | 2026-03-17 12:50 |

[Start from the Open Cases](https://jaehyeon.me/desflow/latest/user-guide/model-parts/event-logs/#start-from-the-open-cases) says what it reads from the log.

## Model Items, Batches and Workers

In a shop, an order has several items, and each is picked and wrapped by itself. A log in the OCEL 2.0 format records both, and `--object` names the one that is a case. [`orders.jsonocel`](https://github.com/jaehyeon-kim/desflow/blob/main/docs/snippets/guides/orders.jsonocel) is such a log, of four orders:

```bash
desflow discover orders.jsonocel --object order --out by_order.yaml --report by_order.md
```

The report shows the order with a flow of its own for each item:

```text
seq(Receive, item, Ship)

`item` stands for a flow of its own for each item of a case. 4 cases have 2 on average, from 1 to 3.

seq(Pick, Wrap)
```

desflow also finds work that is done for several cases at once, such as an oven that bakes a tray of orders, and what starts each batch. With `--workers-differ`, each worker gets a speed and hours measured from the log, so the model can answer who should work, and not only how many. [Event Logs](https://jaehyeon.me/desflow/latest/user-guide/model-parts/event-logs/) describes each.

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

Upload a model, or take the example that an empty server offers, and start it. The page of the run draws the model as a graph and shows each queue as it grows. When the packers fall behind, add one there: the change applies to the run at once, and the charts mark the moment, as in the recording at the top. [First Run](https://jaehyeon.me/desflow/latest/server/first-run/) does this step by step.

The server also runs models when nobody is watching. A [cron schedule](https://jaehyeon.me/desflow/latest/server/schedules/) writes a dataset every night or keeps a stream going in business hours, and a program can do all of this through the REST API. From a terminal or a script, [`desflow remote`](https://jaehyeon.me/desflow/latest/server/from-a-terminal/) uploads a model, starts a run and waits for its end. Each run keeps the version of the model, the values, the seed, the log and the files it used, so you can say later where a dataset came from.

One process is enough to start with. For a team, run the [Docker image](https://jaehyeon.me/desflow/latest/server/docker/), keep the state in PostgreSQL and let [workers](https://jaehyeon.me/desflow/latest/server/workers/) on other machines take the runs. Passwords that a model needs stay in the server's encrypted [secret store](https://jaehyeon.me/desflow/latest/server/secrets/). The server can send its metrics to an [OpenTelemetry receiver](https://jaehyeon.me/desflow/latest/server/monitoring/), and a Grafana dashboard and an alert for failed runs are ready to load.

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

The sinks are Kafka, Redis, PostgreSQL, Iceberg tables, any HTTP address, an OpenTelemetry receiver, and Parquet or JSONL files on local disk or in cloud storage. A Python program can keep the records in memory with `InMemoryEgress`. Records are JSON, or Avro, JSON Schema and Protobuf through a schema registry. [Egress](https://jaehyeon.me/desflow/latest/user-guide/live-runs-and-connectors/egress/) shows each sink. Install the extras of the sinks you use, here with `uv tool install "desflow[kafka,parquet]"`.

## Plant a Fault and Keep the Answer

A detector or an agent can only be scored when you know what really happened. A scenario changes the model at a set time and records why:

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

The changed data goes to the pipeline under test, and the answer goes to a sink of its own:

```text
{"stream_type":"label","sim_ts":30.0,"timestamp":"...","path":"Shop.arrival.orders.rate","old":0.5,"new":1.5,"label":{"fault":"order_surge","cause":"flash sale"}}
```

A step with `daily` in place of `at` applies every day, such as the opening of a shop. For faults that come at random, `incidents` slows a service or changes a value again and again, and labels each start and end. [Random Incidents](https://jaehyeon.me/desflow/latest/user-guide/live-runs-and-connectors/live-parameters/#random-incidents) shows one.

The same values can be changed from outside while the model runs: from the server, a local schedule, a file you edit, Kafka, Redis or PostgreSQL. [Live Parameters](https://jaehyeon.me/desflow/latest/user-guide/live-runs-and-connectors/live-parameters/) shows each way.

## Test a Pipeline on Unreliable Data

In production, records come late, twice, damaged or not at all, and a pipeline should still give the right result. A sink with `faults` receives such records, and a second sink beside it holds what was really sent:

```yaml title="examples/yaml/faults.yaml:faults"
egress:
  # What the shop sent: every record once, in order
  - type: Jsonl
    config: {default_path: data/faults/sent.jsonl}
  # What the pipeline receives
  - type: Jsonl
    name: pipeline
    config: {default_path: data/faults/received.jsonl}
    faults:
      where: record.value.event_type == 'order_packed'
      drop: {rate: 0.02}
      repeat: {rate: 0.03}
      # No record is late until the scenario raises the rate
      delay:
        rate: 0
        seconds: {gen: uniform, low: 60, high: 300}
      null_field: {rate: 0.02, fields: [weight]}
      shift_time: {rate: 0.01, seconds: -1 h}
      # A second record with the same key and another weight, as a correction
      change_value:
        rate: 0.02
        fields:
          weight: {gen: uniform, low: 1, high: 5}
  # When each fault began and ended
  - type: Jsonl
    config: {default_path: data/faults/labels.jsonl}
    when: labels
```

These are two orders as the pipeline receives them. The first has lost its weight, and the second comes twice:

```text
{"sim_ts": 117.07709156584856, "timestamp": "2026-01-05T09:01:57.077+00:00", "key": "orders-36", "event_type": "order_packed", "weight": null}
{"sim_ts": 150.03316127440496, "timestamp": "2026-01-05T09:02:30.033+00:00", "key": "orders-45", "event_type": "order_packed", "weight": 2.1433403993180606}
{"sim_ts": 150.03316127440496, "timestamp": "2026-01-05T09:02:30.033+00:00", "key": "orders-45", "event_type": "order_packed", "weight": 2.1433403993180606}
```

A test then compares the pipeline's result for the `received_*.jsonl` files with the right one from the `sent_*.jsonl` files. `desflow examples get faults --api yaml` downloads the example, and [Delivery Faults](https://jaehyeon.me/desflow/latest/user-guide/live-runs-and-connectors/delivery-faults/) explains each fault.

## Test an AI Agent

Can an agent find what is wrong in a system, and mend it? The [server](#run-simulations-on-a-server) can test that. It hides a fault in a running shop, or none, and the blueprint says which ones are possible:

```yaml title="docs/snippets/yaml/slow_orders.yaml:evaluation"
evaluation:
  task: Orders have become slow. Say what is wrong, when it began, and fix it.
  no_fault: 0.2
  faults:
    slow_packing:
      steps:
        - {path: Shop.service.packing.mean, value: 90}
      at: {gen: uniform, low: 1 h, high: 4 h}
    fewer_packers:
      steps:
        - {path: Shop.resources.packers.current_cap, value: 1}
      at: {gen: uniform, low: 1 h, high: 4 h}
  goal: {measure: tasks.pack_order.wait_mean, max: 60}
  max_calls: 100
  idle: 30 min
```

The agent works with MCP tools, which the server has after `uv tool install "desflow[server,mcp]"`. It lets the shop run on, reads the queues, changes what the `pattern` block of the same file allows, and submits its answer. The shop stands still while the agent thinks. The score compares the answer with the fault that was really planted, with no language model as a judge. These are the results of a simple agent, a rule of a few lines, in four tests:

```text
seed 1: slow_packing, score 1.0, {'fault': 1.0, 'began_at': 1.0, 'goal': 1.0}
seed 2: none, score 1.0, {'fault': 1.0}
seed 3: fewer_packers, score 1.0, {'fault': 1.0, 'began_at': 1.0, 'goal': 1.0}
seed 4: fewer_packers, score 1.0, {'fault': 1.0, 'began_at': 1.0, 'goal': 1.0}
```

It named each fault, said when it began, and brought the wait back under a minute. The same seed gives the same test, so two agents can be compared. [Test an AI Agent](https://jaehyeon.me/desflow/latest/server/test-an-agent/) has the program, and a harder fault to try.

An agent can also [start, watch and change ordinary runs](https://jaehyeon.me/desflow/latest/server/ai-agents/), within the limits that the model sets.

## Let Your Own System Decide

A task can ask a program outside the model what to do, and wait for its answer: a fraud model, a recommender or an AI agent, called as a Python function or over Kafka. Here a Python function reviews each order, and an order whose answer does not come in time is accepted:

```yaml title="docs/snippets/yaml/review_orders.yaml:decisions"
decisions:
  reviewer: {type: python, function: !python review_orders_logic.review}
```

The task that needs the verdict asks for it, and stores the answer in an attribute:

```yaml title="docs/snippets/yaml/review_orders.yaml:decide"
decide:
  from: reviewer
  send:
    amount: {gen: attr, name: amount}
  into: verdict
  timeout: 1 min
  default: accept
```

Each answer is also an event of the run:

```text
{"stream_type":"event","sim_ts":152.73298030484568,"timestamp":"...","key":"orders-7","task":"review_order","instance":6,"value":{"status":"decided","key":"orders-7","visit":1,"request":1,"task":"review_order","asked_at":152.73298030484568,"answered_at":152.73298030484568,"answer":"reject","source":"answer"}}
```

So the simulation shows what the decisions do to the queues and the results, and a later run can repeat them from these events, without calling the program again. [Decisions](https://jaehyeon.me/desflow/latest/user-guide/tasks-and-processes/decisions/) shows a function, a program over Kafka and the log.

## Work with an AI Assistant

The desflow plugin gives Claude Code, Codex or Antigravity the desflow skill and the desflow commands as tools, so the assistant can write a model from your description, check it and run it. Install desflow with the `mcp` extra, `uv tool install "desflow[mcp]"`, then the plugin:

```bash
claude plugin marketplace add jaehyeon-kim/desflow && claude plugin install desflow@desflow   # Claude Code
codex plugin marketplace add jaehyeon-kim/desflow && codex plugin add desflow@desflow         # Codex
agy plugin install https://github.com/jaehyeon-kim/desflow                                    # Antigravity
```

[Plugin](https://jaehyeon.me/desflow/latest/ai/plugin/) checks the install and copies the skill for another assistant. `desflow mcp` serves the tools to any MCP client, as [MCP Server](https://jaehyeon.me/desflow/latest/ai/mcp-server/) shows.

## More Features

| Group | What it covers |
|---|---|
| [Model parts](https://jaehyeon.me/desflow/latest/user-guide/model-parts/) | tasks in a flow with routing and priorities, resources with queues, preemption, breakdowns and named workers, stores and containers, signals and waits |
| [Inputs](https://jaehyeon.me/desflow/latest/user-guide/model-parts/) | arrivals drawn from a distribution, read from a Kafka topic or a Redis channel, or replayed from a file, cloud storage or a PostgreSQL query; distributions fitted to measured times |
| [Time](https://jaehyeon.me/desflow/latest/user-guide/time-and-pacing/) | a run in real time or at full speed, that starts empty or with the work that is open now, and ends at a time, on an event or once the last work has left |
| [Statistics](https://jaehyeon.me/desflow/latest/user-guide/results/statistics/) | built-in statistics with a suggested warm-up, and as many replications as the precision you choose needs |
| [Integrations](https://jaehyeon.me/desflow/latest/integrations/) | a study run as a task of [Airflow](https://jaehyeon.me/desflow/latest/integrations/airflow/), [Dagster](https://jaehyeon.me/desflow/latest/integrations/dagster/), [Prefect](https://jaehyeon.me/desflow/latest/integrations/prefect/) or [Kestra](https://jaehyeon.me/desflow/latest/integrations/kestra/) |
| [Editor support](https://jaehyeon.me/desflow/latest/cli/schema/) | a JSON Schema that completes and checks blueprints as you type |

## Installation

Install the core library with uv or pip.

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

Connectors and input fitting are optional extras. For example, `uv add "desflow[kafka,parquet]"` or `pip install "desflow[kafka,parquet]"`, and `uv tool install "desflow[kafka,parquet]"` for the `desflow` command:

| Extra | Adds |
|---|---|
| `kafka` | Kafka ingress and egress, and decisions over Kafka |
| `confluent` | Avro, JSON Schema and Protobuf with the Confluent Schema Registry (includes `kafka`) |
| `glue` | Avro, JSON Schema and Protobuf with the AWS Glue Schema Registry (includes `kafka`) |
| `redis` | Redis ingress and egress |
| `postgres` | PostgreSQL ingress and egress |
| `parquet` | Parquet and JSONL files on local disk, S3-compatible storage, Google Cloud Storage or Azure Blob Storage, and records kept in memory as pyarrow tables |
| `iceberg` | Apache Iceberg tables through a REST catalog, a SQL catalog on SQLite or PostgreSQL, or the Glue catalog |
| `fit` | scipy and matplotlib, for [input fitting](https://jaehyeon.me/desflow/latest/user-guide/model-parts/input-fitting/) with `desflow fit`, and for [models from an event log](https://jaehyeon.me/desflow/latest/user-guide/model-parts/event-logs/) with `desflow discover` and `desflow compare` |
| `fake` | Faker, for the `fake` generator of realistic names, addresses and dates |
| `watch` | watchfiles, for `desflow run --watch`, which runs the file again each time it changes |
| `mcp` | the MCP Python SDK, for `desflow mcp`, which serves the desflow commands as tools to an AI assistant, and for the tools that `desflow serve` gives an [AI agent](https://jaehyeon.me/desflow/latest/server/ai-agents/) |
| `server` | the [simulation server](https://jaehyeon.me/desflow/latest/server/), for `desflow serve`, with its pages, its REST API and its schedules, and for `desflow worker` |
| `http` | httpx, for the sink that sends records to an HTTP address |
| `otel` | the OpenTelemetry SDK, for the [metrics of the server](https://jaehyeon.me/desflow/latest/server/monitoring/) and for the [sink](https://jaehyeon.me/desflow/latest/user-guide/live-runs-and-connectors/egress/#opentelemetry) that sends a run's traces and metrics |
| `all` | Every extra above |

[Installation](https://jaehyeon.me/desflow/latest/installation/) gives the cautions of the `fake` extra, and [Upgrading to 1.0](https://jaehyeon.me/desflow/latest/about/upgrading-to-1.0/) moves code from dynamic-des, the earlier name of desflow.

## Commands

[Command Line](https://jaehyeon.me/desflow/latest/cli/) uses every command on one shop.

- **Write and check a model:** [`desflow examples`](https://jaehyeon.me/desflow/latest/cli/examples/) lists and downloads the examples, [`desflow check`](https://jaehyeon.me/desflow/latest/cli/check/) checks that a model builds, [`desflow explain`](https://jaehyeon.me/desflow/latest/cli/explain/) finds its bottleneck before a long run, and [`desflow schema`](https://jaehyeon.me/desflow/latest/cli/schema/) prints the blueprint JSON Schema for an editor.
- **Run and study it:** [`desflow run`](https://jaehyeon.me/desflow/latest/cli/run/) runs a blueprint or its replications, [`desflow test`](https://jaehyeon.me/desflow/latest/cli/test/) runs its tests, [`desflow warmup`](https://jaehyeon.me/desflow/latest/cli/warmup/) suggests a warm-up, [`desflow experiment`](https://jaehyeon.me/desflow/latest/cli/experiment/) compares designs, and [`desflow report`](https://jaehyeon.me/desflow/latest/cli/report/) builds an experiment's report again.
- **Fit the inputs:** [`desflow fit`](https://jaehyeon.me/desflow/latest/cli/fit/) fits distributions to measured times, and [`desflow dist`](https://jaehyeon.me/desflow/latest/cli/dist/) turns a mean and a standard deviation into a family's parameters.
- **Start from data:** [`desflow discover`](https://jaehyeon.me/desflow/latest/cli/discover/) writes a blueprint from the event log of a real process, [`desflow compare`](https://jaehyeon.me/desflow/latest/cli/compare/) measures how close a run is to that log, and [`desflow payload`](https://jaehyeon.me/desflow/latest/cli/payload/) writes a blueprint from sample records or a schema.
- **Server:** [`desflow serve`](https://jaehyeon.me/desflow/latest/cli/serve/) runs the simulation server, [`desflow worker`](https://jaehyeon.me/desflow/latest/cli/worker/) runs simulations for it on another machine, [`desflow clean`](https://jaehyeon.me/desflow/latest/cli/clean/) deletes its old runs, and [`desflow remote`](https://jaehyeon.me/desflow/latest/cli/remote/) uses it from a terminal.
- **AI assistants:** [`desflow mcp`](https://jaehyeon.me/desflow/latest/cli/mcp/) serves the commands as tools to an assistant over MCP.

## Projects Using desflow

Six public projects generate their data with desflow: four data engineering and MLOps demos in [benchtop](https://github.com/jaehyeon-kim/benchtop), the [Agentic Analytics System](https://github.com/jaehyeon-kim/agentic-analytics-system) and a [hot strip mill digital twin](https://github.com/jaehyeon-kim/oml-digital-twin-hotrolling). [Projects Using desflow](https://jaehyeon.me/desflow/latest/gallery/projects/) says what desflow simulates in each.

## Learn More

- The [documentation](https://jaehyeon.me/desflow/) covers every part of desflow.
- [Learn](https://jaehyeon.me/desflow/latest/learn/) teaches discrete-event simulation from the start, then builds one shop through a whole study.
- The [roadmap page](https://jaehyeon.me/desflow/latest/about/roadmap/) shows what each release adds and what comes next.
- Blog posts about desflow are tagged [desflow](https://jaehyeon.me/tags/desflow/) on jaehyeon.me.

## Contributing

[CONTRIBUTING.md](https://github.com/jaehyeon-kim/desflow/blob/main/CONTRIBUTING.md) explains how to set up the repository, run the tests, add a connector or a distribution, and write the docs.

## License

MIT
