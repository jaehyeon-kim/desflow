# desflow

**Realistic event streams from a simulation you can steer while it runs.**

Most test data generators write random rows. desflow writes the events of a working process: orders queue for packers, waits grow at busy times, and a backlog builds when orders arrive faster than the packers can pack them. The data comes from a [SimPy](https://simpy.readthedocs.io/) discrete-event simulation, so each change in it has a cause in the model, as in a real system. [Why desflow](about/why-desflow.md) explains why it was built and what it is for.

The three ways to write a model build one real-time run. Ingress connectors change its live parameters while it runs, and egress connectors write its events and telemetry:

<div align="center">
  <img src="assets/diagrams/architecture.png" alt="desflow architecture" width="900" />
</div>

The control dashboard of the [Kafka Digital Twin](gallery/simulation-models/kafka.md) example changes simulation parameters during a run, and the telemetry shows the effect without a restart. The example's Quick Start runs the dashboard beside the simulation:

<div align="center">
  <img src="assets/dashboard-preview.gif" alt="Live parameter updates from the control dashboard" width="800" />
</div>

---

## Key Features

| Group | What it covers |
|---|---|
| [Ways to write a model](user-guide/writing-a-model/index.md) | a YAML blueprint with no Python, a Python script with the builder API, or SimPy code with the low-level API. All three build the same model and publish the same records. |
| [Model parts](user-guide/model-parts/index.md) | arrivals drawn from a distribution, changed on a schedule or replayed from a file; tasks that run in a flow, with routing, rework and priorities; resources with queues, preemption, breakdowns and queue limits; stores and containers; signals, waits, patience and failures |
| [Time](user-guide/time-and-pacing/index.md) | a run in real time or at full speed, history written at full speed and then carried on live, and a run that ends at a time, on an event or once the last work has left |
| [Live changes](user-guide/live-runs-and-connectors/live-parameters.md) | arrival rates, service times and capacities changed during a run by name, such as `Shop.arrival.orders.rate`, from a timed scenario, a local schedule, a file you edit, Kafka, Redis or PostgreSQL |
| [Records](reference/records-and-telemetry.md) | an event for each step of each entity, telemetry with the statistics, and label records that hold the ground truth of each planned change. Records are JSON, Avro, JSON Schema or Protobuf through the Confluent or AWS Glue Schema Registry, or Pydantic models. |
| [Connectors](user-guide/live-runs-and-connectors/egress.md) | several sinks in one run, each with its own filter: Kafka, including SASL, mTLS, OAuth and AWS IAM clusters, Redis, PostgreSQL, Parquet or JSONL files on local disk, S3-compatible storage, Google Cloud Storage or Azure Blob Storage, and Iceberg tables. A connector of your own is one class. |
| [Studies](user-guide/results/statistics.md) | built-in statistics with a warm-up, replications with a 95% interval for each statistic, experiments that compare designs with the same random numbers and write a report, a check against the queueing formulas before a long run, and distributions fitted to measured times |
| [Models from data](user-guide/model-parts/event-logs.md) | a model written from the event log of a real process, with its steps, times, resources and fields, tuned and scored against the log; and payloads written from sample records or a schema |
| [Tools](cli/index.md) | the `desflow` command, and a JSON Schema that gives an editor completion for blueprints |
| [Integrations](integrations/index.md) | a study run as a task of Airflow, Dagster, Prefect or Kestra, and a later task that reads the figures from the file the run writes |
| [AI Assistants](ai/index.md) | a plugin for Claude Code, Codex or Antigravity that installs the desflow skill, with which an assistant writes, checks and runs models, and the `desflow mcp` server, which gives it the desflow commands as tools |

## Build a Model from an Event Log

A process that already runs leaves an event log, such as the records of a ticket system. `desflow discover` reads it and writes the model: the order of the steps, how long each takes, who does the work, and the fields of the records. This is the model it found in four weeks of a repair desk:

<div align="center">
  <img src="assets/diagrams/repair-desk-model.png" alt="The model found in the log of a repair desk: devices are received, inspected, and either repaired and tested or handed back, by one clerk and three technicians" width="640" />
</div>

The model then answers what the log cannot. With two technicians instead of three, a device would wait 3.6 hours on average for its inspection, not 8 minutes. [Build a Model from a Log](how-to/analysis/build-from-a-log.md) goes from the log to this answer, and shows how close the model is to cases it has not seen. With no log, [Payloads from Your Data](how-to/generate-data/payloads-from-your-records.md) starts from a few sample records or a schema.

## Commands

The package comes with the `desflow` command. It runs a blueprint, and checks, compares and fits models, with no Python to write. [Command Line](cli/index.md) uses every command on the shop of the `experiment` example.

| Command | What you use it for | How to use it | Reference |
|---|---|---|---|
| `desflow examples` | list the examples with `list`, and download one with `get` | [Get an Example](cli/index.md#get-an-example) | [`desflow examples`](cli/examples.md), [`desflow examples list`](cli/examples-list.md), [`desflow examples get`](cli/examples-get.md) |
| `desflow explain` | check a model for bottlenecks before a long run | [Check It Before a Long Run](cli/index.md#check-it-before-a-long-run) | [`desflow explain`](cli/explain.md) |
| `desflow check` | check that blueprints and builder files build, without running them | [Check It Before a Long Run](cli/index.md#check-it-before-a-long-run) | [`desflow check`](cli/check.md) |
| `desflow run` | run a blueprint, or its replications with a 95% interval for each statistic | [Run It](cli/index.md#run-it) | [`desflow run`](cli/run.md) |
| `desflow test` | run the `tests` of a blueprint and report the statistics that differ | [Run It](cli/index.md#run-it) | [`desflow test`](cli/test.md) |
| `desflow experiment` | compare designs of a model and check them against bounds | [Compare Designs](cli/index.md#compare-designs) | [`desflow experiment`](cli/experiment.md) |
| `desflow report` | build an experiment's report again from its files | [Compare Designs](cli/index.md#compare-designs) | [`desflow report`](cli/report.md) |
| `desflow fit` | fit every distribution family to measured times | [Fit Measured Times](cli/index.md#fit-measured-times) | [`desflow fit`](cli/fit.md) |
| `desflow dist` | turn a mean and a standard deviation into a family's parameters, and back | [Convert Parameters](cli/index.md#convert-parameters) | [`desflow dist`](cli/dist.md) |
| `desflow discover` | write a blueprint from the event log of a real process | [Model an Event Log](cli/index.md#model-an-event-log) | [`desflow discover`](cli/discover.md) |
| `desflow compare` | measure how far one event log is from another | [Model an Event Log](cli/index.md#model-an-event-log) | [`desflow compare`](cli/compare.md) |
| `desflow payload` | write a blueprint from sample records or a schema | [Model an Event Log](cli/index.md#model-an-event-log) | [`desflow payload`](cli/payload.md) |
| `desflow schema` | print the blueprint JSON Schema, for an editor | [Set Up an Editor](cli/index.md#set-up-an-editor) | [`desflow schema`](cli/schema.md) |
| `desflow mcp` | serve the commands as tools to an AI assistant on your machine | [Serve the Commands to an Assistant](cli/index.md#serve-the-commands-to-an-assistant) | [`desflow mcp`](cli/mcp.md) |

## Where to Start

A new reader follows one path: [Installation](installation.md), then [What Is DES?](learn/what-is-des.md), then the tutorial in [Learn](learn/index.md), which starts with [First Simulation](learn/first-model/first-simulation.md) and builds one shop model page by page. The table sends a reader with a task of their own to the page that does it.

| To | Start with |
|---|---|
| Learn why desflow exists and what it is for | [Why desflow](about/why-desflow.md) |
| Find how many packers keep orders from waiting long | [Queues and Capacity](learn/first-model/queues-and-capacity.md) |
| Stream events to Kafka | [Kafka Digital Twin](gallery/simulation-models/kafka.md) |
| Write history to Parquet or Iceberg at full speed, then keep streaming | [Parquet History, Kafka Live](gallery/simulation-models/backfill-live.md) |
| Change parameters during a run | [Live Parameters](user-guide/live-runs-and-connectors/live-parameters.md) |
| Compare two designs and say which is better | [Comparing Designs](learn/studies/comparing-designs.md) |
| Fit service times to measured data | [Fitting the Inputs](learn/inputs/fit-the-inputs.md) |
| Build a model from the event log of a real process | [Build a Model from a Log](how-to/analysis/build-from-a-log.md) |
| Make records like your own, from samples or a schema | [Payloads from Your Data](how-to/generate-data/payloads-from-your-records.md) |
| Move a SimPy model to desflow | [Coming from SimPy](simpy/coming-from-simpy.md) |
| Run a study from Airflow, Dagster, Prefect or Kestra | [Integrations](integrations/index.md) |
| Give an AI assistant the skill and the desflow commands | [AI Assistants](ai/index.md) |
| Find every option of a part of desflow | [User Guide](user-guide/index.md) |
| Do one task, step by step | [How-To](how-to/index.md) |
| Look up a YAML key or a class | [YAML Keys](reference/yaml-keys.md) and [API Reference](reference/api.md) |
| See public projects that generate their data with desflow | [Projects Using desflow](gallery/projects.md) |
