# desflow

**Realistic event streams from a simulation you can steer while it runs.**

Most test data generators write random rows. desflow writes the events of a working process: orders queue for packers, waits grow at busy times, and a backlog builds when orders arrive faster than the packers can pack them. The data comes from a [SimPy](https://simpy.readthedocs.io/) discrete-event simulation, so each change in it has a cause in the model, as in a real system. [Why desflow](about/why-desflow.md) explains why it was built and what it is for.

<div align="center">
  <img src="assets/server/live-change.gif" alt="A run on the desflow server: the queue for two packers grows, a third packer is added in the browser, and the queue clears" width="800" />
</div>

This shop runs on the desflow server. Orders wait for two packers, a third is added in the browser, and the queue clears.

## What You Can Do

### Describe a Process

A model names what arrives, what is done to it and who does it. It is a [YAML blueprint](user-guide/writing-a-model/index.md) with no Python, a script with the builder API, or SimPy code with the low-level API, and all three publish the same records. The [model parts](user-guide/model-parts/index.md) cover what a real process has: routing and rework, priorities, batches, breakdowns, stock that runs out, and customers who leave a queue.

### Choose Between Designs

`desflow explain` finds the bottleneck of a model before any run. `desflow experiment` then runs each design many times on the same random orders, and gives each result with a 95% interval, which shows how far chance alone could move it. For a shop that asks whether to add a third packer:

| Design | Mean wait, 95% interval | Packers busy |
|---|---|---|
| two packers | 4.52 s, from 3.95 to 5.10 | 80% |
| three packers | 0.53 s, from 0.49 to 0.58 | 53% |

[Queues and Capacity](learn/first-model/queues-and-capacity.md) and [Comparing Designs](learn/studies/comparing-designs.md) build this study step by step.

### Build a Model from an Event Log

A process that already runs leaves an event log, such as the records of a ticket system. `desflow discover` reads it, from a file, cloud storage, PostgreSQL, Iceberg or Kafka, and writes the model: the order of the steps, how long each takes, who does the work, and the fields of the records. This is the model it found in four weeks of a repair desk:

<div align="center">
  <img src="assets/diagrams/repair-desk-model.png" alt="The model found in the log of a repair desk: devices are received, inspected, and either repaired and tested or handed back, by one clerk and three technicians" width="640" />
</div>

The model then answers what the log cannot. With two technicians instead of three, a device would wait 3.6 hours on average for its inspection, not 8 minutes. [Build a Model from a Log](how-to/analysis/build-from-a-log.md) goes from the log to this answer, and shows how close the model is to cases it has not seen. [Event Logs](user-guide/model-parts/event-logs.md) covers harder processes: work done in batches, orders with items of their own, workers who differ, and a model that starts from the cases that are open now. With no log, [Payloads from Your Data](how-to/generate-data/payloads-from-your-records.md) starts from a few sample records or a schema.

### Run Simulations on a Server

[The server](server/index.md) gives a team one place for its simulations. It needs no other service:

```bash
uv tool install "desflow[server]"
desflow serve
```

Open `http://127.0.0.1:8090` and log in with the user `user` and the password `password`. The recording above is a run on this server.

Upload a model, start it from the browser or the REST API, and change its rates and capacities while its graph and charts follow. A [schedule](server/schedules.md) writes a dataset every night, and each run keeps the version, the values and the seed it used. For a team, PostgreSQL holds the state and [workers](server/workers.md) on other machines take the runs, and [Grafana](server/monitoring.md) can show them beside your other systems.

### Feed a Data Pipeline

One run writes to several places at once, each with its own filter: Kafka, Redis, PostgreSQL, Iceberg tables, an HTTP address, an OpenTelemetry receiver, and Parquet or JSONL files on local disk or in cloud storage. It can write months of history at full speed and then [carry on live](gallery/simulation-models/backfill-live.md). [Egress](user-guide/live-runs-and-connectors/egress.md) shows each sink. The diagram shows how a model, its live parameters and its connectors fit together:

<div align="center">
  <img src="assets/diagrams/architecture.png" alt="desflow architecture" width="900" />
</div>

### Test a Detector or a Model Against Known Answers

A scenario plants a fault at a set time, such as a surge of orders, and a separate sink receives the [ground truth](learn/running-live/live-changes.md#write-events-and-labels-apart): what changed, when and why. An alert or a machine learning model can then be scored on data whose answer is known.

The fault can also be in the delivery. [Delivery faults](user-guide/live-runs-and-connectors/delivery-faults.md) make one sink receive records late, twice, damaged or not at all, while another sink holds what was really sent. So a test can check that a pipeline still gives the right result.

A task can also [ask a system outside the model](user-guide/tasks-and-processes/decisions.md) for a decision, such as a recommender, and the simulation shows what its answers do to the queues.

### Test an AI Agent

The server [hides a fault in a simulation](server/test-an-agent.md) and lets an AI agent look for it. The agent runs the simulation on, reads it and changes it with MCP tools, then says what is wrong. The score compares its answer with the fault that was planted, with no language model as a judge, and the same seed gives the same test. This is the result of a simple agent on a shop whose orders have become slow:

```text
seed 1: slow_packing, score 1.0, {'fault': 1.0, 'began_at': 1.0, 'goal': 1.0}
seed 2: none, score 1.0, {'fault': 1.0}
```

An agent can also [look after a run](server/ai-agents.md) that is not a test, within the limits that the model sets.

### Work with an AI Assistant

The [plugin](ai/plugin.md) for Claude Code, Codex and Antigravity gives the assistant the desflow skill and the desflow commands as tools. It then writes a model from your description, checks it and runs it.

## Commands

The package comes with the `desflow` command. It runs, checks, compares and fits models with no Python to write, and it starts the server. [Command Line](cli/index.md) uses every command on the shop of the `experiment` example.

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
| `desflow discover` | write a blueprint from the event log of a real process | [Model an Event Log](cli/index.md#model-an-event-log) | [`desflow discover`](cli/discover.md) |
| `desflow compare` | measure how far one event log is from another | [Model an Event Log](cli/index.md#model-an-event-log) | [`desflow compare`](cli/compare.md) |
| `desflow payload` | write a blueprint from sample records or a schema | [Model an Event Log](cli/index.md#model-an-event-log) | [`desflow payload`](cli/payload.md) |
| `desflow dist` | turn a mean and a standard deviation into a family's parameters, and back | [Convert Parameters](cli/index.md#convert-parameters) | [`desflow dist`](cli/dist.md) |
| `desflow schema` | print the blueprint JSON Schema, for an editor | [Set Up an Editor](cli/index.md#set-up-an-editor) | [`desflow schema`](cli/schema.md) |
| `desflow mcp` | serve the commands as tools to an AI assistant on your machine | [Serve the Commands to an Assistant](cli/index.md#serve-the-commands-to-an-assistant) | [`desflow mcp`](cli/mcp.md) |
| `desflow serve` | run the simulation server, with its pages, its REST API and its schedules | [Run the Server](cli/index.md#run-the-server) | [`desflow serve`](cli/serve.md) |
| `desflow worker` | run simulations for a server on another machine | [Run the Server](cli/index.md#run-the-server) | [`desflow worker`](cli/worker.md) |
| `desflow clean` | delete the old runs of a server | [Run the Server](cli/index.md#run-the-server) | [`desflow clean`](cli/clean.md) |

## Where to Start

A new reader follows one path: [Installation](installation.md), then [What Is DES?](learn/what-is-des.md), then the tutorial in [Learn](learn/index.md), which starts with [First Simulation](learn/first-model/first-simulation.md) and builds one shop model page by page. The table sends a reader with a task of their own to the page that does it.

| To | Start with |
|---|---|
| Learn why desflow exists and what it is for | [Why desflow](about/why-desflow.md) |
| Find how many packers keep orders from waiting long | [Queues and Capacity](learn/first-model/queues-and-capacity.md) |
| Stream events to Kafka | [Kafka Digital Twin](gallery/simulation-models/kafka.md) |
| Write history to Parquet or Iceberg at full speed, then keep streaming | [Parquet History, Kafka Live](gallery/simulation-models/backfill-live.md) |
| Run simulations for a team, from a browser or on a schedule | [First Run](server/first-run.md) on the server |
| Test a pipeline with late, repeated or missing records | [Delivery Faults](user-guide/live-runs-and-connectors/delivery-faults.md) |
| Find out how well an AI agent finds a fault | [Test an AI Agent](server/test-an-agent.md) |
| Change parameters during a run | [Live Parameters](user-guide/live-runs-and-connectors/live-parameters.md) |
| Compare two designs and say which is better | [Comparing Designs](learn/studies/comparing-designs.md) |
| Build a model from the event log of a real process | [Build a Model from a Log](how-to/analysis/build-from-a-log.md) |
| Make records like your own, from samples or a schema | [Payloads from Your Data](how-to/generate-data/payloads-from-your-records.md) |
| Fit service times to measured data | [Fitting the Inputs](learn/inputs/fit-the-inputs.md) |
| Move a SimPy model to desflow | [Coming from SimPy](simpy/coming-from-simpy.md) |
| Run a study from Airflow, Dagster, Prefect or Kestra | [Integrations](integrations/index.md) |
| Give an AI assistant the skill and the desflow commands | [AI Assistants](ai/index.md) |
| Find every option of a part of desflow | [User Guide](user-guide/index.md) |
| Do one task, step by step | [How-To](how-to/index.md) |
| Look up a YAML key or a class | [YAML Keys](reference/yaml-keys.md) and [API Reference](reference/api.md) |
| See public projects that generate their data with desflow | [Projects Using desflow](gallery/projects.md) |
