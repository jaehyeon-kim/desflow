# desflow

**Realistic event streams from a simulation you can steer while it runs.**

Most test data generators write random rows. desflow writes the events of a working process: orders queue for packers, waits grow at busy times, and a backlog builds when orders arrive faster than the packers can pack them. The data comes from a [SimPy](https://simpy.readthedocs.io/) discrete-event simulation, so each change in it has a cause in the model, as in a real system. [Why desflow](https://jaehyeon.me/desflow/latest/about/why-desflow/index.md) explains why it was built and what it is for.

This shop runs on the desflow server. Orders wait for two packers, a third is added in the browser, and the queue clears.

## What You Can Do

### Describe a Process

A model names what arrives, what is done to it and who does it. It is a [YAML blueprint](https://jaehyeon.me/desflow/latest/user-guide/writing-a-model/index.md) with no Python, a script with the builder API, or SimPy code with the low-level API, and all three publish the same records. The [model parts](https://jaehyeon.me/desflow/latest/user-guide/model-parts/index.md) cover what a real process has: routing and rework, priorities, batches, breakdowns, stock that runs out, and customers who leave a queue.

### Choose Between Designs

`desflow explain` finds the bottleneck of a model before any run. `desflow experiment` then runs each design many times on the same random orders, and gives each result with a 95% interval, which shows how far chance alone could move it. For a shop that asks whether to add a third packer:

| Design        | Mean wait, 95% interval   | Packers busy |
| ------------- | ------------------------- | ------------ |
| two packers   | 4.52 s, from 3.95 to 5.10 | 80%          |
| three packers | 0.53 s, from 0.49 to 0.58 | 53%          |

[Queues and Capacity](https://jaehyeon.me/desflow/latest/learn/first-model/queues-and-capacity/index.md) and [Comparing Designs](https://jaehyeon.me/desflow/latest/learn/studies/comparing-designs/index.md) build this study step by step.

### Build a Model from an Event Log

A process that already runs leaves an event log, such as the records of a ticket system. `desflow discover` reads it, from a file, cloud storage, PostgreSQL, Iceberg or Kafka, and writes the model: the order of the steps, how long each takes, who does the work, and the fields of the records. This is the model it found in four weeks of a repair desk:

The model then answers what the log cannot. With two technicians instead of three, a device would wait 3.6 hours on average for its inspection, not 8 minutes. [Build a Model from a Log](https://jaehyeon.me/desflow/latest/how-to/analysis/build-from-a-log/index.md) goes from the log to this answer, and shows how close the model is to cases it has not seen. [Event Logs](https://jaehyeon.me/desflow/latest/user-guide/model-parts/event-logs/index.md) covers harder processes: work done in batches, orders with items of their own, workers who differ, and a model that starts from the cases that are open now. With no log, [Payloads from Your Data](https://jaehyeon.me/desflow/latest/how-to/generate-data/payloads-from-your-records/index.md) starts from a few sample records or a schema.

### Run Simulations on a Server

[The server](https://jaehyeon.me/desflow/latest/server/index.md) gives a team one place for its simulations. It needs no other service:

```bash
uv tool install "desflow[server]"
desflow serve
```

Open `http://127.0.0.1:8090` and log in with the user `user` and the password `password`. The recording above is a run on this server.

Upload a model, start it from the browser or the REST API, and change its rates and capacities while its graph and charts follow. A [schedule](https://jaehyeon.me/desflow/latest/server/schedules/index.md) writes a dataset every night, and each run keeps the version, the values and the seed it used. For a team, PostgreSQL holds the state and [workers](https://jaehyeon.me/desflow/latest/server/workers/index.md) on other machines take the runs, and [Grafana](https://jaehyeon.me/desflow/latest/server/monitoring/index.md) can show them beside your other systems.

### Feed a Data Pipeline

One run writes to several places at once, each with its own filter: Kafka, Redis, PostgreSQL, Iceberg tables, an HTTP address, an OpenTelemetry receiver, and Parquet or JSONL files on local disk or in cloud storage. It can write months of history at full speed and then [carry on live](https://jaehyeon.me/desflow/latest/gallery/simulation-models/backfill-live/index.md). [Egress](https://jaehyeon.me/desflow/latest/user-guide/live-runs-and-connectors/egress/index.md) shows each sink. The diagram shows how a model, its live parameters and its connectors fit together:

### Test a Detector or a Model Against Known Answers

A scenario plants a fault at a set time, such as a surge of orders, and a separate sink receives the [ground truth](https://jaehyeon.me/desflow/latest/learn/running-live/live-changes/#write-events-and-labels-apart): what changed, when and why. An alert or a machine learning model can then be scored on data whose answer is known.

The fault can also be in the delivery. [Delivery faults](https://jaehyeon.me/desflow/latest/user-guide/live-runs-and-connectors/delivery-faults/index.md) make one sink receive records late, twice, damaged or not at all, while another sink holds what was really sent. So a test can check that a pipeline still gives the right result.

A task can also [ask a system outside the model](https://jaehyeon.me/desflow/latest/user-guide/tasks-and-processes/decisions/index.md) for a decision, such as a recommender, and the simulation shows what its answers do to the queues.

### Test an AI Agent

The server [hides a fault in a simulation](https://jaehyeon.me/desflow/latest/server/test-an-agent/index.md) and lets an AI agent look for it. The agent runs the simulation on, reads it and changes it with MCP tools, then says what is wrong. The score compares its answer with the fault that was planted, with no language model as a judge, and the same seed gives the same test. This is the result of a simple agent on a shop whose orders have become slow:

```text
seed 1: slow_packing, score 1.0, {'fault': 1.0, 'began_at': 1.0, 'goal': 1.0}
seed 2: none, score 1.0, {'fault': 1.0}
```

An agent can also [look after a run](https://jaehyeon.me/desflow/latest/server/ai-agents/index.md) that is not a test, within the limits that the model sets.

### Work with an AI Assistant

The [plugin](https://jaehyeon.me/desflow/latest/ai/plugin/index.md) for Claude Code, Codex and Antigravity gives the assistant the desflow skill and the desflow commands as tools. It then writes a model from your description, checks it and runs it.

## Commands

The package comes with the `desflow` command. It runs, checks, compares and fits models with no Python to write, and it starts the server. [Command Line](https://jaehyeon.me/desflow/latest/cli/index.md) uses every command on the shop of the `experiment` example.

| Command              | What you use it for                                                         | How to use it                                                                                                    | Reference                                                                                                                                                                                                                                                        |
| -------------------- | --------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `desflow examples`   | list the examples with `list`, and download one with `get`                  | [Get an Example](https://jaehyeon.me/desflow/latest/cli/#get-an-example)                                         | [`desflow examples`](https://jaehyeon.me/desflow/latest/cli/examples/index.md), [`desflow examples list`](https://jaehyeon.me/desflow/latest/cli/examples-list/index.md), [`desflow examples get`](https://jaehyeon.me/desflow/latest/cli/examples-get/index.md) |
| `desflow explain`    | check a model for bottlenecks before a long run                             | [Check It Before a Long Run](https://jaehyeon.me/desflow/latest/cli/#check-it-before-a-long-run)                 | [`desflow explain`](https://jaehyeon.me/desflow/latest/cli/explain/index.md)                                                                                                                                                                                     |
| `desflow check`      | check that blueprints and builder files build, without running them         | [Check It Before a Long Run](https://jaehyeon.me/desflow/latest/cli/#check-it-before-a-long-run)                 | [`desflow check`](https://jaehyeon.me/desflow/latest/cli/check/index.md)                                                                                                                                                                                         |
| `desflow run`        | run a blueprint, or its replications with a 95% interval for each statistic | [Run It](https://jaehyeon.me/desflow/latest/cli/#run-it)                                                         | [`desflow run`](https://jaehyeon.me/desflow/latest/cli/run/index.md)                                                                                                                                                                                             |
| `desflow test`       | run the `tests` of a blueprint and report the statistics that differ        | [Run It](https://jaehyeon.me/desflow/latest/cli/#run-it)                                                         | [`desflow test`](https://jaehyeon.me/desflow/latest/cli/test/index.md)                                                                                                                                                                                           |
| `desflow experiment` | compare designs of a model and check them against bounds                    | [Compare Designs](https://jaehyeon.me/desflow/latest/cli/#compare-designs)                                       | [`desflow experiment`](https://jaehyeon.me/desflow/latest/cli/experiment/index.md)                                                                                                                                                                               |
| `desflow report`     | build an experiment's report again from its files                           | [Compare Designs](https://jaehyeon.me/desflow/latest/cli/#compare-designs)                                       | [`desflow report`](https://jaehyeon.me/desflow/latest/cli/report/index.md)                                                                                                                                                                                       |
| `desflow fit`        | fit every distribution family to measured times                             | [Fit Measured Times](https://jaehyeon.me/desflow/latest/cli/#fit-measured-times)                                 | [`desflow fit`](https://jaehyeon.me/desflow/latest/cli/fit/index.md)                                                                                                                                                                                             |
| `desflow discover`   | write a blueprint from the event log of a real process                      | [Model an Event Log](https://jaehyeon.me/desflow/latest/cli/#model-an-event-log)                                 | [`desflow discover`](https://jaehyeon.me/desflow/latest/cli/discover/index.md)                                                                                                                                                                                   |
| `desflow compare`    | measure how far one event log is from another                               | [Model an Event Log](https://jaehyeon.me/desflow/latest/cli/#model-an-event-log)                                 | [`desflow compare`](https://jaehyeon.me/desflow/latest/cli/compare/index.md)                                                                                                                                                                                     |
| `desflow payload`    | write a blueprint from sample records or a schema                           | [Model an Event Log](https://jaehyeon.me/desflow/latest/cli/#model-an-event-log)                                 | [`desflow payload`](https://jaehyeon.me/desflow/latest/cli/payload/index.md)                                                                                                                                                                                     |
| `desflow dist`       | turn a mean and a standard deviation into a family's parameters, and back   | [Convert Parameters](https://jaehyeon.me/desflow/latest/cli/#convert-parameters)                                 | [`desflow dist`](https://jaehyeon.me/desflow/latest/cli/dist/index.md)                                                                                                                                                                                           |
| `desflow schema`     | print the blueprint JSON Schema, for an editor                              | [Set Up an Editor](https://jaehyeon.me/desflow/latest/cli/#set-up-an-editor)                                     | [`desflow schema`](https://jaehyeon.me/desflow/latest/cli/schema/index.md)                                                                                                                                                                                       |
| `desflow mcp`        | serve the commands as tools to an AI assistant on your machine              | [Serve the Commands to an Assistant](https://jaehyeon.me/desflow/latest/cli/#serve-the-commands-to-an-assistant) | [`desflow mcp`](https://jaehyeon.me/desflow/latest/cli/mcp/index.md)                                                                                                                                                                                             |
| `desflow serve`      | run the simulation server, with its pages, its REST API and its schedules   | [Run the Server](https://jaehyeon.me/desflow/latest/cli/#run-the-server)                                         | [`desflow serve`](https://jaehyeon.me/desflow/latest/cli/serve/index.md)                                                                                                                                                                                         |
| `desflow worker`     | run simulations for a server on another machine                             | [Run the Server](https://jaehyeon.me/desflow/latest/cli/#run-the-server)                                         | [`desflow worker`](https://jaehyeon.me/desflow/latest/cli/worker/index.md)                                                                                                                                                                                       |
| `desflow clean`      | delete the old runs of a server                                             | [Run the Server](https://jaehyeon.me/desflow/latest/cli/#run-the-server)                                         | [`desflow clean`](https://jaehyeon.me/desflow/latest/cli/clean/index.md)                                                                                                                                                                                         |

## Where to Start

A new reader follows one path: [Installation](https://jaehyeon.me/desflow/latest/installation/index.md), then [What Is DES?](https://jaehyeon.me/desflow/latest/learn/what-is-des/index.md), then the tutorial in [Learn](https://jaehyeon.me/desflow/latest/learn/index.md), which starts with [First Simulation](https://jaehyeon.me/desflow/latest/learn/first-model/first-simulation/index.md) and builds one shop model page by page. The table sends a reader with a task of their own to the page that does it.

| To                                                                     | Start with                                                                                                                                                  |
| ---------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Learn why desflow exists and what it is for                            | [Why desflow](https://jaehyeon.me/desflow/latest/about/why-desflow/index.md)                                                                                |
| Find how many packers keep orders from waiting long                    | [Queues and Capacity](https://jaehyeon.me/desflow/latest/learn/first-model/queues-and-capacity/index.md)                                                    |
| Stream events to Kafka                                                 | [Kafka Digital Twin](https://jaehyeon.me/desflow/latest/gallery/simulation-models/kafka/index.md)                                                           |
| Write history to Parquet or Iceberg at full speed, then keep streaming | [Parquet History, Kafka Live](https://jaehyeon.me/desflow/latest/gallery/simulation-models/backfill-live/index.md)                                          |
| Run simulations for a team, from a browser or on a schedule            | [First Run](https://jaehyeon.me/desflow/latest/server/first-run/index.md) on the server                                                                     |
| Test a pipeline with late, repeated or missing records                 | [Delivery Faults](https://jaehyeon.me/desflow/latest/user-guide/live-runs-and-connectors/delivery-faults/index.md)                                          |
| Find out how well an AI agent finds a fault                            | [Test an AI Agent](https://jaehyeon.me/desflow/latest/server/test-an-agent/index.md)                                                                        |
| Change parameters during a run                                         | [Live Parameters](https://jaehyeon.me/desflow/latest/user-guide/live-runs-and-connectors/live-parameters/index.md)                                          |
| Compare two designs and say which is better                            | [Comparing Designs](https://jaehyeon.me/desflow/latest/learn/studies/comparing-designs/index.md)                                                            |
| Build a model from the event log of a real process                     | [Build a Model from a Log](https://jaehyeon.me/desflow/latest/how-to/analysis/build-from-a-log/index.md)                                                    |
| Make records like your own, from samples or a schema                   | [Payloads from Your Data](https://jaehyeon.me/desflow/latest/how-to/generate-data/payloads-from-your-records/index.md)                                      |
| Fit service times to measured data                                     | [Fitting the Inputs](https://jaehyeon.me/desflow/latest/learn/inputs/fit-the-inputs/index.md)                                                               |
| Move a SimPy model to desflow                                          | [Coming from SimPy](https://jaehyeon.me/desflow/latest/simpy/coming-from-simpy/index.md)                                                                    |
| Run a study from Airflow, Dagster, Prefect or Kestra                   | [Integrations](https://jaehyeon.me/desflow/latest/integrations/index.md)                                                                                    |
| Give an AI assistant the skill and the desflow commands                | [AI Assistants](https://jaehyeon.me/desflow/latest/ai/index.md)                                                                                             |
| Find every option of a part of desflow                                 | [User Guide](https://jaehyeon.me/desflow/latest/user-guide/index.md)                                                                                        |
| Do one task, step by step                                              | [How-To](https://jaehyeon.me/desflow/latest/how-to/index.md)                                                                                                |
| Look up a YAML key or a class                                          | [YAML Keys](https://jaehyeon.me/desflow/latest/reference/yaml-keys/index.md) and [API Reference](https://jaehyeon.me/desflow/latest/reference/api/index.md) |
| See public projects that generate their data with desflow              | [Projects Using desflow](https://jaehyeon.me/desflow/latest/gallery/projects/index.md)                                                                      |
