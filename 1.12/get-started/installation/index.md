# Installation

Install desflow, then run a small shop to see what it does. desflow needs Python 3.11 or later, and this page needs no other service.

## Install the Package

desflow works on Linux, macOS and Windows. On Windows, [WSL2](https://learn.microsoft.com/windows/wsl/install) is recommended, because the commands on this site are written for a Linux or macOS terminal.

desflow is an open source Python package under the MIT licence, and uv or pip installs it. If you have neither, [install uv](https://docs.astral.sh/uv/getting-started/installation/), which also downloads Python when it is missing. The first uv line below gives you the `desflow` command, and that is all you need for YAML:

**uv:**

```bash
# desflow command
uv tool install desflow

# Or the library, in a uv project
uv add desflow
```

**pip:**

```bash
pip install desflow
```

Check that the command works. It prints the version you installed:

```bash
desflow --version
```

**To upgrade later,** use `uv tool upgrade desflow`, `uv add --upgrade-package desflow desflow` in a uv project, or `pip install --upgrade desflow`. Read Upgrading in the [Changelog](https://jaehyeon.me/desflow/latest/about/changelog/index.md) first. For a server, follow [Upgrade](https://jaehyeon.me/desflow/latest/server/backup-upgrade-monitoring/#upgrade). From dynamic-des, the old name of desflow, follow [Upgrading to 1.0](https://jaehyeon.me/desflow/latest/about/upgrading-to-1.0/#removed-names).

If the terminal does not find `desflow`, close it, open a new one and try again. If that does not help and you use uv, run `uv tool update-shell` and open a new terminal once more.

A desflow [server](https://jaehyeon.me/desflow/latest/server/index.md) that runs on another machine needs no installation on yours: open its address in a browser, as [Browser UI](https://jaehyeon.me/desflow/latest/server/browser-ui/index.md) shows.

## Run an Example

The `local` example is a shop that receives and packs orders. It prints a record each time something happens to an order, runs in real time and stops after 30 seconds. The tabs hold the same shop written three ways. If you are not sure which to pick, take YAML, which needs no Python. `cd` goes into a folder, and the next command then finds the files there:

**YAML:**

**Quick Start**

`desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

**uv:**

```bash
# 1. Install
uv tool install desflow

# 2. Download the example
desflow examples get local --api yaml
cd local/yaml

# 3. Run it
desflow run local.yaml
```

**pip:**

```bash
# 1. Install
pip install desflow

# 2. Download the example
desflow examples get local --api yaml
cd local/yaml

# 3. Run it
desflow run local.yaml
```

**Builder:**

**Quick Start**

`desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

**uv:**

```bash
# 1. Install
uv tool install desflow

# 2. Download the example
desflow examples get local --api builder
cd local/builder

# 3. Run it
uv run --no-project --with desflow local_example.py
```

**pip:**

```bash
# 1. Install
pip install desflow

# 2. Download the example
desflow examples get local --api builder
cd local/builder

# 3. Run it
python local_example.py
```

**Low-level:**

**Quick Start**

`desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

**uv:**

```bash
# 1. Install
uv tool install desflow

# 2. Download the example
desflow examples get local --api low-level
cd local/low-level

# 3. Run it
uv run --no-project --with desflow local_example.py
```

**pip:**

```bash
# 1. Install
pip install desflow

# 2. Download the example
desflow examples get local --api low-level
cd local/low-level

# 3. Run it
python local_example.py
```

Each order prints a `queued` record when it arrives, a `started` record when a packer begins and a last record when it is packed. The wait of an order is the time between the first two. This is the first order, with the other records and some fields left out:

```text
sim_ts 0.314  orders-1  queued
sim_ts 0.314  orders-1  started
sim_ts 3.243  orders-1  order_packed
```

`sim_ts` is the time in the simulation, in seconds. The packer was free, so this order did not wait, and packing took 2.9 seconds.

`desflow examples` lists the other examples. Some need Kafka, a database or an object store, and [External Services and Simulation Server](https://jaehyeon.me/desflow/latest/get-started/local-services/index.md) shows how to start one, and how to start the simulation server.

## Add Connectors and Tools

The core package runs models and prints their records. Install an extra when a model needs it.

Connectors and input fitting are optional extras. For example, `uv add "desflow[kafka,parquet]"` or `pip install "desflow[kafka,parquet]"`, and `uv tool install "desflow[kafka,parquet]"` for the `desflow` command:

| Extra       | Adds                                                                                                                                                                                                                                                                                                                                               |
| ----------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `kafka`     | Kafka ingress and egress, and decisions over Kafka                                                                                                                                                                                                                                                                                                 |
| `confluent` | Avro, JSON Schema and Protobuf with the Confluent Schema Registry (includes `kafka`)                                                                                                                                                                                                                                                               |
| `glue`      | Avro, JSON Schema and Protobuf with the AWS Glue Schema Registry (includes `kafka`)                                                                                                                                                                                                                                                                |
| `redis`     | Redis ingress and egress                                                                                                                                                                                                                                                                                                                           |
| `postgres`  | PostgreSQL ingress and egress                                                                                                                                                                                                                                                                                                                      |
| `parquet`   | Parquet and JSONL files on local disk, S3-compatible storage, Google Cloud Storage or Azure Blob Storage, and records kept in memory as pyarrow tables                                                                                                                                                                                             |
| `iceberg`   | Apache Iceberg tables through a REST catalog, a SQL catalog on SQLite or PostgreSQL, or the Glue catalog                                                                                                                                                                                                                                           |
| `fit`       | scipy and matplotlib, for [input fitting](https://jaehyeon.me/desflow/latest/build-a-model/build-from-your-data/fit-a-distribution/index.md) with `desflow fit`, and for [models from an event log](https://jaehyeon.me/desflow/latest/build-a-model/build-from-your-data/discover-a-model/index.md) with `desflow discover` and `desflow compare` |
| `fake`      | Faker, for the [`fake` generator](https://jaehyeon.me/desflow/latest/generate-and-send-data/fields-and-values/names-and-places/index.md) of realistic names, addresses and dates. Keep its version fixed: another version gives other values for the same seed                                                                                     |
| `watch`     | watchfiles, for `desflow run --watch`, which runs the file again each time it changes                                                                                                                                                                                                                                                              |
| `mcp`       | the MCP Python SDK, for `desflow mcp`, which serves the desflow commands as tools to an AI assistant, and for the tools that `desflow serve` gives an [AI agent](https://jaehyeon.me/desflow/latest/server/ai-agents/index.md)                                                                                                                     |
| `server`    | the [simulation server](https://jaehyeon.me/desflow/latest/server/index.md), for `desflow serve`, with its pages, its REST API and its schedules, and for `desflow worker`                                                                                                                                                                         |
| `http`      | httpx, for the sink that sends records to an HTTP address                                                                                                                                                                                                                                                                                          |
| `otel`      | the OpenTelemetry SDK, for the [metrics of the server](https://jaehyeon.me/desflow/latest/server/backup-upgrade-monitoring/#metrics-in-grafana) and for the [sink](https://jaehyeon.me/desflow/latest/generate-and-send-data/write-records-out/http-and-opentelemetry/#opentelemetry) that sends a run's traces and metrics                        |
| `all`       | Every extra above                                                                                                                                                                                                                                                                                                                                  |

On Python 3.15, the `kafka`, `confluent` and `glue` extras build aiokafka, and the `iceberg` extra builds pyiceberg and zstandard, from source, because those packages publish no wheel for 3.15 yet. A build from source needs a C compiler.

## Supported Platforms

desflow supports Python 3.11 to 3.15. A later 1.x release may need a newer Python, once a version has reached its end of life or a dependency drops it. pip then installs the last release that supports yours. Fixes, including security fixes, come in 1.x releases, and [SECURITY.md](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/SECURITY.md) says how to report a vulnerability.

| Platform | What is supported                                                                                                                                                          |
| -------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Linux    | every feature, tested in CI                                                                                                                                                |
| macOS    | every feature. desflow is developed on macOS, and CI does not test it there                                                                                                |
| Windows  | the library, the command and the server, tested in CI. WSL2 is recommended, and the examples that run services with [odctl](https://github.com/jaehyeon-kim/odctl) need it |

## Next Steps

- **New to simulation:** read [What Is Discrete-Event Simulation?](https://jaehyeon.me/desflow/latest/learn/what-is-des/index.md), then follow the [tutorial](https://jaehyeon.me/desflow/latest/learn/first-model/first-simulation/index.md), which builds one shop step by step.
- **You know SimPy:** [Coming from SimPy](https://jaehyeon.me/desflow/latest/reference/simpy/coming-from-simpy/index.md) shows where each part of a SimPy model goes.
- **You have a task in mind:** the table on [Home](https://jaehyeon.me/desflow/latest/#where-to-start) leads to the section for it.
