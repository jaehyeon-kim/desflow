# Installation

Install desflow, then run a small shop to see what it does. desflow needs Python 3.11 or later, and this page needs no other service.

## Install the Package

**You never used a terminal?** Ask a colleague to run the [server](server/index.md). Then you work in the browser and install nothing, as [Use a Colleague's Server](server/browser-ui.md#use-a-colleagues-server) shows.

The commands of this site go into a terminal: the app **Terminal** on macOS and Linux. **On Windows**, the app **PowerShell** is enough to install desflow, to run and compare models, and to start the server: every command that begins with `desflow` works there. You need [WSL2](https://learn.microsoft.com/windows/wsl/install), a Linux terminal inside Windows, only for the examples with Kafka or a database, and for lines with `for`, `grep` or `export`. A value before the command, such as `PACKERS=3 desflow run`, goes behind it in PowerShell: `desflow run FILE --var PACKERS=3`. `desflow explain` has no `--var`: type `$env:PACKERS = 3` on a line before it, and `Remove-Item Env:PACKERS` after it, or the value stays for every later command in that window. [Supported Versions and Platforms](about/compatibility.md#supported-versions-and-platforms) has the details.

desflow is a free Python package under the MIT licence, and uv or pip installs it. If you have neither, [install uv](https://docs.astral.sh/uv/getting-started/installation/), which also downloads Python when it is missing. The first uv line below gives you the `desflow` command, and that is all you need for YAML:

=== "uv"

    ```bash
    # desflow command
    uv tool install desflow

    # Or the library, in a uv project
    uv add desflow
    ```

=== "pip"

    ```bash
    pip install desflow
    ```

Check that the command works. It prints the version you installed:

```bash
desflow --version
```

**To upgrade later,** use `uv tool upgrade desflow`, `uv add --upgrade-package desflow desflow` in a uv project, or `pip install --upgrade desflow`. Read Upgrading in the [Changelog](about/changelog.md) first. For a server, follow [Move to a New Version](server/backup-upgrade-monitoring.md#move-to-a-new-version).

Is `desflow` not found? Close the terminal, open a new one and try again. If that does not help and you use uv, run `uv tool update-shell` and open a new terminal once more.

## Run an Example

The `local` example is a shop that receives and packs orders. It prints a record each time something happens to an order, runs in real time and stops after 30 seconds. The tabs hold the same shop written three ways. If you are not sure which to pick, take YAML, which needs no Python. `cd` goes into a folder, and the next command then finds the files there:

=== "YAML"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get local --api yaml
        cd local/yaml

        # 3. Run it
        desflow run local.yaml
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get local --api yaml
        cd local/yaml

        # 3. Run it
        desflow run local.yaml
        ```

=== "Builder"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get local --api builder
        cd local/builder

        # 3. Run it
        uv run --no-project --with desflow local_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get local --api builder
        cd local/builder

        # 3. Run it
        python local_example.py
        ```

=== "Low-level"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get local --api low-level
        cd local/low-level

        # 3. Run it
        uv run --no-project --with desflow local_example.py
        ```

    === "pip"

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

`desflow examples` lists the other examples. Some need Kafka, a database or an object store, and [Services on Your Machine](get-started/local-services.md) shows how to start one.

## Add Connectors and Tools

The core package runs models and prints their records. Install an extra when a model needs it.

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
| `fit` | scipy and matplotlib, for [input fitting](user-guide/model-parts/input-fitting.md) with `desflow fit`, and for [models from an event log](user-guide/model-parts/event-logs.md) with `desflow discover` and `desflow compare` |
| `fake` | Faker, for the [`fake` generator](how-to/generate-data/realistic-fields.md) of realistic names, addresses and dates. Keep its version fixed: another version gives other values for the same seed |
| `watch` | watchfiles, for `desflow run --watch`, which runs the file again each time it changes |
| `mcp` | the MCP Python SDK, for `desflow mcp`, which serves the desflow commands as tools to an AI assistant, and for the tools that `desflow serve` gives an [AI agent](server/ai-agents.md) |
| `server` | the [simulation server](server/index.md), for `desflow serve`, with its pages, its REST API and its schedules, and for `desflow worker` |
| `http` | httpx, for the sink that sends records to an HTTP address |
| `otel` | the OpenTelemetry SDK, for the [metrics of the server](server/backup-upgrade-monitoring.md#watch-the-server-in-grafana) and for the [sink](user-guide/live-runs-and-connectors/service-sinks.md#opentelemetry) that sends a run's traces and metrics |
| `all` | Every extra above |

On Python 3.15, the `kafka`, `confluent` and `glue` extras build aiokafka, and the `iceberg` extra builds pyiceberg and zstandard, from source, because those packages publish no wheel for 3.15 yet. A build from source needs a C compiler.

## Coming from dynamic-des

desflow was called dynamic-des before 0.20.0. The package, the Python module and the command are now all named `desflow`. Version 1.0 removed the `dynamic_des` module and the `ddes` command. Code that imports `dynamic_des` and scripts that run `ddes` must change to `desflow`, and [Upgrading to 1.0](about/upgrading-to-1.0.md#removed-names) says what to change.

## Next Steps

- **New to simulation:** read [What Is Discrete-Event Simulation?](learn/what-is-des.md), then follow the [tutorial](learn/first-model/first-simulation.md), which builds one shop step by step.
- **You know SimPy:** [Coming from SimPy](simpy/coming-from-simpy.md) shows where each part of a SimPy model goes.
- **You have a task in mind:** the table on [Home](index.md#where-to-start) leads to the page for it.
