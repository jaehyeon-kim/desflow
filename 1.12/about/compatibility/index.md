# Compatibility Policy

From 1.0, a model, a script or a pipeline written for one 1.x release runs on every later 1.x release. A 1.x release may add a key, a command, an option, a name or a record field. It does not remove one. It changes what one means only to correct a fault or close a security hole, and says so: [Changes Since 1.0](#changes-since-10) lists every case. A test guards each promise below, so a release cannot break one by mistake.

[Upgrading to 1.0](https://jaehyeon.me/desflow/latest/about/upgrading-to-1.0/index.md) lists what changed from 0.28.0 to 1.0.

## Stable Parts of 1.x

| Promise                                                                                                                                                                                                                                                                                                                                                                | What a 1.x release may change                                                                                                        |
| ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------ |
| The YAML blueprint format: every key, its type and what it means                                                                                                                                                                                                                                                                                                       | add a key, a value or a form; widen a limit; make a required key optional. Every difference from the 1.0 schema must be one of these |
| The `desflow` command: every command, argument and option, and how a 1.0 command line is read                                                                                                                                                                                                                                                                          | add a command, an option that is not required, or a choice; widen a limit. Every 1.0 command line parses to the same values          |
| The public Python API: every name at the import paths listed below, with its signature, including the schema registry serializers and deserializers                                                                                                                                                                                                                    | add a name, or an argument with a default                                                                                            |
| The record format of [Record Format](https://jaehyeon.me/desflow/latest/generate-and-send-data/write-records-out/record-format/index.md): each field with its name, type and position                                                                                                                                                                                  | add a field after the last one of its kind, or a record kind that reaches only the sinks that ask for it, as `trace` does            |
| The extra names of `pip install "desflow[<extra>]"`: `kafka`, `redis`, `postgres`, `confluent`, `glue`, `parquet`, `iceberg`, `fit`, `watch`, `fake`, `mcp`, `server`, `http`, `otel` and `all`                                                                                                                                                                        | add an extra                                                                                                                         |
| The tools of `desflow mcp`: every tool name and its parameters, as [MCP Server](https://jaehyeon.me/desflow/latest/ai/mcp-server/index.md) lists them                                                                                                                                                                                                                  | add a tool, or an optional parameter to a tool                                                                                       |
| The REST API of `desflow serve` under `/api/v1`: every route, parameter and field, as [Server REST API](https://jaehyeon.me/desflow/latest/server/api/index.md) lists them                                                                                                                                                                                             | add a route, a parameter or field that is not required, or a field of an answer                                                      |
| The metrics of the server and of the OpenTelemetry sink: every name, unit and label that [Server Metrics](https://jaehyeon.me/desflow/latest/server/backup-upgrade-monitoring/#server-metrics) lists                                                                                                                                                                   | add a metric or a label                                                                                                              |
| The registry path forms, such as `<simulation>.resources.<name>.current_cap`, that an ingress message, a scenario step and `registry.update` write to                                                                                                                                                                                                                  | add a form                                                                                                                           |
| The reserved payload keys: a key with two underscores on each side belongs to desflow, a sink drops the keys it does not route by, and `__topic__`, `__table__`, `__path__` and `__stream__` choose the destination, as [Reserved Payload Keys](https://jaehyeon.me/desflow/latest/generate-and-send-data/write-records-out/record-format/#reserved-payload-keys) says | add a key                                                                                                                            |

The public Python API is every name exported at these import paths:

- `desflow`
- `desflow.values`
- `desflow.blueprint`
- `desflow.analysis`
- `desflow.explain`
- `desflow.models`
- `desflow.resources`
- `desflow.server`, for a secret store of your own
- the connector modules under `desflow.connectors`, such as `desflow.connectors.egress.kafka` and `desflow.connectors.ingress.file`

The [Python API](https://jaehyeon.me/desflow/latest/reference/api/index.md) page shows each name at its path. A name imported from a module inside a package, such as `desflow.builder.context` or `desflow.blueprint.build`, works in 1.0 and may stop working in a later 1.x release, so import it from the path that page shows.

## Parts Without a Guarantee

- **Seeded output.** The records of a seeded run can change between 1.x releases, such as when a fix changes a draw or the order of events at one instant. Such a change is never made without a note, as the next section says. The random numbers come from NumPy, which may also change them in a new version. For the same records later, keep the versions of desflow and NumPy. The machine should not matter: the tests compare the records on Linux and Windows.
- **`desflow explain --json`.** Its shape can change in 1.x, and its `schema_version` changes with it.
- **A form marked experimental.** A key or a command added in 1.x while it is marked experimental can change until a release removes the mark.
- **A Python version.** A 1.x minor release may drop one, as [Supported Platforms](https://jaehyeon.me/desflow/latest/get-started/installation/#supported-platforms) says.
- **Pages and storage of the server.** What the pages of `desflow serve` show, their addresses, and the database and folders it keeps can change. A class based on `desflow.server.SecretStore` goes on working, because that base class is part of the Python API. A new release brings an existing database up to date when it starts.

## Changes to Results

A change to the result of a valid blueprint is a break, even where seeded output is not promised. The release lists it under Upgrading in the [Changelog](https://jaehyeon.me/desflow/latest/about/changelog/index.md), with its reason. Every change to desflow is tested against the last release and against 1.0.0: the same models must give the same records, unless the release lists the difference.

## Deprecation

A name, key or option that a 1.x release replaces keeps working with a `FutureWarning` for at least one minor release. The warning names its replacement. It is removed only in the next major version, 2.0, and the Upgrading section of that release says what to change.

## Changes Since 1.0

These 1.x releases changed what something does. Each is under Upgrading in the [Changelog](https://jaehyeon.me/desflow/latest/about/changelog/index.md):

- **1.1.0:** `desflow run --replications` that is stopped with Ctrl+C ends with exit code 0. Before, it ended with 130.
- **1.1.0:** `--summary` raises a lower level of the statistics to `typical`.
- **1.6.0:** `desflow check` refuses an expression with a part that always fails. `desflow run` still starts it.
- **1.7.0:** a message with a `key` changes one entry of a mapping. Before, `key` was ignored and the message replaced the whole mapping.
- **1.10.0:** `desflow compare` needs the `fit` extra when the logs have other columns, unless you give `--fields none`.
- **1.12.0, security:** `gen: fake` and templates refuse names that gave access to the variables of the process.
- **1.12.0:** `desflow run` ends with exit code 1 when a sink lost records. Before, it ended with 0. The server marks such a run as failed.
- **1.12.0:** a run without an end, or one that drains, waits for a change that has not reached its resource, so it can have more records.
- **1.12.0:** a generator refuses text such as `1 h` in a number argument when the file is loaded. Before, the run failed when it drew the value.
- **1.12.0:** a `spawn` with `after` and `copy_attributes` copies the attributes at the spawn. Before, it copied them when the new entity started.
- **1.12.0:** `desflow compare` does not compare `resource_use` when one log names people and the other pools, unless you give `--pools`.
- **1.10.0 to 1.12.0:** `desflow discover` finds more in a log with each version, so the model it writes from the same log differs. A model that you have already written stays as it is.

## Licence and Maintainer

desflow is open source under the [MIT licence](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/LICENSE): you may use, change and sell it. Jaehyeon Kim wrote it and maintains it. There is no paid support. Report a fault as an [issue on GitHub](https://github.com/jaehyeon-kim/desflow/issues).

## Older Docs

The site keeps the docs of the newest 6 minor versions. A version other than the latest shows a banner that links to the latest. A link to a version that was removed opens the same page of the latest docs. The docs of every release stay in the repository under its tag, such as [v1.0.0](https://github.com/jaehyeon-kim/desflow/tree/v1.0.0/docs).
