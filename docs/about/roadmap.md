# Roadmap

The items planned after 1.0 have no versions or dates yet: a release ships when it is ready. Each released item links to its GitHub issue, where it has one.

## What 1.0 means

From 1.0, the YAML blueprint format, the `desflow` command, the public Python API and the published record format stay compatible across every 1.x release. The public Python API is the set of promised import paths, which the [Compatibility Policy](compatibility.md) lists. The package status moves from Beta to Production/Stable. The names kept for compatibility, `dynamic_des`, `ddes` and the old registry settings, are removed in 1.0, and [Upgrading to 1.0](upgrading-to-1.0.md#removed-names) lists each.

## After 1.0

The work after 1.0 has three aims, and each item below serves one of them.

### Easier to Create Simulations

- **Models from history:** a model updated from new logs.
- **Calibration:** the unknown numbers of a model you wrote, found from measures of the real system.

### Easier to Manage Simulations

- **Simulation server:** an odctl profile that starts the server with its PostgreSQL and storage.
- **Experiments:** experiment designs, optimisation, and comparison and scoring of runs.
- **Lineage:** each run reported to OpenLineage and OpenMetadata.
- **Faster runs:** cheaper record publishing, with the same published records.

### More Realism

- **Process features:** planned maintenance, schedules by time of day, incidents, matching and splitting, setup times, resources chosen by skill, costs and energy, and continuous levels.
- **Transport on maps:** vehicles that move between locations on real roads.
- **Real inputs:** a trained model read from a store during a run.
- **Sinks:** a generic SQL sink, and an error sink for records a sink could not write.

## Released

??? note "1.11.0: Models of Harder Processes"

    - **Logs from other systems:** a log read from cloud storage, a PostgreSQL query, an Iceberg table or a Kafka topic. [#187](https://github.com/jaehyeon-kim/desflow/issues/187)
    - **Workers who differ:** resources whose units have names, speeds and hours, and `desflow discover --workers-differ`, which measures them. [#189](https://github.com/jaehyeon-kim/desflow/issues/189)
    - **Batches:** activities done for several cases at once are found, with what starts a batch. [#190](https://github.com/jaehyeon-kim/desflow/issues/190)
    - **Several kinds of object:** OCEL 2.0 logs, in which the items of an order have a flow of their own. [#191](https://github.com/jaehyeon-kim/desflow/issues/191)
    - **Open cases:** a run that starts with the work that is open now, written by hand or found in a log. [#192](https://github.com/jaehyeon-kim/desflow/issues/192)

??? note "1.10.0: Payloads and Tuning from a Log"

    - **Payloads from a log:** `desflow discover` writes the fields of the log's records as generators, and the routes that a field decides as conditions. [#175](https://github.com/jaehyeon-kim/desflow/issues/175)
    - **Fields compared:** `desflow compare` measures how close each field of a run is to the log. [#176](https://github.com/jaehyeon-kim/desflow/issues/176)
    - **Payloads from your data:** `desflow payload` writes a blueprint from sample records, a JSON Schema or an Avro schema. [#177](https://github.com/jaehyeon-kim/desflow/issues/177)
    - **Tuning:** `desflow discover --tune` chooses its settings and scores the model on cases it has not seen. [#178](https://github.com/jaehyeon-kim/desflow/issues/178)

??? note "1.9.0: Models from Event Logs"

    - **Discover a model:** `desflow discover` writes a blueprint from the event log of a real process, or measures the numbers of one you wrote. [#165](https://github.com/jaehyeon-kim/desflow/issues/165)
    - **Compare logs:** `desflow compare` measures how close a run is to a log. [#166](https://github.com/jaehyeon-kim/desflow/issues/166)
    - **Explain more models:** `desflow explain` covers tasks that wait for child flows, and models with opening hours. [#167](https://github.com/jaehyeon-kim/desflow/issues/167)

??? note "1.8.0: Delivery Faults and Tests of AI Agents"

    - **Delivery faults:** a sink whose records come late, twice, damaged or not at all, with labels that say when. [#180](https://github.com/jaehyeon-kim/desflow/issues/180)
    - **Secrets:** passwords kept encrypted by the server, or in a store that you write, and hidden in the logs. [#181](https://github.com/jaehyeon-kim/desflow/issues/181)
    - **Limits for an agent:** the `pattern` block, which says what an agent may change and by how much. [#182](https://github.com/jaehyeon-kim/desflow/issues/182)
    - **MCP tools of the server:** an agent finds, starts, reads and changes simulations. [#183](https://github.com/jaehyeon-kim/desflow/issues/183)
    - **Simulations that wait:** a run that stands still between the calls of an agent. [#184](https://github.com/jaehyeon-kim/desflow/issues/184)
    - **Tests with a score:** a hidden fault, the agent's answer and a score with no language model as a judge. [#185](https://github.com/jaehyeon-kim/desflow/issues/185)
    - **OpenEnv:** an example that offers such a test as an OpenEnv environment. [#186](https://github.com/jaehyeon-kim/desflow/issues/186)

??? note "1.7.0: Live Inputs, Decisions and Monitoring"

    - **Monitoring:** the metrics of the server and its runs, a Grafana dashboard, an alert, and an OpenTelemetry sink with a trace of each entity. [#152](https://github.com/jaehyeon-kim/desflow/issues/152)
    - **Changes by key:** one entry of a mapping changed during a run, and `prod` and `sumprod` in expressions. [#169](https://github.com/jaehyeon-kim/desflow/issues/169)
    - **Arrivals from messages:** entities started by a Kafka topic or a Redis channel. [#170](https://github.com/jaehyeon-kim/desflow/issues/170)
    - **Replay from storage and databases:** cloud files and PostgreSQL queries, loops, and a hand-over to live messages. [#171](https://github.com/jaehyeon-kim/desflow/issues/171)
    - **Decisions from outside:** a task that asks a Python function or a program over Kafka. [#172](https://github.com/jaehyeon-kim/desflow/issues/172)
    - **HTTP sink:** the records sent to any web address. [#173](https://github.com/jaehyeon-kim/desflow/issues/173)

??? note "1.6.0: Server Image, Workers and Readable Formulas"

    - **Docker image:** the server and its workers on `ghcr.io`, for linux/amd64 and linux/arm64. [#161](https://github.com/jaehyeon-kim/desflow/issues/161)
    - **PostgreSQL:** the server's state in PostgreSQL in place of SQLite. [#162](https://github.com/jaehyeon-kim/desflow/issues/162)
    - **Workers:** `desflow worker` runs simulations for the server on several machines. [#163](https://github.com/jaehyeon-kim/desflow/issues/163)
    - **New pages:** a new look, a graph that shows the values of a run, and a first page that says what needs attention. [#164](https://github.com/jaehyeon-kim/desflow/issues/164)
    - **Readable formulas:** the `wave` generator, `clip` on `sample`, checks of expressions in `desflow check`, and the Best Practices page. [#150](https://github.com/jaehyeon-kim/desflow/issues/150)

??? note "1.5.0: Simulation Server"

    - **REST API:** `desflow serve` starts, changes, follows and stops runs, each in a process of its own, with a login. [#153](https://github.com/jaehyeon-kim/desflow/issues/153)
    - **Simulations and versions:** a simulation is uploaded or copied into a folder, and every change makes a version. [#154](https://github.com/jaehyeon-kim/desflow/issues/154)
    - **Browser UI:** pages for the simulations, their graph, the runs with live charts, and the schedules. [#157](https://github.com/jaehyeon-kim/desflow/issues/157)
    - **Schedules:** runs started by a cron expression in a time zone. [#158](https://github.com/jaehyeon-kim/desflow/issues/158)
    - **Failure notice:** a message to a URL when a run fails or is lost. [#155](https://github.com/jaehyeon-kim/desflow/issues/155)
    - **Clean up:** `desflow clean` deletes old runs. [#156](https://github.com/jaehyeon-kim/desflow/issues/156)
    - **Docs:** the Server section. [#159](https://github.com/jaehyeon-kim/desflow/issues/159)

??? note "1.4.0: Wait for the Sinks"

    - **Flush a segment:** `SimulationContext.flush()` waits until each sink has written the records routed to it so far, so processes that share a Kafka topic can sync between segments without late records. [#148](https://github.com/jaehyeon-kim/desflow/issues/148)

??? note "1.3.0: Shorter YAML Blueprints"

    - **Attributes for each key:** `keys` takes a mapping of key to attributes, so entities that differ only in their values are one arrival. [#139](https://github.com/jaehyeon-kim/desflow/issues/139)
    - **A mean for `exponential`:** `exponential` takes `mean`, a number of seconds or a duration, in place of `rate`. [#140](https://github.com/jaehyeon-kim/desflow/issues/140)
    - **Attributes in a template:** a `format` template reads `{attr.<name>}`. [#141](https://github.com/jaehyeon-kim/desflow/issues/141)
    - **`pi`, `e` and `clamp`:** expressions read `pi` and `e`, and call `clamp(x, low, high)`. [#142](https://github.com/jaehyeon-kim/desflow/issues/142)
    - **Arrivals on or off from a scenario:** a scenario step takes `activate` or `deactivate` with an arrival name. [#143](https://github.com/jaehyeon-kim/desflow/issues/143)
    - **`unique` over vars:** `unique: true` keeps a payload value built from vars, such as a `format` or an `expr`, new on every record. [#144](https://github.com/jaehyeon-kim/desflow/issues/144)

??? note "1.2.0: Records in Memory and Log Level"

    - **In-memory sink:** `InMemoryEgress` keeps a run's records in the Python program that runs the model and returns them as pyarrow tables, for example to train or test a model in the same process. [#135](https://github.com/jaehyeon-kim/desflow/issues/135)
    - **Log level:** `simulation.log_level` sets how much desflow logs, and `desflow run --log-level` overrides it for one run, so a quiet model needs no `!python` function. [#136](https://github.com/jaehyeon-kim/desflow/issues/136)

??? note "1.1.0: Easier to Access desflow"

    - **Run summary:** `desflow run --summary` writes the statistics of a run, or of its replications, as one JSON file.
    - **MCP server:** `desflow mcp` serves the desflow commands as MCP tools to an AI assistant on the same machine.
    - **Plugin:** one plugin installs the desflow skill and the MCP server in Claude Code, Codex and Antigravity.
    - **Integrations:** pages that run a model from Airflow, Dagster, Prefect and Kestra.

??? note "1.0.0: Stable"

    - **Stable:** the YAML blueprint format, the `desflow` command, the public Python API and the record format stay compatible across 1.x, as the [Compatibility Policy](compatibility.md) sets out. The package status is Production/Stable. [#54](https://github.com/jaehyeon-kim/desflow/issues/54)
    - **SimPy's rules:** a run ends when no event is left, as in SimPy, and `strict` and `on_unhandled_failure` default to SimPy's values. The SimPy Compatibility page shows each SimPy feature in YAML, Builder and Low-level with its status.
    - **SimPy's step order at a tie:** a task with one `wait` branch, the task after `next`, the actions of `on:` and a resumed job go on in the same simulation step as SimPy's process, so records at one instant can change order. [#105](https://github.com/jaehyeon-kim/desflow/issues/105)
    - **YAML with no Python:** every known case runs in YAML alone, with `--var`, `--watch`, generated values, `desflow check` and `desflow test`.
    - **SimPy's examples:** the seven examples of SimPy's docs in YAML, Builder and Low-level. [#95](https://github.com/jaehyeon-kim/desflow/issues/95)
    - **Record contract frozen:** the records 1.x keeps. [#51](https://github.com/jaehyeon-kim/desflow/issues/51)
    - **Old names removed:** `dynamic_des`, `ddes` and the other names kept for compatibility. [#84](https://github.com/jaehyeon-kim/desflow/issues/84)
    - **Pydantic 2.7.0 or later.** [#104](https://github.com/jaehyeon-kim/desflow/issues/104)
    - **Rewritten docs.** The Gallery, the Generate Data group and the Agent Skill section are new, and every page is rewritten for 1.0.
    - **Fixes from reviews of the whole code:** the release candidates 1.0.0rc1 to 1.0.0rc4 and two full reads of the code fixed models that ran wrong, hung or failed in the middle of a run. [Upgrading to 1.0](upgrading-to-1.0.md) lists each change that alters records or refuses input.

??? note "0.28.0: Library hooks for the server"

    - **Parameter changes that report back:** `change` returns a `ParamChange` or raises `ParamRejected`, `on_change` callbacks receive every accepted change with its source, and `registry_paths()` lists the paths a simulation will have without running it. [#70](https://github.com/jaehyeon-kim/desflow/issues/70)
    - **File ingress:** `FileIngress` changes parameters during a run when you edit a local file, with no broker. [#86](https://github.com/jaehyeon-kim/desflow/issues/86)
    - **Scenario values checked:** a scenario step whose value the registry refuses stops the load or the start, instead of being logged and ignored. [#93](https://github.com/jaehyeon-kim/desflow/issues/93)
    - **Drafting from a description:** the AI skill teaches an assistant to draft a model from a description of a process. [#94](https://github.com/jaehyeon-kim/desflow/issues/94)

??? note "0.27.0: Schema registry formats"

    - **JSON Schema and Protobuf:** serializers and deserializers for both formats, through the Confluent and Glue schema registries, next to Avro. [#82](https://github.com/jaehyeon-kim/desflow/issues/82)
    - **Glue wire format:** desflow writes and reads it itself, so the `glue` extra no longer installs aws-glue-schema-registry.
    - **Kafka:** the `kafka` extra no longer installs kafka-python, and topics are created through aiokafka.

??? note "0.26.0: Storage, schema registry code and Python 3.15"

    - **Storage:** Parquet and JSON Lines files on Google Cloud Storage and Azure Blob Storage, and Iceberg tables through SQL catalogs on SQLite or PostgreSQL and the Glue catalog. [#32](https://github.com/jaehyeon-kim/desflow/issues/32)
    - **Schema registry code:** the Confluent schema registry client moves into desflow, so the `confluent` extra no longer installs confluent-kafka. [#83](https://github.com/jaehyeon-kim/desflow/issues/83)
    - **Python 3.15** is supported. [#40](https://github.com/jaehyeon-kim/desflow/issues/40)
    - **Fix:** `GlueAvroSerializer` serializes a record. [#85](https://github.com/jaehyeon-kim/desflow/issues/85)
    - **Docs:** page addresses follow the sidebar, and each page kind has one shape.

??? note "0.25.0: desflow explain"

    - **desflow explain:** `desflow explain` shows a simulation as a graph, marks each resource OK, congested or unstable (its queue grows without limit), names the bottleneck and suggests changes. [#47](https://github.com/jaehyeon-kim/desflow/issues/47)
    - **Commands:** `desflow dist` converts between a distribution's parameters and its mean and standard deviation. `desflow run --sample` prints a few records from a blueprint, and `--stdout` sends every record except the `system.simulation.lag_seconds` readings to the standard output as JSON lines in place of the real sinks.
    - **Library:** `load_context` loads a simulation folder from Python. Builder arrivals can name the task they start.
    - **Docs:** a generated reference page for the `desflow` command, and in Learn, Complete Model, the `explain` section of Checking a Model and Check Against Theory. [#60](https://github.com/jaehyeon-kim/desflow/issues/60)

??? note "0.24.0: Blueprint schema and AI skill"

    - **Blueprint schema and AI skill:** a JSON Schema for blueprints, shipped in the package and on the docs site, so editors complete keys and flag mistakes as you type, with a YAML Keys reference page generated from it. A skill that teaches an AI assistant to write and check blueprints. [#41](https://github.com/jaehyeon-kim/desflow/issues/41)
    - **Public API test:** a test that fails when a public name or signature of the library or the `desflow` command is removed or changed. [#67](https://github.com/jaehyeon-kim/desflow/issues/67)
    - **Removal:** `resource.queue.items`, which warns since 0.23.0, is removed: use `list(resource.queue)`.
    - **Learn section:** the concept pages, Checking a Model, Live Changes, Streaming Out and the How-To pages that do not need `explain`. [#60](https://github.com/jaehyeon-kim/desflow/issues/60)

??? note "0.23.0: SimPy parity"

    - **SimPy parity:** every SimPy 4.1.2 feature natively in YAML, the builder and the low-level API, each checked against SimPy, such as nested conditions, event callbacks, unlimited stores and custom resource types. The SimPy Compatibility page lists each one, and the three differences kept by design. [#71](https://github.com/jaehyeon-kim/desflow/issues/71)

??? note "0.22.0: Native core, experiments and replications"

    - **Native core parity:** the operations on the SimPy Compatibility page work natively in YAML, the builder and the low-level API, and each is checked against SimPy. They include signals, interrupts, tasks needing several resources, filtered store gets, stopping and stepping a run, and customers who give up on a queue or never join it. [#64](https://github.com/jaehyeon-kim/desflow/issues/64)
    - **Breakdowns, changing demand and replay:** a resource that fails and is repaired, a schedule of times at which an arrival rate or a capacity changes, and arrivals read from a local CSV or Parquet file. [#65](https://github.com/jaehyeon-kim/desflow/issues/65)
    - **Replications:** run a model with many seeds and get each statistic with a [95% interval](../learn/concepts/output-analysis.md#interval-and-half-width), so a result is never read from one run. [#59](https://github.com/jaehyeon-kim/desflow/issues/59)
    - **Experiments:** compare designs and sweep parameters over [replications](../learn/concepts/output-analysis.md#replications), fail an experiment when a result breaks a limit, fit a distribution to measured data, and write a Markdown report, all on one machine. [#66](https://github.com/jaehyeon-kim/desflow/issues/66)
    - **Speed:** faster runs that publish the same records. [#24](https://github.com/jaehyeon-kim/desflow/issues/24)
    - **Record contract:** every record field documented with its type and format, payload keys such as `__table__` reserved for desflow, a `timezone` setting for timestamps, and no `lag_seconds` from a run at full speed. [#51](https://github.com/jaehyeon-kim/desflow/issues/51)
    - **Learn section:** the shop tutorial extends one shop model page by page and answers a question with a number on each page. It has 20 pages, and the new pages cover replications, comparing designs, sweeps, fitting, patience, interruptions, end conditions and more. [#60](https://github.com/jaehyeon-kim/desflow/issues/60)

??? note "0.21.0: Distributions, flows and statistics"

    - **Distributions and seeds:** more distributions, including `empirical`, which draws from values measured in a real system. Each distribution draws from its own random stream, so adding an arrival leaves the other draws unchanged. desflow needs Python 3.11 or later. [#42](https://github.com/jaehyeon-kim/desflow/issues/42)
    - **Ingress messages:** every ingress connector, Kafka, Redis and PostgreSQL, takes a parameter change as `path` and `value`, the names a scenario step already uses. [#51](https://github.com/jaehyeon-kim/desflow/issues/51)
    - **Stores, containers and priority:** tasks take items from stores and amounts from containers, and a resource serves its queue oldest first, newest first or by task priority. [#43](https://github.com/jaehyeon-kim/desflow/issues/43)
    - **Flows:** routing between tasks by a condition or by probability, entity state that an order keeps from task to task, and delays without a resource. [#44](https://github.com/jaehyeon-kim/desflow/issues/44)
    - **Statistics and ground truth:** wait and service times, throughput, [utilisation](../learn/concepts/queueing-basics.md#utilisation) and queue length as telemetry, with a [warm-up](../learn/concepts/output-analysis.md#one-run-starts-empty) period; and ground-truth records of what a scenario changed, so a detector or an agent can be scored against them. [#45](https://github.com/jaehyeon-kim/desflow/issues/45)

??? note "0.20.0: Rename to desflow"

    - **Rename to desflow:** the package, its import name and its command are all `desflow`. The old names, `dynamic-des`, `dynamic_des` and `ddes`, were removed in 1.0.

The [Changelog](changelog.md) lists every release.
