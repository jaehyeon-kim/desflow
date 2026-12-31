# Python API

Every name `from desflow import ...` gives, with the extra it needs and the first line of its docstring. A name with an extra is there only when the extra is installed, with `pip install "desflow[<extra>]"`, except `IcebergStorageEgress`, `InMemoryEgress`, `JsonlStorageEgress`, `OtlpEgress` and `ParquetStorageEgress`: they are always there, and building one without its extra raises an `ImportError` that names the extra. https://jaehyeon.me/desflow/latest/reference/api/ has each one in full.

| Name | Extra | What it is |
|---|---|---|
| `After` | none | A timeout that ends with a value. |
| `BaseDecisions` | none | The base class of what answers a run's decisions, such as a Kafka topic pair or a Python function. |
| `Batch` | none | Entities that one unit serves together. |
| `BreakdownConfig` | none | How a resource breaks down: the time to each failure, the repair time, and what happens to the work in progress. |
| `Cancel` | none | The opened event that a task cancels. |
| `CapacityConfig` | none | Configuration for the capacity of a simulated resource, container, or store. |
| `ChangeValue` | none | Records that are followed by a second one with the same key and other values. |
| `Check` | none | A `checks` entry: a bound on one measure of one variant, or of every variant. |
| `CheckFailed` | none | An experiment's check failed. The artifacts are written before it is raised. |
| `Compare` | none | A `compare` entry: two variants compared run by run with the same seeds. |
| `ConsoleEgress` | none | Local egress provider that outputs simulation data to the console. |
| `ContainerBase` | none | A SimPy `Container` that tells `DynamicContainer` about every change, the class to subclass for a container of your own. |
| `ContainerConfig` | none | Configuration for a container: its capacity and the level it starts at. |
| `Control` | none | A `controls` entry of a search: the values a registry path may take. |
| `Decide` | none | A decision that a task asks a source for. |
| `DecisionLog` | none | The decisions of an earlier run, which give each one again after the same delay. |
| `Delay` | none | Records that arrive late, with the time they were made unchanged. |
| `DistributionConfig` | none | Configuration for a statistical distribution used in the simulation. |
| `Drain` | none | How a run ends once its arrivals have stopped. |
| `Drop` | none | Records that never arrive. |
| `DynamicContainer` | none | A wrapper for SimPy Container with dynamic capacity updates. |
| `DynamicRealtimeEnvironment` | none | SimPy's `RealtimeEnvironment` with a registry of parameters, sinks, ingress and statistics. |
| `DynamicResource` | none | A SimPy Resource with a dynamically adjustable capacity. |
| `DynamicStore` | none | A wrapper for SimPy FilterStore and PriorityStore with dynamic capacity updates. |
| `DynamicValue` | none | One value of the registry, with a SimPy event that triggers whenever the value changes. |
| `Entity` | none | One thing moving through the model, such as an order or a customer. |
| `EventPayload` | none | Schema for high-volume discrete simulation events. |
| `ExperimentResult` | none | What an experiment found, as `run_experiment` returns it and its artifacts hold it. |
| `ExperimentSpec` | none | A whole experiment file, or the same settings given in Python. |
| `Expression` | none | A parsed and checked expression, ready to evaluate against a `Scope`. |
| `Faults` | none | The delivery faults of one sink. Each record gets one outcome at most, so the rates add up to 1 or less. |
| `FileIngress` | none | Ingress provider that applies the entries of a local YAML file when you edit it. |
| `Fire` | none | A signal to fire. |
| `FitResult` | none | The outcome of fitting one column: every candidate, the best and the data. |
| `Group` | none | When a wait with `each` is done. |
| `HttpEgress` | `http` | Sends the records of a run to an HTTP address as JSON. |
| `IcebergStorageEgress` | `iceberg` | Writes the events of a run to Apache Iceberg tables. |
| `InMemoryEgress` | `parquet` | Keeps a run's records in memory and returns them as `pyarrow` tables. |
| `IncidentConfig` | none | A fault that comes at random, lasts for a drawn time, and ends. |
| `Interrupt` | none | What to interrupt. |
| `JsonlStorageEgress` | `parquet` | Writes the events of a run to JSONL files, on a disk or in object storage. |
| `KafkaAdminConnector` | `kafka` | Unified Kafka Admin and Monitoring Connector. |
| `KafkaDecisions` | `kafka` | Sends each request to one topic and reads the answers from another, both as JSON. |
| `KafkaEgress` | `kafka` | Sends the events and the telemetry of a run to Kafka topics. |
| `KafkaIngress` | `kafka` | Reads parameter changes, or the entities of an arrival, from a Kafka topic. |
| `LabelPayload` | none | Schema for ground-truth records: what a scenario step changed, and why. |
| `Listen` | none | Actions that run when an event happens, while the task goes on. |
| `LocalIngress` | none | Ingress provider for deterministic, time-scheduled parameter updates. |
| `LowLevelModel` | none | A model written with the low-level API, for `replicate`, `run_experiment` and the `desflow` commands, which find one at the top level of a Python file. |
| `Member` | none | One member of a family of resources, stores, containers or signals. |
| `NO_RECORD` | none | What a task function returns to finish with no record: the Builder form of a blueprint's `payload: null`. |
| `Next` | none | The task that follows, chosen by rules in order or by weights. |
| `NullField` | none | Records that arrive with fields of their value set to null. |
| `Observed` | none | The `observed` section: a CSV of values measured on the real system. |
| `On` | none | One action that runs when a task or a signal is done. |
| `OtlpEgress` | `otel` | Sends a run to an OpenTelemetry receiver over HTTP, as traces and metrics. |
| `ParamChange` | none | One accepted change to a registry path. |
| `ParamRejected` | none | Raised by `SimulationRegistry.change` when the registry refuses a value. |
| `ParquetStorageEgress` | `parquet` | Columnar Parquet writer for local disks or object storage. |
| `PostgresEgress` | `postgres` | Asynchronous egress provider for persisting simulation data to PostgreSQL. |
| `PostgresIngress` | `postgres` | Asynchronous ingress provider for polling updates from a PostgreSQL database. |
| `Precision` | none | The `precision` section: adds replications until the measures are precise. |
| `PreemptRule` | none | When a request takes a unit from the task that holds it. |
| `PythonDecisions` | none | Answers each decision with a function that takes the request and returns the answer. |
| `QueueOrder` | none | The order of a queue. |
| `Range` | none | An `inputs_range` entry: the lowest and highest value an uncertain input may have. |
| `RedisEgress` | `redis` | Sends the events and the telemetry of a run to Redis Streams. |
| `RedisIngress` | `redis` | Asynchronous ingress provider for dynamic parameter updates via Redis Pub/Sub. |
| `Release` | none | The unit that a task gives back. |
| `Repeat` | none | Records that arrive more than once, one after another. |
| `Replications` | none | The result of `replicate`: every value with its seed, and a summary per measure. |
| `Request` | none | A request for a unit of a resource, with its own priority. |
| `ResourceBase` | none | A resource of units that tasks request, with a capacity that follows the registry. |
| `Resume` | none | The suspended instances to wake. |
| `Router` | none | Chooses the task that follows a finished one. |
| `Row` | none | One arrival of a trace, as `read_trace` gives it (the `row` generator is `desflow.values.Row`). |
| `Rule` | none | One rule of a `Next`: a condition and the task it leads to. |
| `Running` | none | The running instances of a task. |
| `Sampler` | none | Generates random numbers based on live `DistributionConfig` objects. |
| `Scope` | none | What the names in an expression read. |
| `Search` | none | The `search` section: the controls to change, and what to look for. |
| `Segment` | none | One part of a run, after which a reading of the run is published. |
| `ShiftTime` | none | Records whose `timestamp` is wrong, with `sim_ts` unchanged. |
| `Signal` | none | A named event that fires once, or many times with `once=False`, each firing waking every waiter. |
| `SignalFailed` | none | The exception a waiter of a failed signal receives. |
| `SimParameter` | none | The parameters of one simulation, for a low-level model to register. |
| `SimulationContext` | none | A model of the builder API: declare its parts, then run it. |
| `SimulationRegistry` | none | A central registry that maps dot-notation paths to dynamic simulation parameters. |
| `SinkFaults` | none | The delivery faults of one sink, with what a run needs to apply them. |
| `Spawn` | none | New entities to start. |
| `Split` | none | Splits one run of a model into several runs that go on in step. |
| `StartEntity` | none | An entity that is in the model when the run starts. |
| `StartPlace` | none | Where a flow is when the run starts. |
| `Step` | none | What happens at one time of a scenario. |
| `Stop` | none | What ends a run before `until`. |
| `StoreBase` | none | A SimPy `Store` that tells `DynamicStore` about every change, the class to subclass for a store of your own. |
| `TaskFailed` | none | A task instance failed, and no `on_fail` handled it. |
| `TelemetryPayload` | none | Schema for low-volume, single-metric telemetry updates. |
| `Transfer` | none | What a task takes from, or adds to, a store or a container. |
| `Unit` | none | One named unit of a resource, such as a worker of a team. |
| `UnitResource` | none | A resource whose units have names, such as the workers of a team. |
| `Upstream` | none | What a finished task hands the task routed after it. |
| `Wait` | none | What a task waits for, or opens to wait for later. It has one kind of event. |
| `fit_column` | none | Fits a column of measured times to desflow's distribution families. |
| `load_context` | none | Builds the simulation that `entry` in `folder` defines. |
| `part` | none | Which run of a split this one is, for a model that divides work itself. |
| `read_trace` | none | Reads and checks the rows of a trace, in their order. |
| `replay_rows` | none | Gives the rows of a trace in turn, with a share of them left out, or all of them repeated without an end. |
| `replicate` | none | Runs a model `n` times with spawned seeds and summarises its statistics. |
| `run_breakdowns` | none | Breaks a resource down and repairs it, for as long as the run lasts. |
| `run_experiment` | none | Runs an experiment: its variants and sweep, replications, comparisons and checks. |
| `run_incident` | none | Starts and ends one incident again and again, for as long as the run lasts. |
| `run_scenario` | none | Applies each step at its time, in time order and, at equal times, in the order given. A step's `at` counts from when this process starts, the start of the run when it is started with the model, so it does not depend on `initial_time`. A step with `daily` applies each day, or on its `days`, when the clocks of the environment's `timezone` show that time, counted from its `logical_start_time`. On a day whose clocks skip the time it applies at the first moment after the gap, and when they show it twice, at the first. |
| `time_to_seconds` | none | Converts a human-readable duration into seconds. |

## Values

`from desflow.values import ...` gives these. A Builder task whose payload holds generators, such as `{gen: var, name: n}`, returns a `Template`.

| Name | What it is |
|---|---|
| `Aggregate` | `aggregate`: `mean`, `sum`, `min`, `max` or `count` over the last `last` rows of the task `task` that `where` keeps. `where` is an expression over the row's own fields, such as `lead_days == 3 and precipitation > 0`; without it every row counts. `count` counts rows and takes no `path`; the others read the number at `path`. A reading looks back through the rows the task keeps (its `history`) until `last` rows are kept, and takes the rows there are when `where` keeps fewer. |
| `BoundPayload` | A `Template` bound to an entity and to fields that overwrite generated ones, such as the `id_field` of a task. A task renders it where it would publish a plain payload. |
| `Fake` | `fake`: a value from the Faker library. `method` names any method of Faker's providers, such as `name`, `email`, `isbn13` or `credit_card_number`, and `args` and `kwargs` are passed to it. `locale` picks the language and country, `en_US` by default. It needs the `fake` extra. |
| `HistogramBin` | One bin of a `lookup` histogram: `bin` is the share of the rows it covers, in the order they were written, and `frequency` is the chance that a draw falls in it. Both are scaled to add up to 1, so `{bin: 2, frequency: 8}, {bin: 8, frequency: 2}` means the same as 0.2 with 0.8, and 0.8 with 0.2. |
| `Lookup` | `lookup`: a row of the finished payloads of the task `task`, or the part of it at `path` (dotted; an integer part indexes a list). |
| `Previous` | `previous`: the last finished payload of the same task for the same stream, or the part of it at `path`. The stream is the arrival, so all the entities it starts share one, except for an arrival with `count` or `keys`, where each entity has its own. `default` is evaluated only when the stream has no finished payload yet, and without one the first reading is null. |
| `Row` | `row`: one row of a CSV or Parquet file as a mapping, read once at load. A cell of digits is read as a number, so a postal code with leading zeros loses them; write them with `{gen: format, template: "{n:05d}"}`. `where` is an expression over the row's columns that keeps some rows; `weight` names a column of weights; `order` is `random` (the default), `sequential`, `shuffle` (every row once, in a random order) or `circular` (in file order, again from the first); `on_end` says what a `sequential` or `shuffle` order does when the rows run out: `error` (the default), `loop` or `stop`, which ends the run. |
| `Template` | A payload of generated values, for a builder or low-level script. |
| `ValueGenerationError` | A generator could not give its value: a bad argument, a missing var, a draw from an empty choice. The message names the place in the file. |
| `ValueRuntime` | The state the generators of one run share, and the means to evaluate them. |
| `generator` | Validates one generator written as a mapping, such as `{"gen": "uniform", "low": 2, "high": 200}`, and gives the typed object. |
