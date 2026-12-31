# Architecture

This file is for contributors. It shows how a model becomes a run, how the simulation server hosts runs, which package of `src/desflow` may import which, what is inside `core`, `builder`, `blueprint` and `server`, and where each part of the repository lives.

## Overview

A model is written in one of three ways, and each way builds one `DynamicRealtimeEnvironment`. The environment is the run: it holds the clock, the live parameters, the statistics and the connectors. The diagram follows a model from its file or script to the environment and the parts the environment holds. The word on a line says what it does, and an arrow points the way the call or the data goes.

```
            YAML file                   Python (builder)                   Python (low-level)
                │                               │                                   │
                ▼                               │                                   │
            blueprint                           │                                   │
     (loader, models, build)                    │                                   │
                │ calls the builder             │                                   │
                └───────────────────────────────┤                                   │
                                                ▼                                   │
                                        SimulationContext                           │
                                        (builder.context)                           │
                                                │ run() builds                      │ builds by hand
                                                ▼                                   ▼
                          DynamicRealtimeEnvironment (core.environment, a SimPy environment)
                                                │ holds
             ┌────────────────────────┬─────────┴──────────────┬────────────────────────┐
             ▼                        ▼                        ▼                        ▼
         registry                 decisions               statistics              egress queue
     (live parameters)         (open requests)            (measures)         (batches of records)
             ▲ changes                ▲ answers                                         │ writes
             │                        │                                                 ▼
    connectors/ingress      connectors/decisions                                connectors/egress
    (a thread of its own)   (a thread of its own)                             (a thread of its own)
```

- `YAML file`: read by `blueprint` in `src/desflow/blueprint/`. `loader.py` reads the file, `models.py` defines and checks its sections, and `build.py` turns them into builder calls.
- `Python (builder)`: a script that calls `SimulationContext` itself, the builder in `src/desflow/builder/context.py`. `SimulationContext` collects what a model declares, and its `run()` checks the declarations and builds the environment.
- `Python (low-level)`: a script that creates the environment by hand and writes SimPy processes against it.
- `DynamicRealtimeEnvironment`: in `src/desflow/core/environment.py`. It is SimPy's `RealtimeEnvironment` with the parts below added.
- `registry`: the live parameters, each under a dot path, in `core/registry.py`. Every change is checked before it is stored.
- `statistics`: the measures a run collects about itself, in `core/statistics.py`.
- `egress queue`: the records a run publishes, buffered for each sink, with full batches waiting in a queue. `core/sinks.py` holds what a model declares about its sinks. A sink can have delivery faults (`core/faults.py`), which change what that sink receives and nothing else in the run.
- `decisions`: the requests that wait for an answer from outside the model, in `core/decisions.py`. A run has it only when a task asks for a decision.
- `connectors/ingress`: read messages from outside, on a thread of their own. A message changes a parameter, which the environment applies to the registry, or starts an entity, when the connector names an `arrival` (`core/streams.py`).
- `connectors/decisions`: send each request to a Python function or a Kafka topic, and take the answers, on a thread of their own.
- `connectors/egress`: write the batches to Kafka, an HTTP address, an OpenTelemetry receiver, files and databases, or keep them in memory, on a thread of their own, so a slow sink never stalls a simulation step.

A model does not know what started it. These parts load it with `load_context` of `loading.py`, or take it from Python, and each uses the environment in its own way:

```
 desflow run         ──► cli       one run, in the process of the command
 desflow serve       ──► server    many runs, started from a browser, the REST API, a schedule or an AI agent, each in a process of its own
 desflow experiment  ──► analysis  many runs of each design, with no connector and no wait for the wall clock
 desflow explain     ──► explain   no run: the graph of the model and its queueing formulas
 desflow profile     ──► profile   the same run several times, each in a process of its own, to measure where its time goes
 desflow discover    ──► mining    runs of the model it has written, to score it against the log
```

- `cli`: the `desflow` command. It parses the arguments and calls the package that does the work.
- `server`: the simulation server. It keeps every simulation, version, run and schedule in a database, and shows a run while it goes on. It also gives AI agents tools to work with the runs, and tests an agent on a run with a hidden fault. [Inside Server](#inside-server) follows a run from the browser to its process and back.
- `analysis`: runs a model many times and compares the results. It takes a model file, a function that builds a context, or a `LowLevelModel`.
- `explain`: reads a blueprint or a builder file, and finds the bottleneck before a run. A low-level model declares no graph to read.
- `profile`: runs a model as one, or as a split and its parts, and says where the time goes.
- `mining`: writes a blueprint from an event log or from sample records, and compares two logs. It fits and tunes with `analysis`.

The Code Map below lists every module.

## Packages

The diagram lists the packages from the top of the source to the bottom, one layer of the layers contract in `pyproject.toml` on each row. `blueprint` and `explain` share a row because they are one layer, and so do `mcp_server` and `server`, and `examples`, `internal`, `config` and `utils`. An arrow means that the package above imports the package at its head, and it shows the imports that matter most. A package may import any package below it and none above it, so the diagram can omit an arrow that the order already allows. `cli` also imports the package of each command it runs.

```
                       mcp_server        server
                          │                 │
                          ▼                 │
                          cli ◄─────────────┘
             ┌─────────────┼──────────────────────────────┐
             ▼             │                              │
          mining           │                              │
             │             ▼                              │
             │          profile                           │
             │             │                              │
             │             ▼                              │
             │           split                            │
             ▼             │                              │
         analysis ◄────────┤                              │
             │             │                              │
             ▼             │                              │
          loading ◄────────┤                              │
             │             │                              │
             ▼             ▼                              ▼
         blueprint                                     explain
             └────────────────────┬───────────────────────┘
                                  ▼
                             builder
                                  ├───────────┬───────────────┐
                                  ▼           │               │
                               values         │               │
                                  │           │               │
                                  ▼           │               │
                                core ◄────────┘               │
                                  │                           ▼
                                  │                       resources
                                  ▼                           │
                               models ◄───────────────────────┘
                                  │
                                  ▼
        examples    internal    config        utils
                                                │
                                                ▼
                                            connectors

 Against the layers:
   ✗ desflow.builder.context ──► desflow.blueprint.build     SimulationContext.from_yaml
   ✗ desflow.builder.context ──► desflow.explain.analysis    SimulationContext.analyze
   ✗ desflow.builder.context ──► desflow.explain.graph       SimulationContext.analyze
   ✗ desflow.builder.context ──► desflow.explain.periods     SimulationContext.analyze
   ✗ desflow.builder.context ──► desflow.explain.verify      SimulationContext.analyze
   ✗ desflow.builder.context ──► desflow.split.job           SimulationContext.run
   ✗ desflow.explain.verify ──► desflow.analysis.intervals   explain --verify
   ✗ desflow.explain.verify ──► desflow.analysis.models      explain --verify
   ✗ desflow.explain.verify ──► desflow.analysis.runner      explain --verify
   ✗ desflow.blueprint.model_check ──► desflow.cli.check     check_model
   ✗ desflow.analysis.runner ──► desflow                     the version number
   ✗ desflow.cli.mcp ──► desflow.mcp_server                  desflow mcp
   ✗ desflow.cli.serve ──► desflow.server.app                desflow serve
   ✗ desflow.cli.serve ──► desflow.server.cleaning           desflow clean
   ✗ desflow.cli.serve ──► desflow.server.config             desflow serve, desflow clean
   ✗ desflow.cli.serve ──► desflow.server.errors             desflow serve, desflow clean
   ✗ desflow.cli.serve ──► desflow.server.kept_secrets       desflow serve
   ✗ desflow.cli.serve ──► desflow.server.worker             desflow worker
```

Each name is a package of `src/desflow`:

- `mcp_server`: the MCP server of `desflow mcp`, whose tools run the commands of `cli`.
- `server`: the simulation server of `desflow serve`, whose run processes load a model as `desflow run` does. [Inside Server](#inside-server) shows it.
- `cli`: the `desflow` command, one module for each command. `mining`: what `desflow discover`, `desflow fit --activity`, `desflow compare` and `desflow payload` do with a log or with records. `profile`: where the time of a run goes, for `desflow profile`. `split`: one run of a model divided over several processes. `analysis`: replications, experiments, reports and fitting. `loading`: `load_context`, which loads a YAML, a builder or a low-level file. `explain`: the graph of a model and its queueing formulas.
- `blueprint`: the YAML loader, its models and `build`. It is a layer with `explain`, so neither imports the other.
- `builder`: `SimulationContext` and the modules that declare a model, check it and run its tasks. [Inside Builder](#inside-builder) shows them.
- `values`: the `gen` value generators and `Template`. It sits between `builder` and `core`, so it may import `core` and not `builder`.
- `core`: the environment, the registry, the statistics, the sinks and the other modules that hold the clock, the live parameters and the output. [Inside Core](#inside-core) shows them.
- `resources`: `DynamicResource`, `DynamicContainer` and `DynamicStore`, with capacities that follow the registry.
- `models`: parameter configs, distributions, `Entity` and the record schemas.
- `config`, `examples`, `internal` and `utils`: settings, the list of bundled examples, the markers for desflow's own events, and shared helpers. These four are one layer, so none imports another.
- `connectors`: ingress, egress and decisions. It imports no other desflow package.

Each line marked `✗` is an import against the layers that the contract allows by name:

- `SimulationContext.from_yaml` and `SimulationContext.analyze` are methods of the builder that load a blueprint and explain the model. Each imports inside the method. `blueprint.build` imports `builder.context`, so a top-level import would be circular, and `explain` is loaded only when `analyze` is called.
- `SimulationContext.run` starts the processes of `split` when the model is split. Each of them loads the model again.
- `explain --verify` runs the model to check the formulas, so it needs `analysis`.
- `check_model` in `desflow.blueprint`, the entry the Agent Skill calls, checks a file as `desflow check` does.
- `analysis.runner` reads `desflow.__version__` for `experiment.json`, and the top package imports `analysis`.
- `desflow mcp` starts the MCP server, and that server runs every command through the `cli` app.
- `desflow serve`, `desflow worker` and `desflow clean` start parts of `server`, which uses the log set-up and the error texts of `cli`.

Each of these imports sits inside a function.

## Inside Core

`core` is the engine, and a low-level script uses it directly. The diagram shows what such a script creates and calls. A word on a line says what is done, and an arrow points at what is created, held or called.

```
                                a low-level script
             │ creates and runs              │ draws times with          │ makes
             ▼                               ▼                           ▼
        environment                       sampler                DynamicResource
 (DynamicRealtimeEnvironment)            (Sampler)            (the resources package)
             │ holds
   ┌─────────┴────────────────┬───────────────────────────┐
   ▼                          ▼                           ▼
registry                  statistics                    sinks
(live parameters)         (measures)                    (one Sink for each egress)
   │ checks a capacity
   ▼ change with
rules

 started when the model asks for them: decisions, faults, streams, visits
 used by the builder, not by a low-level script: expressions, families, replay
 used by desflow check: trial
 used by a program that hosts a run, such as desflow serve: observer
```

- `environment`: `DynamicRealtimeEnvironment`, SimPy's `RealtimeEnvironment` with the registry, the connectors and the statistics added. The script creates it, registers its parameters, calls `setup_stats`, `setup_ingress` and `setup_egress`, starts its own processes with `env.process`, and calls `run()`.
- `sampler`: `Sampler`, which draws every random time, with one random stream for each distribution, so a run with a seed repeats.
- `registry`: the live parameters, each under a dot path. `register_sim_parameter` adds them, and ingress changes them during a run. A write of a capacity is checked with `check_capacity` from `rules`, which also holds the checks that a blueprint and the builder share.
- `statistics`: the measures a run collects about itself, which `setup_stats` starts.
- `sinks`: one `Sink` for each egress that `setup_egress` adds, with its batching, and `Sinks`, what a builder model declares about its egress and ingress.
- `decisions`: `DecisionDesk`, the open requests of a run, which `setup_decisions` starts and `env.decide` adds to. While the factor is 0 the clock stops until the answers have come, and they are applied in the order of the requests, so the result does not depend on which came first. `DecisionLog` gives the decisions of an earlier run again.
- `faults`: the delivery faults of a sink. A `FaultStage` drops, repeats, delays or changes records between the model and the sink's buffer, and counts them. Each change of a fault's rate writes a label, so a test knows when the fault was active.
- `streams`: `MessageStream`, the messages of one ingress connector that start entities. An arrival's loop takes them, or a low-level process that yields `env.stream`.
- `visits`: `Visits`, the time each entity spent waiting and served at each task. The environment keeps it only for a sink with `takes_visits`, such as `OtlpEgress`, which makes a trace of each entity from it.
- `DynamicResource` and the other holders are in the `resources` package, below `core`; their capacities follow the registry.
- `expressions`, `families` and `replay` are used by the builder: conditions and amounts written as expressions, resources, stores, containers and signals made from a computed key, and arrivals read from recorded rows, which come from a file, object storage or a PostgreSQL query.
- `trial`: tries an expression with sample values of the types its names can have, so `desflow check` finds one with a part that always fails.
- `observer`: `RunObserver`, the functions the environment calls for a program that hosts the run. It passes on each record, and lets the program change a parameter between two events or while the clock waits.

## Inside Builder

`builder` is the Builder API. `SimulationContext` collects what a script declares, and `run()` turns it into the low-level parts of [Inside Core](#inside-core), making the calls a low-level script would make by hand. `run()` is `start()`, which makes steps 1 to 4 of the diagram, then `finish()`, which makes step 5; a script that steps through a run itself calls `start()` alone. The arrows point at what is called or started.

```
                                a builder script
                                       │ @app.task, add_arrival, add_resource,
                                       │ add_signal, add_egress and the others
                                       ▼
                          context (SimulationContext)
                                       │ keeps each kind in its own module
          ┌───────────────┬────────────┴───┬────────────────┐
          ▼               ▼                ▼                ▼
        tasks          arrivals         holders          signals
                                           │ starts
                                           ▼
                                breakdowns, incidents

 when the script calls run() (start() does steps 1 to 4, and finish() does step 5):
   1. checks         model_checks ──► task_checks, split_checks
   2. keeps the run  runs (RunState)
   3. builds         environment, registry, statistics, connectors, resources,
                     low_level (the function of a low-level model)
   4. starts         start_state (work that is open at the start), then the
                     arrival loops and scenario, with the steps of each
                     day from daily, as SimPy processes
                             │ each entity starts
                             ▼
                     plain (PlainFlows: tasks with a queue, a service,
                             │      a payload and a route) ──► steps (tasks
                             │      with the other common keys)
                             │ every other task, and an interrupt or error
                             ▼
                     task (TaskRun) ──► flow (routes the entity on)
                             │ keeps its place in a batch in
                             ▼
                     batches (BatchSeat)
   5. runs           to until, stop or drain, then closes the run

 used by one run of a split model: division (which entities are its own)
```

- Declaring: `context` holds `SimulationContext`, and it keeps each kind of declaration in its own module: `tasks` (the tasks and the start of their instances), `arrivals` (the arrivals and their loops), `holders` (resources, stores, containers and their breakdowns) and `signals` (the named events that tasks fire and wait for).
- Checking: `model_checks` checks every name a declaration refers to, and refuses the model with a `ValueError` before anything is built. It calls `task_checks` for the tasks, families and rules, and `split_checks` for what a split model cannot do.
- Keeping the run: `runs` holds `RunState`, made new by each `start()`, so no run starts from what an earlier run left.
- Building: `start()` makes the environment, registers the parameters in its registry, starts the statistics, connects the ingress and egress connectors, and makes the resources, stores and containers. A context made with `add_low_level` has no declarations of its own: `low_level` holds its function, which registers the parameters and starts the processes here, and returns the processes that a drain stops.
- Starting: `start_state` checks the entities of a `start_state` and puts each back where it was, in a queue or in the middle of a service. The arrival loops and the scenario run as SimPy processes. `scenario` applies registry changes, labels, interrupts and arrival switches at set times, and `daily` works out the times of the steps that repeat, on the clocks of the run's time zone. Each arrival starts a task instance, and so does a `spawn`. `plain` runs the tasks of a flow in one generator that makes the same records in less time, when each task has only keys that it knows: resources, a service, a payload, a route, `vars`, a `get`, a `put`, a `keep`, a `spawn` or a `batch` whose size and timeout are numbers. A flow of one task with no resource, no service and no `vars` runs in a shorter generator (`brief`), because Python takes longer to make a generator with more variables. `steps` holds what an instance waits for before it starts when `plain` does not: a patience, or a `wait` for any or all of several branches with a drawn time or a child flow among them. It also makes the event of a `wait` for several fixed times, signals and units, which `plain` waits for. A flow that an arrival starts begins in the step of the arrival, so SimPy makes no event for its start, and tasks that take no time run without a process. `task` holds `TaskRun`, the life of one instance of any task. It runs every other task, and takes over from `plain` and `steps` at an interrupt, an error or a full queue: a `Handover` says how far the instance is. An instance that a preemption, a breakdown or an `interrupt` stops in its service stays in `plain` when it has one resource or none, `on_interrupt: resume` and no other wait, and the run keeps no statistics. `takes` in `steps` and `_is_plain` in `plain` decide which tasks go this way. `flow` routes its entity to the next task. A task with a `batch` keeps its place in the batch in `batches`: `BatchSeat` is one instance's place, and `OpenBatch` is one batch, with its members in join order, when it closes and which member serves it. `holders` starts `breakdowns`, which fails a resource at random until it is repaired, and `incidents` slows a service or changes a parameter at random for a time.
- Running: `finish()` runs the model to its `until`, its `stop` or the end of its drain, then closes the run: it publishes the last statistics, flushes and stops the egress connectors, and stops the ingress connectors.

## Inside Blueprint

`blueprint` is the YAML API. It reads a file and builds it through the public builder methods of [Inside Builder](#inside-builder), so a YAML file and a builder script that make the same calls make the same simulation.

```
   a YAML file
        │ read by
        ▼
      loader   (${VAR}, !python, !include)
        │ checked by
        ▼
      models   (refuses an unknown key)
        │ built by
        ▼
      build    (one call for each entry) ──► agent_blocks (pattern and evaluation)
        │
        └──► one builder call for each entry:
                tasks ───────► @app.task
                arrivals ────► add_arrival
                resources ───► add_resource
                signals ─────► add_signal
                egress ──────► add_egress
                decisions ───► add_decision
                          │ calls
                          ▼
              SimulationContext (builder.context)

 also in blueprint, for the tools: schema, model_check, expectations, expression_check
```

- `loader`: reads the file and replaces `${VAR}` with an environment variable, and resolves `!python` (a Python object named by its path) and `!include` (another YAML file). It keeps the line each key came from, for the error messages.
- `models`: the Pydantic models of the file. Each refuses an unknown key, and many values are checked by the same functions the builder uses, in `core/rules.py`.
- `build`: makes one builder call for each entry of the checked file, such as `add_resource` for a resource, `add_arrival` for an arrival and `@app.task` for a task, and returns the `SimulationContext`. From there a run goes as for a builder script.
- `agent_blocks`: the models of the `pattern` and `evaluation` blocks. `build` calls it last, because it checks their paths and measures against the finished model. A run ignores both, and `server` reads them from the context.
- `schema`, `model_check`, `expectations` and `expression_check` serve tools: the JSON Schema of a blueprint file for editors, `check_model` for the Agent Skill, and `desflow test --fix`, which writes measured statistics into a file's `tests`, and the checks of expressions that `desflow check` adds to those of a build.

## Inside Server

`server` runs simulations on request and keeps a record of each run. Two decisions shape it:

- **Each run is a process of its own.** A model is code that a user uploads. When it hangs, uses all its memory or ends its process, the server and the other runs go on. The process gets none of the server's settings, so a model cannot read the login or the database's address from them. It is given the secrets of its own simulation only. This is no sandbox: the process has the rights of the server's user, so an uploaded Python model can read that user's files, `secret.key` included.
- **The API has everything the pages show.** The pages and the routes call the same functions, and neither holds a rule.

With SQLite, the server starts the processes itself. With PostgreSQL, `desflow worker` processes on any number of machines can start them in its place. The arrows of the diagram point at what is called.

```
     browser           HTTP client or AI agent          desflow clean
        │                         │                          │
        ▼                         ▼                          ▼
   ui (pages)          api (routes), mcp (tools)          cleaning
        │                         │                          │
        └────────────┬────────────┘                          │
                     ▼                                       │
      services, evaluations      views (what is shown)       │
      (what changes)                     │                   │
        ▲            │                   │                   │
        │            ▼                   ▼                   ▼
      loops      executors         repositories, evaluation_tables, storage,
                     │             live, run_graph, readings
       ┌─────────────┴─────────────┐
       ▼ local                     ▼ postgres
       │                     worker_tables (runs, stops and changes in the database)
       │                           ▲
       │                           │ reads and answers
       └────────► runner ◄──── worker (desflow worker)
                     │ one for each run
                     ▼
                 supervisor ──► hiding (removes secrets from the log and
                     │                  the messages of the process)
                     │ starts, and talks to over a pipe
                     ▼
                   child (loads the model and runs it)

 app builds all of these into one context; every part may use:
   auth, config, cron, db, domain, errors, kept_secrets, locks, schemas
 beside them, in the server and in each worker: metrics
 the base class of a user's own store: secret_store
 for evaluations: scoring (the fault and the score), turns (one call at a time)
 for simulations that an agent adds: drafts (what a blueprint may hold)
```

A run goes through these parts from its start to its end:

1. A page or a route gives `services.start_run` what to run. It checks the version and the values with the rules of `domain`, and adds the run to the database as `queued`. The executor hears of it once that transaction is committed.
2. `runner` takes the oldest queued run while fewer than `DESFLOW_MAX_RUNS` are active, and has `supervisor` start a process with a pipe to it.
3. In that process, `child/hosted.py` loads the model with `load_context`, as `desflow run` does, sets the values of the run and runs it. It watches the run through a `RunObserver` of `core`, so the model needs no change to be hosted.
4. The process sends its status, progress, parameter changes and records over the pipe. The simulation never waits for the pipe: `child/link.py` sends from a thread of its own, and drops the oldest records, not the messages about the run, when the server is slower than the model. The sinks of the model write from the same process, so every record still reaches them.
5. `supervisor` hands each message to `live`, which holds the newest records and the readings in memory, and writes the status, the progress and the changes to the database. `views` joins the two. A page reads it at short intervals, and a client of the API can follow the run's `stream` route.
6. A live change goes the other way: `services.change_params`, the executor, the pipe, then the registry of the run, between two events. The process answers with the value it stored or the reason it refused it.
7. When the process has ended, `runner` stores the last status, the log, the readings and the files the run wrote.

What each part holds:

- `ui` and `api`: both call `services` to change something and `views` to read it, and both use the shapes of `schemas`, so a page shows nothing that the API does not give. `tests/unit/server/test_server_pages.py` checks it.
- `services` checks a request, writes through `repositories` in one transaction, and tells the executor after the commit. `domain` holds the rules, and reads no file, database or clock.
- `executors` holds the `Executor` interface and its two forms. `local` runs the simulations in the server, and `postgres` leaves them to `desflow worker` processes. `runner` is what `local` and `worker` share: it takes queued runs up to `DESFLOW_MAX_RUNS`, stores what each leaves and gives it its last status. `worker_tables` is the SQL through which the server and its workers talk: runs, stops, changes, messages and reports go through tables, and `NOTIFY` only says when to look. `supervisor` is the server's side of one run: it starts the process, reads its pipe, stops it, and writes its progress and parameter changes. `live` holds the newest records and the telemetry history in memory. `readings` names what the telemetry measures, and `run_graph` puts the values of a run on the parts of its model.
- `mcp` holds the tools for AI agents, at two addresses. The general tools call `services` and `views`, as a route does, and first check the limits of the `pattern` block in `limits`. The two tools that add a simulation, off by default, call `services`, which has `drafts` check that a blueprint from an agent holds no code, address or file. The tools of one evaluation, at `/evaluations/{id}/mcp`, call `evaluations`, and a token of that evaluation opens them.
- `evaluations` plants a fault in a run and gives the agent's calls to it one after the other. `child/evaluated.py` lets that simulation stand still between the calls, and reports what the agent may see each time it stops. `evaluation_tables` stores the report, as the database is what the server and a worker share, and `scoring` draws the fault from the seed and works out the score.
- `child` is the other side of the pipe, with its own session, folder and log. `protocol` holds the messages and the rules that both sides follow.
- `kept_secrets` holds the secrets, encrypted in the database or in the store that `DESFLOW_SECRET_STORE` names, a class based on `SecretStore` of `secret_store`. `runner` asks it for the secrets of one simulation and passes them in the environment of the process. `file_sync`, which checks a new version, passes their names with `***` as each value. What comes back from the process still holds the values: `supervisor` uses `hiding` to replace them with `***` in the output before it goes to the log, and in the messages of the pipe before anything else reads them.
- `metrics` sends the health of the server and the statistics of its runs to an OpenTelemetry receiver, once `OTEL_EXPORTER_OTLP_ENDPOINT` or `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` is set. A worker sends those of the runs it has. It needs the `otel` extra.
- `loops` holds what runs again and again: `scheduler` adds the runs of schedules that are due, `file_sync` records new versions of the simulations in the storage folder and has each inspected in a process of its own, and `failures` sends the notice of a failed run.
- `ui` has a module for each page in `pages/`. `theme` holds the colours and styles, `graph` and `chart` wrap the two drawings of `static/`, which are plain JavaScript, and `components` holds what several pages use. `static/flow_player.js` works out where each entity is at a time of a run that has ended, from the record that `child/movements.py` makes, and `flow_graph.js` draws it.
- `db` opens the SQLite or PostgreSQL database and brings its schema up to date with `migrations`. `storage` reads and writes the folder of simulations, versions and run files, on disk or S3. `locks` holds the locks that allow one server for each database, a file lock for SQLite and an advisory lock for PostgreSQL, and those that show that a run's folder is in use. `examples/` holds the model that an empty server offers.
- A run's status changes only as `TRANSITIONS` in `domain` allows, and a trigger in the database refuses any other change.

## Rules the Contract Holds

The contract is in `pyproject.toml`, under `[tool.importlinter]`, and `uv run --all-extras lint-imports` checks it in the lint job. Each package imports only the layers below it, as the Packages diagram shows. So `connectors`, at the bottom, imports no other desflow package, and `values` may import `core` but not `builder`.

The contract counts an import made inside a function, so a new import against the layers fails even there. It leaves out an import made only for a type annotation, under `if TYPE_CHECKING`. Each allowed import is an `ignore_imports` entry with a comment that gives its reason, and an entry that matches no import fails the lint, so the list is cut when an import goes. `tests/docs/test_architecture.py` compares the layers and the `✗` lines of the Packages diagram with the contract, and checks that the diagrams of Inside Core, Inside Builder, Inside Blueprint and Inside Server name every module of their package, so a change to one fails until the other matches.

To draw the graph of the imports for yourself, run `uv run --all-extras import-linter drawgraph desflow --show-lazy-imports > desflow.dot`, or name a package such as `desflow.core`. Rendering the file needs [Graphviz](https://graphviz.org/): `dot -Tsvg desflow.dot -o desflow.svg`.

## Code Map

| Path | Contents |
|---|---|
| `src/desflow/config.py` | settings shared by more than one module: queue orders, statistics levels, the `labels` sink value, `MIN_DELAY` (the shortest time a draw gives) |
| `src/desflow/internal.py` | marks the events desflow creates for its own work |
| `src/desflow/builder/` | `context.py` (the `SimulationContext` builder), `runs.py` (`RunState`: the state of one run, and `EndSets`), `arrivals.py` (`Arrivals`: a model's arrivals, and `ArrivalRun`: their loops in one run), `holders.py` (`Holders`: a model's resources, stores, containers and breakdowns, and `HolderRun`: those of one run), `flow.py` (`Router`, `Transfer`, `LiveScope`: what every scope of a run reads), `task.py` (`TaskSpec`, `TaskRun`: the life of one task instance), `plain.py` (`PlainFlows`: the short path of the usual tasks), `steps.py` (`MoreSteps`: what the same path needs for tasks with several resources, waits, stores or `vars`), `batches.py` (`OpenBatch`: one batch of task instances served together, and `BatchSeat`: one instance's place in it), `tasks.py` (`Tasks`: a model's tasks, and the start of their instances in a run), `model_checks.py` (`ModelChecks`: the checks of what a model's declarations name, which `start()` and `analyze()` make before anything is built), `task_checks.py` (the checks of a model's tasks, which `ModelChecks`, `SimulationContext.family_read_problem` and the blueprint loader call), `signals.py` (`Signal`; `Signals`: a model's signals, and `SignalRun`: those of one run), `scenario.py` (`run_scenario`), `daily.py` (the steps that repeat every day), `incidents.py` (`run_incident`), `low_level.py` (`LowLevelModel`: a low-level function as the model of a context or a study, and the registry that it fills), `start_state.py` (`OpenEntity`, `OpenTask`; `start_entities`: the work that is open when a run starts), `breakdowns.py` (`run_breakdowns`), `split_checks.py` (what a split model may not do, and the parts that its runs share), `division.py` (`Division`: which run of a split starts an entity, and how it numbers them) |
| `src/desflow/core/` | `environment.py` (`DynamicRealtimeEnvironment`, egress buffering, record building), `sinks.py` (`Sinks`: a model's egress and ingress providers, their batching and its statistics, with one `Sink` record per egress), `registry.py` (live parameters), `sampler.py` (one random stream per distribution), `draws.py` (the same numbers as single draws of NumPy, made in blocks), `expressions.py` (conditions and amounts, and the name of a family's member), `trial.py` (tries an expression with sample values of each type), `statistics.py` (built-in statistics), `families.py` (`Family`, `Families`: a model's families, `FamilyRun`: their members in one run, `read_place`, which reads a place of a run: a number, an expression or a generator, and `whole`, which takes a count as `range` does: an integer, or a boolean as 1 or 0, and refuses any other value, even `2.0`), `replay.py` (arrivals from recorded rows of a file, object storage or a PostgreSQL query), `streams.py` (`MessageStream`: the messages that start entities during a run, and `StreamReader`, which turns one into an entity's attributes), `decisions.py` (`DecisionDesk`: a run's open requests for a decision, `Decide`: a task's `decide` key, `DecisionLog`: the decisions of an earlier run), `visits.py` (`Visits`: the spans a tracing sink takes), `faults.py` (`SinkFaults`: the delivery faults of one sink, and `FaultStage`: what they do in one run), `observer.py` (`RunObserver`, for a program that hosts a run), `rules.py` (the checks a blueprint and the builder share, among them `check_capacity`, which a live write of a capacity also uses) |
| `src/desflow/models/` | `params.py` (`SimParameter`, `DistributionConfig`, `CapacityConfig`, `ContainerConfig`), `flow.py` (`Entity`, `Upstream`), `settings.py` (`Next`, `Wait`, `On` and the other setting classes; `plain` turns one into the mapping that the builder reads), `scenario.py` (`Step`), `split.py` (`Split`, and `part`, which run of it this is), `faults.py` (`Faults`: the settings of a sink's delivery faults), `schemas.py` (`EventPayload`, `TelemetryPayload`, `LabelPayload`: the published record schema), `distributions.py` (every distribution family, `DISTRIBUTIONS`) |
| `src/desflow/resources/` | `DynamicResource`, `DynamicContainer`, `DynamicStore`, with capacities driven by the registry, and `UnitResource` in `units.py`. Its registry paths are those of its units, and its capacity is the number of units on duty, which nobody sets. A granted request holds a `ResourceUnit`, and `TaskRun` divides the work that is left by the speed of the slowest unit that it holds |
| `src/desflow/connectors/` | `ingress/` (parameter changes and messages in), `egress/` (records out, among them `http.py` and `otlp.py`; `_flat_rows.py` prepares the rows of a batch, `_ahead.py` prepares the next batches while one is written, and `_worker.py` is the second process of the Kafka sink), `decisions/` (`base.py`, `python.py` and `kafka.py`: what answers a run's decisions), `_kafka_log.py` and `_iceberg_log.py` (a topic or a table read once to its end, for `mining`), `admin/`, `_schema_registry/` (the code of the Confluent and Glue serializers and deserializers: the two registry clients, the wire framing, the Avro, JSON Schema and Protobuf codecs, and the errors) |
| `src/desflow/values/` | the `gen` value generators: `models.py` (one model for each `gen`, and the `Value` type), `runtime.py` (`ValueRuntime`, which evaluates them in a run), `template.py` (`Template` and `BoundPayload`, for the builder and Low-level APIs), `check.py` (their checks, made before the run), `split.py` (the values that the runs of a split share), `trial.py` (the types a generator can give, for the checks of expressions) |
| `src/desflow/blueprint/` | YAML blueprints: `models.py` (Pydantic models), `loader.py` (`!python`, `!include`), `build.py`, `agent_blocks.py` (the `pattern` and `evaluation` blocks), `model_check.py` (`check_model`, the entry the Agent Skill calls), `expression_check.py` (the expressions with a part that always fails, and the long ones, for `desflow check`), `expectations.py` (writes the measured statistics into a file's `tests`, for `desflow test --fix`), `schema.py` (reads `blueprint.schema.json`, the committed blueprint JSON Schema that `scripts/gen_schema.py` writes) |
| `src/desflow/examples.py` | what `desflow examples` lists and downloads; a new example file must be added there, or `test_cli_examples.py` fails |
| `src/desflow/utils.py` | `time_to_seconds` (a time such as `10 min` in seconds) and `suggestion` (the "did you mean" text of an error) |
| `src/desflow/loading.py` | `load_context`: loads a YAML, a builder or a low-level file, the one path of every command, the studies and the server |
| `src/desflow/cli/` | the `desflow` command: `__init__.py` (the Typer app), `_common.py` (logging, the `Error:` exits and `--until`, shared by the commands), `_tool.py` (runs one command for a tool of the MCP server), `_logs.py` (the options that name the columns of an event log), then one module per command (`run.py`, `check.py`, `test.py`, `experiment.py`, `report.py`, `fit.py`, `schema.py`, `examples.py`, `dist.py`, `explain.py`, `profile.py`, `discover.py`, `compare.py`, `payload.py`, `mcp.py`, `serve.py` for `serve`, `worker` and `clean`, and `remote.py` for the commands of `desflow remote`, which call the REST API through `_client.py`), which parses the arguments and imports its package only when the command runs |
| `src/desflow/mcp_server.py` | the MCP server of `desflow mcp`: each tool runs its command in a process of its own, through `cli/_tool.py`, and returns the command's JSON document or what it prints; the tools that write are added only with `--allow-changes`. It needs the `mcp` extra |
| `src/desflow/server/` | the simulation server of `desflow serve` and its `desflow worker`, which need the `server` extra; [Inside Server](#inside-server) says what each module does. A change of `db.py`'s tables needs a migration in `migrations/versions/` |
| `src/desflow/analysis/` | replications and experiments, which run models of all three APIs unpaced: `models.py` (the one adapter for a model file, a builder factory or a `LowLevelModel`, the seeds of the runs and the reader of a measure from them), `runner.py` (`replicate`, `run_experiment`), `intervals.py` (the Student t quantile, without scipy), `precision.py` (when enough replications have run), `warmup.py` (`find_warmup`), `ranks.py` (rank correlations, and what the order of measured values says), `spec.py` (the experiment file), `search.py` (the trials of a `search`, also for calibration), `effects.py` (uncertain inputs and the effects of a sweep), `results.py` (designs, comparisons, checks, the artifact files), `report.py` (`report.md`, built from the artifacts), `fit.py` (`fit_column`, which needs the `fit` extra and imports scipy lazily) |
| `src/desflow/profile/` | what `desflow profile` does: `cases.py` (runs the model as one, as one run of a split alone, or as a split, each in a process of its own, and notes the times by wrapping methods of the engine in that process), `sinks.py` (keeps the batches of a run and lets each sink write them on its own), `sink_process.py` (the same for a sink that has a process of its own), `groups.py` (sorts the functions of a profile by the package they are in; a new package needs a row there), `report.py` (the sums, the text and the JSON) |
| `src/desflow/split/` | runs in step, one model divided over several processes: `job.py` (the main process, which starts the runs, passes their changes on and stops them), `worker.py` (one run), `windows.py` (the end of each window), `changes.py` (notes the changes of a run, and applies those of all runs in one order), `encoding.py` (changes as bytes, which hold data only), `link.py` (the pipes between a run and the main process), `store.py` (the same through Redis, for `--part`), `memory.py` (when the runs of one computer collect garbage) |
| `src/desflow/mining/` | what `desflow discover`, `desflow fit --activity`, `desflow compare` and `desflow payload` do; its API is experimental. Reading: `events.py` (`EventLog`), `sources.py` (a log in cloud storage, or one that a YAML file describes), `readers.py`, `xes.py`, `ocel.py` (several kinds of object), `records.py` (the records of a run). Measuring: `tree.py` and `miner.py` (the order of activities), `parts.py` (the flow of the items of a case), `rules.py` (case attributes and conditions), `pools.py`, `workers.py` (the speed of each worker), `batches.py` (cases served at once, and what starts a batch), `open_cases.py` (where each open case is in the model, for `start_state`), `numbers.py` (service times and arrivals), `waits.py`, `week.py` (hours of the week), `settings.py` (`Settings`: the limits that `--tune` can change). Payloads: `fields.py` (the kind of each field, and what is personal), `links.py` (which field follows, copies or computes from another), `generators.py` (a field as a `gen` value), `payloads.py` (`Places`: the attribute, state or payload that holds a field, and `check_copied`, which refuses a blueprint with a value that too few cases share). Writing: `layout.py` (the tree as tasks), `timetable.py` (opening hours as scenario steps), `blueprint.py` (YAML, and one run of it), `report.py`. `discover.py` combines them, `step.py` does so for one step of a log, `measure.py` and `replay.py` measure a blueprint that is given, `compare.py` and `field_distances.py` compare two logs, and `samples.py` and `schemas.py` write a payload from sample records or a schema. With `--tune`, `tune.py` divides the cases into three parts. For each value it tries, it makes a model of the first part with `discover.py`, runs it, and measures it on the second part with `compare.py`. It then discovers the model again from both parts and scores it on the third |
| `src/desflow/explain/` | what `desflow explain` and `context.analyze()` compute: `models.py` (the `Explanation` shape; `explain.schema.json` beside it is its committed schema, written by `scripts/gen_schema.py`), `graph.py` (`build_graph`), `edges.py` and `features.py` (what it reads from the builder's private state, each module listing the attributes it reads at its top), `arrivals.py` (arrival rates and a distribution's mean and variance), `rates.py` (task rates by flow balance), `poisson.py` (which inputs are Poisson), `formulas.py` (Kingman, Erlang C, the status thresholds), `waits.py` (which formula applies to a resource), `capacity.py` (capacity rows and hints), `loads.py` (each resource's load and the bottleneck), `holders.py` (stores and containers), `support.py` (the one pass that decides which values the formulas cover), `analysis.py` (`analyze`, which combines them), `periods.py` (the parts of a run between scenario steps, each with its graph), `intervals.py` (the work and the units in each part, and over the run), `verify.py` (`--verify`), `pairs.py` (what verify compares, or why not), `compare.py` (whether a measured value differs), `render.py` and `tables.py` (Rich text and JSON) |
| `examples/` | `low-level/` (low-level API), `builder/` (builder), `yaml/` (blueprints), `gallery/` (the data entries of the Examples section, each as `<name>.yaml`, `<name>_builder.py` and `<name>_low_level.py`), `openenv/` (an OpenEnv environment made from the server's tests of agents, with packages of its own) and `generators/` (one blueprint for each `gen` kind, `<kind>.yaml`, and the records it prints in `<kind>_output.txt`, run by `tests/docs/test_generator_examples.py`) |
| `docs/` | MkDocs Material site, versioned with mike, deployed from `main`. The sidebar in `mkdocs.yml` follows what a reader wants to do and is at most three levels deep. A page's folder is its place in the sidebar, which `tests/docs/test_docs_titles.py` checks: `get-started/`, `learn/`, `build-a-model/`, `run-a-study/`, `generate-and-send-data/`, `run-live/`, `test-your-systems/`, `examples/`, `server/`, `integrations/`, `ai/` (AI Assistants), `cli/` (Command Line), `reference/` and `about/`. `scripts/gen_pages.py` writes the Generators section and the other generated pages during the build. `snippets/` holds the files the pages show, each folder run by a test that `tests/docs/test_docs_code_is_run.py` lists. A page that gets a new address keeps a redirect from the old one in `mkdocs.yml`, and `js/moved-anchors.js` sends the address of a heading that moved to its new page |
| `tests/unit/`, `tests/docs/`, `tests/integration/` | the library's own tests, among them the 1.0 guard tests, which fail on a change that 1.0 does not allow (`test_yaml_format_frozen.py`, `test_record_contract.py`, `test_cli_surface.py`, `test_public_api.py`, which fails on any change to its snapshot, regenerated for an allowed one, and also when a `.py` file under `docs/`, `examples/`, `skills/desflow/` or `plugin/skills/desflow/`, or a `python` block or sentence of a page under `docs/`, imports a desflow name from a path 1.x does not keep, or when a `:::` line of a Python API page names an object at another path than its promised one (the snapshot names each object at the first promised path that exports it, `PROMISED_PACKAGES` in `scripts/public_api.py`), `test_extras.py::test_promised_extras_exist` and `test_registry_paths.py::test_path_forms_are_kept`); tests of the docs, snippets, examples and scripts; integration tests against containers that odctl or `docker run` starts |
| `tests/known_cases/` | a folder for each known case (`model.yaml`, `builder.py`, `low_level.py` and `original.py`), and `index.yaml`, which lists every case with its topic; `harness.py` runs them |
| `tests/conformance/` | each operation checked against plain SimPy, the version in `uv.lock`, in the low-level, builder and YAML APIs (`harness.py`, blueprints in `blueprints/`); `register.yaml` lists every operation with its forms, checks and docs page, `simpy_constructs.yaml` lists the SimPy features of the page's rows and their gaps, and `scripts/gen_pages.py` turns both into the SimPy Compatibility page. A new `test_*` function there must be listed in `register.yaml` |
| `tests/regression/` | the regression scenarios: `cases.py` (`SCENARIO_CASES`, the run length and statistics of each), and `scenarios/yaml/`, `builder/` and `low-level/`, five models in the three forms that use only features of the last release; `expected.yaml` lists each difference against that release with its changelog line. Run by `scripts/regression.py` in the `regression` job of `.github/workflows/pull-request.yml`, not by pytest |
| `tests/copied_projects/` | the code and data that `tests/benchtop` and the BT and HR known cases load from other projects, copied unchanged with their source commit in its `README.md`, so no test needs another repository |
| `scripts/` | `gen_pages.py` (the generated pages, run by every docs build: Generators, YAML Keys, the features of SimPy Compatibility, Server REST API with its OpenAPI document, and the help on each command's page; a module for each page in `reference_pages/`, among them `generators.py`; Generators is an overview page and one page for each `gen` kind, with its three forms from `examples/generators/`; `python scripts/gen_pages.py` also rewrites the records of `examples/generators/<kind>_output.txt` from the YAML examples), `record_blocks.py` (the record blocks on pages; their generators in `blocks/`, a module for each group of pages), `charts.py` (the charts), `diagrams.py` (the diagram images), `gen_schema.py` (the blueprint and explain JSON Schemas in the package), `gen_skill.py` (the `skills/desflow/` folder and the plugin's files, from `scripts/skill/SKILL.template.md` and the code), `shop_log.py` (the event log `docs/assets/data/shop_log.csv`, without desflow), `public_api.py` (the snapshot `tests/unit/public_api.txt` that `tests/unit/test_public_api.py` compares with), `release_notes.py`, `deploy_docs.sh` (the docs deploy of `pipeline.yml`: builds this version with mike and pushes it to `gh-pages` as `latest`, unless its commit is no longer the head of `main`, and removes all but the newest 6 minor versions), `pages_images.py` (run by the docs deploy: stores each image of the docs versions other than `latest` once, in a folder at the root of `gh-pages` that they share, rewrites their links, deletes the shared images no version uses, and fails when the site is larger than 800 MB), `blueprint_layout.py` (writes the YAML blueprint files in one layout, and checks them in pre-commit; see Blueprint Layout), `regression.py` (captures every example, blueprint and regression scenario run to a file, and compares two captures against `tests/regression/expected.yaml`; the `regression` job of `pull-request.yml` runs it on every pull request against the newest `v*` tag, with that release from PyPI; a push to `main` is not compared), `ci_plan.py` (the `plan` job of `pull-request.yml`: which test jobs a change runs, and their parts), `test_durations.py` (writes `tests/durations.json`, which deals the parts of a test job by time, from the JUnit files of a `pull-request.yml` run), `install_checks/` (one `check_<extra>.py` for the core and each extra, which the `install-checks` job runs with that extra alone) |
| `docker/server/` | the `Dockerfile` of the server's image. `scripts/build_image.sh` builds it from this checkout or a wheel, `scripts/smoke_image.py` runs it alone and with two workers, and `.github/workflows/image.yml` does both, for a pull request and, with the push to `ghcr.io`, for a release |
| `overrides/` | the `custom_dir` of the docs theme: `main.html` fills Material's `outdated` block, the banner that links a docs version other than `latest` to the latest one; `404.html` is the page for an address that does not exist, and sends a link to a removed version to the same page of `latest`; `partials/javascripts/outdated.html` is Material's script for the banner with one fix |
| `hooks/` | MkDocs hooks: `code_titles.py` (the title of a code block is the name of its file, without the path), `llmstxt_sections.py` (the llms.txt sections, from the nav), `release_links.py` (rewrites links to `main` to the tag `v<version>`, tested by `tests/docs/test_docs_release_links.py`), `report_view.py` (shows an HTML report of a run inside a page), `search_ranking.py` (the weight of a page in the site's search, and words that readers type for it) |
| `skills/desflow/` | the Agent Skill for AI assistants, generated by `scripts/gen_skill.py`; `tests/docs/test_skill.py` fails when it is out of date |
| `plugin/`, `.claude-plugin/`, `.agents/plugins/` | the plugin for Claude Code, Codex and Antigravity, which installs the skill and `desflow mcp`: `plugin/` is the folder each tool copies, with a manifest per tool, `mcp_config.json`, `assets/logo.png` and a copy of the skill in `skills/desflow/`; the two marketplace files at the root point at it. `scripts/gen_skill.py` writes all but the logo; `tests/docs/test_plugin.py` fails when one is out of date |
| `benchmarks/` | `benchmarks/run.sh` measures every figure of Speed Figures (`docs/reference/performance/speed-figures.md`) on new services of odctl and writes `results.md`, which has every round. It runs `sinks.py` (records a second of one shop with each sink and each level of the statistics, in the three forms and in SimPy with the sink's client), `kafka_clients.py` (Kafka without a model: the Python client, and Kafka's own tool with `EncodeRecords.java`) and `split.py` (several runs with Kafka, which share nothing or share data). `throughput.py` measures where the time of a low-level run goes. `README.md` says how each row is measured and why rows differ. The other page of the group Performance, Read a Profile, explains the output of `desflow profile` |
