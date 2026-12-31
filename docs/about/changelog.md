# Changelog

Each release, newest first: what changed, then under Upgrading what to change in code, commands or installs that use the previous release.

What is planned is in the [issues on GitHub](https://github.com/jaehyeon-kim/desflow/issues).

You can go from any 1.x version straight to the newest: read Upgrading of each version between them. [Changes Since 1.0](compatibility.md#changes-since-10) has what changed its behaviour in one list. The database of the server changed in 1.6.0, 1.7.0, 1.8.0 and 1.12.0. The new version brings it up to date at its first start, whichever version made it. [Upgrade](../server/backup-upgrade-monitoring.md#upgrade) has the steps, with a copy to go back to.

## Version 1.13.0

Released on 1 January 2027.

1.13.0 runs one model on several cores. A blueprint or program that runs under 1.12.0 runs under 1.13.0 and gives the same records for the same seed.

- `split` divides one job into several runs that go on together and see each other's changes, such as the status of a customer or the stock of a shop. It is the block `run.split` in YAML, `app.split()` in the builder and `split=Split(...)` in a `LowLevelModel`. `desflow run --split` and `--window` change it. The shop of its page, with Kafka and a window of one hour, makes 297,597 records a second as one run, 842,850 as 4 runs and 1,166,748 as 8. See [Runs That Share Data](../generate-and-send-data/size-and-speed/runs-that-share-data.md).
- The runs of a split job can be on several computers, with Redis between them: `desflow run --part`, `--job` and `--store`. See [Use Several Computers](../generate-and-send-data/size-and-speed/runs-that-share-data.md#use-several-computers).
- `part()` tells a low-level model which run of a split it is.
- `desflow profile` shows which steps of a run take the time, the slowest first, and what makes them faster. It leaves your sinks alone, unless `--sinks` writes the records and shows each sink as a step. With `--split` it shows what keeps a split into N runs from being N times as fast, and `--store` does so for runs that use Redis. See [Read a Profile](../reference/performance/read-a-profile.md).
- An `on` entry takes `key`, to change one key of a variable that holds a mapping, as a scenario step does.
- A task that has `vars`, or changes a variable with `on`, and uses no resource and leads to no other task, runs without a process of its own, as a task with neither did before. The records are the same.
- Runs take less time, most of all with tasks that use several resources, stores, containers, waits, batches, `spawn`, patience, preemptions, breakdowns or `vars`, and with distributions other than the exponential. The records are the same. [Tune Performance](../generate-and-send-data/size-and-speed/tune-performance.md#random-numbers) says which distributions are drawn fastest, and what makes a low-level model faster. [Speed Figures](../reference/performance/speed-figures.md) has the records a second with each sink, beside SimPy and Kafka's own tool, and the command that measures them.
- The Redis sink sends up to 20,000 waiting records together, and no longer 5,000, and encodes the next ones while the server works. So it keeps up with a faster model. Redis serves other clients between the batches. After a lost connection, up to 20,000 records can arrive twice. See [Write to Redis and PostgreSQL](../generate-and-send-data/write-records-out/redis-and-postgresql.md).
- The HTTP sink sends the batches that wait one after the other from one thread, so it keeps up with a faster model. The requests and their order are the same.
- The Kafka sink compresses faster. When it sends from a process of its own, it uses level 3 of lz4 in place of 9, and the compressed records are 3 to 4 percent larger. See [Configure the Sink](../generate-and-send-data/kafka/write-to-kafka.md#configure-the-sink).
- `LowLevelModel` takes `factor`, so `desflow run` can run such a file at full speed.
- `--sample`, `--stdout`, `check`, replications and experiments leave out the sinks and the ingress that a low-level model sets up in its own function, as they do those of a context. Before, they wrote to them, and `--sample` did not stop.
- An `on` entry that reads the payload of its own task is refused with a message that says what to do instead.
- `desflow fit LOG --activity STEP` writes a whole model of one step from an event log: its arrivals, the distribution of its time, and its people with their hours. It reads the same files, databases and topics as `desflow discover`, and compares a run with the log. `--every` and `--capacity` give what the log does not show. The MCP tool `fit` takes `activity` too. See [Fit a Distribution](../build-a-model/build-from-your-data/fit-a-distribution.md).
- `desflow fit --column`, which writes only a distribution, is deprecated. It works as before and prints a warning.
- `desflow discover` and `desflow fit` stop at a log that cannot give a complete model, and name what is missing and the option that gives it.
- A histogram of measured times keeps their mean when a few times are very long: its bins are narrow where most of the times are.
- [Discover a Model](../build-a-model/build-from-your-data/discover-a-model.md#a-real-log) and Fit a Distribution compare their models with a real log that the models have not seen. [Replay Recorded Arrivals](../build-a-model/when-things-happen/replay-recorded-arrivals.md) is now beside Start Entities.
- `desflow fit --out` writes its file as UTF-8 on every system. Before, Windows used its own encoding.
- A message or a program that sets a `current_cap` or a `max_cap` to `None` is refused with a message, as any other wrong value is. Before, it stopped the run with a `TypeError`.

### Upgrading

- `desflow discover` refuses a log with only one case, because it shows no time between cases. Name the column that tells the cases apart with `--case`.
- A log with a few very long times gets another histogram, so its discovered model gives other records than one made by 1.12.0.
- Use `desflow fit --activity` in place of `--column` when your times are in an event log. For a plain list of times, `fit_column` in Python stays.

## Version 1.12.0

Released on 30 December 2026.

1.12.0 answers more questions with a model: which setting is best, which values fit what was measured, and which input matters most. A model gets daily hours, incidents that come at random and workers with skills, and the server can be used from a terminal. A blueprint or program that runs under 1.11.0 runs under 1.12.0 and gives the same records for the same seed, apart from the points under Upgrading.

- `desflow experiment` searches for the best setting with `search`: it tries settings in turn, keeps those that meet your limits, and writes the best one as a file. See [Search for the Best Setting](../run-a-study/compare-designs/search-and-calibrate.md#search-for-the-best-setting).
- The same search fits values that nobody measured, such as an arrival rate, to figures that were observed, and gives the range that fits as well. See [Fit a Model to Observed Values](../run-a-study/compare-designs/search-and-calibrate.md#fit-a-model-to-observed-values).
- An experiment draws inputs that are not known exactly from a distribution, and its report says which of them, and which setting, moves the result most. See [Uncertain Inputs and Effects](../run-a-study/compare-designs/run-experiments.md#uncertain-inputs-and-effects).
- `desflow run --precision`, and `precision` in an experiment, add replications until each interval is as narrow as you ask. See [Stop at a Precision](../run-a-study/repeat-the-run/number-of-runs-and-warm-up.md#stop-at-a-precision).
- `desflow warmup` suggests how much of a run's start to leave out, and draws the curve. See [Find the Warm-up](../run-a-study/repeat-the-run/number-of-runs-and-warm-up.md#find-the-warm-up).
- `desflow fit` warns when the order of the measured values speaks against one distribution, such as a trend. The report of an experiment says what its intervals claim together. See [desflow fit](../cli/fit.md#selection-method).
- A scenario step with `daily` and `days` applies every day at a time of day, in the time zone of the run. See [Repeat a Step Every Day](../build-a-model/when-things-happen/scenarios-and-incidents.md#repeat-a-step-every-day). `desflow discover` writes the opening hours of a log in this form.
- `incidents` slow a service or change a parameter at random times, for a random time, and label each start and end. See [Random Incidents](../build-a-model/when-things-happen/scenarios-and-incidents.md#random-incidents).
- A named unit takes `skills`, and a task asks for one with `skill`. `choose` takes `fastest`, `least_busy` and `fewest_skills`. See [Skills](../build-a-model/resources-and-queues/individual-workers.md#skills).
- `desflow remote` uploads, starts, follows and changes simulations on a server from a terminal or a script. Its commands are in groups, such as `sim`, `run` and `schedule`. See [From a Terminal](../server/from-a-terminal.md).
- A low-level model works with every command except `desflow explain`, and on the server: `SimulationContext.add_low_level` takes the function that builds it. `desflow run --replications` and `desflow warmup` also read a Python file. See [Use It with the Commands](../build-a-model/ways-to-write-it/low-level-api.md#use-it-with-the-commands).
- An AI agent can add a simulation to the server, once you turn that on. See [Add Simulations with the Tools](../server/ai-agents.md#add-simulations-with-the-tools).
- A sink counts the records it could not write, and `app.env.lost_records` gives the counts after a run. See [Backpressure and Failures](../generate-and-send-data/write-records-out/choose-a-sink.md#backpressure-and-failures).
- An experiment warns when a variant sets a value that a scenario step writes again. See [Variants and Sweeps](../run-a-study/compare-designs/run-experiments.md#variants-and-sweeps).
- The faults of a sink have classes in Python: `Faults`, with `Drop`, `Repeat`, `Delay`, `NullField`, `ShiftTime` and `ChangeValue`. A mapping still works. See [Configure the Faults](../test-your-systems/all-delivery-faults.md#configure-the-faults).
- Every setting of a model has a class in Python, with the names of the YAML keys: `Next`, `Wait`, `On`, `Step`, `Stop` and 21 more. So an editor completes the names. `add_service` and `add_arrival` also take a whole `DistributionConfig`. A mapping still works. See [Setting Classes](../reference/api/settings.md).
- When a run on the server has ended, its page plays it on the graph of the model: each entity moves from part to part, waits and is served. `GET /runs/{run_id}/movements` and `desflow remote run show <run> --movements` give the same data. See [Play a Run](../server/browser-ui.md#play-a-run).
- A mistake is found sooner: the path of a mean that is stored as a rate names the path to use.
- A sink that ends with an error no longer holds the end of the run, `flush()` or `close()` for 30 seconds.
- Batches that wait for an Iceberg commit are joined into one of up to 100,000 records, so a table gets fewer snapshots.
- When the machine of a server with PostgreSQL is lost, a server on another machine can start after about a minute. Before, PostgreSQL could keep the lock of the first one for hours.
- Several Iceberg sinks on one new SQL catalog no longer log an error at the first run. The records were written before too.
- The pages of the server accept the login in the header `Authorization`, as the REST API does, so a proxy can sign people in. See [HTTPS and Single Sign-on](../server/team-access-and-workers.md#https-and-single-sign-on).
- `DESFLOW_ALLOWED_ORIGINS` names web sites whose pages may use the REST API of a server. With it, the docs page of the API sends requests to your own server. See [Send a Request](../server/api.md#send-a-request).
- More places take a time with its unit, such as `10 min`: `max` and `min` of a check, a time parameter in the form of the server, and `began_at` in the answer of an agent.
- A blueprint whose `initial_time` is below 0 may end below 0 too, as in the builder: `run: {until: -1}` was refused.
- A run whose last step fails, such as the end of its decisions, still closes its sinks, so they write what they hold.
- An answer to a decision that arrived while the model was busy is no longer counted as late.
- An HTTP sink waits as long as the longest `Retry-After` it was given, also when several requests fail at once.
- A Kafka sink with a schema registry counts a refused record once in `lost_records`, also when the registry fails and the batch is written again.
- `desflow discover` reads worked hours right across a change of the clocks, keeps the digits of large numbers that lie close together, and does not take a time written as a number for a sequence.
- The server hides a secret also where a value of the model equals a word of its own messages, such as `finished`.
- A run without a clock is much faster, most of all from YAML and the builder, and so are the statistics and every sink. [Speed Figures](../reference/performance/speed-figures.md) has the records a second. A busy Kafka sink moves to a process of its own, unless `own_process: false` is set. See [A Process of Its Own](../generate-and-send-data/kafka/write-to-kafka.md#configure-the-sink).
- Kafka, Redis, PostgreSQL, HTTP, Iceberg and cloud storage may be away for a few minutes: their sinks keep the records and write them again. One value that does not fit costs only its own record. See [Delivery Guarantees](../generate-and-send-data/write-records-out/choose-a-sink.md#delivery-guarantees).
- Long runs and long queues need less time and memory: conditions over many waiting entities, `peek`, `aggregate`, families of resources, and arguments of flows that have ended.
- An experiment or a search that ends with an error keeps the runs that had ended, in `results.partial.csv` or `trials.partial.csv`. See [Files](../run-a-study/compare-designs/experiment-results.md#files).
- `desflow mcp` runs each tool in a process of its own, so calls run side by side and a cancelled call ends its command. The documents of its tools `run` and `explain` hold the command's warnings under `warnings`. See [MCP Server](../ai/mcp-server.md).
- The server limits what one run can fill: its log keeps the newest 50 MB when it passes 100 MB. See [Stored Run Data](../server/runs.md#stored-run-data).
- `desflow remote` with `--wait` goes on asking for five minutes when the server does not answer.

### Upgrading

- The example `fuel-dock` is now `loading-lane`: the same model, told with the parcels of the shop. `desflow examples get loading-lane` downloads it.
- The examples `open-orders` and `patience` name their arrivals and tasks after the orders and packers of the shop, so a seeded run of them gives other numbers than in 1.11.0.
- The example `process-events` has a packer and a van in place of the guard and the alarm round, so its records carry other names.
- `desflow run` ends with exit code 1 when a sink lost records, and the server marks such a run as failed. Before, only the log said it.
- A run ends with the error of a sink that stopped, such as a refused password, when it next sends records to it. Before, it went on until the queue was full, for about 33 minutes at one batch a second.
- A run without an end, or one that drains, goes on while a change of a parameter has not reached its resource. Before, it could end with work still waiting, so such a run can have more records.
- `desflow discover` closes a pool in the hours in which people only finish work at the end of the day, so a discovered model can have shorter hours than in 1.11.0.
- **Security:** `gen: fake` calls only the methods of Faker's providers, and a template reads no name that starts with `_`. Both gave access to the variables of the process. A blueprint that used another method of Faker is refused with its name.
- `desflow discover` puts one kind of case behind another in a queue only when the log shows that it is overtaken. Before, it could find a priority that the process does not have.
- `desflow discover` closes a pool after its last hour also when no single person has enough late work to show it. Before, it could leave an office open in the evening, and its waits were too short. The report names the hours in which fewer people work.
- A `spawn` with `after` and `copy_attributes` copies the attributes when the parent spawns the new entity. Before, it copied them when the entity started, when the parent could have changed them.
- `desflow check` refuses text such as `1 h` in a number argument of a generator. Before, the run failed when it drew the value. Write the number.
- `desflow compare` does not compare `resource_use` when one log names people and the other pools, also when both hold the name of somebody who works alone. Give `--pools`.
- The report of an experiment whose `sweep` gives each path two values has a new part, Effects, and the results folder has a new file, `effects.csv`. See [Files](../run-a-study/compare-designs/experiment-results.md#files).
- A model from `desflow discover` writes opening hours as `daily` steps, so the blueprint of a log with opening hours differs from that of 1.11.0.
- `desflow check` refuses a `stream` arrival at `factor: 0` and a decision without its source. Before, only the run did.
- `desflow explain --verify` does not compare the throughput of an arrival that starts entities at the beginning (`initial`), unless a warm-up leaves them out. Before, it reported a difference that is none.
- `desflow explain` shows a part that several ways lead to once, and writes `(again)` where it comes up later.
- At `factor: 0`, a run with an ingress looks for changes less often, down to once a simulated minute, so a change can apply at another simulated time than in 1.11.0.
- On Linux, `replicate` and `run_experiment` with `workers` above 1 start new Python processes, and do not copy the current one, while other threads run, as in a notebook. Such a script needs its call under `if __name__ == "__main__":`, as macOS and Windows already ask for. Before, the copy could wait forever.
- The database of the server gets new indexes at the first start. An older version of desflow then refuses it, so keep a copy to go back to.

## Version 1.11.0

1.11.0 discovers models of harder processes, and reads their logs where they are kept. A blueprint or program that runs under 1.10.0 runs under 1.11.0 and gives the same records for the same seed.

- `desflow discover`, `desflow compare` and `desflow payload` read a file in cloud storage by its path, and rows of PostgreSQL, Iceberg or Kafka that a small YAML file describes. See [Read a Log from Another System](../build-a-model/build-from-your-data/log-sources-and-formats.md#databases-tables-and-topics).
- `desflow discover --object` reads an OCEL 2.0 log, in which an event can belong to several kinds of object. The items of an order get a flow of their own. See [Read a Log with Several Kinds of Object](../build-a-model/build-from-your-data/log-sources-and-formats.md#object-centric-logs).
- `desflow discover` finds activities that are done for several cases at once, and writes them as a `batch` with the rule that starts one. `desflow compare` has a row for the sizes of the batches. See [Batches](../cli/discover.md#batches).
- `desflow discover --workers-differ` gives each worker a speed and hours of its own, and `--tune` tries it. See [Discover a Model](../build-a-model/build-from-your-data/discover-a-model.md#write-a-model-from-the-log).
- `desflow discover --open-at` writes a model that starts with the cases that were open at a time, and gives the expected end of each. See [Start from the Open Cases](../build-a-model/build-from-your-data/discover-a-model.md#start-from-the-open-cases).
- A resource takes `units`, which gives each unit a name, a speed and a duty that can change during a run. The builder takes `Unit`, and the low-level API has `UnitResource`. See [Named Units: Skills, Speeds and Hours](../build-a-model/resources-and-queues/individual-workers.md#speeds-and-working-hours).
- `start_state`, and `add_start_state` in the builder, start a run with entities that wait or are in service. See [Start with Open Work](../build-a-model/time-and-run-control/start-with-open-work.md#list-the-open-orders). `desflow examples get open-orders` downloads an example of both.
- `batch` takes `started: service`, which publishes `started` when the resource takes the batch and not when the batch closes. See [Serve in Batches](../build-a-model/tasks-and-routes/serve-in-batches.md#publish-started-when-the-service-starts).
- A child flow with `share_args: true` reads and writes the arguments of its parent. See [Signals and Waiting](../build-a-model/waiting-and-signals/signals-and-waiting.md#wait-conditions).

### Upgrading

- A model from `desflow discover` has a `batch` where the log shows one, so the blueprint of such a log differs from that of 1.10.0.
- `desflow discover --blueprint` measures a task with a `batch` once for each batch, not once for each case, so its service time and the capacity of its resource differ from those of 1.10.0.
- `desflow discover --tune` can write `units` in place of `current_cap`. An experiment or a scenario that changes such a resource then sets `on_duty` of a unit.
- The JSON of `desflow compare --json`, which is experimental, has the new key `item` in each row, and rows for the sizes of batches.

## Version 1.10.0

1.10.0 fills the records of a discovered model with the fields of the log, and lets the log choose the settings of the discovery. A blueprint or program that runs under 1.9.0 runs under 1.10.0 and gives the same records for the same seed.

- `desflow discover` writes the other columns of a log as generated fields: identifiers, categories, numbers, times, lists and nested fields, with the fields that follow another one. A route that a field decides becomes a condition. In the fields, names of people are replaced, and neither a value nor a field name that fewer than 5 cases share is written, apart from whole numbers of one digit and the names of a table's columns. A person who works alone still gives a pool its name, so read `Values Copied From the Log` in the report before you share the file. `--no-payloads` leaves the fields out. See [Fields](../cli/discover.md#fields).
- `desflow compare` and the report of `desflow discover` have a row for each field, and `--fields` sets how many are shown. See [Compare Two Logs](../cli/compare.md#read-the-distances).
- `desflow discover --tune` tries other settings, keeps those that bring runs closer to the log, and scores the model on cases that it has not seen. See [Tune and Score the Model](../build-a-model/build-from-your-data/discover-a-model.md#tune-the-settings).
- `desflow payload` writes a blueprint from sample records, a JSON Schema or an Avro schema, with no log. See [Records from Sample or Schema](../generate-and-send-data/fields-and-values/records-from-sample-or-schema.md).
- A run with no sink ends half a second of real time sooner.

### Upgrading

- A model from `desflow discover` now has the fields of the log. For the blueprint of 1.9.0, add `--no-payloads`.
- A blueprint that `desflow discover` writes can now invent names and texts. Then it needs the `fake` extra to run: `pip install "desflow[fake]>=1.10"`.
- `desflow compare` needs the `fit` extra when the logs have other columns: `pip install "desflow[fit]>=1.10"`. With `--fields none` it does not.
- The JSON of `desflow compare --json`, which is experimental, has rows for fields, with the new keys `activity`, `field` and `follows`.

## Version 1.9.0

1.9.0 writes a model from the event log of a real process, and compares a run with that log. A blueprint or program that runs under 1.8.0 runs under 1.9.0 and gives the same records for the same seed.

- `desflow discover` reads an event log in CSV, Parquet, JSON Lines or XES and writes a blueprint with the tasks and their order, the service times, the arrivals, the resources and the opening hours, and a report of what it measured. It needs the `fit` extra, `pip install "desflow[fit]>=1.9"`. See [Discover a Model](../build-a-model/build-from-your-data/discover-a-model.md).
- `desflow discover --blueprint` keeps the tasks of a blueprint you wrote and measures only its numbers. See [Measure a Model You Wrote](../build-a-model/build-from-your-data/discover-a-model.md#measure-a-model-you-wrote).
- `desflow compare` measures how far one event log is from another in the order of activities, the arrivals, the cycle times and the use of resources. See [Compare Two Logs](../cli/compare.md#read-the-distances).
- A new guide goes from the log of a repair desk to a model and a question about its staff. See [Discover a Model](../build-a-model/build-from-your-data/discover-a-model.md).
- `desflow explain` gives the rates of a task that waits for all of its child flows, and of the tasks after it. For a model whose only changes are scenario steps that set an arrival, a service or a capacity to a constant, or turn an arrival on or off, it gives the work and the units of each resource between the steps, and the load over the run. See [Read a Model with Opening Hours](../cli/explain.md#read-a-model-with-opening-hours).
- `desflow explain --verify` compares a run with a drain over the time to `until`. With a warm-up and a long drain it compares only the waits. `explain` gives no wait after a resource when one of the flows that share it is not Poisson. See [Rules of the Comparison](../cli/explain.md#rules-of-the-comparison).
- `Explanation` has the new fields `intervals` and `run_loads`, `Node` has `joins`, and `RunResult` has `ended_at`, the clock at the end of the run after a drain. See [Python API](../reference/api/explain.md#explain-functions).

## Version 1.8.0

Released on 26 December 2026.

1.8.0 tests what works on the data of a model: a pipeline with records that arrive late, twice, damaged or not at all, and an AI agent that looks for a hidden fault on the server. The server also keeps the passwords that models need. A blueprint or program that runs under 1.7.0 runs under 1.8.0 and gives the same records for the same seed.

- A sink with `faults` drops, repeats, delays, empties or changes a share of its records, or gives them a wrong time, while the other sinks receive them as they were sent. A scenario step changes the rates during a run, and each change writes a label. See [Delivery Faults](../test-your-systems/all-delivery-faults.md).
- With the `mcp` extra, the server tests an AI agent: it plants a fault that the `evaluation` block of a blueprint describes, lets the simulation stand still between the agent's calls, and scores the answer. See [AI Agent Tests](../test-your-systems/test-an-ai-agent.md), and [`examples/openenv`](https://github.com/jaehyeon-kim/desflow/tree/main/examples/openenv) for an OpenEnv environment.
- With the `mcp` extra, `desflow serve` has MCP tools at `/mcp`, with which an agent finds simulations, starts and stops runs, reads them and changes their parameters. The `pattern` block of a blueprint says which parameters it may change, and by how much. See [AI Agent Control](../server/ai-agents.md).
- The server keeps secrets, such as the password of a database, encrypted in its own database or in a store that you write. It gives each one to the simulations it names only, and shows `***` in place of its value in the log. See [Secrets and Passwords](../server/secrets.md).

### Upgrading

- `desflow serve` brings its database up to date at the first start, and 1.7.0 does not open it after that. If you may want to go back, copy the database and the server's folder first: [Upgrade](../server/backup-upgrade-monitoring.md#upgrade) has the steps.
- Update the workers together with the server.

## Version 1.7.0

Released on 26 December 2026.

1.7.0 connects a running model to the systems around it. Messages start its entities, another program makes its decisions, its records go to any HTTP address, and Grafana shows the server and its runs. A blueprint or program that runs under 1.6.0 runs under 1.7.0 and gives the same records for the same seed.

- An arrival with a `stream` starts an entity from each message of a Kafka topic or a Redis channel, with rules for late and repeated messages, and `add_arrival_stream` and `env.stream()` do the same in Python. See [Start an Entity from Each Message](../run-live/receive-messages.md#messages-that-start-orders).
- A `replay` reads a file on object storage or a PostgreSQL query, keeps a `fraction` of the rows, and starts again or goes on with a distribution or a stream after the last one. See [Replay Recorded Arrivals](../build-a-model/when-things-happen/replay-recorded-arrivals.md).
- A task with `decide` asks a Python function or a program over Kafka what to do with an entity, and a later run repeats the decisions from the records of an earlier one. See [External Decisions](../build-a-model/custom-logic-in-code/external-decisions.md).
- A change with a `key` replaces one entry of a variable that holds a mapping, from a scenario step, a Kafka or Redis message, or `registry.update`. See [Change One Entry of a Mapping](../run-live/change-values-live.md#change-one-entry-of-a-mapping).
- Expressions call `prod` and `sumprod`. See [Names an Expression Reads](../build-a-model/ways-to-write-it/expressions.md#names).
- `HttpEgress`, from the `http` extra, sends the records to a web address, and tries again when the server is busy or down. See [HTTP](../generate-and-send-data/write-records-out/http-and-opentelemetry.md#http).
- `OtlpEgress`, from the `otel` extra, sends a trace of each entity and a metric of each statistic to an OpenTelemetry receiver. See [OpenTelemetry](../generate-and-send-data/write-records-out/http-and-opentelemetry.md#opentelemetry).
- The server and its workers send their metrics to an OpenTelemetry receiver, with a Grafana dashboard and an alert rule for a failed run. See [Metrics in Grafana](../server/backup-upgrade-monitoring.md#metrics-in-grafana).

### Upgrading

- `desflow serve` brings its database up to date at the first start, and 1.6.0 does not open it after that. If you may want to go back, copy the database and the server's folder first: [Upgrade](../server/backup-upgrade-monitoring.md#upgrade) has the steps.
- A Kafka or Redis message with a `key` now changes one entry of the variable when that variable holds a mapping. Before, `key` was ignored and the message replaced the whole mapping. Leave `key` out of a message that replaces it.

## Version 1.6.0

Released on 26 December 2026.

1.6.0 gives the simulation server a Docker image, PostgreSQL and workers on other machines, new pages in the browser, and helps you write formulas that others can read. A blueprint or program that runs under 1.5.0 runs under 1.6.0 and gives the same records for the same seed.

- The image `ghcr.io/jaehyeon-kim/desflow:1.6.0` runs the server on linux/amd64 and linux/arm64, with its data in a volume. See [Docker](../server/docker.md).
- The server keeps its state in PostgreSQL when `DESFLOW_DATABASE_URL` names a PostgreSQL database. See [State in PostgreSQL](../server/team-access-and-workers.md#state-in-postgresql).
- `desflow worker` runs simulations for the server on the same machine or others, with `DESFLOW_EXECUTOR=postgres` on the server, and the runs go on while the server is started again. See [Access and Workers](../server/team-access-and-workers.md).
- The pages of the server have a new look with light and dark colours, a first page that says what needs attention, a graph that answers to the pointer and shows the values of a run, charts that mark each change, and numbers for versions and runs. See [Browser UI](../server/browser-ui.md).
- `GET /api/v1/runs/{run_id}/graph` gives a run's present values for each part of its model. See [Server REST API](../server/api.md).
- The generator `wave` makes a value that rises and falls with the clock, such as a demand that follows the time of day. See [wave](../generators/time/wave.md).
- `sample` takes `clip: [low, high]`, which keeps a draw inside a range. See [sample](../generators/random-numbers/sample.md).
- `desflow check` refuses an expression with a part that always fails, such as text added to a number, and warns about one with more than 5 operations. See [Check the File Before a Run](../build-a-model/best-practices.md#check-the-file-before-a-run).
- A new page says how to write a model that others can read, repeat and test. See [Best Practices](../build-a-model/best-practices.md).

### Upgrading

- `desflow serve` brings its database up to date at the first start, and 1.5.0 does not open it after that. If you may want to go back, stop the server and copy its folder first: `~/.desflow`, or the one `DESFLOW_WORK_DIR` names. Copy the database too when `DESFLOW_DATABASE_URL` puts it somewhere else. [Upgrade](../server/backup-upgrade-monitoring.md#upgrade) has the steps.
- `desflow check` can refuse a blueprint that it accepted before, when a part of one of its expressions always fails, even a part that a condition skips. `desflow run` still starts such a blueprint.

## Version 1.5.0

Released on 25 December 2026.

1.5.0 adds the simulation server, which runs simulations from a browser, a REST API and cron schedules. A blueprint or program that runs under 1.4.0 runs under 1.5.0 and gives the same records for the same seed.

- `desflow serve`, from the `server` extra (`pip install "desflow[server]>=1.5"`), runs simulations that you upload, each run in a process of its own, with its data in SQLite and a folder, so it needs no other service. See [Server](../server/index.md).
- A simulation is a folder with a `main.yaml` or a `main.py`, uploaded or copied into the server's folder. Every change makes a new version, and each run keeps the version it ran. See [Simulations and Versions](../server/simulations-and-versions.md).
- A run starts with its own parameter values, end, pace and seed. Its parameters change while it runs, and its log, telemetry and changes stay after it. See [Runs](../server/runs.md).
- A schedule starts runs at the times of a cron expression in a time zone, with a rule for a run that is still active and one for the times missed while the server was off. See [Schedules](../server/schedules.md).
- The pages in the browser start, follow, change and stop runs, draw a simulation's graph and edit schedules, and the REST API under `/api/v1` gives everything they show. See [Browser UI](../server/browser-ui.md) and [Server REST API](../server/api.md).
- The server sends a notice to a URL when a run fails or is lost, and asks for a login unless you turn it off. See [Failure Notification](../server/backup-upgrade-monitoring.md#failure-notification).
- `desflow clean` deletes the server's runs that ended before a given age. See [desflow clean](../cli/clean.md).
- `SimulationContext.from_yaml()`, `load_context()` and `desflow.blueprint.build()` take `now`, the moment that `now` and relative times such as `-1d` in a blueprint count from. See [Python API](../reference/api/index.md).
- The docs site keeps the newest 6 minor versions, and a link to an older one opens the same page of the latest docs. See [Older Docs](compatibility.md#older-docs).

## Version 1.4.0

Released on 20 December 2026.

1.4.0 lets a program that runs a model in segments wait until its sinks have written each segment. A blueprint or program that runs under 1.3.0 runs under 1.4.0 and gives the same records for the same seed.

- `SimulationContext.flush()` waits until each sink has written the records a run has routed to it so far, so another process or a reader sees a whole segment before the run goes on, and `flush_egress()` does the same on a low-level environment. See [Run in Segments](../build-a-model/time-and-run-control/drive-a-run-from-python.md#run-in-segments).

## Version 1.3.0

Released on 4 December 2026.

1.3.0 adds shorter YAML forms for arrivals, distributions, templates, expressions and scenarios. A blueprint that loads under 1.2.0 loads under 1.3.0 and gives the same records for the same seed.

- An expression reads the constants `pi` and `e`, and `clamp(x, low, high)` keeps a value inside a range. A var or `names` entry called `pi`, `e` or `clamp` still works, and one called `pi` or `e` hides the constant in the expressions that read it. See [Names an Expression Reads](../build-a-model/ways-to-write-it/expressions.md#names).
- An `exponential` takes `mean`, the average gap as seconds or a duration such as `6 min`, in place of `rate`, in an arrival, a service and a `sample` generator, and `desflow dist exponential --mean` gives the rate. See [Arrivals and Services](../build-a-model/when-things-happen/arrivals-and-services.md#choose-a-distribution).
- A `format` template reads an attribute of the entity as `{attr.<name>}`, such as `"Flying to {attr.city}"`, with no var to copy it. See [Generated Values](../build-a-model/ways-to-write-it/yaml-blueprints.md#generated-values).
- A scenario step turns an arrival on or off at its time with `activate` or `deactivate`, as a task does, with no extra arrival and task, and `add_step` takes the same two arguments. See [Write a Scenario](../build-a-model/when-things-happen/scenarios-and-incidents.md#write-a-scenario).
- An arrival's `keys` takes a mapping of each key to its own attributes, merged over the arrival's `attributes`, so entities that differ only in their values are one arrival. See [Start Entities](../build-a-model/when-things-happen/start-entities.md).
- `unique: true` works on a payload value built only from vars, such as a `format` or an `expr`, by drawing the task's vars again and making the whole payload again on a repeat. See [Generated Values](../build-a-model/ways-to-write-it/yaml-blueprints.md#generated-values).
- `ValueRuntime.has_unique()` and `ValueRuntime.unique_tries()` are new public methods, which a task's finish step calls to make a payload whose `unique` value reads vars. See [Generated Values](../reference/api/values.md#generated-values).

## Version 1.2.0

Released on 2 December 2026.

1.2.0 lets a Python program keep a run's records in memory, and a blueprint set how much desflow logs.

- `InMemoryEgress`, from the `parquet` extra, keeps a run's records in the Python program that runs the model and returns each of events, telemetry, the step and segment readings, labels and trace as a `pyarrow` table after the run. A blueprint cannot name it: load the blueprint with `SimulationContext.from_yaml()`, then add the sink with `add_egress()`. See [Keep Records in Memory](../generate-and-send-data/write-records-out/keep-records-in-memory.md).
- `simulation.log_level` sets how much desflow logs: `debug`, `info`, `warning` or `error`, or a placeholder. It applies to `desflow run`, its previews and `SimulationContext.from_yaml()`, and `desflow run --log-level` overrides it for one run. The other commands still log at WARNING. See [Log Level](../build-a-model/ways-to-write-it/yaml-blueprints.md#log-level).

## Version 1.1.0

Released on 20 November 2026.

1.1.0 makes desflow easier to run from an orchestrator or an AI assistant.

- `desflow run FILE --summary PATH` writes the result of a single run or of `--replications` to one JSON file, and refuses a path that names the blueprint. See [Write the Result to a File](../run-a-study/repeat-the-run/number-of-runs-and-warm-up.md#write-the-result-to-a-file).
- `desflow mcp`, from the `mcp` extra (`pip install "desflow[mcp]>=1.1"`), serves desflow's commands as MCP tools to an assistant on the same machine, and its `run` tool refuses `level`, `workers` and `measures` without `replications`, and a single run with no end time. See [MCP Server](../ai/mcp-server.md).
- The desflow plugin installs the skill and the MCP server in Claude Code, Codex and Antigravity; delete a skill copied into `~/.claude/skills/desflow/` for 1.0 first, because Claude Code loads that copy, not the plugin's. See [Plugin for AI Assistants](../ai/plugin.md).
- The Integrations section runs a model from Airflow, Dagster, Prefect and Kestra. See [Integrations](../integrations/index.md).
- `desflow run` stopped with SIGTERM flushes its sinks and exits 0, as it does on Ctrl+C, where 1.0 ended at once and could lose the records a sink had not written.

### Upgrading

- A single run with `--summary` raises a statistics level below `typical` (no `stats`, `none` or `basic`) to `typical`, so a model with sinks also sends them the statistics telemetry; leave out `--summary` to keep the blueprint's level.
- `desflow run --replications` stopped with Ctrl+C now logs "Simulation stopped by user." and exits 0, as a single run does, where 1.0 exited 130 with no message.

## Version 1.0.0

Released on 15 November 2026.

desflow 1.0 is the first stable release. From 1.0, the YAML blueprint format, the `desflow` command, the public Python API and the record format stay compatible across 1.x, as the [Compatibility Policy](compatibility.md) sets out. 1.0 also follows SimPy's rules for time, ties and failures, so results and some YAML forms change from 0.28.0, and [Upgrading to 1.0](upgrading-to-1.0.md) lists each change.

- A blueprint needs no Python for any of the known cases that the tests run in YAML, the Builder API and the low-level API, and SimPy's seven examples are written in desflow in [SimPy Examples](../examples/simpy-examples/index.md). [SimPy Compatibility](../reference/simpy/simpy-compatibility.md) shows each SimPy construct in the three forms, with its status.
- `run.segments`, `run.steps` and `run.sync` stop a run at several points, publish a reading after each model event and re-anchor the wall clock, as stepping a SimPy environment does. See [Run in Segments](../build-a-model/time-and-run-control/drive-a-run-from-python.md#run-in-segments).
- Generators, a mapping with a `gen` key, make each value of a record: random numbers, choices, Faker text, identifiers, times, sums, conditions and the model's state, and a task draws named values with `vars`, `vars_once`, `on_start` and `finish_vars`. See [Generators](../generators/index.md) and [Generated Values](../build-a-model/ways-to-write-it/yaml-blueprints.md#generated-values).
- `lookup`, `previous`, `upstream` and `aggregate` read the records that tasks published earlier, with `history` setting how many a task keeps. See [Read Earlier Records](../generate-and-send-data/fields-and-values/values-and-records.md#use-a-value-from-an-earlier-record) and [Link Orders to Customers](../generate-and-send-data/related-records/link-orders-to-customers.md).
- An expression takes `**`, functions such as `abs`, `round`, `sqrt` and `log`, lists, mappings, comprehensions, `arg.`, `cause.` and `upstream.` names, and the state calls `held`, `waiting`, `putting`, `getting`, `peek()` and `running`. See [Names an Expression Reads](../build-a-model/ways-to-write-it/expressions.md#names).
- `poisson` and `geometric` join the distribution families. See [Distributions](../build-a-model/when-things-happen/arrivals-and-services.md#choose-a-distribution).
- An arrival takes `gap`, `first_at`, `max_events`, `count`, `keys`, `group`, `active`, `off_mode` and `initial`, and a task takes `service_time`, `key`, `payload: null`, `activate` and `deactivate`, so a source starts entities by a count, a key list or a computed gap. See [Start Entities](../build-a-model/when-things-happen/start-entities.md).
- `seize` and `release` hold a unit across tasks, `open`, `cancel` and `{handle}` name a request or an event and cancel it, `whole_flow` waits for a flow, and a `queue` or `preempt` rule, `get_queue` and `put_queue` rank a line by an expression. `queue_limit` is a registry path. See [Hold a Unit Between Steps](../build-a-model/resources-and-queues/hold-several-resources.md#hold-a-unit-between-steps), [Name an Event and Cancel It](../build-a-model/waiting-and-signals/advanced-waiting.md#name-an-event-and-cancel-it) and [Rank the Queue by an Expression](../build-a-model/resources-and-queues/priority-and-urgent-orders.md#rank-the-queue-by-an-expression).
- `suspend` and `resume` park a task until another resumes it, `on_interrupt_run` runs a task when one is interrupted, `on_renege`, `on_balk` and `on_fail` alone send a flow on after it leaves the line or fails, and `upstream.status` and `upstream.reason` say why. See [Park a Task Until Another Resumes It](../build-a-model/waiting-and-signals/advanced-waiting.md#park-a-task-until-another-resumes-it) and [Reneging](../build-a-model/resources-and-queues/leave-or-skip-a-queue.md).
- `breakdown.clock: busy` counts the time to a failure only while a resource works. See [Count Only the Time the Station Works](../build-a-model/resources-and-queues/model-breakdowns.md#count-only-the-time-the-station-works).
- `batch` serves entities together. Tasks with one `batch.name` share a batch, and under `resume` and `restart` an interrupted member of an open batch leaves it and joins again at the back. See [Serve in Batches](../build-a-model/tasks-and-routes/serve-in-batches.md).
- `stats.on_change` publishes the readings of a resource after each request and release, `stats.trace` with a `when: trace` sink publishes each model event, and `telemetry.readings` publishes readings of your own with no Python. See [Publish at Each Change](../run-a-study/measure-one-run/built-in-statistics.md#publish-at-each-change), [Trace the Events](../run-a-study/measure-one-run/built-in-statistics.md#trace-the-events) and [Custom Readings](../run-a-study/measure-one-run/built-in-statistics.md#custom-readings).
- `family: true` with `members` makes a family of resources, stores, containers or signals, and `{of, key}`, `{of, lowest}`, `wait: {each}`, `open` with `each` and `{handle, index}` pick and wait for its members. See [Make a Family of Resources](../build-a-model/resources-and-queues/units-and-queues.md#several-resources-of-one-kind) and [Pick a Member of a Family](../build-a-model/waiting-and-signals/advanced-waiting.md#pick-a-member-of-a-family).
- `fire.fail`, `fire.defused`, `signals.<name>.defused`, a computed `fail_reason`, `fire.priority`, `listen` and `when` on an `on:` entry fail, defuse and order events, and run actions on another task's event. See [Actions When an Event Happens](../build-a-model/waiting-and-signals/actions-on-events.md#actions-at-the-end-of-a-task) and [Failures and Errors](../build-a-model/tasks-and-routes/failures-and-errors.md).
- `desflow check` builds blueprints and Builder files without running them, warns about a run with no end, and refuses a test with no seed in a file with none. `desflow test` runs the `tests` of a blueprint, and `--fix` writes the new values. `--var NAME=VALUE` fills `${NAME}`, and `desflow run --watch`, with the `watch` extra, runs a file again after each change. `desflow run --sample` takes a Builder file. See [desflow check](../cli/check.md), [desflow test](../cli/test.md) and [Write Tests in the Blueprint](../run-a-study/check-the-model/test-a-model.md#write-tests-in-the-blueprint).
- `envelope: false` writes each record's value alone, `topic_policy`, `topics` and `table_policy` create topics, tables and namespaces, `serializer` names a schema serializer in YAML, and `ssl` and `sasl_oauth_token_provider` connect to a secured Kafka. `__topic__`, `__table__` and `__path__` in a payload choose the destination, and a Kafka sink with `envelope: false` sends a null value as a tombstone. See [Omit the Envelope](../generate-and-send-data/write-records-out/choose-a-sink.md#omit-the-envelope) and [Reserved Payload Keys](../generate-and-send-data/write-records-out/record-format.md#reserved-payload-keys).
- A status record carries `sim_id` and `service` beside `path_id`, the two names `path_id` joins, so a reader no longer splits `path_id`. See [Record Format](../generate-and-send-data/write-records-out/record-format.md).
- The Builder and the low-level API have a form of every new key, and the Builder's `add_service`, `add_arrival`, `add_breakdown` and the `interval` of `with_stats` read a duration such as `"4 min"`. See [Arguments for the Keys of a Blueprint](../reference/python-rules.md#builder-arguments-by-call) and [Low-level Forms of the Keys](../reference/python-rules.md#low-level-forms-of-the-keys).
- `ParquetStorageEgress`, `JsonlStorageEgress` and `IcebergStorageEgress` refuse to be built without their extra, with an `ImportError` that names it, and a `ConsoleEgress` in the `log` format warns when logging at INFO is off, because it would print nothing.
- 1.x keeps every YAML key and its type, every record field with its type and position, every extra, every registry path form, every reserved `__name__` payload key and the `desflow` command line, and tests fail on a removal. The import paths 1.x keeps are `desflow`, `desflow.values`, `desflow.blueprint`, `desflow.analysis`, `desflow.explain`, `desflow.models`, `desflow.resources` and the connector modules. `Preview`, `Candidate`, `render_terminal`, `QueueFull` and the new `check_model` are exported from them. See [Python API](../reference/api/index.md).
- 1.0 removes the names that earlier releases deprecated: the `dynamic_des` import name, the `ddes` command and `**registry_kwargs` of `ConfluentAvroSerializer` and `ConfluentAvroDeserializer`, and the modules `desflow.core.distributions`, `desflow.core.context`, `desflow.core.signals` and the other `desflow.core` modules that declare and run a model. Import their names from `desflow`, except `DISTRIBUTIONS`, which is in `desflow.models.distributions`.
- 1.0 refuses what 0.28.0 accepted and then ran wrong or failed in the middle of a run: a `priority` of NaN; a breakdown whose `time_to_failure` and `repair` always give 0; a number as `logical_start_time` or `go_live_at`; an `on:` action whose `path` is not a registry path, when the model loads; a signal named twice; a `drain` that is not `True`, `False`, `None` or a mapping with `limit`; a `sim_id` that is not text or is empty; `desflow run` with `--measure`, `--level` or `--workers` and no `--replications`; an experiment `seed` that is negative or a boolean, an `experiment` name that is not one folder name, and a check with `min` above `max`; Low-level `setup_egress` settings that `add_egress` refuses; a replay CSV whose rows differ in length from its header; a fraction or an out-of-range number in an Avro `int` or `long` field; a `queue_limit` of a Low-level resource that is not a whole number; and a `poll` or `poll_interval` that is not above 0. [Upgrading to 1.0](upgrading-to-1.0.md) gives each with what to change.
- Fixes:
    - A scenario step at or after `until` no longer applies while a drain runs. The `utilization` of a resource at capacity 0 with units held reads 100, not 0. `fail()` on a resource that is already down keeps the first start of the outage, so `downtime` counts all of it. A Builder `fail` function that raises, and a `fail` or `priority` expression that cannot be evaluated, fail the task, and the run goes on under `continue`.
    - A second `run()` of one context started from the values the first run changed. An interrupt with `on_interrupt: resume` that came at the instant a task's patience ran out stopped the run with `ValueError: Negative delay`. An interrupt `where` that reads `wait.<branch>` stopped the run for an instance whose wait had not ended, and now reads the branch as not done. A scenario step's interrupt `where` may read the `wait` of the task it interrupts.
    - A Kafka, Redis or PostgreSQL sink lost its last batch when a run ended quickly. The Kafka sink lost the rest of a batch when the schema registry or the encoder refused one record, and logged a lost connection. It now skips that record, keeps the batch for a retry when the registry does not answer or limits its calls (an HTTP 408 or 429, or the Glue error `ThrottlingException`), stops with the registry's error when the registry refuses its credentials or access, and calls the registry in a worker thread, so a slow registry no longer holds the other sinks. The Kafka source deserializes in a worker thread too.
    - `PostgresEgress` left a payload field in mixed case, such as `OrderId`, out of the row, and refused a batch whose fields spelled an `upsert_keys` column in another case. `upsert_keys` takes one column name as text, where 0.28.0 split it into letters. An Iceberg table with `upsert_keys` that gets a batch with a new column refuses it with one clear error. `RedisEgress` removes every reserved key from a stream entry.
    - `RedisIngress`, `PostgresIngress` and `PostgresEgress` ended their task for the rest of the run when their service was down. They now retry with a wait that grows while the service is down. A PostgreSQL connector still ends its task with the server's error when the server refuses a setting, such as a wrong password or a `table_name` it cannot read. `RedisIngress` refuses a URL with an unknown scheme at once. `KafkaAdminConnector` passes over a message with no `value` or with a list as its key, where it raised `KeyError` or `TypeError`.
    - `PostgresIngress` stopped at start when its `table_name` named a schema the database did not have, such as `dashboard.params` on a new database, and the run went on with no live changes. It now creates the schema first, as `PostgresEgress` does.
    - The JSON Lines and console JSON sinks stopped after one batch they could not write, and the JSON Lines sink lost the whole batch for one record it could not encode. Teardown flushes every sink and stops the egress thread when the last statistics publication raises. A replay CSV with a byte order mark loses no `time` column, and the refusal of a replay file names the YAML file and line of its `replay.path`.
    - An installed connector module that fails to import raises its own error, where `from desflow import RedisEgress` said only that the name was missing. The record schemas describe `timestamp` as the logical time.
    - `desflow explain` missed the tasks started by `on:` and `listen` spawns, task branches and `on_interrupt_next`. It reported a utilisation and OK for a model whose `on:` entry changes an arrival or a service, and now gives no estimate and says so. It prints a name such as `[bold]packers` as written. A count of 0 was read as missing by `replicate`, experiments and `explain --verify`.
    - `desflow fit` fits `constant` to equal values such as 0.1, and writes `empirical` settings with the digits they need to load. An experiment counts a measure named twice once, and its observed CSV reads a horizon such as `6e2` or `10 MIN` and a byte order mark.
    - A loop of tasks that take no time stops the run after 10,000 instances at one instant, with an error that names the tasks, where it never returned. A live update with a whole number too large for a float is refused and logged, where it stopped the run. `teardown` waits up to 5 seconds for the ingress thread, so an ingress connector no longer runs on after a short run. A refused Builder `start()` keeps the open run, and a refused `add_resource`, `add_store`, `add_container`, `add_signal` or task leaves no name behind.
    - The Kafka sink skips a record Kafka refuses, such as one too large, and sends the rest of the batch. The Kafka source keeps a message while the schema registry fails and decodes it again. A Glue schema version that stays pending holds the sink once per batch. `PostgresIngress` marks the rows before it sends their changes, so a failed marking sends nothing and the next poll reads the rows again, and a marking that the server committed but whose reply was lost sends its changes once. It reads ids above 2^31. `RedisEgress` ignores a `__stream__` that is not text, with a warning, and keeps the batch.
    - A recursive YAML alias is refused at its line, and a name that YAML reads as another type, such as `on` or `1`, is reported as written. `desflow explain` reports an error in a Builder file as one line with the file and line. `desflow dist` prints the digits its YAML and Python lines need.
    - A mapping key that fails to load, such as an unset `${VAR}`, is reported with its own error, not as a recursive node. A name that is both a store and a container is reported as the first such store in the file, in every run.
    - A scenario step at time 0 applies before an arrival draws its first gap, whatever the order the model declares them in, as `add_scenario` documents.
    - A drain with no limit ends, with a warning, when no entity in the model can move, where it ran for ever with `stats` on and raised SimPy's `RuntimeError` otherwise.
    - A `condition`, a `when` predicate or a store `filter` that cannot be evaluated fails the task that waits, and under `on_unhandled_failure: continue` the run goes on and the waiter goes to its `on_fail`, where the task that changed the state failed and the run stopped.
    - A second `run()` of one context starts a store from its declared items, and replays rows given to `add_arrival_replay` as an iterator.
    - A dropped arrival does not give back a key number that another entity of the same name took, so no two entities share a key.
    - `step()` after `close()` raises `RuntimeError`.
    - A run no longer waits for ever to end when an Iceberg catalog or a schema registry accepts a connection and never answers. `FileIngress` applies a second save that keeps the file's modification time. `desflow run --stdout` into a reader that closes the pipe, such as `head`, no longer waits 30 seconds and logs an error at teardown. The run still continues until its own end.
    - The Kafka sink now sends the rest of a batch after a broker error, where it dropped the records after the failing one. A record that was on its way at the error can be delivered twice.
    - The Kafka sink waits for the broker to confirm every record of a batch before it takes the next batch, so a record the broker refuses after the send is skipped like any other refused record.
    - A Redis or PostgreSQL sink whose service cannot be reached while the run ends drops its queued batches at once and logs one warning that counts them, where teardown waited a second for each batch. The records lost are the same. A batch that the service refuses on its own does not drop the others. A Kafka sink cancelled while it holds unconfirmed records logs how many it drops.
    - A Builder `on:` action with a constant value that its path refuses is refused when `start()` builds the run, where it logged an error at each firing and did nothing.
    - Builder `add_step` and `add_scenario` refuse a `record` that is not a mapping, a `path` that is not text and an interrupt `task` that is not text when it is added, where a text `record` published a label record.
    - `replicate(measures=[])` raises `ValueError` before any run, where it ran every replication and measured nothing.
    - A replay time that is `true` or `false` is refused, or skipped with `skip`, where it was read as 1 or 0 seconds.
    - The warning of `PostgresEgress` for a table that no sink writes counts only the running sinks, waits until each of them has read its schema from the database, so a table in another schema is not reported while its sink starts, and now reads "no running PostgresEgress writes".
    - A store `get` whose `filter` cannot be evaluated takes no later item, and a `get` with `wait: false` sends that failure to its task, where the run could stop with an error.
    - A restock or a new capacity written to a container, and a new capacity written to a store, now applies to a put or get at the same instant, where the put or get used the old value and a restock could be lost. `teardown` waits for a sink to run its close code, a provider reused after `envelope=False` writes whole records again, and simulations in two threads no longer share an expression's item count. A `Decimal` priority works for a resource, a `QueueFull` request no longer fixes the kind of priority, a NaN `rank` or store priority is refused, a `truncated_normal` too far into its tail is refused at load, a set a `call` returns is written sorted.
    - `replicate` refuses a warm-up at or after `until`, where every value covered the whole run, and `run_experiment` accepts a factory that is a `functools.partial` or a callable object. With `workers` above 1, a failed replication is reported at once, the replications not yet started are cancelled and the workers that are running end, so the command ends at once. `desflow examples get` reports a time-out as an error, an observed CSV with a missing column or no rows is refused, and `desflow explain` prints every node of a deep graph.
- The YAML files of the examples and the docs are written in one layout, and `desflow fit` writes its settings file in the same layout: the comment wrapped at 88 characters, a blank line between keys and long lists wrapped.
- The docs are rewritten for 1.0. The Gallery holds the end-to-end examples, How-To has a Generate Data group and guides for Records and Kafka, Storage and Tables, and Analysis and Tools, a new guide tests a pipeline against planted faults, and the Agent Skill section covers the desflow skill for AI assistants. The skill checks a model against its request, teaches how to test a model and port a SimPy program, and bundles `scripts/check_model.py`, which compares the records of the three forms. The docs of a version other than the latest show a banner that links to the latest.

### Upgrading

- 1.0 changes results and some YAML forms. [Upgrading to 1.0](upgrading-to-1.0.md) lists each change with the old behaviour, the new behaviour and what to change. The changes most models meet are the defaults of `strict` and `on_unhandled_failure`, signals that fire once, the end of a run with no `until`, an unrounded `sim_ts`, numbers that keep their written type, and tasks that go on in the same step as SimPy's process, which changes the order of records at one instant.
- The log messages of a model's declaration, checks and signals come from the loggers `desflow.builder.context` and `desflow.builder.signals`, which were `desflow.core.context` and `desflow.core.signals`. A level or a handler set on `desflow.core` no longer applies to them: set it on `desflow.builder` as well, or on `desflow`, which covers both.
- 1.0 also refuses, at load or in `desflow check`: a `truncated_normal` too far into its tail; a queue or store whose priorities mix numbers and lists; a `level.<name>` or `registry[...]` that names nothing; an `!include` key that the included file already has; a `${NAME:-default}` whose default holds `${`; an empty task or arrival name; an experiment whose model's warm-up is at or after `until`; and a `compare` of a run with itself. Each error says what to change.
- 1.0 also refuses, when the call or command runs: `step()` after `close()`; a Builder `on:` action whose constant value its path refuses, and an `add_step` or `add_scenario` with a `record` that is not a mapping, a `path` that is not text or an interrupt `task` that is not text; `replicate` with a warm-up at or after `until` or with `measures=[]`, and an observed CSV with no rows, a missing or extra cell, or an empty, text or NaN value; a replay time that is `true` or `false`; a NaN store priority or `rank`; a Low-level container with a starting level that is NaN, infinite, negative or a bool, and a Low-level environment with a `factor` or `initial_time` the Builder refuses; a breakdown variance that overflows, a `lognormal` whose mean and std squared pass the largest float, whose mean squared rounds to 0, or whose std to mean ratio passes the largest float, `integer` bounds outside the 64-bit range and `weighted` weights that add up past the largest float; and a schema registry client with a bad `timeout` or a URL scheme other than http or https. 0.28.0 ran these wrong or failed later.
- A Kafka sink that meets a broker error sends the unconfirmed rest of the batch again, so a consumer can read a record twice, where 0.28.0 dropped the records after the failing one. Make the consumer tolerate a repeated record.
- Seeded runs draw other numbers than before, because each random sequence is keyed by a SHA-256 hash of its whole path, so two paths no longer share a sequence. Run a model again for figures kept from an earlier release.
- A `Decimal` NaN or infinity in a record is written as `null`, not as the text "NaN". `interrupt()` with a name that is no task raises `ValueError`, where it returned 0. `desflow report` exits 2 for an experiment folder whose `checks.csv` or `comparisons.csv` is missing or cut off. In `desflow explain --json`, the node of an `add_process` function is `process:<n>.<name>`, where it was `opaque:process.<n>.<name>`.
- A setting that no retry fixes ends the connector's task at once with its error: a keyword redis-py does not take in `RedisEgress`, a PostgreSQL role that may not update the table of `PostgresIngress`, and a catalog setting PyIceberg refuses in `IcebergStorageEgress`, which now builds its catalog when the run starts.
- desflow requires typer below 0.30, because a typer minor release can change the command line. A project that needs typer 0.30 or later waits for the desflow release that allows it.

## Version 0.28.0

Released on 31 October 2026.

- `SimulationRegistry.change` sets a value and returns a `ParamChange` that says what was stored, or raises `ParamRejected` when the registry refuses it. See [Refused Changes](../run-live/change-values-live.md#refused-changes).
- `on_change`, on the registry and on `SimulationContext`, is a list of callbacks that receive a `ParamChange` for every accepted change, with its source: an ingress connector and its class, a scenario step, or the overrides of `start()`. See [Change Records](../run-live/change-values-live.md#change-records).
- `update`, `set_exactly` and `start()` take `source`, `actor` and `reason`, which each `ParamChange` carries.
- `SimulationContext.registry_paths()` returns the paths and starting values of a run without running it. See [Find the Path](../run-live/change-values-live.md#find-the-path).
- `FileIngress`, `type: File` in YAML, changes parameters during a run when you edit a local YAML file, with no service. See [File](../run-live/receive-messages.md#file) and the [File Steering example](../run-live/receive-messages.md#example-file-steering).
- The AI skill and [Draft a Model](../ai/draft-a-model.md) teach how to draft a model from a description of a process.

### Upgrading

- A scenario step whose value the registry refuses, such as an exponential rate of 0, now stops the load of a blueprint with its line, and `start()` of a builder model. `start()` checks the scenario with its overrides, so an override or an experiment design that makes a later step's value invalid also stops the start. A run stops with `ParamRejected` at a step's time when an ingress message, an `on:` action or a process has made the step's value invalid, and a low-level `run_scenario` raises it for any refused value. Before 0.28.0 the value was logged and ignored, and the run went on. Values sent by ingress connectors and `on:` actions are still logged and ignored. See [Stability and Limits](../run-live/change-values-live.md#allowed-values).

## Version 0.27.0

Released on 30 October 2026.

- `GlueAvroSerializer` and `GlueAvroDeserializer` talk to AWS Glue with desflow's own client and wire format, so the `glue` extra no longer depends on aws-glue-schema-registry. The arguments and the bytes on the topic are the same.
- The `kafka` extra no longer installs kafka-python. `KafkaAdminConnector.create_topics` and the topic creation of `KafkaEgress` use aiokafka.
- JSON Schema and Protobuf are read and written through both schema registries, next to Avro, by `ConfluentJsonSchemaSerializer`, `ConfluentJsonSchemaDeserializer`, `ConfluentProtobufSerializer`, `ConfluentProtobufDeserializer`, `GlueJsonSchemaSerializer`, `GlueJsonSchemaDeserializer`, `GlueProtobufSerializer` and `GlueProtobufDeserializer`. See [JSON Schema](../generate-and-send-data/kafka/json-schema-protobuf-glue.md#describe-the-record-in-json-schema) and [Protobuf](../generate-and-send-data/kafka/json-schema-protobuf-glue.md#describe-the-record-in-protobuf).
- The builder and low-level scripts of the [Kafka, PostgreSQL, Redis and Related Records examples](../examples/index.md) stop at `EXAMPLE_UNTIL` simulation seconds when that variable is set, and run until Ctrl + C when it is not.
- A new How-To group, Storage and Tables, has two pages: [Files, S3 and Cloud Storage](../generate-and-send-data/write-records-out/files-s3-and-cloud-storage.md) writes Parquet and JSON Lines files to S3, Google Cloud Storage or Azure Blob Storage, and [Write to Iceberg Tables](../generate-and-send-data/write-records-out/write-to-iceberg-tables.md) appends to a table through a SQLite, REST, PostgreSQL or Glue catalog. Each has YAML, Builder and Low-level forms.

### Upgrading

- The `glue` extra no longer installs `aws-glue-schema-registry`. Code that imports `aws_schema_registry` itself must add it to its own dependencies.
- Glue schema registration waits up to 30 seconds (10 checks, 3 seconds apart) for a new schema version to become available. aws-glue-schema-registry 1.1.3 waited 3 seconds once and then checked 10 times with no wait between checks.
- Glue registry and framing failures raise desflow's `SchemaRegistryError` and `SerializationError`, importable from `desflow.connectors.egress.kafka` and `desflow.connectors.ingress.kafka`, not `aws_schema_registry.SchemaRegistryException`.
- `GlueAvroDeserializer` compiles a JSON schema version with fastjsonschema, as aws-glue-schema-registry 1.1.3 did, and the `glue` extra needs fastjsonschema 2.22.1 or later, where 1.1.3 accepted any 2.x release from 2.15. A JSON schema version that fastjsonschema cannot compile, or a record that is not JSON, does not match the schema or cannot be checked against it, raises `SerializationError`, where 1.1.3 raised the exception of fastjsonschema, orjson or Python, or its own `ValidationError`.
- The `confluent` extra also installs `jsonschema` and `protobuf`, and the `glue` extra also installs `protobuf`.
- The `kafka` extra no longer installs kafka-python. `KafkaAdminConnector` takes aiokafka's admin settings, so a kafka-python-only setting such as `ssl_cafile` is refused: pass `ssl_context`. A kafka-python token provider is refused too: pass `KafkaAdminConnector` the aiokafka provider that `KafkaEgress` takes, as [AWS MSK (IAM)](../generate-and-send-data/kafka/connect-to-secure-kafka.md#connect-to-aws-msk) shows. Code that imports `kafka` itself installs kafka-python separately. `KafkaAdminConnector.create_topics` raises the `aiokafka.errors` class for a broker error, such as `aiokafka.errors.InvalidReplicationFactorError`, where it raised the `kafka.errors` class: catch `aiokafka.errors.KafkaError` instead.

## Version 0.26.0

Released on 29 October 2026.

- The `confluent` extra no longer installs confluent-kafka. desflow writes and reads the Confluent Schema Registry wire format itself with httpx and fastavro, so the extra no longer depends on a package without Python 3.15 support. The bytes on the topic are the same.
- `ConfluentAvroSerializer` and `ConfluentAvroDeserializer` take named arguments for a secured registry: `auth`, `verify`, `cert`, `timeout`, `headers`, `proxy` and `max_retries`. See [Connect to a Secured Schema Registry](../generate-and-send-data/kafka/connect-to-secure-kafka.md#connect-to-a-secured-schema-registry).
- A Parquet or JSON Lines egress writes to Google Cloud Storage and Azure Blob Storage, from a `filesystem` mapping with `type: gcs` or `type: azure`, in YAML, the builder and the low-level API. See [Parquet and JSON Lines](../generate-and-send-data/write-records-out/files-s3-and-cloud-storage.md).
- An Iceberg egress writes through a SQL catalog on SQLite or PostgreSQL and through a Glue catalog, and the `iceberg` extra installs what they need. See [Iceberg](../generate-and-send-data/write-records-out/write-to-iceberg-tables.md).
- Python 3.15 is supported. On 3.15 the `kafka`, `confluent` and `glue` extras build aiokafka, and the `iceberg` extra builds pyiceberg and zstandard, from source, which needs a C compiler. See [Installation](../get-started/installation.md#install-the-package).
- `GlueAvroSerializer` serializes a record. It failed on every record in every release since 0.7.0.
- The docs are reorganised. Learn holds the tutorial and, after it, the concept pages, each explained from the tutorial's shop. Command Line and SimPy and desflow are sections of their own. The examples are the [Runnable Examples](../examples/index.md) group of How-To, and its overview page holds [Services for the Examples](../get-started/local-services.md), the odctl profiles each example needs, which moved from Installation.
- Model code is shown in YAML, Builder and Low-level tabs on every page except those about one way of writing, such as Builder API. Every How-To script has all three forms, each with a test, except on the two pages about blueprints alone, Call Python from YAML and Set Up Your Editor.
- The Cheat Sheet and YAML Format pages are removed. [YAML Keys](../reference/yaml-keys.md) is the one list of blueprint keys, and both old addresses lead to it.
- Each page's address follows the sidebar, such as `cli/run/` for `desflow run` and `how-to/modelling/breakdowns/` for Model Breakdowns. Every old address, and every old link to a moved section, leads to the new place.

### Upgrading

- `pip install "desflow[confluent]"` no longer installs confluent-kafka. Code that imports `confluent_kafka` itself installs it separately.
- The `confluent` and `glue` extras no longer install dataclasses-avroschema, which desflow's own code does not use. Code that builds its schema with `AvroBaseModel` installs it with `pip install "dataclasses-avroschema[pydantic]"`.
- The confluent-kafka keys passed as `**registry_kwargs`, such as `basic.auth.user.info`, still work with a `FutureWarning` and are removed in 0.30.0. Use `auth=`, `verify=`, `cert=`, `timeout=`, `proxy=`, `headers=` and `max_retries=` instead. OAuth bearer sources other than `STATIC_TOKEN` are refused: pass the token in `headers=`. `retries.wait.ms`, `retries.max.wait.ms` and `url` are refused: set `max_retries=` and pass the URL as `registry_url`. `cache.capacity` and `cache.latest.ttl.sec` are ignored.
- Registry and framing errors are `SchemaRegistryError` and `SerializationError`, importable from `desflow.connectors.egress.kafka` or `desflow.connectors.ingress.kafka`, not confluent-kafka's classes.
- The subject is always `<topic>-value`. confluent-kafka 2.14.0 and later first asked the registry for a topic association, so on a registry with associations defined it could use another subject.
- The deserializer looks up a writer schema by its id alone. confluent-kafka 2.11.0 and later also sent the subject, which makes the registry search every schema context, so a schema registered only in a context other than the default one is no longer found.
- A writer schema with enabled Data Contract read rules (domain or encoding) is refused, including a rule with `onFailure: NONE`, which confluent-kafka skipped.
- A connection error to the registry is retried up to `max_retries` times (3 by default), with a random wait of up to 1, 2 and 4 seconds; it failed at once before.
- Each step of a request to the registry (connecting, sending, reading) times out after 10 seconds. It never timed out before. Pass `timeout=None` for the old behaviour.
- The `parquet` extra requires pyarrow 16.0.0 or later. It was 14.0.0. Azure Blob Storage needs `AzureFileSystem`, which pyarrow has from 16.0.0. On Windows, PyPI's pyarrow wheels include it from 24.0.0.

## Version 0.25.0

Released on 25 October 2026.

- `desflow explain FILE` shows a model as a graph from its arrivals to its exits, without running it. For each resource it gives the utilisation, the status and, where the queueing formulas apply, the waits. It also names the bottleneck and the capacity that brings utilisation to a target. Where a formula does not apply, it says why. `--json` prints the same result as JSON, which is experimental through 1.x. See [Explain the Load](../learn/first-model/queues-and-capacity.md#check-the-load-before-a-run).
- `desflow explain --verify` also runs the model unpaced, once or with `--replications N`, and compares its statistics with the formulas. `context.analyze()` gives the same result in Python. See [Check Against Theory](../run-a-study/check-the-model/check-against-theory.md).
- `desflow dist` lists the distribution families, shows one family's parameters, rules and syntax, and converts its parameters to a mean and standard deviation and back, such as `desflow dist gamma --mean 1.5 --std 0.4832`. See [Measured Times](../learn/inputs/choosing-inputs.md#measured-times).
- `desflow run FILE --sample N` prints the first `N` events as JSON lines, unpaced, with no ingress and no real sinks. `desflow run FILE --stdout` runs the model as usual but prints its records as JSON lines instead of sending them to the file's sinks. It prints every record except the `system.simulation.lag_seconds` readings. In Python, `build`, `SimulationContext.from_yaml` and `load_context` take `preview=Preview(sample=N)` for `--sample` and `preview=Preview()` for `--stdout`, with `Preview` from `desflow.blueprint.build`. See [Print Every Record](../cli/run.md#print-every-record).
- `ConsoleEgress(format="json")`, and `type: Console` with `config: {format: json}` in YAML, write each record to stdout as one JSON line, while the log stays on stderr. See [Console](../generate-and-send-data/write-records-out/choose-a-sink.md#console).
- `load_context(folder, entry)`, exported from `desflow`, loads a YAML blueprint or a builder Python file from a local folder or from object storage, such as `s3://`. See [Loading a Model](../reference/api/model.md#loading-a-model).
- `add_arrival(..., spawn="task")` and `add_arrival_replay(..., spawn="task")` start the named task for each arrival, as `spawn` does in YAML, so a builder model needs no `@app.arrival_loop` for it. See [Start Them from Arrivals](../build-a-model/ways-to-write-it/builder-api.md#start-them-from-arrivals).
- `Router.probabilities` gives the share of finished instances each next task receives, where the routing rules fix it. See [Task Flow](../reference/api/model.md#task-flow).
- The Reference section gains one CLI page for each command, generated from the command's help.
- The CLI code moves to `desflow.cli`. `desflow.blueprint.cli` re-exports `app` and `ddes` for dynamic-des 0.20.0's `ddes` command, until the release that removes `ddes`.
- The skill for AI assistants gains `references/cli.md`, the help of every command, and `references/api.md`, every name `desflow` exports. Its study steps use `desflow experiment` and `desflow fit`. See [AI Assistants](../ai/index.md).
- `desflow run` prints a Console sink's records as they are, one line each, as the pages show them. Before, the log's time, level and logger name started the first record of each batch. See [Console](../generate-and-send-data/write-records-out/choose-a-sink.md#console).
- When a blueprint or the builder gives a resource, store or container a `current_cap` above its `max_cap`, the model now lowers it to `max_cap` with a warning when it is built, as a live update does. `desflow explain` then analyses the capacity the run uses. Before, the run lowered it silently, and `explain` used the larger value.
- The examples, snippets and pages address the odctl services as `127.0.0.1`, such as `127.0.0.1:9092`, not `localhost`. odctl 1.1.0 and later publish every port on `127.0.0.1` only. On macOS `localhost` resolves to `::1` first, so the Kafka clients could not connect. See [Services for the Examples](../get-started/local-services.md).
- When the installed release's tag is not published yet, `desflow examples get` says so and suggests `--ref main`, instead of saying the example was added after this release.
- `desflow examples get --dest DIR` prints the run command with `DIR` in its path. It printed the path without `DIR`.
- `desflow` on its own lists the commands grouped by task, as odctl does. Its help, and the `--help` of each command, end with examples. See [Command Line](../cli/index.md).
- `desflow examples list` lists the examples, as `desflow examples` on its own still does. `desflow examples get` also prints the `desflow explain` command of an example whose bottleneck it names. See [Example Projects](../examples/index.md).
- The docs gain the tutorial [Complete Model](../learn/studies/complete-model.md), a whole study from observed data to a recommendation. They also gain the How-To page [Check Against Theory](../run-a-study/check-the-model/check-against-theory.md) and the User Guide page [Command Line](../cli/index.md), which uses every command and option on one shop. Every page is rewritten for a first-time reader. Each term of theory is explained in one section, and other pages link to it. The How-To pages are grouped into Modelling, Data and Kafka, and Tools and Workflow. Each page ends with links to the previous and next pages. The tutorials, the User Guide, the How-To pages and the example Quick Starts use each command where its output answers the page's question, such as `desflow explain` on Priorities and End Conditions and `desflow run --stdout` on Patience. Links to files in the repository open the files of the release.
- The sidebar is regrouped. The User Guide has four groups, Writing a Model, Model Parts, Results, and Live Runs and Connectors, then Command Line. The How-To pages are in four groups and are named for their task, such as [Model Breakdowns](../build-a-model/resources-and-queues/model-breakdowns.md). The User Guide and How-To sections each open on a page that says what the section is for, and the Examples section is named Example Projects. [Coming from SimPy](../reference/simpy/coming-from-simpy.md) moves to Learn, after SimPy and desflow, and gains the two tables that end SimPy and desflow before: what desflow changes, and the form of each SimPy construct in desflow. Every page keeps its address.

### Upgrading

- `desflow run FILE.py` exits 2 with `Error: desflow run takes a YAML blueprint; run a Python file with python FILE`. In 0.24.0 it exited 1 with a YAML parse error. Run a builder file with `python FILE.py`.
- `desflow fit` and `FitResult.text()` label the KS columns `KS stat` and `KS p (approx.)`, where 0.24.0 printed `KS` and `p (approx.)`. The two columns are 8 and 14 characters wide, not 7 and 11. A script that reads the table by column position reads the new widths.
- A tool that read the time and level before a Console record of `desflow run` reads the record alone. Every other change is an addition or a fix.

## Version 0.24.0

Released on 23 October 2026.

- A JSON Schema of a blueprint ships in the package and on the site. An editor with the Red Hat YAML extension completes keys and marks a misspelt key or a value of the wrong kind as you type. See [Set Up Your Editor](../build-a-model/ways-to-write-it/set-up-your-editor.md).
- `desflow schema` prints the schema.
- [YAML Keys](../reference/yaml-keys.md) lists every key of a blueprint with its type and default, generated from the schema.
- A skill for AI coding assistants, `skills/desflow/`, teaches them to write, check and run blueprints, and to run a study with a seed, a warm-up and replications. It installs by copying the folder or with `gh skill install`. See [AI Assistants](../ai/index.md).
- `resource.queue.items`, which 0.23.0 deprecated, is removed. See Upgrading.
- The Learn section gains [A Simulation Study](../learn/concepts/a-simulation-study.md), [Checking a Model](../learn/studies/checking-a-model.md), [Queueing Basics](../learn/concepts/queueing-basics.md), [Output Analysis](../learn/concepts/output-analysis.md), [Coming from SimPy](../reference/simpy/coming-from-simpy.md), [Common Mistakes](../learn/concepts/common-mistakes.md) and [Readiness and Reporting](../learn/concepts/readiness-and-reporting.md), with the tutorials [Checking a Model](../learn/studies/checking-a-model.md), [Plant and Label a Fault](../learn/running-live/live-changes.md) and [Send Records to Two Sinks](../learn/running-live/streaming-out.md).
- The How-To section gains [Test a Model](../run-a-study/check-the-model/test-a-model.md), [Analyse the Event Log](../run-a-study/measure-one-run/analyse-the-event-log.md), Animate a Run and [Custom Resource Types](../build-a-model/custom-logic-in-code/custom-resource-types.md), which shares one resource between classes by weight.
- [Start, End and Warm-up](../build-a-model/time-and-run-control/start-end-and-warm-up.md) states the order of events due at the same time.
- [Why desflow](why-desflow.md) says what the library is for.
- The JSONL file sink's progress line every 10 batches names it `JSONL Writer`. It said `Parquet Writer`.

### Upgrading

- `resource.queue.items` is removed, as the 0.23.0 Upgrading section announced. `resource.queue` is the list of waiting requests in service order, and `[request for _rank, request in resource.queue.items]` becomes `list(resource.queue)`. Every other change is an addition or a fix.

## Version 0.23.0

Released on 22 October 2026.

- A `wait` nests `any`, `all` and `at_least` to any depth, and `at_least: n` with `of:` is done when `n` of its branches are, as SimPy's `Condition` with a count rule. An empty `any` or `all` succeeds at once. A `request`, `get` or `put` can be a branch, a won request holds its unit through the service, and a losing branch is cancelled. Request branches count in the order of acquisition, and the requests of one `all` are made together. See [Wait for One or All](../build-a-model/waiting-and-signals/wait-for-one-or-all.md#nest-any-and-all).
- A `timeout` branch can carry a value that the waiter receives, and a `running` branch waits until the running instances of a task on the waiter's entity, and the entities it spawned, all end. See [Signals and Waiting](../build-a-model/waiting-and-signals/signals-and-waiting.md#wait-conditions).
- `process.name`, `process.instance` and `process.target` in a condition or an expression read the running task, as SimPy's active process, and `t`, the simulation clock, is now checked against SimPy's `env.now`. See [Read the Current Time](../build-a-model/time-and-run-control/index.md#read-the-current-time) and [Processes and the Low-level API](../build-a-model/custom-logic-in-code/processes.md#what-a-process-can-do).
- `spawn` on a task starts a task as a new entity without waiting for it, keyed `<task>-n` with the spawning entity's key in `attr.parent`, and `after` starts it later, as SimPy's `start_delayed`. `subscribe` interrupts a task when an event happens, as SimPy's `subscribe_at`. See [Signals and Waiting](../build-a-model/waiting-and-signals/signals-and-waiting.md#start-a-process-without-waiting).
- `signals: {closing: {once: true}}` (`add_signal(name, once=True)`, `Signal(env, name, once=True)`) is a signal that triggers once, as SimPy's `Event` does: a wait after the firing resumes at once and a second firing is refused. See [One-Shot Signals](../build-a-model/waiting-and-signals/signals-and-waiting.md#one-time-and-repeating-signals).
- `on:` on a task or a signal runs actions when it fires or ends: fire a signal with a value, or copy another outcome with `from`, spawn a flow, interrupt a task, or set a value. A `fire` on a one-shot signal takes `urgent` and `after`, and `env.schedule(event, priority, delay)` schedules a low-level event. See [Actions When an Event Happens](../build-a-model/waiting-and-signals/actions-on-events.md#actions-at-the-end-of-a-task).
- `run.on_unhandled_failure: stop` ends the run with the error when a task, child flow or one-shot signal fails and nobody handles it, as SimPy does; `continue`, the default, keeps the run going as before. See [Failures and Errors](../build-a-model/tasks-and-routes/failures-and-errors.md#let-a-task-fail).
- The `process-events` example shows a one-shot signal, a spawn after a delay, a subscribe and an `on:` action. See [Process Events](../build-a-model/waiting-and-signals/signals-and-waiting.md#example-process-events).
- `advance(until)` runs a started builder or YAML run to a time or an event and returns with the run open, `finish()` runs on to the end, and `resume_pacing()` paces again after a pause. A run in segments writes the same records as one run. See [Run in Segments](../build-a-model/time-and-run-control/drive-a-run-from-python.md#run-in-segments).
- `simulation.environment: !python module.Class` (`SimulationContext(environment=Class)`) runs the model on a subclass of `DynamicRealtimeEnvironment`, so an override of `step` or `schedule` sees its events. See [Use Your Own Environment](../build-a-model/custom-logic-in-code/call-python-from-yaml.md#use-your-own-environment).
- `simulation.strict: true` in YAML and `SimulationContext(strict=True)` in the builder raise `RuntimeError` when a paced run falls more than `factor` seconds behind, as the low-level `strict` does; both default to False. See [Strict Pacing](../run-live/speed-and-pacing.md#strict-pacing).
- `sync()` on the environment resets the wall-clock anchor, as SimPy's does, so `strict` stops counting the time before it. See [Strict Pacing](../run-live/speed-and-pacing.md#strict-pacing).
- A resource may leave its capacity out: `current_cap` is then 1 and `max_cap` is `current_cap`, so `resources: {packers: {}}` and `add_resource("packers")` declare one unit, and a `DynamicResource` with no registry entry registers itself with one unit, as `simpy.Resource(env)` has. `current_cap: .inf` (`float("inf")`) is a resource with no limit; it publishes `capacity` as `null` and a `utilization` of 0. A store or container may leave its capacity out too, and then has no limit, as `simpy.Store(env)` and `simpy.Container(env)` have: `stores: {parcels: {}}`, `add_store("parcels")`, `DynamicStore(env, "Shop", "parcels")`. A `max_cap` alone gives the `current_cap`, and `current_cap: .inf` also means no limit. A store or container with no limit publishes `capacity` as `null`. Before, leaving a capacity out was refused in every API, and a store with an infinite capacity failed in all three. See [Resources](../build-a-model/resources-and-queues/units-and-queues.md#declare-a-resource) and [Stock: Stores and Containers](../build-a-model/stock/stores-and-containers.md#declare-them).
- `users.<resource>` and `queue.<resource>` in a condition read how many units are held and how many requests wait, and `get_resource(name).count`, `.users` and `.queue` read them in code. A granted request has `usage_since`, and a release is an event, `DynamicRelease`, that holds its request. See [Resources](../build-a-model/resources-and-queues/units-and-queues.md#read-the-queue-and-users).
- `queue_limit` on a resource refuses a request made while that many wait, as SimPy's `SortedQueue(maxlen)`: a task balks and publishes `balked` with the resource, a `request` branch of a `wait` fails the wait, and the low-level `request()` raises `QueueFull`, a `RuntimeError`. See [Queue Limit](../build-a-model/resources-and-queues/units-and-queues.md#queue-limit).
- `ResourceBase` is the class `DynamicResource` is built on, with SimPy's hooks: subclass it, override `_do_put` or `_do_get`, set `PutQueue` or the `request` and `release` classes, and name the class with `type: !python module.Class` or `add_resource(..., type=Class)`. See [Custom Resource Types](../build-a-model/custom-logic-in-code/custom-resource-types.md#custom-resource-types).
- `StoreBase` and `ContainerBase` are the classes `DynamicStore` and `DynamicContainer` are built on, with SimPy's hooks: subclass one, override `_do_put` or `_do_get`, set `PutQueue` or `GetQueue`, or bind `put` and `get` to event classes of your own, and name the class with `type: !python module.Class` or `add_store(..., type=Class)` and `add_container(..., type=Class)`. See [Stores and Containers](../build-a-model/stock/advanced-stores.md#custom-store-types).
- `putters.<name>` and `getters.<name>` in a condition read how many puts and gets wait at a store or container, and `count(<store>)`, `items(<store>)`, `in` and `not in` read what a store holds. A condition that reads one of them is checked again when a put or get joins or leaves a queue. See [Stores and Containers](../build-a-model/stock/advanced-stores.md#read-the-content).
- `wait: false` on a task's `put` or `get` (`"wait": False` in the builder) makes the request and goes on without waiting for it, as a SimPy `put` that is not yielded. See [Stock: Stores and Containers](../build-a-model/stock/stores-and-containers.md#take-and-add).
- A store priority in YAML is kept as given, so a list, a mapping, null or a date is accepted, as in the builder. Before, only a number or an expression was, and the others were refused at load. The priorities in one store must still be orderable against each other. See [Stock: Stores and Containers](../build-a-model/stock/stores-and-containers.md#start-with-items-and-serve-by-priority).
- The `fuel-dock` example shows a store type of your own, a put that is not waited for and a wait on `putters.`. See [Fuel Dock](../build-a-model/stock/advanced-stores.md#example-loading-lane).
- A YAML experiment file whose check sets `on: mean` or `on: interval`, the documented key, now loads. In 0.22.0 YAML read the key as `True` and the load failed with "Keys should be strings".
- A task that balks with `balk:` now gives back the units it kept from the task before it with `keep`; in 0.22.0 such a unit was held for ever.
- Raising a store's capacity to a finite value granted only one waiting put; it now grants every put that fits, as raising a resource's capacity grants every request. A rise to no limit already did, and 0.22.0 has the defect.
- The User Guide pages Resources, Tasks and Processes, Time and Pacing, and Experiments are split into one page per topic. A link to a section that moved, such as `user-guide/resources/#breakdowns`, opens the page that holds it now.
- Every SimPy 4.1.2 feature on the SimPy Compatibility page is now native in all three APIs or a difference kept by design, so the page has no Not Yet section. A later SimPy release's features are made native in the desflow release that moves to it.
- A run that ends at a statistics interval time published every value twice at that time in 0.22.0. It now publishes each value once at that time, plus the values that changed after the interval's reading, so the last value of each statistic is the state at the end. This applies when the run ended there on a `stop` condition, on an event given to `run(until=)`, at the end of a drain, or with `close()` after `step()` had reached that time.

### Upgrading

- A task's SimPy process is named after the task, not `run`. The process of a task in a root flow ends with the instance's finished payload as its value, also when it hands on to the next task; it was `None`. It is still `None` when the instance balks, reneges or is abandoned, and when it fails under `on_unhandled_failure: continue`; under `stop` a root task that fails with no `on_fail` raises `TaskFailed`. A child flow's process still ends with the flow's last payload.
- Tasks without a `priority` on a `queue: priority` resource, and `DynamicResource.request()` called without a priority, rank 0, not 1, as SimPy's default. A task with no priority now goes ahead of one with priority 1.
- A `preempted` event carries `preempted_by`, the key of the entity that took the unit, and `usage_since`, the time the preempted task was granted it. Storage sinks gain two columns.
- `resource.queue` is a list of the waiting requests in service order, where `resource.queue.items` held `(rank, request)` pairs. `queue.items` still works with a `FutureWarning` and is removed in 0.24.0.
- A store priority keeps the value it is given: a priority whose expression gives a numeric string, such as `attr.priority` set to `'10'`, now compares as text (a literal `10` or `'10'` in a blueprint is still a number), and priorities of mixed types raise `TypeError` at the put instead of `ValueError`. A `True` priority, which the builder refused and YAML cast to `1.0`, is kept as `True`, with the same service order.
- `putters_waiting` and `getters_waiting` on `DynamicStore` and `DynamicContainer`, and `queue` on `DynamicResource`, no longer count a put, get or request that is being granted, which SimPy still holds in its queue during the grant. A `watch_changes` callback called during a grant read 1 in 0.22.0 and reads 0, also for a request granted at once.
- `add_resource` and `add_store` refuse a fractional `current_cap` or `max_cap`, as YAML does; 0.22.0 rounded it down.
- The low-level `strict` default is True, as SimPy's: a paced run more than `factor` seconds behind raises `RuntimeError`. Pass `strict=False` for live runs with sinks, as the low-level examples now do. The builder and YAML (`simulation.strict`) default to False. `strict` is never checked at `factor` 0, including before `go_live_at`. See [Strict Pacing](../run-live/speed-and-pacing.md#strict-pacing).
- `step()` and `peek()` count only the model's events, not desflow's statistics, flush, lag, ingress and watcher processes: `peek()` skips them and `step()` runs the ones due before the model's event in the same call, so a script steps a model as it would in SimPy. `run()` still processes every event. A script that counted statistics readings as steps counts fewer. See [Run Length](../build-a-model/time-and-run-control/drive-a-run-from-python.md#step-and-peek).
- `run()` and `finish()` return the value of the event that stopped the run, as SimPy's `env.run(until=event)` does; they returned `None`. A `stop` on a signal that fails now raises `SignalFailed` after the run closes, where a re-arming signal's failure used to end the run with no error; `desflow run` exits with an error. See [Start, End and Warm-up](../build-a-model/time-and-run-control/start-end-and-warm-up.md#stop-early).

## Version 0.22.0

Released on 19 October 2026.

The low-level API is SimPy, with desflow's own resources, stores and containers, so SimPy code runs there. The SimPy Compatibility page lists every modelling feature of SimPy 4.1.2 with its status in each API: 48 are native in YAML, the builder and the low-level API and checked against plain SimPy, 48 are not yet, which 0.23.0 makes native, and 2 are differences kept by design.

- A [SimPy Compatibility](../reference/simpy/simpy-compatibility.md) page lists every SimPy 4.1.2 modelling feature with its status in each API, its forms and the tests that compare it with SimPy.
- Patience and balking: a task's `patience` takes a duration such as `30 s`, and orders that leave or refuse to join are counted as `tasks.<task>.reneged` and `.balked`. See [Patience](../learn/shop-logic/patience.md) and [Leave or Skip a Queue](../build-a-model/resources-and-queues/leave-or-skip-a-queue.md).
- A store can start with items: `stores.<name>.items`, `add_store(..., items=[...])` and `DynamicStore(..., items=[...])`; a priority store takes `[priority, item]` pairs. `initial_time` takes a duration such as `8 h`. See [Stock: Stores and Containers](../build-a-model/stock/stores-and-containers.md#start-with-items-and-serve-by-priority) and [Start, End and Warm-up](../build-a-model/time-and-run-control/start-end-and-warm-up.md#initial-time).
- A store `get` can take a `filter`, such as `item.area == attr.area`, and `patience` covers the wait for a `get` as well as for a resource; `item_field` adds the item a YAML get took to the payload. See [Stock: Stores and Containers](../build-a-model/stock/stores-and-containers.md#pick-an-item-or-give-up-waiting) and [Filtered Inventory](../learn/shop-logic/filtered-inventory.md).
- Tasks interact as SimPy processes do: `signals` that tasks fire and wait for, a `wait` for one or all of signals, child flows, timeouts and conditions, and `fail`, `fail_reason` and `on_fail` for a task that fails. `context.spawn` returns the process it starts, and `context.call` starts a child flow. See [Waiting for a Signal](../learn/shop-logic/process-interaction.md), [Signals and Waiting](../build-a-model/waiting-and-signals/signals-and-waiting.md#wait-conditions) and [Wait for One or All](../build-a-model/waiting-and-signals/wait-for-one-or-all.md).
- Interrupts and preemption: an `interrupt` on a task or scenario step, or `context.interrupt`, interrupts running task instances; `on_interrupt: resume`, `restart` or `abandon` says what each does; `preempt: true` on a priority resource lets a lower priority value take a busy unit. See [Interruptions](../learn/shop-logic/interruptions.md) and [Priority, Preemption and Breakdowns](../build-a-model/resources-and-queues/priority-and-urgent-orders.md#preemption).
- A task can hold several resources, `resource: [picker, bench]`, acquired in that order, and hand a unit to the next task with `keep`; a model that acquires resources in opposite orders is refused. See [Competing Resources](../learn/shop-logic/competing-resources.md) and [Hold Several Resources](../build-a-model/resources-and-queues/hold-several-resources.md#request-several-resources).
- End conditions: `run.stop` ends a run at a signal or a condition, and `run.drain` (or `desflow run --drain`) stops the arrivals at `until` and finishes the entities already in the model; `start()`, `step()`, `peek()` and `close()` step a builder or YAML run one event at a time, and `finish()` runs a started run on to its end. The statistics count `flows.<arrival>.started` and `in_system`, and `tasks.<task>.in_progress`. See [End Conditions](../learn/first-model/end-conditions.md) and [Start, End and Warm-up](../build-a-model/time-and-run-control/start-end-and-warm-up.md#stop-early).
- A low-level request can be cancelled with `request.cancel()` and given back with `resource.release(request)`, as in SimPy. See [Resources and Queues](../build-a-model/resources-and-queues/index.md#pages).
- Breakdowns: `resources.<name>.breakdown`, `add_breakdown` and `run_breakdowns` make a resource fail at random and be repaired, interrupting the work it was doing or letting it finish; each failure and repair publishes `down` and `repaired`, and the statistics count `resources.<name>.down`, `downtime` and `failures`. The Preemptive Breakdowns guide becomes [Breakdowns](../build-a-model/resources-and-queues/model-breakdowns.md). See also [Priority and Urgent Orders](../build-a-model/resources-and-queues/priority-and-urgent-orders.md).
- Schedules in every API: the builder's `add_scenario` and `add_step`, and the low-level `run_scenario`, take the same steps as a blueprint's `scenario`. See [Opening Hours and Rush Times](../build-a-model/when-things-happen/opening-hours-and-rush-times.md) and [Changing Demand](../learn/inputs/changing-demand.md).
- Replay: an arrival's `replay`, `add_arrival_replay` and the low-level `read_trace` take arrivals from the rows of a CSV or Parquet file, or a list of dicts, at their recorded times, with the row's fields as attributes. See [Replaying Orders](../learn/inputs/local-replay.md) and [Replay Recorded Arrivals](../build-a-model/when-things-happen/replay-recorded-arrivals.md#replay).
- Faster runs at `factor: 0`: SimPy's own step processes each event, a record's timestamp is formatted once per second of the clock, and `ConsoleEgress` logs a batch with one call. A low-level workload runs 1.14 times faster than in 0.21.0, and printing every record costs about a seventh of what it did. See [Tune Performance](../generate-and-send-data/size-and-speed/tune-performance.md), whose measurements `benchmarks/throughput.py` repeats.
- `simulation.lag_interval` and `SimulationContext(lag_interval=)` set how often `system.simulation.lag_seconds` is published. See [Speed and Pacing](../run-live/speed-and-pacing.md#lag).
- The record contract: [Record Format](../generate-and-send-data/write-records-out/record-format.md) gives every field its type, and a docs test fails when the page and the payload models differ. `simulation.timezone`, `SimulationContext(timezone=)` and `DynamicRealtimeEnvironment(timezone=)` name the zone timestamps are written in, and [Statistic Definitions](../run-a-study/measure-one-run/statistic-definitions.md#tasks) defines which entities each count covers.
- Replications: `desflow run FILE --replications N` and `desflow.replicate` run a model with seeds spawned from one seed, ending each replication at `until`, a `stop` or the end of a `drain`, and give each statistic's mean and 95% half-width; the model's sinks receive the result once, as `<sim_id>.stats.<measure>.replication.<i>`, `.mean`, `.half_width` and `.n`. See [Number of Runs and Warm-up](../run-a-study/repeat-the-run/number-of-runs-and-warm-up.md) and [Trusting Results](../learn/studies/trusting-results.md).
- Experiments: `desflow experiment` and `desflow.run_experiment` compare designs with paired replications and sweeps, ending each run at `until`, a `stop` or the end of a `drain`, apply checks that fail the command, compare with observed values, and write CSV and JSON results and a `report.md`; `desflow report` builds the report again. See [Run Experiments](../run-a-study/compare-designs/run-experiments.md), [Comparing Designs](../learn/studies/comparing-designs.md) and [Parameter Sweeps](../learn/studies/parameter-sweeps.md).
- Input fitting: `desflow fit` and `desflow.fit_column` fit a column of measured times to every distribution family, with diagnostics and a plot, and write settings a blueprint loads with the new `!include` tag. See [desflow fit](../cli/fit.md), [Fitting the Inputs](../learn/inputs/fit-the-inputs.md) and [Fit a Distribution](../build-a-model/build-from-your-data/fit-a-distribution.md).
- An unknown key in a blueprint or an experiment file names the closest key that place takes, such as "did you mean 'patience'?", and a misspelt name of a resource, task, signal or path names the closest one; the errors this release adds say how to fix them.
- Easier to start: the [Home](../index.md) page has a "Where to Start" table, the Cheat Sheet gives the common YAML keys and builder calls side by side, and every tutorial and How-To page gives its level: Basics, Intermediate or Advanced.

### Upgrading

- desflow needs SimPy 4.1.2 or later, where it accepted 4.0.0, and pydantic 2.6.0 or later, where it accepted 2.0.0, with which desflow 0.22.0 does not import. The conformance tests check desflow against SimPy 4.1.2, which chooses the user to preempt differently from 4.1.1 on equal keys; SimPy 4.0 also imports `pkg_resources`, which a new Python environment does not have.
- A store or container built with a capacity of 0 now works, as a resource does, and holds nothing until its capacity rises; SimPy's `ValueError` stopped it before.
- A `priority` on a store `get` is refused; priority orders a `put` into a priority store.
- Resources grant units with the same events as SimPy's `Resource`, so requests at the same simulation time are granted in SimPy's order, which can change seeded output where such ties occur.
- `patience` now covers a task's whole wait, its `wait`, its resource and its `get`, where it covered only the resource, so a task can renege while it waits for stock. It counts waiting time only, so a preempted task that queues again goes on with the time it has left. A task with `patience` needs a resource, a `get` or a `wait`.
- A store without priority is now a SimPy `FilterStore`, so a `get` can take a filter. While no waiting `get` has a filter, it grants gets as `simpy.Store` does, one waiting `get` each time it is triggered, as before; while a filtered `get` waits, it looks at every waiting `get` each time, as `FilterStore` does, so gets at the same instant can be granted in another order.
- A builder task whose function raises, or a YAML task whose `!python` payload function raises, now fails the task, publishing `failed` with the error as its reason and ending the entity's flow, instead of stopping the run.
- `DynamicResource.pool` and `DynamicResourceRequest.cancelled` are gone: the resource grants units as SimPy's `Resource` does. Call `request.cancel()` to leave the queue; `resource.queue.items` holds `(rank, request)` pairs, where it held `PriorityItem`s. A request that gives up, by `cancel()` or by reneging, now leaves the queue at once, so `len(resource.queue.items)` and the `queue_length` and `queue_length_avg` statistics no longer count it.
- The built-in statistics publish new names: `tasks.<task>.in_progress` from `minimal`, and `flows.<arrival>.started` and `in_system` from `basic`. A low-level process that calls `env.stats.task_queued`, `task_started` and `task_finished` publishes `in_progress` too, and one that calls `flow_started` publishes the flow counts.
- Events with the statuses `balked`, `reneged`, `failed`, `interrupted`, `preempted` and `resumed`, and a resource's `down` and `repaired` events, keyed by its name, reach the sinks, so a consumer that filters on `status` should expect them.
- A scenario step now applies before every other event at its time, as SimPy applies its own `until`, so an arrival at the step's time draws its next gap from the new value; seeded runs whose steps fall on the time of another event can give other numbers.
- At `factor: 0`, `system.simulation.lag_seconds` is no longer published unless `lag_interval` (low-level `lag_monitor_interval`) is set; a run that goes live publishes it from the go-live instant. At a `factor` above 0 it is published every simulation second, as before.
- `ConsoleEgress` logs each batch with one call, one line per record, so the logging format's prefix starts each batch rather than each line. Code that reads the console log record by record splits each message into lines.
- At `factor: 0`, with no `go_live_at` still to come, each event is processed by SimPy's own step and `strict=True` is not checked, as there is no wall clock to fall behind; while a `go_live_at` is pending, the real-time step runs as before.
- Every `timestamp` now carries a time zone offset, such as `2026-10-03T12:00:00.000+10:00`, so a consumer that parses it must accept `+HH:MM`, and a sink column without a zone, such as a PostgreSQL `timestamp`, now gets the UTC wall time. By default timestamps are in UTC, `+00:00`, where they were in the machine's local time with no offset; set `timezone` to an IANA name to write them in a zone. A `logical_start_time` or `go_live_at` without an offset, `now` and the default start are read in `timezone`, else in the zone of `logical_start_time`, else in UTC, not in local time: for a start or go-live of now, pass `datetime.now(timezone.utc)`, not `datetime.now()`, whose local wall time would be read in that zone and be off by the difference. `env.start_datetime` always has a time zone. A start and a go-live, one with an offset and one without, no longer fail. The clock runs in UTC, so a daylight-saving change no longer adds or drops simulation time.
- A Parquet file now has a column for every key of any row in its batch, where the first row's keys alone were written and later keys were lost; a key that first appears in a later batch adds a column to the later files, and an integer column that later gets a float becomes a double. An Iceberg table not named in `schemas` gains such a key as an optional column. A batch a Parquet or Iceberg sink cannot write is logged at ERROR, where it stopped the sink with no error.
- A container's starting level keeps its type in YAML, the builder and the low-level API, so `level: 1`, `level=1` or `init=1` gives a level of 1, as SimPy does, where it gave 1.0.
- A payload key that starts and ends with two underscores, such as `__table__`, is reserved: Kafka, Parquet, JSON Lines, Iceberg and the console drop it, with a warning, where they wrote it as data. Rename such a key, such as `__source__` to `source`, to keep it. PostgreSQL and Redis still route by `__table__` and `__stream__`. Routers, such as a Kafka `topic_router` or a storage `path_router`, no longer see the dropped keys; PostgreSQL and Redis still write any other such key as data.
- Fitting needs the new `fit` extra, which installs scipy and matplotlib: `pip install "desflow[fit]"`. The `all` extra includes it, so `desflow[all]` now installs both.
- The `glue` extra needs boto3 1.26.0 and aws-glue-schema-registry 1.0.0 or later, and the `glue` and `confluent` extras need dataclasses-avroschema 0.65.7 or later; an environment with older releases upgrades them.

## Version 0.21.0

Released on 16 October 2026.

The simulation model grows: more distributions, stores and containers that tasks use, flows of tasks, built-in statistics and ground-truth labels. The docs gain a Learn section with a tutorial, the Shop, and a User Guide with one page per part of the library.

- Five new distributions, `uniform`, `triangular`, `gamma`, `weibull` and `empirical`, and, in YAML, durations such as `5 min` for every time-valued parameter. The builder's distribution parameters take numbers in seconds, and its `warmup` and `run(until=)` also take durations; the low-level API takes numbers in seconds. See [Arrivals and Services](../build-a-model/when-things-happen/arrivals-and-services.md) and [Distributions](../build-a-model/when-things-happen/arrivals-and-services.md#choose-a-distribution).
- Each distribution draws from a random stream of its own, so adding an arrival leaves the other draws unchanged. A run without a seed draws one and logs it, and `desflow run --seed N` repeats it. See [Randomness and Seeds](../learn/first-model/randomness-and-seeds.md).
- Stores and containers that tasks take from and add to, with `get` and `put`; a container's `level` is a live path. See [Stock: Stores and Containers](../build-a-model/stock/stores-and-containers.md).
- A queue order per resource, `fifo`, `lifo` or `priority`, and a `priority` per task. See [Resources and Queues](../build-a-model/resources-and-queues/index.md).
- Flows of tasks: `next` by name, condition or weights, entity attributes with `attributes` and `set`, and timed steps with a service and no resource. A builder arrival loop takes a task's instance id from `context.next_instance(task)`, the counter `next` uses too. See [Task Flow, Routing, Rework](../build-a-model/tasks-and-routes/task-flow-routing-rework.md).
- Built-in statistics at five levels, `stats: none` to `stats: all`, and a `warmup` that leaves the start of a run out. See [Statistics](../run-a-study/measure-one-run/built-in-statistics.md).
- Ground-truth labels: a scenario step's `record` publishes what it changed to `when: labels` sinks only. See [Live Parameters](../build-a-model/when-things-happen/scenarios-and-incidents.md#labels-of-a-change).
- Every ingress connector reads `path` and `value`, and a bad message is logged and skipped. See [Receive Messages (Ingress)](../run-live/receive-messages.md).

### Upgrading

- Python 3.11 or later is needed.
- Ingress messages use `path` and `value`: Kafka's `path_id` and Redis's `param_path` and `param_value` are renamed, and a Kafka message, or a PostgreSQL ingress row, with a null `value` is now refused. Call `send_config(topic, path=..., value=...)` where it was called with `path_id=`.
- For each table the PostgreSQL ingress reads, `simulation_params` by default, rename the columns: `ALTER TABLE simulation_params RENAME COLUMN param_path TO path;` and `ALTER TABLE simulation_params RENAME COLUMN param_value TO value;`
- An event's key is now the entity's key, the arrival name and a counter from 1 (`orders-1`), not `task-<task id>`, and every event has two new fields after `key`: `task` and `instance`. PostgreSQL rows gain `task` and `instance` columns where the table has them. See [Record Format](../generate-and-send-data/write-records-out/record-format.md).
- `telemetry` entries in a blueprint no longer take `publish`. Use `stats: minimal`, which publishes the same readings as `Shop.stats.resources.<name>.<reading>`, and `function` for readings of your own.
- Seeded runs give other numbers than before, because each distribution has its own random stream, and requests of equal priority are now served first in, first out.
- A distribution parameter the family does not take, such as `rate` on a `normal`, is now refused at build. The builder's distribution parameters are keyword-only: write `add_service("packing", "normal", mean=3)`.
- Under the default `fifo` queue a request's `priority` is ignored. Add the resource with `queue="priority"` (YAML `queue: priority`; low-level `DynamicResource(env, sim_id, name, queue="priority")`) to rank requests; a task `priority` on another order is refused.
- `context.wait_for_arrival` now yields the new `Entity`. Pass it to the task as `entity=`, or the task starts an entity of its own keyed by the task's name.
- A container's `current_cap` is its capacity, its largest amount; a model that used it as a level moves to `level`. `DynamicContainer(init=None)` now starts at the registry's level, 0 unless the `ContainerConfig` gives one.

## Version 0.20.0

Released on 16 October 2026.

The package dynamic-des is renamed desflow. The classes, the YAML format, the records and the extras are the same as in 0.19.0.

### Upgrading

- Install `desflow` instead of `dynamic-des`, with the same extras: `pip install desflow`, `uv add desflow`, or for example `pip install "desflow[kafka]"`. The last dynamic-des release, 0.20.0, installs desflow with the same extras. To install desflow beside dynamic-des 0.19.0 instead, uninstall dynamic-des first: with pip, uninstalling it afterwards also removes `dynamic_des` and `ddes`, and `pip install --force-reinstall --no-deps desflow` puts them back.
- Import `desflow` instead of `dynamic_des`, for example `from desflow import SimulationContext`.
- Run the `desflow` command instead of `ddes`, for example `desflow run shop.yaml` or `desflow examples`.
- `import dynamic_des` still works in this release. It shows a `FutureWarning` and gives the desflow modules, submodules such as `dynamic_des.connectors.egress.kafka` included. The `ddes` command still works too: it prints a warning and runs `desflow`. Both are removed in 0.30.0.
- The docs are at [jaehyeon.me/desflow](https://jaehyeon.me/desflow/), and the repository is [jaehyeon-kim/desflow](https://github.com/jaehyeon-kim/desflow) on GitHub.
