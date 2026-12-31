# Building a model from data

## From an event log

Use these steps when the user has a log of a real process: one row for each activity of a case, with its end time, and if possible its start time and who did it.

The model comes from `desflow discover`, also when the log is small, the process looks simple or the records need other columns. Do not work out the order of the steps, the waits, the service times or the arrivals with a script first, and do not write the blueprint by hand: the command measures all of them, fits the fields, and says how close the model is on cases it has not seen. Change the file that it wrote.

1. Look at the columns first. The defaults are `case_id`, `activity`, `start_time`, `end_time`, `enabled_time` and `resource`. Name any other with `--case`, `--activity`, `--start`, `--end`, `--enabled` and `--resource`, and give `--timezone` when the times have none. CSV, Parquet, JSON Lines and XES files work, and so does a folder that a desflow run wrote. Do not export a log that is somewhere else: the commands read `s3://`, `gs://` and `abfs://` paths, and a YAML file in place of the log describes rows in PostgreSQL, Iceberg or Kafka, as [Logs in other systems](#logs-in-other-systems) shows. A log in OCEL 2.0 (`.jsonocel`, `.xmlocel`, `.sqlite`) needs `--object`, the kind of object that is a case, such as `order`. Items of a case then get a flow of their own. Name the kind of object that does the work too, such as `--resource van`: without it nothing limits how many trips there are at once, and the answer to a question about capacity is wrong. The events of such a log have one time and no start, so say in the answer that the service times are estimates that can include waiting. The first activity gets an assumed service time; take it out when its event is the arrival itself.
2. Run `desflow discover <log> --out model.yaml --report report.md`, and read the report. With 200 cases or more, add `--tune --workers 4`: it chooses the settings and adds a `Score` on cases that the model has not seen. When a step the user knows to be real is still missing from the order, or the log is too small to tune, lower `--noise` from its default of 0.2 in steps, such as 0.1. The command needs the `fit` extra, and a model with invented fields needs `fake` to run: `pip install "desflow[fit,fake]"`. Without `fake`, `--tune` writes a report with no score.
3. When the user already has a blueprint, or knows the tasks, run `desflow discover <log> --blueprint model.yaml --out measured.yaml` instead. It keeps the tasks and measures the numbers. `--task "Final check=inspect"` matches an activity to a task with another name.
4. Add an option when the question needs it. `--workers-differ` gives each worker a speed and hours, for a question about who works and not only how many; do not judge a person by a speed. `--open-at <time>` answers when the jobs that are open now will be done: the model starts with the cases that are open then, and the report gives the expected end of each, with the earliest and the latest of 10 runs. Do not work out the open cases or write a `start_state` by hand. It takes no `--tune`. Work done for several cases at once is found without an option.
5. Read `Fields` in the report. Tell the user which fields are invented, and which follow another. `--no-payloads` leaves the fields out, for a user who needs only waits and loads: `desflow explain` gives no load after a route that a field decides.
6. Read `Score`, or `Log Against a Run` without `--tune`. A distance at or below its `noise` shows no difference that chance could not make. Above it, name to the user the measure that differs. Give the user each distance beside its noise, in a table, and not only means of the log and of a run. A good score does not prove the answer to a question about a change.
7. After a change to the model, write its records to a new folder and run `desflow compare <log> <folder>` with the same column options. `--fields all` shows every field.
8. Tell the user what `Values Copied From the Log` lists before the blueprint is shared, because it can hold names of people. Names are no reason to fit the log another way: replace them in the blueprint with the names of roles, such as `plan_checkers`, after the command.
9. When the records need the column names of the log, add those names to the `payload` of each task, beside `activity` and `resource`, which `desflow compare` reads.
10. For a question about a change, run the discovered model with and without the change, at several seeds, and compare the two.

### One step of a log

When the question is about one step, or the log has only one, run `desflow fit <log> --activity <step> --out step.yaml`. It writes a blueprint that runs: the arrivals at the step, the distribution of its times, and its pool with the hours. It reads the same files, storage and YAML descriptions as `desflow discover`, with the same column options, except that `--activity` names the step and `--activity-column` its column.

- Without `--activity`, it lists the steps of the log.
- It needs start times. When they are missing, it stops: name the column with `--start`, or use `desflow discover`, which estimates them. An OCEL log has none, so use `desflow discover`.
- `--every 10min` gives the time between two cases and `--capacity 2` the units, when the log does not show them.
- Read the table of families and `Log Against a Run`, and give the user both. When no family fits, it writes a histogram of the times, which never draws a time outside the data.
- `desflow fit <file.csv> --column <name>` is deprecated. For a plain list of times, use `fit_column(times, unit="s", lower=0)` and put `result.settings()` into the service.

### Logs in other systems

Write one of these files and give it in place of the log. `columns` names the columns that have no default name. Write a password as `${NAME}`, and ask the user to set the variable.

| `type` | Keys | Extra |
|---|---|---|
| `Postgres` | `dsn`, `query` | `postgres` |
| `Iceberg` | `table`, `catalog` (PyIceberg's properties), `filter` | `iceberg` |
| `Kafka` | `topic`, `bootstrap_servers`, `deserializer`, `ssl`, `sasl_oauth_token_provider`, `config` | `kafka` |
| `Storage` | `path`, `filesystem` (as a Parquet sink), for a store with an address or keys of its own | `parquet` |

```text
type: Postgres
dsn: ${SHOP_DSN}
query: select order_id, step, started, ended, packer from order_steps
columns: {case: order_id, activity: step, start: started, end: ended, resource: packer}
```

## From sample records or a schema

Use these steps when the user has example records, a JSON Schema or an Avro schema, and no log of a process.

1. Run `desflow payload <file> --out model.yaml`. It reads `.json`, `.jsonl`, `.csv`, `.parquet` and `.avsc` files. When the file holds several kinds of record, name the field that tells them apart, such as `--by event_type`.
2. Read what it prints. Tell the user which fields are invented, which need the `fake` extra to run, and what it assumed for a schema: the share of optional fields and of nulls.
3. Set the arrival. The file has a record about once a second, and the sample cannot say the real rate, so ask for it.
4. Join the kinds when the user needs it. An identifier that one kind takes from another becomes a `lookup`, because the command gives each kind its own.
5. Do not paste values of the sample into the blueprint. Records can hold names, and the command leaves out what only one record has.
