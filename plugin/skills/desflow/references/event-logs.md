# Building a model from data

## From an event log

Use these steps when the user has a log of a real process: one row for each activity of a case, with its end time, and if possible its start time and who did it.

The model comes from `desflow discover`, also when the log is small, the process looks simple or the records need other columns. Do not work out the order of the steps, the waits, the service times or the arrivals with a script first, and do not write the blueprint by hand: the command measures all of them, fits the fields, and says how close the model is on cases it has not seen. Change the file that it wrote.

1. Look at the columns first. The defaults are `case_id`, `activity`, `start_time`, `end_time`, `enabled_time` and `resource`. Name any other with `--case`, `--activity`, `--start`, `--end`, `--enabled` and `--resource`, and give `--timezone` when the times have none. CSV, Parquet, JSON Lines and XES files work, and so does a folder that a desflow run wrote.
2. Run `desflow discover <log> --out model.yaml --report report.md`, and read the report. With 200 cases or more, add `--tune --workers 4`: it chooses the settings and adds a `Score` on cases that the model has not seen. When a step the user knows to be real is still missing from the order, or the log is too small to tune, lower `--noise` from its default of 0.2 in steps, such as 0.1. The command needs the `fit` extra, and a model with invented fields needs `fake` to run: `pip install "desflow[fit,fake]"`. Without `fake`, `--tune` writes a report with no score.
3. When the user already has a blueprint, or knows the tasks, run `desflow discover <log> --blueprint model.yaml --out measured.yaml` instead. It keeps the tasks and measures the numbers. `--task "Final check=inspect"` matches an activity to a task with another name.
4. Read `Fields` in the report. Tell the user which fields are invented, and which follow another. `--no-payloads` leaves the fields out, for a user who needs only waits and loads: `desflow explain` gives no load after a route that a field decides.
5. Read `Score`, or `Log Against a Run` without `--tune`. A distance at or below its `noise` shows no difference that chance could not make. Above it, name to the user the measure that differs. Give the user each distance beside its noise, in a table, and not only means of the log and of a run. A good score does not prove the answer to a question about a change.
6. After a change to the model, write its records to a new folder and run `desflow compare <log> <folder>` with the same column options. `--fields all` shows every field.
7. Tell the user what `Values Copied From the Log` lists before the blueprint is shared, because it can hold names of people. Names are no reason to fit the log another way: replace them in the blueprint with the names of roles, such as `plan_checkers`, after the command.
8. When the records need the column names of the log, add those names to the `payload` of each task, beside `activity` and `resource`, which `desflow compare` reads.
9. For a question about a change, run the discovered model with and without the change, at several seeds, and compare the two.

## From sample records or a schema

Use these steps when the user has example records, a JSON Schema or an Avro schema, and no log of a process.

1. Run `desflow payload <file> --out model.yaml`. It reads `.json`, `.jsonl`, `.csv`, `.parquet` and `.avsc` files. When the file holds several kinds of record, name the field that tells them apart, such as `--by event_type`.
2. Read what it prints. Tell the user which fields are invented, which need the `fake` extra to run, and what it assumed for a schema: the share of optional fields and of nulls.
3. Set the arrival. The file has a record about once a second, and the sample cannot say the real rate, so ask for it.
4. Join the kinds when the user needs it. An identifier that one kind takes from another becomes a `lookup`, because the command gives each kind its own.
5. Do not paste values of the sample into the blueprint. Records can hold names, and the command leaves out what only one record has.
