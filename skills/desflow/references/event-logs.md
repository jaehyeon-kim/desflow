# Building a model from an event log

Use these steps when the user has a log of a real process: one row for each activity of a case, with its end time, and if possible its start time and who did it.

1. Look at the columns first. The defaults are `case_id`, `activity`, `start_time`, `end_time`, `enabled_time` and `resource`. Name any other with `--case`, `--activity`, `--start`, `--end`, `--enabled` and `--resource`, and give `--timezone` when the times have none. CSV, Parquet, JSON Lines and XES files work, and so does a folder that a desflow run wrote.
2. Run `desflow discover <log> --out model.yaml --report report.md`, and read the report. When more than a few cases do not fit the order, lower `--noise` from its default of 0.2 in steps, such as 0.1, until the steps the user knows to be real are there. The command needs the `fit` extra: `pip install "desflow[fit]"`.
3. When the user already has a blueprint, or knows the tasks, run `desflow discover <log> --blueprint model.yaml --out measured.yaml` instead. It keeps the tasks and measures the numbers. `--task "Final check=inspect"` matches an activity to a task with another name.
4. Read `Log Against a Run` in the report. A distance at or below its `noise` is as close as the log is to itself. Above it, name to the user the measure that differs.
5. After a change to the model, write its records to a new folder and run `desflow compare <log> <folder>` with the same column options.
6. Tell the user what `Values Copied From the Log` lists before the blueprint is shared, because it can hold names of people. Names are no reason to fit the log another way: replace them in the blueprint with the names of roles, such as `plan_checkers`, after the command.

Do not write a script that fits a log by hand when these commands read it.
