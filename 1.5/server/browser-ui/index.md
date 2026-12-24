# Browser UI

The pages are at the address of the server, `http://127.0.0.1:8090` by default. They refresh by themselves. All times are in UTC, except in a run's log, which has the server's local time.

______________________________________________________________________

## Simulations

The first page lists the simulations with their status, and starts a run of one with the model's own values. A folder in the storage that cannot be used is listed below the table with the reason.

______________________________________________________________________

## One Simulation

The page of a simulation has a list of its versions at the top right, and these tabs:

- **Start:** the end, the pace, the seed, the start times and every parameter. An empty field keeps the model's own value, which is shown beside it.
- **Graph:** the arrivals, tasks and resources, with the utilisation that [`desflow explain`](https://jaehyeon.me/desflow/latest/cli/explain/index.md) estimates, and the mean wait where a formula for it exists. A resource is green when it can keep up, orange when it is nearly full and red when its queue would grow without end.
- **Files:** the files of the chosen version.
- **Runs:** its newest runs.
- **Upload:** replaces its files with a new version.

______________________________________________________________________

## Runs

The list of runs has the newest first, with filters for the simulation and the status. **Stop** ends an active run.

______________________________________________________________________

## One Run

The top of the page has the status, how far the run is, its seed and who started it. An error, or a run that does not respond, is shown in red. The tabs are:

- **Charts:** a line for each telemetry name you choose, from the start of the run.
- **Statistics:** the last reading of each built-in statistic, in one table for each kind.
- **Parameters:** the current value of each parameter, with a field to change it.
- **Records:** the newest events, labels and changes, and buttons that download the records and the telemetry as CSV.
- **Changes:** each change with its old and new value, its source and who made it.
- **Log:** the last lines of what the run printed and logged.

______________________________________________________________________

## Schedules

The list of schedules has the next due time, the last run with its status, and a switch for each. **New schedule** and **Edit** open a form with the fields of [Schedules](https://jaehyeon.me/desflow/latest/server/schedules/#add-a-schedule).
