# Browser UI

The pages are at the address of the server, `http://127.0.0.1:8090` by default. They refresh by themselves. All times are in UTC, except in a run's log, which has the server's local time.

---

## Simulations

The first page lists the simulations with their status, and starts a run of one with the model's own values. A folder in the storage that cannot be used is listed below the table with the reason.

![The list of simulations: name, kind, version, status, and a Start button for each](../assets/server/simulations.png)

---

## One Simulation

The page of a simulation has a list of its versions at the top right, and these tabs:

- **Start:** the end, the pace, the seed, the start times and every parameter. An empty field keeps the model's own value, which is shown beside it.
- **Graph:** the arrivals, tasks and resources, with the utilisation that [`desflow explain`](../cli/explain.md) estimates, and the mean wait where a formula for it exists. A resource is green when it can keep up, orange when it is nearly full and red when its queue would grow without end.
- **Files:** the files of the chosen version.
- **Runs:** its newest runs.
- **Upload:** replaces its files with a new version.

![The Graph tab of the shop: orders go to the pack task, which uses the packers](../assets/server/graph.png)

---

## Runs

The list of runs has the newest first, with filters for the simulation and the status. **Stop** ends an active run.

![The list of runs with their status, the simulation time they reached and who started them](../assets/server/runs.png)

---

## One Run

The top of the page has the status, how far the run is, its seed and who started it. An error, or a run that does not respond, is shown in red. The tabs are:

- **Charts:** a line for each telemetry name you choose, from the start of the run.
- **Statistics:** the last reading of each built-in statistic, in one table for each kind.
- **Parameters:** the current value of each parameter, with a field to change it.
- **Records:** the newest events, labels and changes, and buttons that download the records and the telemetry as CSV.
- **Changes:** each change with its old and new value, its source and who made it.
- **Log:** the last lines of what the run printed and logged.

![The Charts tab of a run of the shop, with the queue length, the utilisation and the mean wait over time](../assets/server/run.png)

---

## Schedules

The list of schedules has the next due time, the last run with its status, and a switch for each. **New schedule** and **Edit** open a form with the fields of [Schedules](schedules.md#add-a-schedule).

![The list of schedules with their cron expression, time zone, next run and last run](../assets/server/schedules.png)
