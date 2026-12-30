# Browser UI

The browser UI starts, watches, changes and stops runs, and edits schedules and secrets. It is at the address of the server, `http://127.0.0.1:8090` by default. The pages refresh by themselves. Times are in UTC, except in a run's log, which has the local time of the machine that ran it. The switch at the bottom left changes between light and dark colours.

______________________________________________________________________

## Address and Login

Open the address in a browser and log in. The user is `user` and the password is `password`, unless [`DESFLOW_USER` and `DESFLOW_PASSWORD`](https://jaehyeon.me/desflow/latest/server/settings/#server-variables) set others. By default the pages answer only on the machine that runs the server. [Access from Other Machines](https://jaehyeon.me/desflow/latest/server/team-access-and-workers/#access-from-other-machines) shows how to open them to a network. A browser stays logged in for 14 days.

______________________________________________________________________

## Overview

The first page shows the problems, the active runs and the next scheduled runs. Below them it lists the simulations with the results of their last runs, and starts a run of one with the model's own values.

**Needs attention** appears when there is something to do, each with its reason:

- a run that failed or was lost in the last 24 hours, or that does not respond;
- a schedule whose last due time could not be handled;
- a simulation or a folder in the storage that cannot be used;
- no worker, on a server whose runs [workers](https://jaehyeon.me/desflow/latest/server/team-access-and-workers/index.md) take.

A server with no simulation shows how to add the first one, with a button that adds an example.

______________________________________________________________________

## Simulation Page

**Start a run** opens a form with every parameter and the end, pace and seed of the run. An empty field keeps the model's own value, which the field shows. A time takes a unit, such as `12 min`, and a plain number is in seconds. Random arrivals have a rate per second, also when the model gives their mean: a rate is 1 divided by the seconds between two arrivals, so one every minute is 0.0167. A resource with [named units](https://jaehyeon.me/desflow/latest/build-a-model/resources-and-queues/individual-workers/#speeds-and-working-hours) has a speed for each unit, and a field that takes `true` or `false` for whether it is on duty. **One run is one sample.** Another seed gives another result, so do not decide on one run. [Trusting Results](https://jaehyeon.me/desflow/latest/learn/studies/trusting-results/index.md) shows how to run many with `desflow run --replications` and get a range.

The tabs are:

- **Model:** the graph of the arrivals, tasks and resources, with what [`desflow explain`](https://jaehyeon.me/desflow/latest/cli/explain/index.md) estimates before any run. Point at a part to see the way of an entity through it. Select it to see its parameters and estimates on the right. A resource is marked `OK`, `Busy` or `Overloaded`, and an overloaded one has a queue that grows without end. In the terminal, `desflow explain` calls the last two `CONGESTED` and `UNSTABLE`.
- **Runs:** its newest runs.
- **Versions:** each saved copy of its files, numbered from 1. The button beside the name says which version you look at. An upload makes a new version, and a run keeps the version it started with.
- **Files:** the files of that version.

______________________________________________________________________

## Runs

The list of runs has the newest first, with filters for the simulation, the status, the schedule and the time they ended. **Stop** ends an active run. The runs of a simulation are numbered from 1.

______________________________________________________________________

## Run Page

The page of a run shows its state from top to bottom:

- **Progress and figures:** how far it is, how many entities finished, how many are in the system, the busiest resource and the longest mean wait. A failed run shows its error here.
- **Graph:** the same graph as on the simulation's page, with the values of now. When the run has ended, it shows the counts and means of the whole run. Select a part to see its readings beside the estimates, and to change its parameters.
- **Charts:** the readings of the whole model, or of the part you selected in the graph. A dashed line marks each change of a parameter, so you can see what followed it. Point at a chart to read a value.

The tabs below the charts are:

- **All readings:** the last reading of each built-in statistic.
- **Parameters:** every parameter with its current value, with a field to change it.
- **Changes:** each change with its old and new value, its source, who made it and why.
- **Records:** the newest events, labels and changes, and buttons that download the records and the telemetry as CSV.
- **Log:** the last lines of what the run printed and logged.

After the end, **Run again** starts a run with the same values and seed. **Run again with changes** opens the start form with the same values but without the seed, so type the seed in to keep the same random numbers.

### Play a Run

When a run has ended, **Play the run** in its graph shows the run from the start. Each entity is a dot that moves from part to part. A part shows how many entities it has finished, how many of its units are busy and how many entities wait.

- Move the slider to a time, and choose the speed beside it.
- Point at a dot to see which entity it is and how long it has been there.
- Select a part to see its figures at the end of the run.

The server keeps the first 10,000 tasks or 50,000 changes of a run. Of a longer run, the player shows the first part and says so. Playing changes nothing in the run.

### Change a Parameter

While a run is active, type a new value, then press **Review changes**. The dialog lists the old and new values, and **Apply** sends them. **Undo** puts the old values back.

______________________________________________________________________

## Schedules

The list of schedules has the next due time, the last run with its status, and a switch for each. **New schedule** and **Edit** open a form with the fields of [Schedules](https://jaehyeon.me/desflow/latest/server/schedules/#add-a-schedule).

______________________________________________________________________

## Secrets

The list has the name of each secret and the simulations that get it, never its value. **New secret** and **Edit** open a form, as [Secrets and Passwords](https://jaehyeon.me/desflow/latest/server/secrets/#add-a-secret) shows.
