# Browser UI

The pages are at the address of the server, `http://127.0.0.1:8090` by default. They refresh by themselves. Times are in UTC, except in a run's log, which has the local time of the machine that ran it. The switch at the bottom left changes between light and dark colours.

---

## Use a Colleague's Server

You need no installation and no terminal, only a browser. Somebody has to make the model of your place first and upload it. Give your colleague four numbers: how often somebody comes, how long the work takes, how many people work there, and how long you are open. [How Many People Do I Need?](../how-to/analysis/how-many-people.md) has a model that only needs these numbers. Then:

1. Ask your colleague for the address of the server, the user name and the password. The address above works only on the computer that runs the server.
2. Open the address, log in and select your simulation.
3. Select **Start a run**. Change what you want to try, such as 3 nurses in place of 2 in the field **Units** of the nurses, and start it.
4. When it has ended, read **Longest mean wait** at the top. It is the average wait at the step where people wait longest.

One run is one possible day. For a decision, ask your colleague to run the model many times, as [Trusting Results](../learn/studies/trusting-results.md) explains.

---

## Overview

The first page answers three questions: does anything need attention, what runs now, and what starts next. Below them it lists the simulations with the results of their last runs, and starts a run of one with the model's own values.

![The Overview page: two running runs with their progress and busiest resource, the next scheduled runs, and the list of simulations](../assets/server/overview.png)

**Needs attention** appears when there is something to do, each with its reason:

- a run that failed or was lost in the last 24 hours, or that does not respond;
- a schedule whose last due time could not be handled;
- a simulation or a folder in the storage that cannot be used;
- no worker, on a server whose runs [workers](workers.md) take.

A server with no simulation shows how to add the first one, with a button that adds an example.

---

## One Simulation

**Start a run** opens a form with every parameter and the end, pace and seed of the run. An empty field keeps the model's own value, which the field shows. A time takes a unit, such as `12 min`, and a plain number is in seconds. Random arrivals have a rate per second, also when the model gives their mean: divide 1 by the seconds between two arrivals. One every minute is 0.01667, every 4 minutes 0.00417, every 5 minutes 0.00333 and every 10 minutes 0.00167. A resource with [named units](../user-guide/resources/named-units.md#speeds-and-working-hours) has a speed for each unit, and a field that takes `true` or `false` for whether it is on duty. **One run is one possible day.** Another seed gives another result, so do not decide on one run. [Trusting Results](../learn/studies/trusting-results.md) shows how to run many with `desflow run --replications` and get a range.

The tabs are:

- **Model:** the graph of the arrivals, tasks and resources, with what [`desflow explain`](../cli/explain.md) estimates before any run. Point at a part to see the way of an entity through it. Select it to see its parameters and estimates on the right. A resource is marked `OK`, `Busy` or `Overloaded`, and an overloaded one has a queue that grows without end.
- **Runs:** its newest runs.
- **Versions:** each saved copy of its files, numbered from 1. The button beside the name says which version you look at. An upload makes a new version, and a run keeps the version it started with.
- **Files:** the files of that version.

![The Model tab of the shop: orders go to the pack task, which uses two packers that are 75% used](../assets/server/simulation.png)

---

## Runs

The list of runs has the newest first, with filters for the simulation, the status, the schedule and the time they ended. **Stop** ends an active run. The runs of a simulation are numbered from 1.

![The list of runs with their status, the simulation time they reached and who started them](../assets/server/runs.png)

---

## One Run

The page of a run shows its state from top to bottom:

- **Progress and figures:** how far it is, how many entities finished, how many are in the system, the busiest resource and the longest mean wait. A failed run shows its error here.
- **Graph:** the same graph as on the simulation's page, with the values of now. When the run has ended, it shows the counts and means of the whole run. Select a part to see its readings beside the estimates, and to change its parameters.
- **Charts:** the readings of the whole model, or of the part you selected in the graph. A dashed line marks each change of a parameter, so you can see what followed it. Point at a chart to read a value.

![The page of a run of the shop: the queue for the packers grows until a third packer is added, which a dashed line marks in each chart](../assets/server/run.png)

To change a parameter, type a new value, then press **Review changes**. The dialog lists the old and new values, and **Apply** sends them. **Undo** puts the old values back.

The tabs below the charts are:

- **All readings:** the last reading of each built-in statistic.
- **Parameters:** every parameter with its current value, with a field to change it.
- **Changes:** each change with its old and new value, its source, who made it and why.
- **Records:** the newest events, labels and changes, and buttons that download the records and the telemetry as CSV.
- **Log:** the last lines of what the run printed and logged.

After the end, **Run again** starts a run with the same values and seed. **Run again with changes** opens the start form with the same values but without the seed, so type the seed in to keep the same random numbers.

---

## Schedules

The list of schedules has the next due time, the last run with its status, and a switch for each. **New schedule** and **Edit** open a form with the fields of [Schedules](schedules.md#add-a-schedule).

![The list of schedules with their cron expression, time zone, next run and last run](../assets/server/schedules.png)

---

## Secrets

The list has the name of each secret and the simulations that get it, never its value. **New secret** and **Edit** open a form, as [Secrets and Passwords](secrets.md#add-a-secret) shows.
