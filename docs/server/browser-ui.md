# Browser UI

The pages are at the address of the server, `http://127.0.0.1:8090` by default. They refresh by themselves. Times are in UTC, except in a run's log, which has the local time of the machine that ran it. The switch at the bottom left changes between light and dark colours.

---

## Use a Colleague's Server

You need no installation and no terminal, only a browser. In the browser you try things out, and each run is one possible day. A decision needs many days, which your colleague runs with one command, as [Choose the Number of Workers](../how-to/analysis/how-many-people.md) shows.

Somebody has to make the model of your place first and upload it. Tell your colleague how often somebody comes, the shortest, the usual and the longest time the work takes, how many people work there, and how long you are open. The page above has a model that only needs these numbers. Then:

1. Ask your colleague for the address of the server, the user name and the password. The address above works only on the computer that runs the server.
2. Open the address, log in and select your simulation.
3. Select **Start a run**. Change what you want to try, such as 3 packers in place of 2 in the field **Units** of the packers, and start it. How often somebody comes is a rate per second: 0.01667 is one every minute, 0.00333 one every 5 minutes and 0.00167 one every 10 minutes.

    ![The form Start a run of shop: a field for each parameter with the model's own value in grey, and 600 typed as the end](../assets/server/first-run-start.png)

4. When it has ended, read **Longest mean wait** at the top. It is the average wait at the step where people wait longest.

---

## Overview

The first page answers three questions: does anything need attention, what runs now, and what starts next. Below them it lists the simulations with the results of their last runs, and starts a run of one with the model's own values.

![The Overview page: two running runs with their progress and busiest resource, the next scheduled runs, and the list of simulations](../assets/server/overview.png)

**Needs attention** appears when there is something to do, each with its reason:

- a run that failed or was lost in the last 24 hours, or that does not respond;
- a schedule whose last due time could not be handled;
- a simulation or a folder in the storage that cannot be used;
- no worker, on a server whose runs [workers](team-access-and-workers.md) take.

A server with no simulation shows how to add the first one, with a button that adds an example.

---

## One Simulation

**Start a run** opens a form with every parameter and the end, pace and seed of the run. An empty field keeps the model's own value, which the field shows. A time takes a unit, such as `12 min`, and a plain number is in seconds. Random arrivals have a rate per second, also when the model gives their mean: divide 1 by the seconds between two arrivals. One every minute is 0.01667, every 4 minutes 0.00417, every 5 minutes 0.00333 and every 10 minutes 0.00167. A resource with [named units](../user-guide/resources/named-units.md#speeds-and-working-hours) has a speed for each unit, and a field that takes `true` or `false` for whether it is on duty. **One run is one possible day.** Another seed gives another result, so do not decide on one run. [Trusting Results](../learn/studies/trusting-results.md) shows how to run many with `desflow run --replications` and get a range.

The tabs are:

- **Model:** the graph of the arrivals, tasks and resources, with what [`desflow explain`](../cli/explain.md) estimates before any run. Point at a part to see the way of an entity through it. Select it to see its parameters and estimates on the right. A resource is marked `OK`, `Busy` or `Overloaded`, and an overloaded one has a queue that grows without end. In the terminal, `desflow explain` calls the last two `CONGESTED` and `UNSTABLE`.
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

The tabs below the charts are:

- **All readings:** the last reading of each built-in statistic.
- **Parameters:** every parameter with its current value, with a field to change it.
- **Changes:** each change with its old and new value, its source, who made it and why.
- **Records:** the newest events, labels and changes, and buttons that download the records and the telemetry as CSV.
- **Log:** the last lines of what the run printed and logged.

After the end, **Run again** starts a run with the same values and seed. **Run again with changes** opens the start form with the same values but without the seed, so type the seed in to keep the same random numbers.

### Play a Run

When a run has ended, **Play the run** in its graph shows the run from the start. Each entity is a dot that moves from part to part. A part shows how many entities it has finished, how many of its units are busy and how many entities wait.

![A run of a shop that is being played: orders move between the tasks, all four packers are busy and orders wait for them](../assets/server/play.gif)

- Move the slider to a time, and choose the speed beside it.
- Point at a dot to see which entity it is and how long it has been there.
- Select a part to see its figures at the end of the run.

The server keeps the first 10,000 tasks or 50,000 changes of a run. Of a longer run, the player shows the first part and says so. Playing changes nothing in the run.

### Change a Parameter

While a run is active, type a new value, then press **Review changes**. The dialog lists the old and new values, and **Apply** sends them. **Undo** puts the old values back.

![A run of a shop: the queue for two packers grows, a third packer is added on the page, and the queue clears](../assets/server/live-change.gif)

---

## Schedules

The list of schedules has the next due time, the last run with its status, and a switch for each. **New schedule** and **Edit** open a form with the fields of [Schedules](schedules.md#add-a-schedule).

![The list of schedules with their cron expression, time zone, next run and last run](../assets/server/schedules.png)

---

## Secrets

The list has the name of each secret and the simulations that get it, never its value. **New secret** and **Edit** open a form, as [Secrets and Passwords](secrets.md#add-a-secret) shows.
