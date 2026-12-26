# Event Logs

An event log is a table of what a real process did: which step, for which case, when, and by whom. Many systems keep one, such as an order system, a ticket system or a hospital's records. desflow reads such a log and writes a model from it, and measures how close a model's records are to the log. This page describes the logs it reads, the two commands, what the report says, and how each number is found.

______________________________________________________________________

## What It Is

Each row of a log is one **activity**: one step of one **case**, such as the repair of device 17. A case is the thing that goes through the process, and it becomes an entity of the model. Two commands work on logs:

- **`desflow discover`** writes a blueprint from a log: the tasks and their order, the service times, the arrivals, the resources and the opening hours. With `--blueprint`, it keeps the tasks of a blueprint you wrote and measures only its numbers.
- **`desflow compare`** measures how far one log is from another, usually a real log from the records of a run.

Finding a process in its log is called **process mining**. [Build a Model from a Log](https://jaehyeon.me/desflow/latest/how-to/analysis/build-from-a-log/index.md) uses both commands on a repair desk, from the log to a question about its staff. `desflow discover` fits distributions, so it needs the `fit` extra: `pip install "desflow[fit]"`. `desflow compare` is part of the base install. For either, a Parquet log needs the `parquet` extra.

______________________________________________________________________

## How to Use It

### Prepare the Log

A log is a CSV, Parquet, JSON Lines or XES file. XES is the standard XML format of process mining tools. It can also be a folder of Parquet or JSON Lines files. In every format but XES, each row is one activity, with these columns:

| Column         | Holds                                                                                 | Option for another name |
| -------------- | ------------------------------------------------------------------------------------- | ----------------------- |
| `case_id`      | the case, such as an order number                                                     | `--case`                |
| `activity`     | the name of the step                                                                  | `--activity`            |
| `end_time`     | when it ended                                                                         | `--end`                 |
| `start_time`   | when it started, if the log has it                                                    | `--start`               |
| `enabled_time` | when it could have started, such as when a ticket joined the queue, if the log has it | `--enabled`             |
| `resource`     | the person or machine that did it, if the log has it                                  | `--resource`            |

A time is an ISO 8601 text, such as `2026-03-02T09:00:00`, or a Parquet timestamp. `--timezone` names the zone of times that have none, and of the hours of the day, such as `Australia/Sydney`. It is UTC by default. Any other column is kept as an attribute of the activity.

The more a log holds, the more the model rests on measurements:

| The log has no              | What happens                                                                                                                           |
| --------------------------- | -------------------------------------------------------------------------------------------------------------------------------------- |
| `start_time`                | each start is estimated as the later of two times: when the case's activity before it ended, and when its resource ended its last work |
| `resource`                  | each activity gets a pool of its own, as large as the most of them that ran at once                                                    |
| `start_time` and `resource` | a service time includes the time the case waited, and the model has no pools                                                           |
| `enabled_time`              | an activity could have started when the activity before it ended                                                                       |

A row with no end time is an activity that has not finished. It is left out, and the report counts such rows. Any other row that cannot be read stops the command, and the message names the first one.

The records of a desflow run are a log too, with no column names to give. Point the command at the file or the folder a sink wrote. An activity is named by the `activity` field of a task's payload, or else by the task, and its resource by the payload's `resource` field.

### Discover a Model

`desflow discover` writes `discovered.yaml`, or the file `--out` names, and prints a report, or writes it to `--report`:

```bash
# Write shop.yaml and shop.md from a log whose case column is order_id
desflow discover orders.csv --case order_id --out shop.yaml --report shop.md
```

Read the report before you use the model. It has these parts:

- **Cases:** how many cases the log has, and how many take an order of activities that the model does not allow.
- **Order of Activities:** the order that was found, and the share of each branch. A branch is written as a condition when an attribute of the case decides it, such as `attr.tier == 'gold'`.
- **Arrivals, Service Times and Pools:** each distribution with the number of times it was fitted to, and each pool with its members, its units and its hours.
- **Waits by Cause:** the hours that cases waited before each activity: while the pool was closed, while it was busy, while others were served first, and with no cause the log shows.
- **Case Attributes:** the attributes with few values, which each case of the model draws.
- **Values Copied From the Log:** what of the log itself is in the blueprint, such as names of activities and the name of a person who works alone. Check it before you share the file.
- **Log Against a Run:** the model is run once and compared with the log, as [Compare Two Logs](#compare-two-logs) describes. `--no-run` leaves it out.
- **Notes:** what to know about how the numbers were found, such as start times that were estimated.

Two options change the order that is found. `--noise` is the share below which a rare step is left out, 0.2 by default. `--overlap` is the share of cases in which the times of two activities must overlap for them to run in parallel, 0.1 by default.

### Measure a Model You Wrote

When you know the process, write its tasks yourself and let the log give the numbers:

```bash
desflow discover orders.csv --blueprint draft.yaml --out shop.yaml
```

The services, the capacity of the resources, the arrival and the weights of the branches are replaced. When the log has opening hours and the blueprint has no `scenario`, desflow also writes the `scenario`, the start time and zone of the simulation, and the length of the run. Everything else stays. The report lists each number before and after, the activities that no task has, and the tasks that the log never shows. An activity is matched to the task whose payload's `activity`, or whose own name, is the same, with capitals and spaces made alike. `--task "Final check=inspect"` matches one that has another name.

### Compare Two Logs

```bash
desflow compare orders.csv records/
```

It prints one row for each measure. A distance of 0 means equal:

| Row                | What is compared                                               | Unit          |
| ------------------ | -------------------------------------------------------------- | ------------- |
| `order`            | the shares of each three activities in a row                   | 0 to 1        |
| `arrival_gaps`     | the gaps between the arrivals of cases                         | minutes       |
| `arrivals_by_hour` | the arrivals in each hour of the week                          | cases an hour |
| `cycle_time`       | the time from a case's arrival to its last end                 | minutes       |
| `resource_use`     | the units of each pool that are busy, in each hour of the week | busy units    |

The order is that of the start times. Activities that start at the same moment are put in the order of their names, so the order of the rows in the file does not count.

The **noise** column is the same distance between the first and the second half of the first log's cases. A real process differs from itself by about that much, so a distance near the noise is as close as a model can be expected to come. The rows by hour of the week have a noise only when the log covers two weeks. There is no total, because the rows have different units.

A real log often names people where a model names pools. `--pools pools.yaml` says who is in which pool, such as `clerks: [Ann, Bob]`. `--ignore` leaves an activity out of both logs, and `--json` prints the result as JSON.

______________________________________________________________________

## How It Works

**Order.** desflow uses the Inductive Miner, a method that splits the activities into groups again and again: a choice, a sequence, a parallel block or a loop. The result is a tree, printed in the report. `seq` is a sequence, `xor` a choice, `par` a parallel block, `loop` a part that can repeat, and `tau` a branch with no activity. Such a tree always gives a model in which each case can reach its end. When no split is found, the method leaves out the rare steps, as `--noise` sets, and tries again. When the log has start times, activities whose times overlap are parallel.

**Tasks.** Each activity becomes one task with its name in lower case. A choice becomes `next` with `weights` or `when`, a parallel block a task that waits for its child flows, and a loop a `next` that goes back.

**Service times.** The time of an activity is the time its pool was open between its start and its end. The families of [Arrivals and Services](https://jaehyeon.me/desflow/latest/user-guide/model-parts/arrivals-and-services/index.md) are fitted to these times. With few values, or when no family is close, the times are written as an `empirical` histogram, and the report says so.

**Pools and hours.** Resources that do mostly the same activities are one pool. Its units are those that work at once, and its hours are the hours of the week in which it does. When pools or arrivals have hours, the model gets one `scenario` step for each opening and closing. The run has one more week, in which no case arrives, so the `Load over the run` of `desflow explain` is lower than the load of the weeks with arrivals.

**Waits.** A wait that no closed or busy pool explains becomes a delay when at least half of the cases have it and its mean is more than 5% of the time from arrival to end. The delay is a task of its own with no resource, named after the activity it delays. When a pool serves some cases first, its queue becomes a `priority` queue.

______________________________________________________________________

## Stability and Limits

- **Draws differ from the log.** A discovered model draws its own cases, so one run is one possible month, not the month of the log. Compare more than one run before you rely on a result, as [Replications](https://jaehyeon.me/desflow/latest/user-guide/results/replications/index.md) shows.
- **One kind of case.** Each activity belongs to one case. A log in which one delivery belongs to several orders has to be split first.
- **Workers of a pool are alike.** The model does not say that one person is faster than another, or that work is done in batches.
- **Payloads.** The tasks publish the name of the activity and its pool. Attributes with few values are drawn for each case. Other fields of the log are named in the report and are not in the model.
- **`--blueprint` reads plain YAML.** A file with a tag such as `!include` or `!python` is refused, because it could not be written again. Comments are not kept.
- **A payload with only a status.** In the records of a run, a task with no service whose payload is only `status`, with one of desflow's own values such as `queued`, looks like a status record. Give the payload another field, such as `activity`.
- **`compare --json` is experimental.** Its shape can change in 1.x.
