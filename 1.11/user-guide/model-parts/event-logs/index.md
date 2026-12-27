# Event Logs

An event log is a table of what a real process did: which step, for which case, when, and by whom. Many systems keep one, such as an order system, a ticket system or a hospital's records. desflow reads such a log and writes a model from it, with the same steps, times and fields, and measures how close a model's records are to the log. This page describes the logs it reads, the commands, what the report says, and how each number and each field is found.

______________________________________________________________________

## What It Is

Each row of a log is one **activity**: one step of one **case**, such as the repair of device 17. A case is the thing that goes through the process, and it becomes an entity of the model. Three commands work on data from a real process:

- **`desflow discover`** writes a blueprint from a log: the tasks and their order, the service times, the arrivals, the resources, the opening hours and the fields of each record. With `--blueprint`, it keeps the tasks of a blueprint you wrote and measures only its numbers. With `--tune`, it also chooses its own settings and scores the model.
- **`desflow compare`** measures how far one log is from another, usually a real log from the records of a run.
- **`desflow payload`** writes a blueprint from sample records or a schema, when there is no log.

Finding a process in its log is called **process mining**. [Build a Model from a Log](https://jaehyeon.me/desflow/latest/how-to/analysis/build-from-a-log/index.md) goes from the log of a repair desk to a question about its staff.

`desflow discover` needs the `fit` extra: `pip install "desflow[fit]"`. So do `desflow compare` on logs with fields, unless you add `--fields none`, and `desflow payload` on 20 or more records with numbers, or on 100 or more records of any sort. A Parquet file needs the `parquet` extra, and a blueprint that invents names or texts needs the `fake` extra to run.

______________________________________________________________________

## How to Use It

### Prepare the Log

A log is a CSV, Parquet, JSON Lines or XES file. XES is the standard XML format of process mining tools. It can also be a folder of Parquet or JSON Lines files, a file in [cloud storage](#read-a-log-from-another-system), rows in PostgreSQL, Iceberg or Kafka, or a log with [several kinds of object](#read-a-log-with-several-kinds-of-object). In every file but XES and those logs, each row is one activity, with these columns:

| Column         | Holds                                                                                 | Option for another name |
| -------------- | ------------------------------------------------------------------------------------- | ----------------------- |
| `case_id`      | the case, such as an order number                                                     | `--case`                |
| `activity`     | the name of the step                                                                  | `--activity`            |
| `end_time`     | when it ended                                                                         | `--end`                 |
| `start_time`   | when it started, if the log has it                                                    | `--start`               |
| `enabled_time` | when it could have started, such as when a ticket joined the queue, if the log has it | `--enabled`             |
| `resource`     | the person or machine that did it, if the log has it                                  | `--resource`            |

A time is an ISO 8601 text, such as `2026-03-02T09:00:00`, or a Parquet timestamp. `--timezone` names the zone of times that have none, and of the hours of the day, such as `Australia/Sydney`. It is UTC by default. Any other column is a field of the activity's records, as [Fields](#fields) describes.

The more a log holds, the more the model rests on measurements:

| The log has no              | What happens                                                                                                                           |
| --------------------------- | -------------------------------------------------------------------------------------------------------------------------------------- |
| `start_time`                | each start is estimated as the later of two times: when the case's activity before it ended, and when its resource ended its last work |
| `resource`                  | each activity gets a pool of its own, as large as the most of them that ran at once                                                    |
| `start_time` and `resource` | a service time includes the time the case waited, and the model has no pools                                                           |
| `enabled_time`              | an activity could have started when the activity before it ended                                                                       |

A row with no end time is an activity that has not finished. It is left out, unless you [start from the open cases](#start-from-the-open-cases), and the report counts such rows. Any other row that cannot be read stops the command, and the message names the first one.

The records of a desflow run are a log too, with no column names to give. Point the command at the file or the folder a sink wrote. An activity is named by the `activity` field of a task's payload, or else by the task, and its resource by the payload's `resource` field.

### Read a Log from Another System

Every command that takes a log also takes a path in cloud storage: `s3://` for S3, `gs://` for Google Cloud Storage and `abfs://` for Azure. It can name any kind of log file, or a folder:

```bash
desflow discover s3://shop/orders.parquet --case order_id --out shop.yaml
```

For rows in a database, a table or a topic, write a small YAML file that says where they are, and give the file in place of the log. `columns` names the columns, and an option such as `--case` wins over it:

```yaml
# A log in PostgreSQL, for desflow discover, compare and payload
type: Postgres

dsn: ${SHOP_DSN}  # such as postgresql://reader:password@db:5432/shop

query: select order_id, step, started, ended, clerk from order_steps

# The columns that have another name than the default
columns: {case: order_id, activity: step, start: started, end: ended, resource: clerk}
```

A `json` or `jsonb` column is read as nested fields. It needs the `postgres` extra.

```yaml
# A log in an Iceberg table
type: Iceberg

table: shop.order_steps

catalog: {type: rest, uri: "http://127.0.0.1:8181"}  # PyIceberg's catalog properties

filter: end_time >= '2026-10-01T00:00:00+00:00'  # may be left out
```

`filter` is a row filter of PyIceberg, so files that cannot match are not read. It needs the `iceberg` extra.

```yaml
# A log in a Kafka topic, one activity in each message
type: Kafka

topic: order-steps

bootstrap_servers: 127.0.0.1:9092

# For messages that are not JSON
deserializer: {type: confluent_avro, registry_url: "http://127.0.0.1:8081"}
```

Each message is an object with the columns as its fields. desflow reads from the oldest message to the newest one at the start, in no consumer group, so it commits nothing and the other readers of the topic notice nothing. It leaves out what an aborted transaction wrote, unless `config` sets `isolation_level: read_uncommitted`. `ssl` and `sasl_oauth_token_provider` are those of the [Kafka sink](https://jaehyeon.me/desflow/latest/user-guide/live-runs-and-connectors/egress/#kafka), and `config` holds other settings of the consumer. It needs the `kafka` extra, or `confluent` or `glue` for a schema registry.

```yaml
# A log file in an S3 store that is not that of AWS
type: Storage

path: s3://shop/order_steps.parquet

filesystem:
  type: s3
  endpoint_override: http://127.0.0.1:8333
  access_key: ${STORE_KEY}
  secret_key: ${STORE_SECRET}
```

This form is for a store that needs an address or keys of its own. `filesystem` is that of the [Parquet sink](https://jaehyeon.me/desflow/latest/user-guide/live-runs-and-connectors/egress/#parquet-and-json-lines). It needs the `parquet` extra, as a path does.

A column of any type can be a field: a time of day is read as text, an interval as its seconds, and bytes as text.

`${NAME}` is a variable of the environment, so no password is in the file. Neither the blueprint, nor the report, nor an error message holds the value of one.

### Read a Log with Several Kinds of Object

In many processes one event concerns several things: an order has items that are picked one by one, and one van delivers several orders. OCEL 2.0 is the standard format for such a log, as JSON (`.jsonocel`, `.json`), XML (`.xmlocel`, `.xml`) or SQLite (`.sqlite`, `.sqlite3`). `--object` names the kind that is the case:

```bash
desflow discover orders.jsonocel --object order --out shop.yaml
```

Without it, the command stops and lists the kinds, each with its number of objects. What becomes of the others depends on their links to the cases, in the events and between the objects:

| Each object of the kind                          | Example                               | In the model                                                                                                   |
| ------------------------------------------------ | ------------------------------------- | -------------------------------------------------------------------------------------------------------------- |
| belongs to one case, and a case can have several | the items of an order                 | a flow of its own: the case starts one child flow for each item and waits for all of them                      |
| belongs to several cases                         | a van with many orders, or a customer | its events are events of the cases that are with it at that time, and can be found as [batches](#how-it-works) |
| belongs to one case, and a case has one          | the invoice of an order               | its events are events of the case                                                                              |
| has no link to a case                            | a price list                          | left out, and counted in the report                                                                            |

A van goes on several trips, so the times decide which orders its `Drive` belongs to. An order is with the van from its first event that names both. It leaves when the van has an event after the last one that names both and a later order then joins. A customer orders again and again, and an event such as a call belongs to the orders of that customer that have not ended. desflow takes a kind of object for one like a customer when fewer than 90% of its cases are with the object at one of its own events. An event that fits no case is left out, and the report counts it.

An event that names a case and its items is an event of the case. One that names two kinds of item, such as a product put in a carton, is counted for one of the two. The number of items of a case, and their values, are drawn as the log has them. The records of an item have the key of the case with the kind and the number of the item, such as `cases-17-item-2`, so `desflow compare` finds the items of a run again. Give it the same `--object`.

Events of OCEL have one time, so the starts are estimated as for any log without them. `--resource` names an attribute of the events, or the kind of object that does the work, such as `worker` or `van`. Name it when you ask what a van or a machine can do, because without it the model has no limit on how many are at work. An object's value can change with time, and a case gets the one that holds at its first event.

### Discover a Model

`desflow discover` writes `discovered.yaml`, or the file `--out` names, and prints a report, or writes it to `--report`:

```bash
# Write shop.yaml and shop.md from a log whose case column is order_id
desflow discover orders.csv --case order_id --out shop.yaml --report shop.md
```

Read the report before you use the model. It has these parts:

- **Cases:** how many cases the log has, and how many take an order of activities that the model does not allow.
- **Order of Activities:** the order that was found, and the share of each branch. A branch is written as a condition when an attribute of the case decides it, such as `attr.tier == 'gold'`.
- **Arrivals, Service Times and Pools:** each distribution with the number of times it was fitted to, and each pool with the number of its members, its units and its hours. With `--no-payloads` the members are named.
- **Batches:** each activity that is done for several cases at once, the size of its batches and what starts one.
- **Workers**, with `--workers-differ`: the speed and the hours of each worker.
- **Waits by Cause:** the hours that cases waited before each activity: while the pool was closed, while it was busy, while others were served first, for the rest of a batch, and with no cause the log shows.
- **Open Cases**, with `--open-at`: the cases that the run starts with, and when each is expected to end.
- **Fields:** each field of the records, what kind it is, how the model writes it, and which other field it follows.
- **Values Copied From the Log:** what of the log itself is in the blueprint, such as names of activities, the name of a person who works alone, and the categories of a field. Check it before you share the file.
- **Log Against a Run:** the model is run once and compared with the log, as [Compare Two Logs](#compare-two-logs) describes. `--no-run` leaves it out.
- **Notes:** what to know about how the numbers were found, such as start times that were estimated.

`--no-payloads` leaves the fields out, so a task writes only the name of the activity and its pool. An attribute that decides a route or who is served first is still written.

Two options change the order that is found. `--noise` applies where no order is found with every step: a step that follows another less often than this share of the most frequent next step is then left out. It is 0.2 by default. `--overlap` makes two activities parallel when their times overlap in more than this share of the cases of the rarer one. It is 0.1 by default.

`--workers-differ` gives the workers of a pool a speed and hours of their own, as [named units](https://jaehyeon.me/desflow/latest/user-guide/resources/units-and-queues/#named-units), where they differ. The log has to name who did each activity. The workers are `worker_1`, `worker_2` and so on, unless you add `--no-payloads`. A worker who gets the harder cases looks slow, so do not judge a person by a speed.

### Start from the Open Cases

A model usually starts with no case. `--open-at` starts it at a time in the log, with the cases that were open then, so a run answers when they will end:

```bash
desflow discover orders.csv --open-at 2026-03-16T09:00 --out today.yaml --report today.md
```

Only what was known at that time is read: the service times are measured on the activities that had ended, and the order on the cases that had. A row with a start and no end is an activity that is under way, and one with only `enabled_time` is one that waits. In a log with neither, desflow cannot see what is under way, so it takes each open case to wait for its next activity, and the expected ends are late by up to one service. The part Open Cases of the report gives the expected end of each case, as the mean of 10 runs with the earliest and the latest. A case that has not ended in one of the runs gets no end from that run, and the report says so. The cases are in the [`start_state`](https://jaehyeon.me/desflow/latest/user-guide/time-and-pacing/run-length/#start-with-open-work) of the blueprint, with their keys and the values of their fields, so read it before you share it.

A case with nothing under way counts as open when most other cases went on after the same activity, and it has not waited longer than 99% of them. A case whose steps do not fit the order is put at the task that matches its last ones best, and the report counts these. `--open-at` takes no `--tune` and no `--blueprint`, and no log whose items have activities of their own.

### Tune and Score the Model

The defaults of `desflow discover` fit many logs, and not every one. `--tune` tries other settings and keeps those that bring runs of the model closer to the log. It needs a log of at least 200 cases:

```bash
# Use at most 60 runs to choose, four at a time
desflow discover orders.csv --tune --runs 60 --workers 4 --out shop.yaml --report shop.md
```

The report gets two more parts. **Tuning** lists each setting before and after, and why. **Score** compares the model with the last fifth of the cases, which had no part in the choice. Each distance is the mean of ten runs with its 95% interval, beside the same distance for the default settings and for a model with exponential times. The verdict compares it with the noise of the log: a distance at or below the noise shows no difference that chance could not make, and one of more than 3 times the noise names the part of the model to look at.

A setting that you give yourself, such as `--noise 0.1`, is kept and not tuned. `--tune` also works with `--blueprint`, where it tunes the arrivals and the hours. The result is the same for any number of workers.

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

| Row                        | What is compared                                                                        | Unit          |
| -------------------------- | --------------------------------------------------------------------------------------- | ------------- |
| `order`                    | the shares of each three activities in a row                                            | 0 to 1        |
| `arrival_gaps`             | the gaps between the arrivals of cases                                                  | minutes       |
| `arrivals_by_hour`         | the arrivals in each hour of the week                                                   | cases an hour |
| `cycle_time`               | the time from a case's arrival to its last end                                          | minutes       |
| `resource_use`             | the units of each pool that are busy, in each hour of the week                          | busy units    |
| `batch_size Bake`          | the sizes of the batches of an activity that the first log does in batches, here `Bake` | cases         |
| `field Pay.amount`         | the values of one field of an activity, here the amount of `Pay`                        | 0 to 1        |
| `field Pay.amount by tier` | the same inside each value of the field that it follows, here the tier of the customer  | 0 to 1        |

The order is that of the start times. Activities that start at the same moment are put in the order of their names, so the order of the rows in the file does not count.

The **noise** column is the same distance between the first and the second half of the first log's cases. A real process differs from itself by about that much, so a distance at or below the noise is no evidence of a difference. The rows by hour of the week have a noise only when the log covers two weeks. There is no total, because the rows have different units.

A log can have many fields, so the table shows the ten that are farthest above their noise. `--fields all` shows every field, and `--fields none` shows none. A row that has only the plain form near 0 and the `by` form far from it means that the values are right and belong to the wrong records.

A real log often names people where a model names pools. `--pools pools.yaml` says who is in which pool, such as `clerks: [Ann, Bob]`. `--ignore` leaves an activity out of both logs, and `--json` prints the result as JSON.

### Write a Payload Without a Log

`desflow payload` reads sample records, a JSON Schema or an Avro schema, and writes a blueprint that makes such records:

```bash
desflow payload events.jsonl --by event_type --out events.yaml
```

`--by` names the field that tells the kinds of record apart, and each kind gets a task. [Payloads from Your Data](https://jaehyeon.me/desflow/latest/how-to/generate-data/payloads-from-your-records/index.md) works through both forms.

______________________________________________________________________

## How It Works

**Order.** desflow uses the Inductive Miner, a method that splits the activities into groups again and again: a choice, a sequence, a parallel block or a loop. The result is a tree, printed in the report. `seq` is a sequence, `xor` a choice, `par` a parallel block, `loop` a part that can repeat, and `tau` a branch with no activity. Such a tree always gives a model in which each case can reach its end. When no split is found, the method leaves out the rare steps, as `--noise` sets, and tries again. When the log has start times, activities whose times overlap are parallel.

**Tasks.** Each activity becomes one task with its name in lower case. A choice becomes `next` with `weights` or `when`, a parallel block a task that waits for its child flows, and a loop a `next` that goes back.

**Service times.** The time of an activity is the time its pool was open between its start and its end. The families of [Arrivals and Services](https://jaehyeon.me/desflow/latest/user-guide/model-parts/arrivals-and-services/index.md) are fitted to these times. With few values, or when no family is close, the times are written as an `empirical` histogram, and the report says so.

**Pools and hours.** Resources that do mostly the same activities are one pool. Its units are those that work at once, and its hours are the hours of the week in which it does. When pools or arrivals have hours, the model gets one `scenario` step for each opening and closing. The run has one more week, in which no case arrives, so the `Load over the run` of `desflow explain` is lower than the load of the weeks with arrivals.

**Waits.** A wait that no closed or busy pool explains becomes a delay when at least half of the cases have it and its mean is more than 5% of the time from arrival to end. The delay is a task of its own with no resource, named after the activity it delays. When a pool serves some cases first, its queue becomes a `priority` queue.

**Batches.** An activity is a batch when one resource starts it for several cases at the same time, ends them together and starts nothing else of it then. At least half of the activity must be done so, and at least three times as much as when its times are moved at random, because a log that is rounded to hours makes work look simultaneous that was not. For the same reason, a service that is shorter than the step the times are rounded to is never a batch when that step is a minute or more. Where the log leaves the question open, the report names the activity, and you add the `batch` yourself when you know that there is one. The task gets a [`batch`](https://jaehyeon.me/desflow/latest/how-to/modelling/serve-entities-together/index.md), which starts by the rule that fits the log:

- the batch is full;
- its first case has waited long enough;
- the resource is free, and takes everything that waits.

When none fits, a size and a wait are assumed, and the report says so. Cases that a resource saves up during its hours and then does one after another are only reported.

**Workers who differ.** The speeds of a pool are measured together with the times of its activities, so a worker who does the long activities is not taken for a slow one. A speed of 1 is the mean of the pool, and a worker gets another one only when it is more than 2 standard errors away and has at least 20 measured services. A pool keeps `current_cap` when its workers are alike, when it has one, or when one of them does several activities at once.

### Fields

Each column that is not the case, the activity, a time or the resource becomes a generator. The first kind that fits is taken:

| The values are                                                           | The model writes                                                                                      |
| ------------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------- |
| the case itself                                                          | the key of the entity                                                                                 |
| UUIDs                                                                    | a new UUID                                                                                            |
| emails, IP addresses, phone numbers, street addresses or names of people | invented ones                                                                                         |
| names of people that many cases share, such as the staff                 | labels such as `person_1`, with their shares                                                          |
| one value                                                                | that value                                                                                            |
| a fixed text with a number that rises, such as `T-00017`                 | a counter with the same text                                                                          |
| times                                                                    | a time, with the measured offset from the end of the activity                                         |
| true and false                                                           | true or false, with the measured share                                                                |
| a few values that each occur often                                       | a choice with their shares                                                                            |
| other numbers                                                            | a fitted distribution, or a histogram; with fewer than 20 values, an even draw between rounded limits |
| texts of one form, such as `K-4821`                                      | texts of that form                                                                                    |
| any other text                                                           | invented text                                                                                         |

Lists and nested fields are followed, and so are the shares of records in which a field is null or missing.

**Where a value belongs.** A value that is the same in all records of a case is drawn once, at the arrival. One that an activity changes, such as a status, is set by the task of that activity. A route that a field decides becomes a condition, such as `attr.verdict == 'repair'`.

**Fields that belong together.** When one field moves with another, such as a cost with the kind of device, the model draws it separately for each value of the other one. This needs at least 100 records of the activity. A total that is the product or the sum of two numbers is computed. A field that repeats the identifier of an earlier case looks that record up.

**What is copied.** A text of the log is written into the blueprint only when at least 5 cases have it, and so is a number that is the only value of a field or one of a few. The names of fields follow the same rule in a JSON Lines log, where a few cases can have a field that no other has. Every column of a table is written. Three things are written however rare they are: the names of activities, the name of a pool's only member, and whole numbers of one digit. The highest and the lowest number of the log are not written when they are rare, because one unusual amount can identify a person. Only 0, 1 and 100 can be, as the ends of a share and of a percentage. After the blueprint is written, desflow looks each of its texts up in the log again, and stops when one breaks the rule. With `--open-at`, the keys and the field values of the open cases are written too, however rare they are, because the run starts with those cases. The rule lowers the risk that a file names a person and does not remove it, because a rare order of activities can identify one as well. Read the list in the report.

### Tuning

The cases are taken in the order of their arrival. The last 20% are kept for the score. Of the others, the first 80% make each trial model, and the rest decide between the trials. Each stage changes the settings of one part of the model, and looks at one distance:

| Stage    | Settings                                                                                                                                                                                                              | Distance       |
| -------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------- |
| Arrivals | `arrival_period`: the part of the log that the arrivals are measured on, which is all of it, the part since their rate last changed, the last half or the last quarter                                                | cases a day    |
| Order    | `noise` and `overlap`                                                                                                                                                                                                 | `order`        |
| Hours    | `confidence`: the share of its working days on which a resource must work in an hour for the hour to be open; `participation`: a resource that does less than this share of its activities gets the hours of its pool | `resource_use` |
| Workers  | `workers_differ`: whether each worker gets a speed and hours of its own                                                                                                                                               | `cycle_time`   |
| Delays   | `long_delay`: how long an unexplained wait must be, as a share of the mean cycle time, to become a delay; `delay_size`: what the length of each delay is multiplied by                                                | `cycle_time`   |

The trials use the real arrival times, so a difference comes from the model and not from the arrivals. Every trial runs with the same seeds. A new value replaces the default only when the distance falls by at least 5% and the 95% interval of the difference is below 0. A value that moves the order further from the log than its noise allows is refused too. A stage that the log is too short for is skipped, and the report says so. At the end, the model is discovered again from the first 80% of all cases with the chosen settings.

The runs of the score draw their arrivals. The first cases of such a run find an empty process, so they are left out, for the time in which 95% of the cases end. The run is made long enough for this, and a `max_events` of a blueprint that you gave does not end it. When a model still has no score, the report says why.

______________________________________________________________________

## Stability and Limits

- **Draws differ from the log.** A discovered model draws its own cases, so one run is one possible month, not the month of the log. Compare more than one run before you rely on a result, as [Replications](https://jaehyeon.me/desflow/latest/user-guide/results/replications/index.md) shows.
- **Items have one level.** The parts of an item, such as the boxes that an item is packed in, get no flow of their own. Their events are left out, and the report counts them. `--blueprint` takes no log whose items have activities of their own.
- **A worker has one speed.** It is the same for every activity of the pool, and any worker of a pool can do all of them.
- **Fields follow one other field.** A field that depends on two others follows the one that moves it most, and the report names the second. Fields inside a list are drawn independently of each other.
- **Invented text means nothing.** A comment or a description becomes a random sentence. The report marks each such field.
- **A score is about the past.** A model within the noise repeats the log. It does not prove an answer about a change that the log never saw.
- **Conditions and `desflow explain`.** The formulas of `desflow explain` give no load after a route that a condition decides. Measure the load with `--verify` or an [experiment](https://jaehyeon.me/desflow/latest/user-guide/results/experiments/index.md), or discover the model with `--no-payloads` when only the shares matter.
- **`--blueprint` reads plain YAML.** A file with a tag such as `!include` or `!python` is refused, because it could not be written again. Comments are not kept.
- **A payload with only a status.** In the records of a run, a task with no service whose payload is only `status`, with one of desflow's own values such as `queued`, looks like a status record. Give the payload another field, such as `activity`.
- **`compare --json` is experimental.** Its shape can change in 1.x.
