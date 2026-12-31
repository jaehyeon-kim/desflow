# Build from Your Data

A system that records each step of an order keeps an **event log**: which step, for which order, when, and who did it. Two commands read such a log, and each writes a model that runs:

- **`desflow discover` writes a model of the whole process.** It finds the steps, their order, the times and the people. This is process mining. See [Discover a Model](discover-a-model.md).
- **`desflow fit` writes a model of one step.** You name the step. The command measures how long it takes, how often an order reaches it, and who does it. See [Fit a Distribution](fit-a-distribution.md).

Both read the same files, databases and topics, and both compare a run of the model with your log.

---

## One Shop, Two Commands

The pages of this section use one log, [shop_log.csv](../../assets/data/shop_log.csv). It holds 1,661 orders of an online shop in four weeks. An order is picked, packed and sent, and one in ten is checked before it is packed:

```text
case_id,activity,resource,enabled_time,start_time,end_time
order-1,pick,ann,2026-09-07T09:02:21,2026-09-07T09:02:21,2026-09-07T09:08:50
order-2,pick,bob,2026-09-07T09:08:40,2026-09-07T09:08:40,2026-09-07T09:13:42
order-1,pack,dan,2026-09-07T09:08:50,2026-09-07T09:08:50,2026-09-07T09:13:28
```

| | `desflow discover` | `desflow fit` |
|---|---|---|
| **You type** | `desflow discover shop_log.csv` | `desflow fit shop_log.csv --activity pack` |
| **The question** | How does the shop work, and what if 20% more orders come? | How long does packing take, and are two packers enough? |
| **You get** | a model with all four steps, and a report | a model with one step, and a table of every distribution that was tried |
| **The log needs** | every step of each order | the rows of one step, with their start and their end |
| **Not in the model** | reasons that the log does not hold | the steps before and after, and what else the packers do |

---

## When to Use Which

| Your case | Use |
|---|---|
| You do not know exactly how the process runs | [Discover a Model](discover-a-model.md) |
| You want to change one step and see what happens to the others | [Discover a Model](discover-a-model.md) |
| The question is about one step, or the log has only one | [Fit a Distribution](fit-a-distribution.md) |
| You have a model, and one step in it has a guessed time | [Use the Fit in Your Own Model](fit-a-distribution.md#use-the-fit-in-your-own-model) |
| You have a model, and a log can supply all its numbers | [Measure a Model You Wrote](discover-a-model.md#measure-a-model-you-wrote) |
| You have a list of times without a log, for example from a stopwatch | `fit_column` in Python, as in [Fitting the Inputs](../../learn/inputs/fit-the-inputs.md) |
| You want the orders of certain days again, each at its own time | [Replay Recorded Arrivals](../when-things-happen/replay-recorded-arrivals.md) |

**Without data of the process,** start with a distribution from [Arrivals and Services](../when-things-happen/arrivals-and-services.md). A few sample records or a schema say what the data looks like, and not how the process runs: [Records from Sample or Schema](../../generate-and-send-data/fields-and-values/records-from-sample-or-schema.md) makes records like them.

---

## Where the Data Can Be

| | Files | Cloud storage | Databases and topics |
|---|---|---|---|
| `desflow discover` and `desflow fit` | CSV, Parquet, JSON Lines, XES, OCEL | S3, Google Cloud, Azure | PostgreSQL, Iceberg, Kafka |
| `replay` in a model | CSV, Parquet | S3 and other object stores | PostgreSQL |

[Log Sources and Formats](log-sources-and-formats.md) shows the settings for a log, and [Read the Rows from Storage or a Database](../when-things-happen/replay-recorded-arrivals.md#read-the-rows-from-storage-or-a-database) those for a replay.

---

## When Something Is Missing

A model needs arrivals, times and, for a queue, people. When the log cannot supply one of them, the command writes no model. It says what is missing and which option gives it:

| The log has | `desflow discover` | `desflow fit` |
|---|---|---|
| no start times | estimates each start, and says so in the report | stops: name the column with `--start` |
| only one order | stops: it shows no arrivals. Name the column that tells orders apart with `--case` | stops: give the time between two orders with `--every` |
| no names of people | takes the most that ran at once as the number of people | the same. `--capacity` sets the number |
