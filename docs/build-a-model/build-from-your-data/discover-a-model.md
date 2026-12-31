# Discover a Model

An **event log** records the steps of a process: which step, for which order, when, and who did it. `desflow discover` reads such a log and writes a model of the process, which can then answer questions that the log cannot, such as the effect of 20% more orders. Deriving a process from its log is called **process mining**.

This page discovers a model of an online shop, simulates 20% more orders with it, and measures how close the model is to the log. The log must hold every step of each order. For one step alone, use [Fit a Distribution](fit-a-distribution.md).

---

## Before You Start

Discovery needs the `fit` extra: `pip install "desflow[fit]"`. A Parquet file needs `parquet` too, and a model that invents names or texts needs `fake` to run.

### Log Format

One row is one step of one **case**. The case is what goes through the process, such as an order. The log of this page is [shop_log.csv](../../assets/data/shop_log.csv), with 1,661 orders in four weeks. Download it into an empty folder:

```text
case_id,activity,resource,enabled_time,start_time,end_time
order-1,pick,ann,2026-09-07T09:02:21,2026-09-07T09:02:21,2026-09-07T09:08:50
order-2,pick,bob,2026-09-07T09:08:40,2026-09-07T09:08:40,2026-09-07T09:13:42
order-1,pack,dan,2026-09-07T09:08:50,2026-09-07T09:08:50,2026-09-07T09:13:28
```

Three columns are required, and the others make the model better:

| Column | Holds | Option for another name |
|---|---|---|
| `case_id` | the case, such as an order number | `--case` |
| `activity` | the name of the step | `--activity` |
| `end_time` | when it ended | `--end` |
| `start_time` | when it started, if the log has it | `--start` |
| `enabled_time` | when it could have started, such as when a ticket joined the queue, if the log has it | `--enabled` |
| `resource` | the person or machine that did it, if the log has it | `--resource` |

For columns with other names, use the option, such as `--case order_id`. All other columns become fields of the records.

The file can be CSV, Parquet, JSON Lines or XES, the format of process mining tools. A folder of files works too, and so do the records of one desflow run, without any option. A folder with two runs is refused. For a database, a Kafka topic or cloud storage, see [Log Sources and Formats](log-sources-and-formats.md).

A time looks like `2026-03-02T09:00:00` or `2026-03-02 09:00:00`. Another form, such as `02/03/2026 09:00` from a spreadsheet, is refused, because it could be February or March. In Excel, give the column the format `yyyy-mm-dd hh:mm:ss` before you save it as CSV. It counts as UTC, unless you name a zone, such as `--timezone Australia/Sydney`. A time before 1900 or after 2200, such as the `9999-12-31` that some systems write for an open step, is refused: leave the cell empty.

The whole log is held in memory, at 1 to 2 KB for each row. Take a part of a log with many millions of rows.

A missing column makes the model less exact, because desflow estimates its values:

| The log has no | What happens |
|---|---|
| `start_time` | each start is estimated as the later of two times: when the case's activity before it ended, and when its resource ended its last work |
| `resource` | each activity gets a pool of its own, as large as the most of them that ran at once |
| `start_time` and `resource` | a service time includes the time the case waited, and the model has no pools |
| `enabled_time` | an activity could have started when the activity before it ended. A case arrives when its first activity starts, so **a wait before the first activity is lost**, and the model shows a queue that is too short. If you know when each case arrived, put it into this column of its first row |
| more than one case | no model is written, because one case does not show how often cases arrive |

A row without an end time is a step that is still going on. It is left out and counted.

---

## Steps

### Write a Model from the Log

```bash
desflow discover shop_log.csv --out shop.yaml --report shop.md
```

`shop.yaml` is the model, ready to run. `shop.md` is a report. For columns with other names, set the options of the columns:

```bash
desflow discover shop_log.csv --case case_id --activity activity --start start_time --end end_time --resource resource --out shop.yaml --report shop.md --force
```

Two options are used often. `--workers-differ` gives each person a speed, hours and [skills](../resources-and-queues/individual-workers.md#skills). A worker who gets the difficult cases looks slow, so the speeds do not measure performance. `--no-payloads` leaves the fields out, when you need only the times. A field that decides a branch, or who is served first, stays in the model.

### Read the Report

**Order of Activities** comes first: how many orders fit the model, and which order of steps it found:

<!-- records: shop-order -->
```report title="shop.md"
1661 cases. 0 of them (0.0%) take an order that the blueprint does not allow.

seq(pick, xor(check, tau), pack, send)

| After | Next | Count | Share | Condition |
| --- | --- | --- | --- | --- |
| pick | check | 161 | 9.7% |  |
| pick | pack | 1500 | 90.3% |  |
```

`seq` means one after the other, `xor` means one of these, and `tau` means do nothing. So an order is picked, checked or not, packed and sent. 9.7% are checked. A log can also give a `loop`, for work that is repeated, and `par`, for steps that do not wait for each other. When a field of the order decides a branch, the column **Condition** holds it, such as `attr.wrapping != 'box'`.

The numbers of the model follow:

<!-- records: shop-numbers -->
```report title="shop.md"
## Arrivals

| Hours | Cases an hour |
| --- | --- |
| Mon-Fri 00:00-09:00 and 17:00-24:00, Sat-Sun 00:00-24:00 | 0 |
| Mon-Fri 09:00-17:00 | 10.4 |

## Service Times

| Activity | Measured | Mean, seconds | Distribution | Note |
| --- | --- | --- | --- | --- |
| check | 161 | 304.7 | weibull, shape 5.129, scale 331.3 |  |
| pack | 1661 | 530.3 | lognormal, mean 530.5, std 238.9 |  |
| pick | 1661 | 485.3 | gamma, shape 3.877, scale 125.2 | 7 went on after closing time |
| send | 1661 | 120 | constant, value 120 |  |

## Pools

| Pool | Members | Most units | Activities | Hours |
| --- | --- | --- | --- | --- |
| pick_pool | 2 | 2 | pick | Mon 09:00-17:00, Tue-Fri 09:00-18:00; only 1 on Tue 17:00-18:00, Thu 17:00-18:00 |
| cat | 1 | 1 | check | Mon-Fri 09:00-18:00 |
| pack_pool | 2 | 2 | pack | Mon-Fri 09:00-18:00 |
| fay | 1 | 1 | send | Mon-Fri 09:00-18:00 |
```

This log was made with known numbers, in seconds: 480 to pick, 300 to check, 540 to pack and 120 to send. All are within 2%. The two pickers and the two packers are right too. The hours are nearly right: on Mondays the pickers also finished their work after 17:00, but too seldom in this log to count as open hours. **Members** counts the names in the log. **Most units** is how many worked at once, and that is the size of the pool in the model.

Read these parts too:

- **Notes:** what was estimated.
- **Waits by Cause:** why the orders waited: closed, busy, others went first, or no reason that the log shows.
- **Fields:** how the model makes each other column of your log. A size becomes a choice with its shares, a customer an invented name, and a price that depends on the size gets one distribution for each size.
- **Values Copied From the Log:** which texts of your log are now in the model. Check this part before sharing the file.

[desflow discover](../../cli/discover.md#order-of-the-steps) explains how each part is found.

### Tune the Settings

The default settings suit many logs but not all. `--noise` is the most important: a step that follows another is left out when it does so less often than this share of the most frequent one, where no order is found otherwise. The default is 0.2. When many orders do not fit the model, try 0.1. Do not use 0 for a real log, because then every mistake in the log becomes a part of the model.

With at least 200 cases, `--tune` tries several values of this and of other settings, and keeps what brings the model closer to the log:

```bash
# Use at most 60 runs to choose, four at a time
desflow discover shop_log.csv --tune --runs 60 --workers 4 --out tuned.yaml --report tuned.md
```

The report lists the values it tried. For this shop, it keeps every default, because no other value is better. The arrivals and the opening hours are tried only when the log is long enough, about seven weeks, because the part that decides must cover one. Settings that you give yourself are not changed. [Tune the Settings](../../cli/discover.md#tune-the-settings) lists what is tried.

### Simulate More Orders

`shop.yaml` is a normal model, so every command works on it. This experiment runs it ten times as it is, and ten times with 20% more orders:

=== "YAML"

    ```yaml title="docs/snippets/guides/more_orders.yaml"
    # How long would the orders of the shop wait if 20% more of them came?
    #
    # The model is shop.yaml, which desflow discover wrote from the log of the shop. Run it
    # with: desflow experiment more_orders.yaml

    experiment: more-orders

    question: How long do orders wait when 20% more of them come?

    model: shop.yaml

    until: 28 days

    replications: 10

    seed: 42

    measures: [tasks.pick.wait_mean, tasks.pack.wait_mean]

    variants:
      today: {}
      # An order every 346.8 seconds, which is the mean in shop.yaml, and 1.2 times as many
      more: {Discovered.arrival.cases.rate: 0.00346}

    compare:
      - {baseline: today, variant: more}
    ```

    ```bash
    desflow experiment more_orders.yaml
    ```

=== "Builder"

    ```python title="docs/snippets/guides/more_orders.py"
    """How long would the orders of the shop wait if 20% more of them came?

    The Python form of more_orders.yaml: the model is shop.yaml, which desflow discover wrote
    from the log of the shop. Run it with: python more_orders.py
    """

    from desflow import Compare, ExperimentSpec, run_experiment

    EXPERIMENT = ExperimentSpec(
        experiment="more-orders",
        question="How long do orders wait when 20% more of them come?",
        model="shop.yaml",
        until="28 days",
        replications=10,
        seed=42,
        measures=["tasks.pick.wait_mean", "tasks.pack.wait_mean"],
        # An order every 346.8 seconds, which is the mean in shop.yaml, and 1.2 times as many
        variants={"today": {}, "more": {"Discovered.arrival.cases.rate": 0.00346}},
        compare=[Compare(baseline="today", variant="more")],
    )

    if __name__ == "__main__":
        run_experiment(EXPERIMENT)
    ```

    ```bash
    python more_orders.py
    ```

=== "Low-level"

    Discovery writes a blueprint, and a low-level script cannot load one. Run the experiment as in the YAML or the Builder tab. To write the model by hand, copy the fitted times and the shares of the branches from the report.

The answer is in `results/more-orders/report.md`. The waits are in seconds, over the orders that started the step. The interval is the mean plus and minus the half-width, and `n` is the number of runs:

<!-- records: shop-experiment -->
```report title="report.md"
| Design | Measure | Population | Mean | Half-width | Interval | n |
|---|---|---|---|---|---|---|
| today | `tasks.pick.wait_mean` | started instances | 375.4 | 83.19 | 292.2 to 458.5 | 10 |
| today | `tasks.pack.wait_mean` | started instances | 322.4 | 142.8 | 179.6 to 465.1 | 10 |
| more | `tasks.pick.wait_mean` | started instances | 933.1 | 130.7 | 802.4 to 1064 | 10 |
| more | `tasks.pack.wait_mean` | started instances | 916.4 | 231.5 | 684.9 to 1148 | 10 |

Each of these 4 intervals holds its true value with 95% confidence. The confidence that all 4 do so at once is at least 80%.
```

Today an order waits about 6 minutes for a picker and 5 for a packer. With 20% more orders, each wait is more than 15 minutes. The intervals do not overlap, so the difference is not chance.

**For one more or one fewer worker,** the capacity is set by the opening hours of the model. [Opening Hours](#opening-hours) shows how to write these questions.

### Opening Hours

When the process closes at night or at the weekend, four things differ:

- **Look at the hours first.** Compare the column **Hours** under **Pools** with the real opening hours. When they are wrong, the waits are wrong too. Correct the `daily` steps in `scenario`.
- **Closed hours count.** `wait_mean` includes nights and weekends. So does `utilization_avg`: a pool with too much work can show 30%.
- **Judge a pool by its queue,** in a run with twice the `until`. `desflow explain` also has a table **Load over the run**, which counts only the open hours: 1 or more is too much work. It is there when no branch has a condition.
- **Daily steps write over your variant,** because they set `current_cap` each morning, and desflow warns about it.

So write the usual questions like this:

- **One worker fewer:** set the limit, `Discovered.resources.pack_pool.max_cap: 1`. The morning step then gets one.
- **One worker more:** change the morning step in `scenario` to 3, and `max_cap` of the pool too. Compare the file with the one before.
- **20% more cases, when `scenario` only switches the arrivals on and off:** the arrival has one `mean`, in seconds. Set its rate, which is 1.2 divided by that mean, as [Simulate More Orders](#simulate-more-orders) does.
- **20% more cases, when `scenario` sets a rate for each hour:** add a [variable](../../run-live/change-values-live.md) `variables: {busier: 1}` to the model, and multiply each rate in the scenario by it, such as `value: {gen: expr, expr: "0.00063 * registry['Discovered.variables.busier']"}`. The variant is `Discovered.variables.busier: 1.2`. `desflow explain` cannot read a rate from an expression, so use it before this change. 20% more cases make each load 1.2 times as large.

### Measure an Existing Model

The log can also supply only the numbers of a model that you wrote:

```bash
desflow discover shop_log.csv --blueprint draft.yaml --out measured.yaml
```

Service times, arrivals, the number of people and the shares of the branches come from the log. If you have no `scenario`, the opening hours are added. All else stays as you wrote it, except for the comments, which are lost. The report shows each number before and after.

A step belongs to the task of the same name. If the names differ, write `--task "Final check=inspect"`. A file with `!include` or `!python` is refused.

### Start from the Open Cases

`--open-at` starts the model at a given moment, with the orders that were open then, and estimates when each will be done:

```bash
desflow discover shop_log.csv --open-at 2026-09-21T12:00 --out today.yaml --report today.md
```

The report lists each open case with its expected end, from 10 runs. The model uses only what was known at that moment. **Expected End** is the mean of the ten ends, so it can fall at night, between an end on Monday and one on Tuesday. **Earliest** and **Latest** are the first and the last end of the ten runs. The real end can lie outside them, and more often when the model is not quite right. So try it first with a moment in the past: compare the table with what really happened, and see how often the real end comes before the earliest or after the latest. When many do, correct the hours and the service times of the model first.

**Record the work in progress.** A step that somebody works on is a row with a start and no end. A step that waits is a row with only `enabled_time`, the moment it could have started:

```text
case_id,activity,enabled_time,start_time,end_time
order-7,pack,2026-09-21T11:50,2026-09-21T11:55,
order-8,pack,2026-09-21T11:52,,
```

Without such rows, desflow estimates which step an open case waits for, and since when. With the rows, the expected ends are much closer to the real ones.

**Record the end of each case.** A case whose last step can also be followed by another one looks like an open one, so it can be in the list. Give each finished case a last row of its own, such as an activity `closed` that starts and ends when the case was done.

In the column **At**, `after_pack` means that the case has done `pack` and the model chooses its next step. When the report says that a case **had not ended when a run did**, its end is too early or missing. Give `today.yaml` a longer `until`, and print the table again with the script below.

The file has the open orders with their data in it, in [`start_state`](../time-and-run-control/start-with-open-work.md#list-the-open-orders). Read it before you share it. `--open-at` does not go together with `--tune` or `--blueprint`.

**To correct the model,** change `today.yaml` itself, which holds the open orders. `open_case_ends.py`, in [Full Files](#full-files), then prints the table again:

```bash
python open_case_ends.py today.yaml
```

---

## Check the Result

`--tune` keeps the last fifth of the orders aside, and its report compares the model with them. The model has never seen these orders:

<!-- records: shop-score -->
```report title="tuned.md"
| Measure | Unit | At first | Tuned | Exponential | Noise | Verdict |
| --- | --- | --- | --- | --- | --- | --- |
| order | 0 to 1 | 0.00763 ± 0.0031 | 0.00763 ± 0.0031 | 0.00763 ± 0.0031 | 0.00349 | 2.2 times the noise |
| arrival_gaps | min | 6.06 ± 0.094 | 6.06 ± 0.094 | 6.06 ± 0.094 | 12.6 | within the noise |
| arrivals_by_hour | cases an hour | 0.992 ± 0.074 | 0.992 ± 0.074 | 0.992 ± 0.074 |  | no noise to compare with |
| cycle_time | min | 8.96 ± 3.6 | 8.96 ± 3.6 | 25.7 ± 5.4 | 4.17 | 2.1 times the noise |
| resource_use cat | busy units | 0.0272 ± 0.0013 | 0.0272 ± 0.0013 | 0.0286 ± 0.00078 |  | no noise to compare with |
| resource_use fay | busy units | 0.0278 ± 0.0014 | 0.0278 ± 0.0014 | 0.0346 ± 0.0023 |  | no noise to compare with |
| resource_use pack_pool | busy units | 0.126 ± 0.0072 | 0.126 ± 0.0072 | 0.142 ± 0.0065 |  | no noise to compare with |
| resource_use pick_pool | busy units | 0.113 ± 0.0077 | 0.113 ± 0.0077 | 0.122 ± 0.0088 |  | no noise to compare with |
```

Each number is a distance from the log, so 0 is perfect. [desflow compare](../../cli/compare.md#read-the-distances) explains each row. The columns are:

- **At first:** the model with the default settings. **Tuned:** the model in `tuned.yaml`. Here both are the same.
- **Exponential:** the same model with the simplest service times. Its `cycle_time` is almost three times as far from the log, so the fitted times make the model more accurate.
- **Noise:** how far one half of these orders is from the other half. A model at this distance or below it cannot be told apart from the shop. The rows by the hour have none here, because the last fifth of the orders covers less than two weeks.

Between 1 and 3 times the noise, the model deviates slightly from the log. Check whether the result of a study changes with a slightly different value. If a distance is more than 3 times the noise, look at that part of the model:

| Distance | What to look at |
|---|---|
| `order` | another `--noise`, or the `next` of the tasks |
| `arrival_gaps`, `arrivals_by_hour` | the `arrivals`: do the cases come at other hours than the model has? |
| `cycle_time` | the `services`, then the capacity and the hours of the `resources`. A wait that no person causes, such as for a delivery, needs a step of its own |
| `resource_use` | the pools: who works on what, and at which hours |

Here `cycle_time` is 2.1 times the noise, and a cause is in the hours. In the shop, people finish the orders of the day after 17:00. In `tuned.yaml` the pickers stop at 17:00 on Mondays and Thursdays, so a few orders wait until the next morning. **Waits by Cause** shows them as `Closed`, and the log has none. Correct the hours in `scenario` with the real ones.

**The distance to report** is the one of this score. **Log Against a Run** in the same report compares with the orders that the model was made from. **When the noise itself is large,** the log is too short to judge the model, and `within the noise` proves little.

**A good score says that the model repeats the past.** It does not prove the answer about more orders, because the log has no such weeks. Confirm it with the people who do the work, or with a test in the real process. [Limits of a Log](#limits-of-a-log) lists what to ask them.

**Compare a model that you changed.** Give it a sink and run it:

=== "YAML"

    Add this to `shop.yaml`:

    ```yaml title="docs/snippets/guides/changed_log.yaml"
    egress:
      - type: Jsonl
        config: {default_path: changed_log/events.jsonl}
    ```

    ```bash
    desflow run shop.yaml
    ```

=== "Builder"

    ```python title="docs/snippets/guides/changed_log.py"
    """Runs the discovered model with a sink, to compare its events with the log.

    Run it beside shop.yaml with: python changed_log.py
    """

    from desflow import JsonlStorageEgress, SimulationContext

    app = SimulationContext.from_yaml("shop.yaml")
    app.add_egress(JsonlStorageEgress(default_path="changed_log/events.jsonl"))
    app.run()
    ```

    ```bash
    python changed_log.py
    ```

=== "Low-level"

    In a low-level model of your own, add the same sink with `env.setup_egress([JsonlStorageEgress(default_path="changed_log/events.jsonl")])`.

Then compare the folder with the log:

```bash
desflow compare shop_log.csv changed_log
```

A log can name people, where the model has pools. Set who belongs to which pool with [`--pools`](../../cli/compare.md). Without it, the use of the resources is not compared.

**The time of a whole case.** An experiment measures each step, not the case from its first to its last. `case_times.py`, in [Full Files](#full-files), reads the folder of a run and prints it:

```bash
python case_times.py changed_log
```

```text
cases: 1698
mean, minutes: 32.7
nine in ten take less than, minutes: 46.0
```

In the log, the mean is 28.1 minutes. For a CSV file, a spreadsheet gives it: the last end of each case minus its first `enabled_time`.

### A Real Log

The shop log above is simulated, and a real process is less regular. This log holds the loan applications of a Dutch bank, which Boudewijn van Dongen published as [BPI Challenge 2017](https://doi.org/10.4121/uuid:5f3067df-f10b-45da-b98b-86ae4c7a310b). David Chapela-Campa and Marlon Dumas prepared it for simulation, with a start and an end for each step, in [Zenodo record 10435849](https://zenodo.org/records/10435849) (CC BY 4.0). The files hold the 2,037 loans that began in four weeks of March and April 2016, with new numbers.

[loans_first.parquet](../../assets/data/loans_first.parquet) has the 1,131 loans that began in the first two weeks, and [loans_rest.parquet](../../assets/data/loans_rest.parquet) the 906 of the next two. The model is made from the first file only. The times are in UTC, and the option for the time zone gives the hours on the clocks of the bank:

```bash
desflow discover loans_first.parquet --timezone Europe/Amsterdam --out loans.yaml --report loans.md
```

A run of this model, compared with the loans that it has not seen:

| | First two weeks | Next two weeks | Run | |
|---|---|---|---|---|
| Loans on a usual working day | 102 | 74.5 | 101 | not close |
| Steps of a loan | 8.04 | 8.54 | 7.68 | 10% too few |
| Minutes of work in a step, mean | 6.09 | 5.51 | 5.42 | close |
| Days from first to last step, mean | 11.9 | 12.1 | 8.9 | not close |
| Days from first to last step, median | 8.8 | 9.8 | 4.6 | not close |
| Days, nine in ten loans take less than | 23.7 | 22.2 | 23.6 | close |
| Days of waiting in a loan, mean | 11.8 | 12.1 | 8.9 | not close |

- **Work is right.** A step takes as long as in the log, so the model can say how much work a number of loans is.
- **Too many loans.** The model has the rate of the first two weeks, and then fewer customers came, also because of Easter. No log can show this in advance.
- **Waits are not right.** A loan waits for days, for example for a paper from the customer, and the work itself takes less than an hour. The model draws these delays one by one from the log, whatever happened to the loan before. So too many loans are done in a few days. Do not use this model for the date on which a loan is ready.
- **11.2% of the loans do not fit the order of steps** that was found. A suspected fraud is assessed in 11 loans of the first two weeks, and in none of this run.

Such a model answers questions about the amount of work, such as how many hours 20% more loans take. For the waits, the reasons would have to be in the log: what the bank asked for, and when the customer answered.

### Limits of a Log

Check these with the people who do the work, before you ask the model a question:

- **Service times that depend on the case.** Each step gets one service time for all cases, and the report does not say when the log shows that they differ. So compare the mean time of a step for each kind of case first, for example with a pivot table in a spreadsheet. If a large order takes longer to pack than a small one, add that to the model yourself. Draw the work of each case on the arrival, with `attributes: {work: {gen: sample, dist: gamma, shape: 4, scale: 1}}`. Then give the task `service_time: "attr.work * (300 if attr.size == 'large' else 200)"` in place of its `service`: a large order takes 4 × 300 seconds on average, and any other 4 × 200.
- **Reasons for absence.** Breaks, meetings and sick days look like hours without work.
- **Idle workers.** A worker who was present and had nothing to do is not in the log, so a pool can be larger than it looks.
- **Waiting before the first step.** Without `enabled_time`, a case arrives when its first step starts. In a shop where orders wait two minutes for the first check, the model shows less than one. Add the column if you can.
- **Whether a case is over.** With `--open-at`, a finished case can look like an open one. [Start from the Open Cases](#start-from-the-open-cases) shows the row that tells them apart.
- **Cases that gave up** before their first step, and work that was not recorded.
- **What people would do differently** with more cases or fewer workers.

The model has limits of its own:

- **One run is one possible month**, not the month of your log. Look at several, as in [Number of Runs and Warm-up](../../run-a-study/repeat-the-run/number-of-runs-and-warm-up.md).
- **Invented texts mean nothing.** A comment becomes a random sentence. The report marks these fields.
- **A field follows at most one other field.** If it depends on two, the stronger one is used, and the report names the other.
- **`desflow explain` cannot follow a branch with a condition.** Use `--verify` or an [experiment](../../run-a-study/compare-designs/run-experiments.md) for the load.

### Data Copied from the Log

A text gets into the model only when at least 5 cases have it. The same holds for a number that is one of a few. Rare highest and lowest amounts are left out, because one unusual amount can point to a person. At the end desflow checks every text of the model against this rule and stops if one breaks it. These are written even when they are rare:

- the names of the steps and of all columns;
- the name of a person who works alone in a pool, such as `cat` and `fay` here;
- with `--open-at`, the open cases with their data.

This lowers the risk, but does not remove it. A rare order of steps can also point to a person. Read the list in the report before you share the file.

---

## Full Files

??? example "Simulate More Orders, and Check the Result: Models"

    === "YAML"

        ```yaml title="docs/snippets/guides/more_orders.yaml"
        # How long would the orders of the shop wait if 20% more of them came?
        #
        # The model is shop.yaml, which desflow discover wrote from the log of the shop. Run it
        # with: desflow experiment more_orders.yaml

        experiment: more-orders

        question: How long do orders wait when 20% more of them come?

        model: shop.yaml

        until: 28 days

        replications: 10

        seed: 42

        measures: [tasks.pick.wait_mean, tasks.pack.wait_mean]

        variants:
          today: {}
          # An order every 346.8 seconds, which is the mean in shop.yaml, and 1.2 times as many
          more: {Discovered.arrival.cases.rate: 0.00346}

        compare:
          - {baseline: today, variant: more}
        ```

        ```yaml title="docs/snippets/guides/changed_log.yaml"
        egress:
          - type: Jsonl
            config: {default_path: changed_log/events.jsonl}
        ```

    === "Builder"

        ```python title="docs/snippets/guides/more_orders.py"
        """How long would the orders of the shop wait if 20% more of them came?

        The Python form of more_orders.yaml: the model is shop.yaml, which desflow discover wrote
        from the log of the shop. Run it with: python more_orders.py
        """

        from desflow import Compare, ExperimentSpec, run_experiment

        EXPERIMENT = ExperimentSpec(
            experiment="more-orders",
            question="How long do orders wait when 20% more of them come?",
            model="shop.yaml",
            until="28 days",
            replications=10,
            seed=42,
            measures=["tasks.pick.wait_mean", "tasks.pack.wait_mean"],
            # An order every 346.8 seconds, which is the mean in shop.yaml, and 1.2 times as many
            variants={"today": {}, "more": {"Discovered.arrival.cases.rate": 0.00346}},
            compare=[Compare(baseline="today", variant="more")],
        )

        if __name__ == "__main__":
            run_experiment(EXPERIMENT)
        ```

        ```python title="docs/snippets/guides/changed_log.py"
        """Runs the discovered model with a sink, to compare its events with the log.

        Run it beside shop.yaml with: python changed_log.py
        """

        from desflow import JsonlStorageEgress, SimulationContext

        app = SimulationContext.from_yaml("shop.yaml")
        app.add_egress(JsonlStorageEgress(default_path="changed_log/events.jsonl"))
        app.run()
        ```

    === "Low-level"

        The steps change a model that `desflow discover` wrote, and it writes YAML. The low-level API does not read YAML.

??? example "Check the Result: case_times.py"

    ```python title="docs/snippets/guides/case_times.py"
    """How long does a whole case take? Reads the records of a run, a folder of JSON Lines,
    and prints the time from the first to the last record of each case.

    Run it with: python case_times.py packing_log
    """

    import json
    import sys
    from pathlib import Path
    from statistics import mean, quantiles

    moments: dict[str, list[float]] = {}
    for file in Path(sys.argv[1]).glob("*.jsonl"):
        for line in file.read_text("utf-8").splitlines():
            record = json.loads(line)
            moments.setdefault(record["key"], []).append(record["sim_ts"])

    minutes = [(max(times) - min(times)) / 60 for times in moments.values()]
    print("cases:", len(minutes))
    print("mean, minutes:", round(mean(minutes), 1))
    print("nine in ten take less than, minutes:", round(quantiles(minutes, n=10)[-1], 1))
    ```

??? example "Start from the Open Cases: open_case_ends.py"

    ```python title="docs/snippets/guides/open_case_ends.py"
    """When are the open cases of a corrected model done? Prints what the report of
    desflow discover --open-at prints: the mean, the first and the last end of ten runs.

    Run it with: python open_case_ends.py today.yaml
    """

    import json
    import subprocess
    import sys
    from collections import defaultdict
    from datetime import datetime, timedelta

    import yaml

    RUNS = 10


    def ends_of_a_run(model: str, seed: int) -> dict[str, datetime]:
        """The time of the last record of each case in one run."""
        command = ["desflow", "run", model, "--seed", str(seed), "--stdout"]
        done = subprocess.run(command, capture_output=True, text=True, check=True)
        ends = {}
        for line in done.stdout.splitlines():
            record = json.loads(line)
            if record["stream_type"] == "event":
                ends[record["key"]] = datetime.fromisoformat(record["timestamp"])
        return ends


    def main(model: str) -> None:
        with open(model, encoding="utf-8") as file:
            entities = yaml.safe_load(file)["start_state"]["entities"]
        ends = defaultdict(list)
        for seed in range(1, RUNS + 1):
            for case, end in ends_of_a_run(model, seed).items():
                ends[case].append(end)
        print(f"{'Case':<12}{'Expected End':<18}{'Earliest':<18}Latest")
        for case in (entity["key"] for entity in entities):
            found = ends[case]
            if not found:
                print(f"{case:<12}no record in these runs")
                continue
            later = sum((end - min(found) for end in found), timedelta())
            mean = min(found) + later / len(found)
            times = (mean, min(found), max(found))
            print(f"{case:<12}" + "  ".join(f"{time:%Y-%m-%d %H:%M}" for time in times))


    if __name__ == "__main__":
        main(sys.argv[1])
    ```
