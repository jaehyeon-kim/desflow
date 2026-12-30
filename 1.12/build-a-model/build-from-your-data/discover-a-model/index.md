# Discover a Model

An **event log** records the steps of a process: which step, for which order, when, and who did it. desflow reads such a log and writes a model of the process, which can then answer questions that the log cannot, such as the effect of one more worker. Deriving a process from its log is called **process mining**.

The log must hold every step of each order. With only one column of times, or only the arrivals, use one of the other two ways in [Build from Your Data](https://jaehyeon.me/desflow/latest/build-a-model/build-from-your-data/index.md). [Example: Packing Line](https://jaehyeon.me/desflow/latest/build-a-model/build-from-your-data/packing-line/index.md) is a step-by-step guide with the log of a packing line.

______________________________________________________________________

## Three Commands

| Command                                                                      | What it does                                                                                                                                                                                                           |
| ---------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `desflow discover`                                                           | writes a model from a log                                                                                                                                                                                              |
| [`desflow compare`](https://jaehyeon.me/desflow/latest/cli/compare/index.md) | tells how different two logs are, for example the real one and that of a run                                                                                                                                           |
| `desflow payload`                                                            | writes a model from sample records, when you have no log, as [Records from Sample or Schema](https://jaehyeon.me/desflow/latest/generate-and-send-data/fields-and-values/records-from-sample-or-schema/index.md) shows |

They need the `fit` extra: `pip install "desflow[fit]"`. A Parquet file needs `parquet` too, and a model that invents names or texts needs `fake` to run.

______________________________________________________________________

## Log Format

One row is one step of one **case**. The case is what goes through the process, such as an order. Three columns are required, and the others make the model better:

| Column         | Holds                                                                                 | Option for another name |
| -------------- | ------------------------------------------------------------------------------------- | ----------------------- |
| `case_id`      | the case, such as an order number                                                     | `--case`                |
| `activity`     | the name of the step                                                                  | `--activity`            |
| `end_time`     | when it ended                                                                         | `--end`                 |
| `start_time`   | when it started, if the log has it                                                    | `--start`               |
| `enabled_time` | when it could have started, such as when a ticket joined the queue, if the log has it | `--enabled`             |
| `resource`     | the person or machine that did it, if the log has it                                  | `--resource`            |

For columns with other names, use the option, such as `--case order_id`. All other columns become fields of the records.

The file can be CSV, Parquet, JSON Lines or XES, the format of process mining tools. A folder of files works too, and so do the records of a desflow run, without any option. For a database, a Kafka topic or cloud storage, see [Log Sources and Formats](https://jaehyeon.me/desflow/latest/build-a-model/build-from-your-data/log-sources-and-formats/index.md).

A time looks like `2026-03-02T09:00:00` or `2026-03-02 09:00:00`. Another form, such as `02/03/2026 09:00` from a spreadsheet, is refused, because it could be February or March. In Excel, give the column the format `yyyy-mm-dd hh:mm:ss` before you save it as CSV. It counts as UTC, unless you name a zone, such as `--timezone Australia/Sydney`. A time before 1900 or after 2200, such as the `9999-12-31` that some systems write for an open step, is refused: leave the cell empty.

The whole log is held in memory, at 1 to 2 KB for each row. Take a part of a log with many millions of rows.

A missing column makes the model less exact, because desflow estimates its values:

| The log has no              | What happens                                                                                                                                                                                                                                                                                  |
| --------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `start_time`                | each start is estimated as the later of two times: when the case's activity before it ended, and when its resource ended its last work                                                                                                                                                        |
| `resource`                  | each activity gets a pool of its own, as large as the most of them that ran at once                                                                                                                                                                                                           |
| `start_time` and `resource` | a service time includes the time the case waited, and the model has no pools                                                                                                                                                                                                                  |
| `enabled_time`              | an activity could have started when the activity before it ended. A case arrives when its first activity starts, so **a wait before the first activity is lost**, and the model shows a queue that is too short. If you know when each case arrived, put it into this column of its first row |

A row without an end time is a step that is still going on. It is left out and counted.

______________________________________________________________________

## Write a Model from the Log

```bash
# Write shop.yaml and shop.md from a log whose case column is order_id
desflow discover orders.csv --case order_id --out shop.yaml --report shop.md
```

`shop.yaml` is the model, ready to run. `shop.md` is a report. **Read the report first**, above all these parts:

- **Order of Activities:** the order that was found, and how many cases do not fit it.
- **Notes:** what was estimated.
- **Waits by Cause:** why the orders waited: closed, busy, others went first, or no reason that the log shows.
- **Log Against a Run:** how close the model is, as [desflow compare](https://jaehyeon.me/desflow/latest/cli/compare/#read-the-distances) explains.
- **Values Copied From the Log:** which texts of your log are now in the model. Read this before you give the file to anybody.

The other parts list the arrivals, the service times, the groups of people (**pools**), the batches and the fields.

Three options are used most:

- **`--noise`:** rare steps can hide the main path. A step that follows another less often than this share is left out where no order is found otherwise. The default is 0.2.
- **`--workers-differ`:** gives each person a speed, hours and [skills](https://jaehyeon.me/desflow/latest/build-a-model/resources-and-queues/individual-workers/#skills). A worker who gets the difficult cases looks slow, so the speeds do not measure performance.
- **`--no-payloads`:** leaves the fields out, when you need only the times.

[desflow discover](https://jaehyeon.me/desflow/latest/cli/discover/#order-of-the-steps) explains how each part is found.

______________________________________________________________________

## Tune the Model

The default settings suit many logs but not all. With at least 200 cases, `--tune` tries others and keeps what helps. The arrivals and the opening hours are tried only when the log is long enough, about seven weeks, because the part that decides must cover one:

```bash
# Use at most 60 runs to choose, four at a time
desflow discover orders.csv --tune --runs 60 --workers 4 --out shop.yaml --report shop.md
```

The report then has a **Score**. The last fifth of the cases is kept aside, and the model is compared with these cases. Next to it stands the score without tuning. The verdict names the weakest part of the model.

Settings that you give yourself are not changed. [Tune the Settings](https://jaehyeon.me/desflow/latest/cli/discover/#tune-the-settings) lists what is tried.

______________________________________________________________________

## Measure a Model You Wrote

The log can also supply only the numbers of a model that you wrote:

```bash
desflow discover orders.csv --blueprint draft.yaml --out shop.yaml
```

Service times, arrivals, the number of people and the shares of the branches come from the log. If you have no `scenario`, the opening hours are added. All else stays as you wrote it, except for the comments, which are lost. The report shows each number before and after.

A step belongs to the task of the same name. If the names differ, write `--task "Final check=inspect"`. A file with `!include` or `!python` is refused.

______________________________________________________________________

## Opening Hours

When the process closes at night or at the weekend, four things differ:

- **Look at the hours first.** Compare the column **Hours** under **Pools** with the real opening hours. When they are wrong, the waits are wrong too. Correct the `daily` steps in `scenario`.
- **Closed hours count.** `wait_mean` includes nights and weekends. So does `utilization_avg`: a pool with too much work can show 30%.
- **Judge a pool by its queue,** in a run with twice the `until`. `desflow explain` also has a table **Load over the run**, which counts only the open hours: 1 or more is too much work. It is there when no branch has a condition.
- **Daily steps write over your variant,** because they set `current_cap` each morning, and desflow warns about it.

So write the two usual questions like this:

- **One worker fewer:** set the limit, `Discovered.resources.packers.max_cap: 2`. The morning step then gets two.
- **20% more cases, when `scenario` only switches the arrivals on and off:** the arrival has one `mean`, in seconds. Set its rate, which is 1.2 divided by that mean. With `mean: 2538`, the variant is `Discovered.arrival.cases.rate: 0.000473`.
- **20% more cases, when `scenario` sets a rate for each hour:** add a [variable](https://jaehyeon.me/desflow/latest/run-live/change-values-live/index.md) `variables: {busier: 1}` to the model, and multiply each rate in the scenario by it, such as `value: {gen: expr, expr: "0.00063 * registry['Discovered.variables.busier']"}`. The variant is `Discovered.variables.busier: 1.2`. `desflow explain` cannot read a rate from an expression, so use it before this change. 20% more cases make each load 1.2 times as large.

______________________________________________________________________

## Start from the Open Cases

`--open-at` starts the model at a given moment, with the orders that were open then, and estimates when each will be done:

```bash
desflow discover orders.csv --open-at 2026-03-16T09:00 --out today.yaml --report today.md
```

The report lists each open case with its expected end, from 10 runs. The model uses only what was known at that moment. **Expected End** is the mean of the ten ends, so it can fall at night, between an end on Monday and one on Tuesday. **Earliest** and **Latest** are the first and the last end of the ten runs. The real end can lie outside them, and more often when the model is not quite right. So try it first with a moment in the past: compare the table with what really happened, and see how often the real end comes before the earliest or after the latest. When many do, correct the hours and the service times of the model first.

**Record the work in progress.** A step that somebody works on is a row with a start and no end. A step that waits is a row with only `enabled_time`, the moment it could have started:

```text
case_id,activity,enabled_time,start_time,end_time
orders-7,Pack,2026-03-16T08:50,2026-03-16T08:55,
orders-8,Pack,2026-03-16T08:52,,
```

Without such rows, desflow estimates which step an open case waits for, and since when. With the rows, the expected ends are much closer to the real ones.

**Record the end of each case.** A case whose last step can also be followed by another one looks like an open one, so it can be in the list. Give each finished case a last row of its own, such as an activity `Closed` that starts and ends when the case was done.

In the column **At**, `after_pack` means that the case has done `Pack` and the model chooses its next step. When the report says that a case **had not ended when a run did**, its end is too early or missing. Give `today.yaml` a longer `until`, and print the table again with the script below.

The file has the open orders with their data in it, in [`start_state`](https://jaehyeon.me/desflow/latest/build-a-model/time-and-run-control/start-with-open-work/#list-the-open-orders). Read it before you share it. `--open-at` does not go together with `--tune` or `--blueprint`.

**To correct the model,** change `today.yaml` itself, which holds the open orders. This script then prints the table again:

```python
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

```bash
python open_case_ends.py today.yaml
```

______________________________________________________________________

## Limits of a Log

Check these with the people who do the work, before you ask the model a question:

- **Service times that depend on the case.** Each step gets one service time for all cases, and the report does not say when the log shows that they differ. So compare the mean time of a step for each kind of case first, for example with a pivot table in a spreadsheet. If a large order takes longer to pack than a small one, add that to the model yourself. Draw the work of each case on the arrival, with `attributes: {work: {gen: sample, dist: gamma, shape: 4, scale: 1}}`. Then give the task `service_time: "attr.work * (300 if attr.size == 'large' else 200)"` in place of its `service`: a large order takes 4 × 300 seconds on average, and any other 4 × 200.
- **Reasons for absence.** Breaks, meetings and sick days look like hours without work.
- **Idle workers.** A worker who was present and had nothing to do is not in the log, so a pool can be larger than it looks.
- **Waiting before the first step.** Without `enabled_time`, a case arrives when its first step starts. In a shop where orders wait two minutes for the first check, the model shows less than one. Add the column if you can.
- **Whether a case is over.** With `--open-at`, a finished case can look like an open one. [Start from the Open Cases](#start-from-the-open-cases) shows the row that tells them apart.
- **Cases that gave up** before their first step, and work that was not recorded.
- **What people would do differently** with more cases or fewer workers.

The model has limits of its own:

- **One run is one possible month**, not the month of your log. Look at several, as in [Number of Runs and Warm-up](https://jaehyeon.me/desflow/latest/run-a-study/repeat-the-run/number-of-runs-and-warm-up/index.md).
- **A good score describes the past.** It does not prove what happens after a change that is not in the log.
- **Invented texts mean nothing.** A comment becomes a random sentence. The report marks these fields.
- **A field follows at most one other field.** If it depends on two, the stronger one is used, and the report names the other.
- **`desflow explain` cannot follow a branch with a condition.** Use `--verify` or an [experiment](https://jaehyeon.me/desflow/latest/run-a-study/compare-designs/run-experiments/index.md) for the load.

______________________________________________________________________

## Data Copied from the Log

A log may hold names and other private data. So a text gets into the model only when at least 5 cases have it. The same holds for a number that is one of a few. Rare highest and lowest amounts are left out, because one unusual amount can point to a person. At the end desflow checks every text of the model against this rule and stops if one breaks it.

These are written even when they are rare:

- the names of the steps and of all columns;
- the name of somebody who works alone in a pool;
- with `--open-at`, the open cases with their data.

**This lowers the risk, but does not remove it.** A rare order of steps can also point to a person. Read the list in the report before you share the file.

______________________________________________________________________

## Full Files

Full files

```python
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
