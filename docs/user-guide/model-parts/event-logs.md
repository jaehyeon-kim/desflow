# Discover Models and Compare Logs

An **event log** records the steps of a process: which step, for which order, when, and who did it. desflow reads such a log and writes a model of the process, which can then answer questions that the log cannot, such as the effect of one more worker. Deriving a process from its log is called **process mining**.

[Build a Model from a Log](../../how-to/analysis/build-from-a-log.md) is a step-by-step guide with the log of a packing line.

---

## Three Commands

| Command | What it does |
|---|---|
| `desflow discover` | writes a model from a log |
| `desflow compare` | tells how different two logs are, for example the real one and that of a run |
| `desflow payload` | writes a model from sample records, when you have no log |

They need the `fit` extra: `pip install "desflow[fit]"`. A Parquet file needs `parquet` too, and a model that invents names or texts needs `fake` to run.

---

## Log Format

One row is one step of one **case**. The case is what goes through the process, such as an order. Three columns are required, and the others make the model better:

| Column | Holds | Option for another name |
|---|---|---|
| `case_id` | the case, such as an order number | `--case` |
| `activity` | the name of the step | `--activity` |
| `end_time` | when it ended | `--end` |
| `start_time` | when it started, if the log has it | `--start` |
| `enabled_time` | when it could have started, such as when a ticket joined the queue, if the log has it | `--enabled` |
| `resource` | the person or machine that did it, if the log has it | `--resource` |

For columns with other names, use the option, such as `--case order_id`. All other columns become fields of the records.

The file can be CSV, Parquet, JSON Lines or XES, the format of process mining tools. A folder of files works too, and so do the records of a desflow run, without any option. For a database, a Kafka topic or cloud storage, see [Log Sources and Formats](log-sources.md).

A time looks like `2026-03-02T09:00:00` or `2026-03-02 09:00:00`. Another form, such as `02/03/2026 09:00` from a spreadsheet, is refused, because it could be February or March. In Excel, give the column the format `yyyy-mm-dd hh:mm:ss` before you save it as CSV. It counts as UTC, unless you name a zone, such as `--timezone Australia/Sydney`.

A missing column makes the model less exact, because desflow estimates its values:

| The log has no | What happens |
|---|---|
| `start_time` | each start is estimated as the later of two times: when the case's activity before it ended, and when its resource ended its last work |
| `resource` | each activity gets a pool of its own, as large as the most of them that ran at once |
| `start_time` and `resource` | a service time includes the time the case waited, and the model has no pools |
| `enabled_time` | an activity could have started when the activity before it ended. A case arrives when its first activity starts, so **a wait before the first activity is lost**, and the model shows a queue that is too short. If you know when each case arrived, put it into this column of its first row |

A row without an end time is a step that is still going on. It is left out and counted.

---

## Write a Model from the Log

```bash
# Write shop.yaml and shop.md from a log whose case column is order_id
desflow discover orders.csv --case order_id --out shop.yaml --report shop.md
```

`shop.yaml` is the model, ready to run. `shop.md` is a report. **Read the report first**, above all these parts:

- **Order of Activities:** the order that was found, and how many cases do not fit it.
- **Notes:** what was estimated.
- **Waits by Cause:** why the orders waited: closed, busy, others went first, or no reason that the log shows.
- **Log Against a Run:** how close the model is, as [Compare Two Logs](#compare-two-logs) explains.
- **Values Copied From the Log:** which texts of your log are now in the model. Read this before you give the file to anybody.

The other parts list the arrivals, the service times, the groups of people (**pools**), the batches and the fields.

Three options are used most:

- **`--noise`:** rare steps can hide the main path. A step that follows another less often than this share is left out where no order is found otherwise. The default is 0.2.
- **`--workers-differ`:** gives each person a speed, hours and [skills](../resources/named-units.md#skills). A worker who gets the difficult cases looks slow, so the speeds do not measure performance.
- **`--no-payloads`:** leaves the fields out, when you need only the times.

[How Discovery Works](how-discovery-works.md) explains how each part is found.

---

## Compare Two Logs

`desflow compare` measures how close a run is to the real process. Give it the real log and the records of a run:

```bash
desflow compare orders.csv records/ --case order_id
```

Each row is one measure. 0 means equal:

| Row | What is compared | Unit |
|---|---|---|
| `order` | the shares of each three activities in a row | 0 to 1 |
| `arrival_gaps` | the gaps between the arrivals of cases | minutes |
| `arrivals_by_hour` | the arrivals in each hour of the week | cases an hour |
| `cycle_time` | the time from a case's arrival to its last end | minutes |
| `resource_use` | the units of each pool that are busy, in each hour of the week | busy units |
| `batch_size Deliver` | the sizes of the batches of an activity that the first log does in batches, here `Deliver` | cases |
| `field Pay.amount` | the values of one field of an activity, here the amount of `Pay` | 0 to 1 |
| `field Pay.amount by tier` | the same inside each value of the field that it follows, here the tier of the customer | 0 to 1 |

**The noise column gives the scale.** It compares the first half of the real log with its second half. The process differs from itself by that much, so a distance below the noise is no real difference. `arrivals_by_hour` and `resource_use` compare the hours of a week, so they have a noise only when the log is at least two weeks long. Without one, compare the distance with the size of the thing itself: 0.9 busy units is a lot for a pool of three, and little for a pool of thirty. When the noise is large, such as hours for a `cycle_time` of a day, the log is too short to tell a good model from a bad one.

A `field` row near 0 whose `by` row is large means: the values are right, but they stand in the wrong records. For example, the amounts are correct, but gold customers get those of the others.

- `--fields all` shows every field, `--fields none` shows none. Normally you see the ten that differ most.
- `--pools pools.yaml` says who belongs together, when only one of the logs has names. The file has one line for each pool, with the pool's name in the model and its people in the log: `packers: [Ann, Bob]`.
- `--ignore` leaves out a step.
- `--json` prints JSON. Its form may still change.

---

## Tune the Model

The default settings suit many logs but not all. With at least 200 cases, `--tune` tries others and keeps what helps. The arrivals and the opening hours are tried only when the log is long enough, about seven weeks, because the part that decides must cover one:

```bash
# Use at most 60 runs to choose, four at a time
desflow discover orders.csv --tune --runs 60 --workers 4 --out shop.yaml --report shop.md
```

The report then has a **Score**. The last fifth of the cases is kept aside, and the model is compared with these cases. Next to it stands the score without tuning. The verdict names the weakest part of the model.

Settings that you give yourself are not changed. [Tuning](how-discovery-works.md#tuning) lists what is tried.

---

## Measure a Model You Wrote

The log can also supply only the numbers of a model that you wrote:

```bash
desflow discover orders.csv --blueprint draft.yaml --out shop.yaml
```

Service times, arrivals, the number of people and the shares of the branches come from the log. If you have no `scenario`, the opening hours are added. All else stays as you wrote it, except for the comments, which are lost. The report shows each number before and after.

A step belongs to the task of the same name. If the names differ, write `--task "Final check=inspect"`. A file with `!include` or `!python` is refused.

---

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

Without such rows, desflow estimates which step an open case waits for, and since when. In one log of 200 insurance claims, the claims that waited for their decision were expected 41 hours too late on average. With the rows, the mean error was 0 hours.

**Record the end of each case.** A case whose last step can also be followed by another one looks like an open one, so it can be in the list. Give each finished case a last row of its own, such as an activity `Closed` that starts and ends when the case was done. In the same log this took 6 finished claims out of the list, and the 37 that were open stayed.

In the column **At**, `after_pack` means that the case has done `Pack` and the model chooses its next step. When the report says that a case **had not ended when a run did**, its end is too early or missing. Give `today.yaml` a longer `until`, and print the table again with the script below.

The file has the open orders with their data in it, in [`start_state`](../time-and-pacing/open-work.md#list-the-open-orders). Read it before you share it. `--open-at` does not go together with `--tune` or `--blueprint`.

**To correct the model,** change `today.yaml` itself, which holds the open orders. This script then prints the table again:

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

```bash
python open_case_ends.py today.yaml
```

---

## Models from Sample Records

`desflow payload` reads some records, a JSON Schema or an Avro schema, and writes a model that makes records like them:

```bash
desflow payload events.jsonl --by event_type --out events.yaml
```

`--by` names the field that tells the kinds of record apart. [Records from Samples or Schema](../../how-to/generate-data/payloads-from-your-records.md) shows both ways.

---

## Rules and Limits

- **One run is one possible month**, not the month of your log. Look at several, as in [Number of Runs and Warm-up](../results/replications.md).
- **A good score describes the past.** It does not prove what happens after a change that is not in the log.
- **Invented texts mean nothing.** A comment becomes a random sentence. The report marks these fields.
- **A field follows at most one other field.** If it depends on two, the stronger one is used, and the report names the other.
- **`desflow explain` cannot follow a branch with a condition.** Use `--verify` or an [experiment](../results/experiments.md) for the load.

---

## Full Files

??? example "Full files"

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
