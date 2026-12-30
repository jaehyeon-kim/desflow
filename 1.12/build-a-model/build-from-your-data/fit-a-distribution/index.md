# Fit a Distribution

You write a model of a packing line, and it needs two numbers: **how long does packing take, and how often do orders come?** This page takes both from measured times instead of a guess:

1. You have one column of times, here how long each of 1,179 packings took.
1. `desflow fit` finds the distribution that describes them: `lognormal`, 901 seconds on average.
1. You put it into your model. Each order in a run then takes a random time like the measured ones.

The steps, their order and the packers are yours to write. When a log holds every step, [Discover a Model](https://jaehyeon.me/desflow/latest/build-a-model/build-from-your-data/discover-a-model/index.md) finds these too. [Build from Your Data](https://jaehyeon.me/desflow/latest/build-a-model/build-from-your-data/index.md) compares the ways.

______________________________________________________________________

## Before You Start

- The pages of this section use the log of one shop. If you have no `packing_log` folder yet, make it as in [Get a Log](https://jaehyeon.me/desflow/latest/build-a-model/build-from-your-data/packing-line/#get-a-log): save `packing_line.yaml` from [Full Files](#full-files) and run it once.
- Fitting needs the `fit` extra: `pip install "desflow[fit]"`. [desflow fit](https://jaehyeon.me/desflow/latest/cli/fit/#options) describes every option.

______________________________________________________________________

## Steps

### Make the Columns

`desflow fit` reads one column of a CSV file. This script takes the columns out of the log. Your own times may be in such a file already:

```bash
python log_columns.py
```

```text
1179 packing times and 1462 orders
```

It writes `pack_times.csv`, with the seconds from the start to the end of each packing. It also writes `gaps.csv`, with the seconds between one order and the next, because arrivals are fitted to **the gaps between orders** and not to the times at which they came.

### Fit the Packing Times

A time is never below 0, so that is the lower limit:

**YAML:**

```bash
desflow fit pack_times.csv --column pack_seconds --lower 0 --out fitted/pack.yaml
```

**Builder:**

```python
def fit(file, column):
    """Fits every family to a column of times, and prints the table."""
    result = fit_column(read_column(file, column), unit="s", lower=0)
    print(result.text())
    return result
```

`fit("pack_times.csv", "pack_seconds")` fits the column. The result goes into the model below.

**Low-level:**

The script of the Builder tab has the function, and the low-level script imports it: `from fit_a_distribution import fit`.

Each prints this table. The parameters are in seconds:

```text
1179 rows: 1179 used, 0 missing, 0 invalid
family            status              AIC  KS stat KS p (approx.)  parameters or reason
exponential       rejected                                         its std is 901.1, the data's is 507.7: more than 25% apart
normal            fitted        1.804e+04   0.1154      3.948e-14  mean=901.122, std=507.686 (can draw below the lower bound 0)
lognormal *       fitted        1.755e+04  0.01429         0.9668  mean=900.595, std=507.728
truncated_normal  fitted        1.791e+04  0.09861      1.969e-10  mean=793.394, std=595.669, low=0
constant          skipped                                          the values are not all equal
uniform           rejected                                         its mean is 2240, the data's is 901.1: more than 25% apart
triangular        rejected                                         its mean is 1598, the data's is 901.1: more than 25% apart
gamma             fitted        1.761e+04   0.0504       0.004828  shape=3.76659, scale=239.241
weibull           fitted        1.774e+04  0.07112      1.245e-05  shape=1.90696, scale=1021.24
empirical         fitted                                           values: 1179 numbers
* best: lognormal
```

### Read the Table

- **Fitted** means that the numbers of a distribution were found, not yet that it is a good choice. When its **KS p** is below about 0.05, do not use it. Among the others, the lowest [AIC](https://jaehyeon.me/desflow/latest/cli/fit/#aic-and-the-ks-test) is the best. Here only `lognormal` is left, with a KS p of 0.97. `gamma` and `weibull` look alike, but their KS p is almost 0. `normal` can even draw a time below 0.
- **Rejected** means that its mean or spread is more than 25% off, or that it makes impossible values. `exponential` has a much larger spread than these times.
- **Skipped** means that it cannot fit your data at all. `constant` needs values that are all equal.
- **Did not fit** means that the search for its numbers failed.

The log comes from a model, so the true values are known: `lognormal`, with a mean of 900 seconds and a spread of 500. The fit found 901 and 508.

Every status and what to do

| Status                      | Cause                                                                                                                                   | What to do                                                                                                                                                                                                                                                                                                                                                                                 |
| --------------------------- | --------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `skipped`                   | fewer values than `--min-count`                                                                                                         | collect more data, or use the `empirical` candidate, which is still offered; lower `--min-count` only if the values are known to be typical                                                                                                                                                                                                                                                |
| `skipped`                   | a value of 0 or below, for `gamma`, `weibull` or `lognormal`, which are defined above 0 only                                            | find out what the zeros are: rounding (record finer times), a different kind of event (remove it from the data), or real zero durations (use a family with no positive-only support, such as `exponential` or `truncated_normal`)                                                                                                                                                          |
| `skipped`                   | `poisson` or `geometric` named in `--candidates`, with the reason `<family> counts whole numbers, and fit tries families of times only` | fit the times with a family of times; the two families are for counts, not times                                                                                                                                                                                                                                                                                                           |
| `skipped`                   | every value is the same, so only `constant` and `empirical` are fitted                                                                  | use `constant`, or check that the column is the one meant                                                                                                                                                                                                                                                                                                                                  |
| `skipped`                   | a value below `low`, for `truncated_normal`, whose `low` is `--lower`, or 0                                                             | set `--lower` to the true lower bound                                                                                                                                                                                                                                                                                                                                                      |
| `did not fit`               | scipy's fit raised an error or its search did not settle; the reason is scipy's message                                                 | the data is far from that family's shape: choose another family; more data can help                                                                                                                                                                                                                                                                                                        |
| `rejected`                  | a fitted parameter is not finite or is out of the family's range                                                                        | as for `did not fit`                                                                                                                                                                                                                                                                                                                                                                       |
| `rejected`                  | the fitted mean or standard deviation is more than `--tolerance` from the data's                                                        | look for outliers: correct or remove a value that is a recording error, and keep one that is real. `--upper` leaves out values above it only with `--drop-invalid`; without it, such a value stops the fit with status 2. With `--upper`, only the families bounded above, `uniform` and `triangular`, can be chosen as best, then `empirical`. Or use `--bins` for an empirical histogram |
| `rejected`                  | a value lies where the family cannot draw                                                                                               | as for the zeros above                                                                                                                                                                                                                                                                                                                                                                     |
| `fitted` with a bounds note | the family can draw below `--lower` or above `--upper`, such as `normal` below 0                                                        | it is chosen only when nothing within the bounds fits; prefer a family with the right support                                                                                                                                                                                                                                                                                              |

### Fit the Arrivals

The gaps between the orders are fitted in the same way:

**YAML:**

```bash
desflow fit gaps.csv --column gap_seconds --lower 0 --out fitted/orders.yaml
```

**Builder:**

`fit("gaps.csv", "gap_seconds")` fits them.

**Low-level:**

`fit("gaps.csv", "gap_seconds")` fits them.

The best is `gamma`, with a shape of 0.93 and a scale of 635: an order every 591 seconds on average. `exponential` has the same AIC in the table and is as good, so either will do.

### Quality of the Fit

**Look at the plot.** The left side shows your data over values drawn from the fit. On the right, the points should lie on the line. If they leave it at one end, the fit is wrong for the shortest or the longest times.

**Read the warnings.** The fit treats each value as independent of the others. It warns when your file says otherwise:

- The times get longer or shorter along the file. Something changed, so fit each part on its own.
- Neighbours are alike, such as several large orders in a row. In the model the queues will be shorter than in reality. Fit each kind on its own.
- The file is sorted. Then neither pattern can be detected. Use the order in which the times were measured.

**Try the second best.** If two are close, run your model with both. When the answer stays the same, the choice does not matter. [Try Both Close Fits](https://jaehyeon.me/desflow/latest/learn/inputs/fit-the-inputs/#try-both-close-fits) shows it.

A good fit does not validate the model. Compare the results of the model with observed values, as in [Compare With Observed Values](https://jaehyeon.me/desflow/latest/run-a-study/compare-designs/experiment-results/#compare-with-observed-values).

### Put the Fits into the Model

**YAML:**

`--out` has written each fit to a file, and the blueprint includes both. An arrival also needs the task that it starts, so `spawn` is added:

```yaml
services:
  pick: {dist: exponential, mean: 2 min}
  sort: {dist: gamma, shape: 4, scale: 80}
  # The fitted packing time
  pack: !include fitted/pack.yaml
  check: {dist: exponential, mean: 200}
  send: {dist: exponential, mean: 100}

arrivals:
  # The fitted gaps between orders, with the task that each order starts
  orders: !include {file: fitted/orders.yaml, spawn: pick}
```

The file of the packing time:

```yaml
# Fitted by desflow fit from pack_times.csv, column pack_seconds: lognormal, from 1179
# values in s, written in seconds.
dist: lognormal

mean: 900.595

std: 507.728
```

**Builder:**

```python
.add_service("pick", dist="exponential", mean="2 min")
.add_service("sort", dist="gamma", shape=4, scale=80)
# The fitted packing time: the settings of the best candidate
.add_service("pack", **packing.settings())
.add_service("check", dist="exponential", mean=200)
.add_service("send", dist="exponential", mean=100)
# The fitted gaps between orders
.add_arrival("orders", spawn="pick", **gaps.settings())
```

**Low-level:**

```python
def params(packing, gaps) -> SimParameter:
    """The packing line with the two fitted distributions."""
    return SimParameter(
        sim_id="Shop",
        # The fitted gaps between orders
        arrival={"orders": DistributionConfig(**gaps.settings())},
        service={
            "pick": DistributionConfig(dist="exponential", mean=120),
            "sort": DistributionConfig(dist="gamma", shape=4, scale=80),
            # The fitted packing time: the settings of the best candidate
            "pack": DistributionConfig(**packing.settings()),
            "check": DistributionConfig(dist="exponential", mean=200),
            "send": DistributionConfig(dist="exponential", mean=100),
        },
        resources={
            "pickers": CapacityConfig(current_cap=1, max_cap=1),
            "packers": CapacityConfig(current_cap=3, max_cap=3),
        },
    )
```

To use a fit other than the best, call `result.settings("gamma")` in Python, or name it with `--candidates gamma` in the command.

### No Good Fit

If no distribution fits, desflow uses your data itself: it draws one of your values at random. This is the `empirical` distribution. For many values, a histogram is shorter:

```python
result = fit_column(times, unit="s", candidates=["empirical"], bins=10)
```

On the command line, add `--candidates empirical --bins 10`. Such a distribution never draws a value outside your data. If your longest packing took an hour, the model never sees a longer one.

______________________________________________________________________

## Check the Result

Run the model for ten days, as long as the log, and compare it with the log:

**YAML:**

```bash
desflow run fit_a_distribution.yaml --stdout | grep -E "sort.wait_mean|pack.service_mean" | tail -n 2
```

```text
{"stream_type":"telemetry","sim_ts":864000.0,"timestamp":"...","path_id":"Shop.stats.tasks.sort.wait_mean","value":289.0229063931298}
{"stream_type":"telemetry","sim_ts":864000.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack.service_mean","value":919.6413507526005}
```

**Builder:**

```bash
python fit_a_distribution.py
```

After the two tables it prints:

```text
mean packing time: 920 s
mean wait to sort: 289 s
```

**Low-level:**

```bash
python fit_a_distribution_low_level.py
```

After the two tables it prints:

```text
mean packing time: 920 s
mean wait to sort: 289 s
```

|                          | Log         | Model       |
| ------------------------ | ----------- | ----------- |
| Mean packing time        | 901 seconds | 920 seconds |
| Mean wait before sorting | 206 seconds | 289 seconds |

The packing time agrees within 2%. The wait is 83 seconds longer, because the orders of this run are other random orders, and a few busy hours change the wait of ten days. [Replay Recorded Arrivals](https://jaehyeon.me/desflow/latest/build-a-model/build-from-your-data/replay-recorded-arrivals/index.md) uses the orders of the log themselves. To see what is usual, run the model [several times](https://jaehyeon.me/desflow/latest/run-a-study/repeat-the-run/number-of-runs-and-warm-up/index.md).

______________________________________________________________________

## Full Files

Get a Log: packing_line.yaml and log_columns.py

```yaml
# A packing line that writes the event log of the Packing Line example page.
#
# A picker fetches each order from the shelves and sends it off at the end. Packers
# sort, pack and check it. Three orders in ten need no box, and one packed order in
# eight fails its check and is packed again. What the box costs depends on the size. The
# events go to packing_log/ as JSON Lines. Run it with: desflow run packing_line.yaml
simulation:
  sim_id: Shop
  factor: 0
  random_seed: 4
  logical_start_time: 2026-03-02T00:00:00

resources:
  pickers: {current_cap: 1}
  packers: {current_cap: 3}

services:
  pick: {dist: exponential, mean: 2 min}
  sort: {dist: gamma, shape: 4, scale: 80}
  pack: {dist: lognormal, mean: 900, std: 500}
  check: {dist: exponential, mean: 200}
  send: {dist: exponential, mean: 100}

arrivals:
  orders:
    dist: exponential
    mean: 10 min
    spawn: pick
    attributes:
      size:
        gen: weighted
        options: {small: 5, medium: 3, large: 2}

tasks:
  pick:
    service: pick
    resource: pickers
    attributes: [size]
    payload:
      activity: Pick
      resource: pickers
      order_number: {gen: sequence, start: 1, format: "O-{:05d}"}
      customer: {gen: fake, method: name}
    next: sort
  sort:
    service: sort
    resource: packers
    vars:
      wrapping:
        gen: weighted
        options: {box: 7, none: 3}
    payload:
      activity: Sort
      resource: packers
      wrapping: {gen: var, name: wrapping}
    # The answer is kept, so that the next step can follow it
    set:
      wrapping: {gen: var, name: wrapping}
    next:
      when:
        - {condition: attr.wrapping == 'box', task: pack}
      default: send
  pack:
    service: pack
    resource: packers
    attributes: [size]
    payload:
      activity: Pack
      resource: packers
      box_cost:
        gen: switch
        on: {gen: attr, name: size}
        cases:
          small: {gen: sample, dist: gamma, shape: 4, scale: 0.15, decimals: 2}
          medium: {gen: sample, dist: gamma, shape: 4, scale: 0.25, decimals: 2}
          large: {gen: sample, dist: gamma, shape: 4, scale: 0.5, decimals: 2}
    next: check
  check:
    service: check
    resource: packers
    payload: {activity: Check, resource: packers}
    next:
      weights: {send: 7, pack: 1}
  send:
    service: send
    resource: pickers
    payload: {activity: Send, resource: pickers}

egress:
  # One file for each batch of events, in a folder of its own
  - type: Jsonl
    config: {default_path: packing_log/events.jsonl}

run: {until: 10 days, drain: true}
```

```python
"""Takes the inputs of a model out of the log of the packing line.

pack_times.csv holds how long each packing took, gaps.csv the time between one order and
the next, and orders.csv when each order came and its size.
Run it beside packing_log with: python log_columns.py
"""

import csv
import json
from pathlib import Path

records = [
    json.loads(line)
    for file in Path("packing_log").glob("*.jsonl")
    for line in file.read_text("utf-8").splitlines()
]
records.sort(key=lambda record: record["sim_ts"])

started, sizes = {}, {}
pack_times, orders = [], []
for record in records:
    key, task, now = record["key"], record["task"], record["sim_ts"]
    if task == "pick" and record.get("status") == "queued":
        orders.append((round(now, 1), key))  # the order came
    if task == "pack" and record.get("status") == "started":
        started[key] = now
    if task == "pack" and "activity" in record:
        pack_times.append(round(now - started[key], 1))  # it is packed
    if "size" in record:
        sizes[key] = record["size"]

with open("pack_times.csv", "w", newline="", encoding="utf-8") as file:
    csv.writer(file).writerows([["pack_seconds"], *([time] for time in pack_times)])
with open("gaps.csv", "w", newline="", encoding="utf-8") as file:
    times = [time for time, _ in orders]
    gaps = ([round(b - a, 1)] for a, b in zip(times, times[1:]))
    csv.writer(file).writerows([["gap_seconds"], *gaps])
with open("orders.csv", "w", newline="", encoding="utf-8") as file:
    rows = ((time, key, sizes[key]) for time, key in orders)
    csv.writer(file).writerows([["time", "order_id", "size"], *rows])
print(f"{len(pack_times)} packing times and {len(orders)} orders")
```

Put the Fits into the Model

**YAML:**

```yaml
# The packing line, written by hand, with the packing time and the arrivals that
# desflow fit found.
#
# The fits read pack_times.csv and gaps.csv, and write the two files of fitted/.
# Run it with: desflow run fit_a_distribution.yaml --stdout
simulation: {sim_id: Shop, factor: 0, random_seed: 42}

resources:
  pickers: {current_cap: 1}
  packers: {current_cap: 3}

services:
  pick: {dist: exponential, mean: 2 min}
  sort: {dist: gamma, shape: 4, scale: 80}
  # The fitted packing time
  pack: !include fitted/pack.yaml
  check: {dist: exponential, mean: 200}
  send: {dist: exponential, mean: 100}

arrivals:
  # The fitted gaps between orders, with the task that each order starts
  orders: !include {file: fitted/orders.yaml, spawn: pick}

tasks:
  pick:
    service: pick
    resource: pickers
    payload: {activity: Pick}
    next: sort
  sort:
    service: sort
    resource: packers
    payload: {activity: Sort}
    # Three orders in ten need no box
    next:
      weights: {pack: 7, send: 3}
  pack:
    service: pack
    resource: packers
    payload: {activity: Pack}
    next: check
  check:
    service: check
    resource: packers
    payload: {activity: Check}
    # One packed order in eight is packed again
    next:
      weights: {send: 7, pack: 1}
  send:
    service: send
    resource: pickers
    payload: {activity: Send}

stats: {level: typical, interval: 1 hour}

run: {until: 10 days}
```

```yaml
# Fitted by desflow fit from pack_times.csv, column pack_seconds: lognormal, from 1179
# values in s, written in seconds.
dist: lognormal

mean: 900.595

std: 507.728
```

```yaml
# Fitted by desflow fit from gaps.csv, column gap_seconds: gamma, from 1461 values in s,
# written in seconds.
dist: gamma

shape: 0.930757

scale: 634.515
```

**Builder:**

```python
"""The packing line, written by hand, with the packing time and the arrivals fitted to
its log.

The script fits pack_times.csv and gaps.csv, which log_columns.py writes, prints the
tables of candidates and runs the line for ten days with the best ones.
Run it with: python fit_a_distribution.py
"""

from desflow import Next, SimulationContext, fit_column
from desflow.analysis import read_column


def fit(file, column):
    """Fits every family to a column of times, and prints the table."""
    result = fit_column(read_column(file, column), unit="s", lower=0)
    print(result.text())
    return result


def histogram():
    """The packing times themselves, as a histogram of 10 bins."""
    times = read_column("pack_times.csv", "pack_seconds")
    result = fit_column(times, unit="s", candidates=["empirical"], bins=10)
    return result


def line(packing, gaps) -> SimulationContext:
    """The packing line with the two fitted distributions."""
    app = (
        SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        .add_resource("pickers", current_cap=1)
        .add_resource("packers", current_cap=3)
        .add_service("pick", dist="exponential", mean="2 min")
        .add_service("sort", dist="gamma", shape=4, scale=80)
        # The fitted packing time: the settings of the best candidate
        .add_service("pack", **packing.settings())
        .add_service("check", dist="exponential", mean=200)
        .add_service("send", dist="exponential", mean=100)
        # The fitted gaps between orders
        .add_arrival("orders", spawn="pick", **gaps.settings())
        .with_stats("typical", interval="1 hour")
    )

    @app.task(service_id="pick", resource_id="pickers", next="sort")
    def pick(task_id):
        return {"activity": "Pick"}

    # Three orders in ten need no box
    @app.task(
        service_id="sort",
        resource_id="packers",
        next=Next(weights={"pack": 7, "send": 3}),
    )
    def sort(task_id):
        return {"activity": "Sort"}

    @app.task(service_id="pack", resource_id="packers", next="check")
    def pack(task_id):
        return {"activity": "Pack"}

    # One packed order in eight is packed again
    @app.task(
        service_id="check",
        resource_id="packers",
        next=Next(weights={"send": 7, "pack": 1}),
    )
    def check(task_id):
        return {"activity": "Check"}

    @app.task(service_id="send", resource_id="pickers")
    def send(task_id):
        return {"activity": "Send"}

    return app


if __name__ == "__main__":
    app = line(fit("pack_times.csv", "pack_seconds"), fit("gaps.csv", "gap_seconds"))
    app.run(until="10 days")
    found = app.env.stats.readings()
    print(f"mean packing time: {found['Shop.stats.tasks.pack.service_mean']:.0f} s")
    print(f"mean wait to sort: {found['Shop.stats.tasks.sort.wait_mean']:.0f} s")
```

**Low-level:**

```python
"""The packing line, written by hand, with the packing time and the arrivals fitted to
its log: the low-level API.

It fits pack_times.csv and gaps.csv as fit_a_distribution.py does, which has to be in the same folder.
Run it with: python fit_a_distribution_low_level.py
"""

import itertools
from collections import defaultdict

from desflow import (
    CapacityConfig,
    DistributionConfig,
    DynamicResource,
    Next,
    Router,
    SimParameter,
    SimulationContext,
    Upstream,
)
from fit_a_distribution import fit


def params(packing, gaps) -> SimParameter:
    """The packing line with the two fitted distributions."""
    return SimParameter(
        sim_id="Shop",
        # The fitted gaps between orders
        arrival={"orders": DistributionConfig(**gaps.settings())},
        service={
            "pick": DistributionConfig(dist="exponential", mean=120),
            "sort": DistributionConfig(dist="gamma", shape=4, scale=80),
            # The fitted packing time: the settings of the best candidate
            "pack": DistributionConfig(**packing.settings()),
            "check": DistributionConfig(dist="exponential", mean=200),
            "send": DistributionConfig(dist="exponential", mean=100),
        },
        resources={
            "pickers": CapacityConfig(current_cap=1, max_cap=1),
            "packers": CapacityConfig(current_cap=3, max_cap=3),
        },
    )


class Line:
    """The steps of an order, from the shelves to the van."""

    def __init__(self, env, sampler):
        self.env, self.sampler = env, sampler
        self.pools = {
            name: DynamicResource(env, "Shop", name) for name in ("pickers", "packers")
        }
        self.numbers = defaultdict(itertools.count)  # one count for each step
        # Three orders in ten need no box, and one packed order in eight is packed again
        self.after_sorting = Router(Next(weights={"pack": 7, "send": 3}))
        self.after_sorting.rng = sampler.generator("route.sort")
        self.after_checking = Router(Next(weights={"send": 7, "pack": 1}))
        self.after_checking.rng = sampler.generator("route.check")

    def step(self, name, pool, key):
        """One step: wait for somebody of the pool, and work."""
        number, stats = next(self.numbers[name]), self.env.stats
        stats.task_queued(name, number)
        with self.pools[pool].request() as request:
            yield request
            stats.task_started(name, number)
            time = self.env.registry.get_config(f"Shop.service.{name}")
            yield self.env.timeout(self.sampler.sample(time))
        stats.task_finished(name, number)
        self.env.publish_event(key, {"activity": name.capitalize()}, name, number)
        return Upstream(number, key, {}, {})

    def order(self, key):
        yield from self.step("pick", "pickers", key)
        done = yield from self.step("sort", "packers", key)
        after = self.after_sorting.choose(done)
        while after == "pack":
            yield from self.step("pack", "packers", key)
            done = yield from self.step("check", "packers", key)
            after = self.after_checking.choose(done)
        yield from self.step("send", "pickers", key)


def arrivals(env, sampler, line):
    gap = env.registry.get_config("Shop.arrival.orders")
    for number in itertools.count(1):
        yield env.timeout(sampler.sample(gap))
        env.process(line.order(f"orders-{number}"))


def shop(packing, gaps) -> SimulationContext:
    def model(env, sampler):
        env.registry.register_sim_parameter(params(packing, gaps))
        return [env.process(arrivals(env, sampler, Line(env, sampler)))]

    app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
    return app.add_low_level(model).with_stats("typical", interval="1 hour")


if __name__ == "__main__":
    app = shop(fit("pack_times.csv", "pack_seconds"), fit("gaps.csv", "gap_seconds"))
    app.run(until="10 days")
    found = app.env.stats.readings()
    print(f"mean packing time: {found['Shop.stats.tasks.pack.service_mean']:.0f} s")
    print(f"mean wait to sort: {found['Shop.stats.tasks.sort.wait_mean']:.0f} s")
```

```python
"""The packing line, written by hand, with the packing time and the arrivals fitted to
its log.

The script fits pack_times.csv and gaps.csv, which log_columns.py writes, prints the
tables of candidates and runs the line for ten days with the best ones.
Run it with: python fit_a_distribution.py
"""

from desflow import Next, SimulationContext, fit_column
from desflow.analysis import read_column


def fit(file, column):
    """Fits every family to a column of times, and prints the table."""
    result = fit_column(read_column(file, column), unit="s", lower=0)
    print(result.text())
    return result


def histogram():
    """The packing times themselves, as a histogram of 10 bins."""
    times = read_column("pack_times.csv", "pack_seconds")
    result = fit_column(times, unit="s", candidates=["empirical"], bins=10)
    return result


def line(packing, gaps) -> SimulationContext:
    """The packing line with the two fitted distributions."""
    app = (
        SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        .add_resource("pickers", current_cap=1)
        .add_resource("packers", current_cap=3)
        .add_service("pick", dist="exponential", mean="2 min")
        .add_service("sort", dist="gamma", shape=4, scale=80)
        # The fitted packing time: the settings of the best candidate
        .add_service("pack", **packing.settings())
        .add_service("check", dist="exponential", mean=200)
        .add_service("send", dist="exponential", mean=100)
        # The fitted gaps between orders
        .add_arrival("orders", spawn="pick", **gaps.settings())
        .with_stats("typical", interval="1 hour")
    )

    @app.task(service_id="pick", resource_id="pickers", next="sort")
    def pick(task_id):
        return {"activity": "Pick"}

    # Three orders in ten need no box
    @app.task(
        service_id="sort",
        resource_id="packers",
        next=Next(weights={"pack": 7, "send": 3}),
    )
    def sort(task_id):
        return {"activity": "Sort"}

    @app.task(service_id="pack", resource_id="packers", next="check")
    def pack(task_id):
        return {"activity": "Pack"}

    # One packed order in eight is packed again
    @app.task(
        service_id="check",
        resource_id="packers",
        next=Next(weights={"send": 7, "pack": 1}),
    )
    def check(task_id):
        return {"activity": "Check"}

    @app.task(service_id="send", resource_id="pickers")
    def send(task_id):
        return {"activity": "Send"}

    return app


if __name__ == "__main__":
    app = line(fit("pack_times.csv", "pack_seconds"), fit("gaps.csv", "gap_seconds"))
    app.run(until="10 days")
    found = app.env.stats.readings()
    print(f"mean packing time: {found['Shop.stats.tasks.pack.service_mean']:.0f} s")
    print(f"mean wait to sort: {found['Shop.stats.tasks.sort.wait_mean']:.0f} s")
```
