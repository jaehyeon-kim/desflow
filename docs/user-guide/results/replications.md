# Replications

One run of a model is one sample: another seed draws other times and gives other values. [Replications](../../learn/concepts/output-analysis.md#replications) run the same model with many seeds and summarise each built-in statistic with a mean and a [95% interval](../../learn/concepts/output-analysis.md#interval-and-half-width). This page shows how to run them from the command line and from Python, in each of the three ways to write a model, what they return and send to the sinks, and how the seeds and intervals are made.

---

## What It Is

A replication is one run of the model with a seed of its own. N replications give N independent values of each [built-in statistic](statistics.md), such as the mean wait of a task. Their mean is the estimate, and the **half-width** of its 95% interval says how precise it is: with 95% confidence, the true value lies within the mean plus or minus the half-width. [Trusting Results](../../learn/studies/trusting-results.md) shows on the shop why one run is not an answer and how to choose the number of replications.

---

## How to Use It

### Run Replications

Give the model, the number of replications, the seed they are spawned from and the time the arrivals stop:

=== "YAML"

    ```bash
    desflow run replications.yaml --replications 20 --measure tasks.pack.wait_mean
    ```

    `--seed` overrides `simulation.random_seed`, and `--until` overrides `run.until`, as for one run. `--level` sets the confidence level (0.95 when it is not given), `--workers` sets how many replications run at once, each in its own process, and `--drain` drains every replication, as `run.drain: true` does. The command prints the summary, the seed of each replication and the command that repeats one. The blueprint's own `warmup` applies to every replication:

    ```yaml title="examples/yaml/replications.yaml:seed"
    # The replications' seeds are spawned from this one; --seed overrides it
    random_seed: 42
    warmup: 3 min
    ```

=== "Builder"

    ```python title="docs/snippets/pages/replications.py:builder"
    # shop is a function returning a new SimulationContext, called once per run
    result = replicate(shop, 3, seed=42, until="1 h", warmup="3 min", measures=MEASURES)
    ```

    `shop` is a function with no arguments that returns a new `SimulationContext`, such as [the example's](https://github.com/jaehyeon-kim/desflow/blob/main/examples/builder/replications_example.py), because each replication starts from a new context. A blueprint path works here too.

=== "Low-level"

    ```python title="docs/snippets/pages/replications.py:low-level"
    def model(env, sampler):
        """Builds the shop in the environment it is given, drawing from sampler."""
        env.registry.register_sim_parameter(PARAMS)
        env.process(orders(env, sampler, DynamicResource(env, "Shop", "packers")))


    def low_level():
        shop = LowLevelModel(model, sim_id="Shop")
        return replicate(shop, 3, seed=42, until=3600, warmup=180, measures=MEASURES)
    ```

    `LowLevelModel` takes a function that builds the model, given an environment and a sampler, and the `sim_id` that the model's statistics are published under. The function registers the parameters, builds the resources and starts the processes. It sets up no statistics, because `replicate` does, and it sets up no sinks. Its tasks report their steps to `env.stats`, as [Statistics](statistics.md) shows.

`replicate` takes these options:

| Option | What it sets | Default |
|---|---|---|
| `n` | how many replications, 2 or more | |
| `seed` | the seed the replications' seeds are spawned from, a whole number of 0 or more and not `true`; None draws one and logs it | |
| `until` | where each replication's arrivals stop, in seconds or a duration such as `"1 h"`; the replication ends there unless `stop` ends it earlier or `drain` runs on | a blueprint's `run.until` |
| `stop` | ends each replication when it happens, as for `run()`: `{"signal": name}`, a signal's name, or `{"condition": "..."}`; for a `LowLevelModel`, a function of the environment that returns the event | a blueprint's `run.stop` |
| `drain` | at `until`, stop the arrivals and run each replication on until no entity is left: `True`, or `{"limit": "1 h"}`; a `LowLevelModel` is drained when its function returns its arrival processes and reports its entities with `env.stats.flow_started` and `flow_finished` | a blueprint's `run.drain` |
| `warmup` | the end of each replication's warm-up | the model's own |
| `measures` | the statistics to summarise | every statistic the run publishes, at least up to `typical` |
| `level` | the confidence level of the half-widths | 0.95 |
| `precision` | adds replications to the first `n`, 10 or more, until each half-width is at most this share of its mean, such as 0.05; needs `measures` | none |
| `max_n` | the most replications a `precision` runs | 100 |
| `workers` | how many replications run at once, each in its own process | 1 |
| `overrides` | registry paths and the values every replication starts with, such as `{"Shop.resources.packers.current_cap": 3}`, set in the order given; a value the registry would refuse or clamp is refused, so a `max_cap` below the current `current_cap` needs `current_cap` set first | none |

### Choose the Measures

A measure is a statistic's published name without the sim id and `stats`, such as `tasks.pack.wait_mean` for `Shop.stats.tasks.pack.wait_mean`. [Reference, Statistics](../../reference/statistics.md) lists them. Each replication keeps the statistics level its measures need, whatever level the model sets: `basic` for counts and time averages, `typical` for means and maxima of waits and services, and `all` for percentiles. A higher level the model sets stays.

A name that no replication publishes is refused, with the names the model does publish. The exception is a count that the statistics leave out while it is 0: a task's `in_progress`, `finished`, `balked`, `reneged`, `failed`, `interrupted`, `preempted` and `resumed`, and a flow's `finished`, `started`, `in_system` and `failed`. Such a count is 0 in a replication that did not publish it, also when no replication published it, once a replication published another statistic of the same task or flow. A name of a task or flow that no replication published anything of is still refused. `desflow test`, an experiment's counts and `desflow explain --verify` read these counts the same way. A mean with no observation in a replication, such as the wait of a task that never started, is refused with the replication's number rather than left out.

### Find the Warm-up

`desflow warmup` runs a model from empty with several seeds and says from when each measure has settled:

=== "YAML"

    ```bash
    desflow warmup replications.yaml --until "2 h" --measure tasks.pack.wait_mean --measure resources.packers.utilization_avg --plot warmup.png
    ```

=== "Builder"

    ```python title="docs/snippets/pages/replications.py:warmup"
    # 10 runs of 2 hours from an empty shop, each cut into 100 windows
    found = find_warmup(shop, MEASURES, seed=42, until="2 h")
    print(found.text())
    print(found.warmup)  # seconds, or None when a measure has not settled
    ```

=== "Low-level"

    `find_warmup` takes a `LowLevelModel` in place of `shop`.

<!-- records: replications-warmup -->
```text
10 replications of 7200 s, in windows of 72 s
measure                                 level  settled from
tasks.pack.wait_mean                      4.2         144 s
resources.packers.utilization_avg          80         360 s
Suggested warm-up: 360 s
```

Set `warmup` to that time or later. Give `--until` many times the warm-up you expect, and look at the plot, because the suggestion is an estimate. A warm-up is only for a model that settles. A shop with opening hours, or a run that ends by itself, starts empty in reality too, so its start is part of the answer. A model with more work than it can do never settles. When a measure has not settled by half of the run, the command suggests nothing and exits with status 1.

### Stop at a Precision

With `--precision`, desflow decides how many replications to run. It starts with those of `--replications` and adds more until the half-width of every `--measure` is at most that share of its mean:

=== "YAML"

    ```bash
    desflow run replications.yaml --replications 10 --measure tasks.pack.wait_mean --precision 0.1 --max-replications 200
    ```

=== "Builder"

    ```python title="docs/snippets/pages/replications.py:precision"
    # 10 replications, then more until each half-width is within 10% of its mean
    result = replicate(
        shop, 10, seed=42, until="1 h", warmup="3 min", measures=MEASURES,
        precision=0.1, max_n=200,
    )  # fmt: skip
    print(result.precision["replications"], result.precision["reached"])
    ```

=== "Low-level"

    `replicate` takes a `LowLevelModel` in place of `shop`.

The mean wait of this shop needs 33 replications for 10%. A run that reaches `--max-replications` first still gives its summary, and says which measure missed the precision and by how much. In Python, `result.precision` holds the same: `replications`, `reached`, and a row in `missed` for each such measure.

### Read the Result

`replicate`, imported with `from desflow import replicate`, returns a `Replications`. Its `summary` has one row per measure: a mapping with `measure`, `n`, `mean`, `half_width` and `level`. The interval runs from `mean - half_width` to `mean + half_width`. Its `table` has one row per replication and measure, with the replication's number and seed, and `seeds` lists the seeds in order:

```python title="docs/snippets/pages/replications.py:read"
print(result.summary_text())  # each measure's n, mean and half-width
for row in result.summary:  # measure, n, mean, half_width and level
    low, high = row["mean"] - row["half_width"], row["mean"] + row["half_width"]
    print(f"{row['measure']}: {low:.2f} to {high:.2f} ({row['level']:.0%})")
print(result.seeds)  # replication i ran with seeds[i - 1]
for row in result.table:  # one row per replication and measure
    print(row["replication"], row["seed"], row["measure"], row["value"])
```

The summary of the three replications above:

<!-- records: replications-summary -->
```text
measure                               n          mean    half-width (95%)
tasks.pack.wait_mean                  3         4.327               1.776
resources.packers.utilization_avg     3         80.55               4.613
```

Three replications give a wide interval. [Trusting Results](../../learn/studies/trusting-results.md#choose-the-precision) shows how to choose enough.

### Write the Result to a File

`desflow run --summary PATH` writes the result to one JSON file when the replications end. A program that runs desflow, such as a task in a pipeline, then reads the numbers from the file instead of the printed table. A folder in the path that does not exist is created:

```bash
desflow run replications.yaml --replications 3 --measure tasks.pack.wait_mean --summary result.json
```

The file these three replications write, with the versions shown as `...`:

<!-- records: replications-file -->
```text
{
  "command": "desflow run",
  "model": {
    "form": "yaml",
    "source": "replications.yaml",
    "sha256": "162f01a2a9e561a706ec2b5e3dd4848b2b06a628334acc2bbd697289f6f5e833",
    "sim_id": "Shop"
  },
  "versions": {
    "desflow": "...",
    "simpy": "...",
    "numpy": "...",
    "python": "..."
  },
  "settings": {
    "until": 3600.0,
    "drain": false,
    "seed": 42,
    "replications": 3,
    "level": 0.95,
    "measures": [
      "tasks.pack.wait_mean"
    ],
    "workers": 1,
    "variables": {}
  },
  "seeds": [
    2684470948,
    4091952314,
    233227757
  ],
  "summary": [
    {
      "statistic": "tasks.pack.wait_mean",
      "unit": "s",
      "population": "started instances",
      "n": 3,
      "mean": 4.327455004,
      "half_width": 1.775561705,
      "low": 2.5518933,
      "high": 6.103016709,
      "level": 0.95
    }
  ],
  "results": [
    {
      "replication": 1,
      "seed": 2684470948,
      "statistic": "tasks.pack.wait_mean",
      "unit": "s",
      "population": "started instances",
      "value": 4.074824798
    },
    {
      "replication": 2,
      "seed": 4091952314,
      "statistic": "tasks.pack.wait_mean",
      "unit": "s",
      "population": "started instances",
      "value": 3.77331804
    },
    {
      "replication": 3,
      "seed": 233227757,
      "statistic": "tasks.pack.wait_mean",
      "unit": "s",
      "population": "started instances",
      "value": 5.134222175
    }
  ]
}
```

The file holds these keys, in this order:

- `command`: `desflow run`.
- `model`: the form, the file as given, the file's SHA-256 and the sim id, as in an experiment's `experiment.json` ([Experiment Results](experiment-results.md)).
- `versions`: the versions of desflow, SimPy, NumPy and Python that ran it.
- `settings`: `until` in seconds, `drain`, `seed`, `replications`, `level`, `measures` (null for every statistic), `workers`, and the `--var` values as `variables`.
- `seeds`: the seed of each replication, in order.
- `summary`: one row per measure, with the columns of `summary.csv` for one design: `statistic`, `unit`, `population`, `n`, `mean`, `half_width`, `low`, `high` and `level`.
- `results`: one row per replication and measure, with the columns of `results.csv` for one design, without `kind`: `replication`, `seed`, `statistic`, `unit`, `population` and `value`.

Without `--replications`, `--summary` writes the statistics of the single run. `seeds`, `summary` and `results` are replaced by `end_time`, the simulation time the run ended at, and `statistics`, one row per statistic with `statistic`, `unit`, `population` and `value`. A single run collects no statistics unless its blueprint sets `stats`, so with `--summary` it keeps every statistic up to `typical`, as replications do. A model with sinks then also sends them the statistics telemetry that `stats: typical` publishes.

The file is written only when the run ends with exit code 0. It is written to a temporary file beside it, then moved into place, so a reader never sees half a file. A file already at PATH is removed when the run starts, so a run that fails, or is stopped with Ctrl+C or SIGTERM, leaves no file to be read as its result, and a stopped run says so on stderr. `--summary` works with `--stdout`, and is refused with `--sample` and `--watch`.

### Repeat One Replication

Each replication's seed is a plain integer, recorded in `seeds` and in every row of the table. Any replication can therefore be repeated on its own, with the same end time, drain and [warm-up](../../learn/concepts/output-analysis.md#one-run-starts-empty): `desflow run shop.yaml --seed <its seed>`, `random_seed` in a builder context, or `Sampler(seed=...)` in the low-level API. That run publishes its event records, which replications do not.

### What the Sinks Receive

When the model has sinks, a blueprint's `egress` or a builder's `add_egress`, they receive the result once, as telemetry stamped at the end time: each replication's value, then each measure's mean, half-width and count. A low-level model has no sinks of its own. Below are the records a Console sink receives from the three replications above, with each value rounded to 10 significant digits because the last digits differ between platforms:

<!-- records: replications-telemetry -->
```text
[TEL] {'sim_ts': 3600.0, 'timestamp': '...', 'path_id': 'Shop.stats.tasks.pack.wait_mean.replication.1', 'value': 4.074824798}
[TEL] {'sim_ts': 3600.0, 'timestamp': '...', 'path_id': 'Shop.stats.tasks.pack.wait_mean.replication.2', 'value': 3.77331804}
[TEL] {'sim_ts': 3600.0, 'timestamp': '...', 'path_id': 'Shop.stats.tasks.pack.wait_mean.replication.3', 'value': 5.134222175}
[TEL] {'sim_ts': 3600.0, 'timestamp': '...', 'path_id': 'Shop.stats.resources.packers.utilization_avg.replication.1', 'value': 78.48408509}
[TEL] {'sim_ts': 3600.0, 'timestamp': '...', 'path_id': 'Shop.stats.resources.packers.utilization_avg.replication.2', 'value': 81.07923191}
[TEL] {'sim_ts': 3600.0, 'timestamp': '...', 'path_id': 'Shop.stats.resources.packers.utilization_avg.replication.3', 'value': 82.08253291}
[TEL] {'sim_ts': 3600.0, 'timestamp': '...', 'path_id': 'Shop.stats.tasks.pack.wait_mean.mean', 'value': 4.327455004}
[TEL] {'sim_ts': 3600.0, 'timestamp': '...', 'path_id': 'Shop.stats.tasks.pack.wait_mean.half_width', 'value': 1.775561705}
[TEL] {'sim_ts': 3600.0, 'timestamp': '...', 'path_id': 'Shop.stats.tasks.pack.wait_mean.n', 'value': 3}
[TEL] {'sim_ts': 3600.0, 'timestamp': '...', 'path_id': 'Shop.stats.resources.packers.utilization_avg.mean', 'value': 80.54861664}
[TEL] {'sim_ts': 3600.0, 'timestamp': '...', 'path_id': 'Shop.stats.resources.packers.utilization_avg.half_width', 'value': 4.61299164}
[TEL] {'sim_ts': 3600.0, 'timestamp': '...', 'path_id': 'Shop.stats.resources.packers.utilization_avg.n', 'value': 3}
```

[Records and Telemetry](../../reference/records-and-telemetry.md#telemetry-names) lists the names.

---

## How It Works

**Seeds.** The replications' seeds are `numpy.random.SeedSequence(seed).spawn(n)`, each turned into one plain integer. The same seed gives the same list, and a longer list starts with the shorter one, so 40 replications begin with the 10 that `n=10` runs. Within a replication each distribution draws from a random sequence of its own, as in any run ([Randomness and Seeds](../../learn/first-model/randomness-and-seeds.md)).

**One replication.** Each replication builds the model again: it reads the blueprint, calls the factory, or calls the low-level function with a new environment and sampler. It runs unpaced, at `factor` 0, with no ingress, no egress and no statistics timer. It applies the warm-up and the `overrides` before the clock starts, and reads `env.stats.readings()` at its end. A blueprint's `run.before` functions run once per replication, and once more when the model has sinks, for the build that sends them the result.

**Intervals.** The half-width is t × s ÷ √n. Here s is the sample standard deviation of the n values, and t is the Student t quantile at (1 + level) ÷ 2 with n − 1 degrees of freedom. desflow computes the quantile itself, by bisection on the t distribution's cumulative probability, so replications need nothing beyond a base install. The tests check it against a published table.

**Precision.** The rule is asked after each replication, from the tenth on, and must hold for six in a row, because an interval can be narrow by chance. This is the sequential procedure of Law, *Simulation Modeling and Analysis* (section 9.4.1), with the look-ahead of five that Hoad, Robinson and Davies propose. The number of workers changes the time a study takes, not where it stops.

**Warm-up.** Each of the 10 runs is cut into 100 equal windows, and the statistics start again in each. A window's value is the mean over the runs, and the curve is smoothed with a moving average, which is Welch's method. The settled level is the mean of the second half. The run has settled where the curve first comes as near to that level as the second half itself stays, within one standard deviation.

**Workers.** With `workers` above 1, replications run in a pool of that many processes. Each process imports the model. The model must therefore be a blueprint path or a function defined at the top of a module. A lambda, or a function defined inside another function, is refused with that reason. The values are the same as with one worker.

**Sinks.** When the model has sinks, it is built once more after the last replication, with its sinks, without its ingress, and with the clock at the end time. This build is not run. Its own statistics are switched off, so the sinks receive only the result. A model without sinks is not built again.

---

## Stability and Limits

- **No event records.** Replications send no event records: the orders of twenty replications, each with its own seed, would mix in one sink and could not be told apart. Repeat one replication with its seed to get its records.
- **Independent seeds only.** Every replication of one call has its own seed. Comparing two designs with the same seeds, and checking that their random streams line up, is an experiment's job ([Experiments](experiments.md)).
- **Same model each time.** A builder factory must return a new context on every call. A context that has run keeps its entity counters and is not a new replication.
- **Built-in statistics only.** A replication summarises the built-in statistics at its end. Readings of your own, published with `context.publish`, are not summarised.
- **Steady state and terminating runs.** The warm-up applies to each replication. A run with a natural start and end, such as a shop day, keeps its empty start and needs no warm-up. [Output Analysis](../../learn/concepts/output-analysis.md#terminating-or-steady-state) explains the two kinds of run.

---

## Example: Replications

The `replications` example runs one hour of the shop 20 times, with seeds spawned from 42 and a 3-minute warm-up, and prints the mean and half-width of every statistic up to `typical`. It needs no Docker service and ends on its own.

The tutorial page [Trusting Results](../../learn/studies/trusting-results.md) teaches these features step by step.

=== "YAML"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get replications --api yaml
        cd replications/yaml

        # 3. Find the bottleneck, with no run
        desflow explain replications.yaml

        # 4. Run it
        desflow run replications.yaml --replications 20
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get replications --api yaml
        cd replications/yaml

        # 3. Find the bottleneck, with no run
        desflow explain replications.yaml

        # 4. Run it
        desflow run replications.yaml --replications 20
        ```

    ```yaml title="examples/yaml/replications.yaml:seed"
    # The replications' seeds are spawned from this one; --seed overrides it
    random_seed: 42
    warmup: 3 min
    ```

    The whole file is [`examples/yaml/replications.yaml`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/yaml/replications.yaml).

=== "Builder"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get replications --api builder
        cd replications/builder

        # 3. Run it
        uv run --no-project --with desflow replications_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get replications --api builder
        cd replications/builder

        # 3. Run it
        python replications_example.py
        ```

    ```python title="examples/builder/replications_example.py:replicate"
    # 20 seeds spawned from 42; each replication runs unpaced, with no sinks
    result = replicate(shop, 20, seed=42, until="1 h")
    print(result.summary_text())
    # Any replication repeats on its own: run shop() with its seed
    print("replication seeds:", result.seeds)
    ```

    The whole file is [`examples/builder/replications_example.py`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/builder/replications_example.py).

=== "Low-level"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get replications --api low-level
        cd replications/low-level

        # 3. Run it
        uv run --no-project --with desflow replications_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get replications --api low-level
        cd replications/low-level

        # 3. Run it
        python replications_example.py
        ```

    ```python title="examples/low-level/replications_example.py:replicate"
    # 20 seeds spawned from 42; each replication runs unpaced, with no sinks
    shop = LowLevelModel(model, sim_id="Shop")
    result = replicate(shop, 20, seed=42, until=3600, warmup=WARMUP)
    print(result.summary_text())
    # Any replication repeats on its own: call model with Sampler(seed=...)
    print("replication seeds:", result.seeds)
    ```

    The whole file is [`examples/low-level/replications_example.py`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/low-level/replications_example.py).
