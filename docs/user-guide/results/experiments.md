# Experiments

An experiment answers a question with many runs rather than one. It runs several designs of a model, each with [replications](../../learn/concepts/output-analysis.md#replications). It compares the designs seed by seed, checks them against bounds, and places them beside values observed in the real system. It can also [search](#search-for-the-best-setting) for the best design, or for the inputs that reproduce the observed values. It writes its results and a report to files. This page describes the experiment file, the Python call and every setting. [Experiment Results](experiment-results.md) describes the files an experiment writes and its report. It runs on one machine and needs no server.

---

## What It Is

A **design** is the model with some registry values changed before the clock starts: a variant, or a variant at one point of a sweep. An experiment runs every design with the same number of [replications](replications.md), reads the built-in statistics at the end of each run, and summarises each with a mean and a [95% interval](../../learn/concepts/output-analysis.md#interval-and-half-width). [Comparing Designs](../../learn/studies/comparing-designs.md) and [Parameter Sweeps](../../learn/studies/parameter-sweeps.md) use one on the shop.

---

## Reading the Results

The next page, [Experiment Results](experiment-results.md), shows how to compare designs, check results against bounds, place observed values beside them, and read the files and the report.

---

## How to Use It

### Write an Experiment

An experiment names its model, how long and how often to run it, what to measure, the designs and what to compare and check. In a file:

```yaml title="examples/yaml/experiment.yaml"
# An experiment in YAML: does a third packer keep the mean wait under 2 seconds?
#
# The YAML version of experiment_example.py, which --api builder downloads. The model is
# experiment_shop.yaml. The experiment runs one hour of it 20 times with two packers
# and 20 times with three, with the same seeds, after a 3-minute warm-up. It
# compares the two designs seed by seed, checks the three-packer design against a
# 2-second bound, and compares the two-packer design with the mean wait observed in
# the real shop. It writes its artifacts and report to results/packers, and exits 1
# if the check fails.
#
# Needs no containers.
# Run it with: desflow experiment experiment.yaml

experiment: packers

question: Does a third packer keep the mean wait under 2 seconds?

model: experiment_shop.yaml

assumptions:
  - Orders arrive at random, at a steady rate, through the hour.
  - Every packer works at the same speed.

inputs: {Shop.service.packing: 40 packing times measured at the bench}

until: 1 h

warmup: 3 min

replications: 20

seed: 42

# Both designs run with the same 20 seeds, so they are compared seed by seed
pairing: common

measures: [tasks.pack.wait_mean, resources.packers.utilization_avg]

variants:
  two: {}
  three: {Shop.resources.packers.current_cap: 3}

compare:
  - {baseline: two, variant: three}

checks:
  # The upper end of the interval must be under 2 seconds
  - {measure: tasks.pack.wait_mean, variant: three, max: 2}

observed:
  # The mean wait measured in the real shop, which has two packers
  file: ../observed_waits.csv
  variant: two

limits: [One hour of steady demand; the rest of the day is not modelled.]

output: results/packers
```

In Python the same settings are a mapping, and the model is a blueprint path, a builder factory or a `LowLevelModel`. The table lists every setting:

| Setting | What it sets | Default |
|---|---|---|
| `experiment` | the experiment's name, one folder name with no `/` or `\`, because the files go to `results/<experiment>` | required |
| `question` | the question the experiment answers, the report's first section | not stated |
| `model` | a blueprint path, such as `experiment_shop.yaml`; to build the model in code instead, `!python module.function`, a function returning a new `SimulationContext`, or `{function: !python module.function, sim_id: Shop}`, a [low-level function](replications.md#run-replications) | required |
| `assumptions` | sentences the report lists | none |
| `inputs` | each distribution's registry path, such as `Shop.service.packing`, and where its values came from | none |
| `until` | where each run's arrivals stop, in seconds or a duration such as `8 h`; the run ends there unless `stop` ends it earlier or `drain` runs on | required |
| `stop` | ends each run when it happens: `{signal: name}` or `{condition: "..."}`; for a low-level model, given in Python, a function of the environment that returns the event | a blueprint's `run.stop` |
| `drain` | at `until`, stop the arrivals and run on until the model is empty: `true`, or `{limit: 1 h}`; a low-level model is drained when its function returns its arrival processes | a blueprint's `run.drain` |
| `warmup` | each run's warm-up | the model's own |
| `replications` | runs of each design, 2 or more | required |
| `precision` | adds replications until the measures are precise, `{relative: 0.05, max_replications: 100, measures: [...]}`; needs 10 replications or more to begin with | none |
| `seed` | the seed every run's seed is spawned from: a whole number of 0 or more, not `true` | required |
| `level` | the confidence level of every interval | 0.95 |
| `pairing` | `common` or `independent` | `common` |
| `measures` | the statistics to summarise, such as `tasks.pack.wait_mean`; a name given twice counts once | required |
| `variants` | each variant's name and the registry values it sets | `{base: {}}` |
| `sweep` | registry paths and the values each takes | none |
| `inputs_range` | inputs known only roughly, `{path: {low: ..., high: ...}}`; needs 10 replications or more | none |
| `search` | a goal, the `controls` to change, and limits to `keep` | none |
| `compare` | pairs of variants, `{baseline: ..., variant: ...}` | none |
| `checks` | bounds on measures, `{measure, variant, max, min, on}`, with `min` not above `max` | none |
| `observed` | `{file: ..., variant: ...}`, values measured in the real system | none |
| `limits` | sentences the report lists | none |
| `output` | the folder the files are written to | `results/<experiment>` |
| `workers` | how many runs go at once, each in its own process | 1 |

A key the experiment does not know is refused with its line, as in a blueprint. In a file, the paths of the model, the observed file and `output` are read from the experiment file's folder. In a Python mapping, they are read from the working directory.

### Run It

=== "YAML"

    ```bash
    desflow experiment experiment.yaml
    ```

    `--output` writes the files to another folder. The command exits with status 1 when a check fails, after writing every file, and with status 2 when the experiment is invalid.

=== "Builder"

    ```python title="docs/snippets/pages/experiments.py:run"
    EXPERIMENT = {
        "experiment": "packers",
        "model": shop,  # a blueprint path, a builder factory or a LowLevelModel
        "until": "1 h",
        "warmup": "3 min",
        "replications": 10,
        "seed": 42,
        "measures": ["tasks.pack.wait_mean"],
        "variants": {"two": {}, "three": {"Shop.resources.packers.current_cap": 3}},
        # A sweep would run every variant at each rate, an order every 2.86, 2.5 or
        # 2.22 seconds on average: 6 designs
        # "sweep": {"Shop.arrival.orders.rate": [0.35, 0.4, 0.45]},
        "compare": [{"baseline": "two", "variant": "three"}],
        "checks": [{"measure": "tasks.pack.wait_mean", "variant": "two", "max": 2}],
    }
    try:
        result = run_experiment(EXPERIMENT)  # writes results/packers, then checks
    except CheckFailed as failed:
        result = failed.result  # every file is written before it is raised
        print(failed)
    ```

    `run_experiment` takes an experiment file, a mapping or an `ExperimentSpec`, and returns an `ExperimentResult`. With `raise_on_failure=False` a failed check raises nothing, and `result.failed` lists it. `output=` writes the files to another folder.

=== "Low-level"

    The same call takes `LowLevelModel(model, sim_id="Shop")` as the model. Here `model` is a function that builds the shop from an environment and a sampler, as the [example](#example-an-experiment) shows.

The result holds every row the files hold:

```python title="docs/snippets/pages/experiments.py:read"
for row in result.summary:  # one row per design and statistic, counts included
    print(row["design"], row["statistic"], row["mean"], row["half_width"])
for row in result.comparisons:  # the variant minus the baseline, seed by seed
    print(row["measure"], row["difference"], row["half_width"])
print([row["design"] for row in result.failed])  # the failed checks
print(result.output / "report.md")
```

### Variants and Sweeps

Each variant sets registry paths before the clock starts, as a live update would. Paths are set in the order the variant lists them, so a variant that lowers `max_cap` below the model's `current_cap` sets `current_cap` first. The experiment stops before anything runs, with an error that names the variant's line, when a variant sets:

- a path the model does not have;
- a value the registry refuses, or lowers to its limit, such as a capacity above `max_cap`.

A sweep runs every variant at every combination of its paths' values. So one variant and one swept path with three values give three designs: a one-factor sensitivity experiment, which changes one input to see how much the answer changes. A path is set by a variant or by the sweep, not both. A design's name is its variant followed by its swept values, such as `three Shop.arrival.orders.rate=0.5` (an order every 2 seconds on average).

### Search for the Best Setting

A variant or a sweep answers "what happens with 3 or 4 packers?". A search answers "how many packers do I need?". You give the goal, the limits and the registry values it may change, and it chooses which settings to run:

```yaml title="docs/snippets/yaml/search_experiment.yaml:search"
search:
  # A measure, or measures and controls with a weight each
  minimize: {Shop.resources.packers.current_cap: 1}
  # Limits every setting has to keep, in the form of checks
  keep:
    - {measure: tasks.pack_order.wait_mean, max: 2}
  controls:
    Shop.resources.packers.current_cap: {low: 2, high: 8, step: 1}
  trials: 20
```

This experiment looks for the fewest packers that keep the mean wait of the busy hour under 2 seconds. Its report gives the answer, 4 packers, and says that 2 and 3 packers had a better goal but broke the limit.

- **Goal:** `minimize` or `maximize` takes a measure, or measures and controls with a weight each, such as a cost for each packer and for each second of waiting.
- **`keep`:** limits in the form of [checks](experiment-results.md#check-results). A setting that breaks one is not an answer.
- **`controls`:** the registry paths to change, each from `low` to `high`. A path that holds whole numbers, such as a capacity, needs a `step`.
- **`trials`:** how many settings to run, 60 by default. When there are fewer settings than that, the search runs them all.

The best of many trials is partly luck. The search therefore runs the best settings again with new seeds and three times the replications, and takes the answer from those runs.

### Fit a Model to Observed Values

When you can measure what comes out of the real shop but not one of its inputs, `match` looks for the input that brings the model closest to the observed values. This experiment finds the arrival rate that gives the observed mean wait and utilisation:

```yaml title="docs/snippets/yaml/calibration_experiment.yaml:match"
observed: {file: checking_a_model_observed.csv}

search:
  # Measures of the observed file, with how much each counts
  match: {tasks.pack_order.wait_mean: 1, resources.packers.utilization_avg: 1}
  controls:
    Shop.arrival.orders.rate: {low: 1.5, high: 2.1}
  trials: 20
```

`match` names measures of the [observed file](experiment-results.md#compare-with-observed-values), each with how much it counts. The answer is a rate of about 1.84 orders a second. The report also gives the range of rates that fit as well as that one, here 1.78 to 1.93. A wide range says that the observed values do not settle the input. Check the fitted model against values that the search did not use, because it was chosen to agree with these.

### Uncertain Inputs and Effects

An input you know only roughly makes the answer uncertain, however many replications you run. `inputs_range` gives such an input a lowest and a highest value, and each replication draws its own:

```yaml title="docs/snippets/yaml/uncertain_inputs_experiment.yaml:range"
# Each replication draws its own value; 10 replications or more
inputs_range:
  Shop.arrival.orders.rate: {low: 1.7, high: 1.9}

# Two values each, so the report has the effect of the change
sweep:
  Shop.resources.packers.current_cap: [3, 4]
```

The report has two sections for it. Uncertain Inputs says that with 3 packers the mean wait lies between 1.3 and 3.8 seconds in 90% of the replications, and how closely it follows the arrival rate. Effects appears when every swept path has two values: a fourth packer changes the mean wait by -2.1 seconds. With two or more such paths it also says how much the effect of one depends on the other.

### Stop at a Precision

`precision` adds replications until each half-width is small enough, as [Replications](replications.md#stop-at-a-precision) describes for one design:

```yaml title="docs/snippets/yaml/precision_experiment.yaml:precision"
# The replications to begin with; 10 or more with a precision
replications: 10

precision:
  # Every half-width is at most 10% of its mean
  relative: 0.1
  max_replications: 100
  # Leave this out to ask for every measure
  measures: [tasks.pack_order.wait_mean]
```

Every design gets the same number of replications, because designs are compared seed by seed. The rule covers the measures of each design, not their differences. Here 20 replications are enough. The report gives that number, or the measures that missed the precision at `max_replications`.

### Pairing and Random Streams

With `pairing: common`, every design runs with the same seeds. A design's replication 3 and another design's replication 3 then meet the same arrivals and service times, so most of the random variation cancels in their difference ([Comparing Designs](../../learn/studies/comparing-designs.md#compare-two-designs)). With `pairing: independent`, each design's seeds are spawned from a seed of its own, and `compare` is refused.

The same seeds pair two runs only where both draw from the same random streams. Each distribution has a stream of its own, named by its registry path without the sim id, such as `service.packing`. The experiment records the streams each run drew from, and each comparison lists the streams both designs used and any that only one used. A stream only one design uses, such as a gift-wrap step only one design has, is not [paired](../../learn/concepts/output-analysis.md#comparing-designs).

---

## How It Works

**Before running.** The experiment builds the model once without running it, records its compiled parameters, and refuses an `inputs` path that is not a distribution. It then builds each design the same way, so a bad registry path or value fails before any run. It reads the observed file and refuses a row that does not match its measure.

**Runs.** Each design runs its replications as [Replications](replications.md#how-it-works) describes: each run builds the model again, unpaced, with no ingress and no egress, and reads the statistics at its end. The statistics level is the lowest that publishes every measure, and at least `basic`, so the counts are there. A low-level model's parameters are put back after each replication, so the next replication never starts from a variant's value or a live change left by the one before.

**Search.** With more settings than `trials`, the search first spreads trials over the whole range of the controls, as a Latin hypercube. It then moves from the best setting so far. Every trial runs with the same seeds, so two settings are compared under the same arrivals. A setting that the model refuses costs only its own trial.

**Intervals.** Every interval, of a design's mean and of a difference, is the Student t interval of [Replications](replications.md#how-it-works), at the experiment's `level`. The level holds for each interval alone. The report says what is left of it for all of them together, and names the differences that no longer exclude 0 when all the comparisons are claimed at once ([Output Analysis](../../learn/concepts/output-analysis.md#interval-and-half-width)).

---

## Stability and Limits

- **A search may miss the best setting.** Unless it ran every setting, a better one may exist, and the report says so. More `trials` make that less likely.
- **A search stands alone.** An experiment with `search` takes no `variants`, `sweep`, `compare`, `checks` or `inputs_range`, and needs `pairing: common`. Run a second experiment on its answer for those.
- **A precision needs a free number of replications.** `precision` is refused with `search` and with `inputs_range`, which lay out their runs for a fixed number.
- **No event records.** An experiment writes its files and sends nothing to the model's sinks. Run one design with one seed to see its records.
- **End of a run.** A run ends at `until`, unless `stop` ends it earlier or `drain` runs it on until the model is empty. A blueprint's own `run.stop` and `run.drain` apply when the experiment does not set them. Entities still in the model at the end are not finished, so a count of finished entities leaves them out. The Counts section of the report ([Read the Report](experiment-results.md#read-the-report)) shows what each design started, finished and left.
- **Observed values are outputs.** The observed comparison is a check of the model's output against the real system's for the question asked. Only a search with `match` changes inputs to fit them, and one value inside an interval does not make a model valid for every question.
- **One machine.** `workers` runs replications in parallel processes on one machine. There is no distributed or server executor.

---

## Example: An Experiment

The `experiment` example is the experiment above. It runs one hour of the shop with two packers and with three, 20 replications of each with the same seeds. It makes one comparison and one check, and places the mean wait observed in the real shop beside the result. Its shop is not the busy hour of the tutorials: an order arrives every 2.5 seconds on average and packing takes 4 seconds on average, so its waits differ from theirs. The example needs no Docker service and ends on its own.

The tutorial page [Comparing Designs](../../learn/studies/comparing-designs.md) teaches these features step by step.

=== "YAML"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get experiment --api yaml
        cd experiment/yaml

        # 3. Find the bottleneck, with no run
        desflow explain experiment_shop.yaml

        # 4. Run it
        desflow experiment experiment.yaml
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get experiment --api yaml
        cd experiment/yaml

        # 3. Find the bottleneck, with no run
        desflow explain experiment_shop.yaml

        # 4. Run it
        desflow experiment experiment.yaml
        ```

    The model is `experiment_shop.yaml`, beside the experiment file:

    ```yaml title="examples/yaml/experiment_shop.yaml"
    # The model of the experiment in experiment.yaml: one hour of the shop.
    #
    # The YAML version of the shop function in experiment_example.py, which --api builder
    # downloads. Two packers, orders every 2.5 seconds on average and a packing time of 4
    # seconds on average. It has no sinks and no statistics level: the experiment runs it
    # without sinks and keeps the statistics its measures need.
    #
    # Needs no containers.
    # Run the experiment with: desflow experiment experiment.yaml

    simulation:
      sim_id: Shop
      factor: 0
      # The experiment gives each run its own seed; 42 is for a run on its own.
      random_seed: 42

    resources:
      packers: {current_cap: 2, max_cap: 4}

    services:
      # A mean of 4 seconds (shape times scale).
      packing: {dist: gamma, shape: 4, scale: 1}

    arrivals:
      # An order every 2.5 s on average (rate 0.4)
      orders: {dist: exponential, rate: 0.4, spawn: pack}

    tasks:
      pack:
        service: packing
        resource: packers
        payload: {event_type: order_packed}
    ```

=== "Builder"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get experiment --api builder
        cd experiment/builder

        # 3. Run it
        uv run --no-project --with desflow experiment_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get experiment --api builder
        cd experiment/builder

        # 3. Run it
        python experiment_example.py
        ```

    ```python title="examples/builder/experiment_example.py:compare"
    # Both designs run with the same 20 seeds, so they are compared seed by seed
    "pairing": "common",
    "measures": ["tasks.pack.wait_mean", "resources.packers.utilization_avg"],
    "variants": {"two": {}, "three": {"Shop.resources.packers.current_cap": 3}},
    "compare": [{"baseline": "two", "variant": "three"}],
    # The upper end of the interval must be under 2 seconds
    "checks": [{"measure": "tasks.pack.wait_mean", "variant": "three", "max": 2}],
    # The mean wait measured in the real shop, which has two packers
    "observed": {"file": str(HERE.parent / "observed_waits.csv"), "variant": "two"},
    ```

    The whole file is [`examples/builder/experiment_example.py`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/builder/experiment_example.py).

=== "Low-level"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get experiment --api low-level
        cd experiment/low-level

        # 3. Run it
        uv run --no-project --with desflow experiment_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get experiment --api low-level
        cd experiment/low-level

        # 3. Run it
        python experiment_example.py
        ```

    ```python title="examples/low-level/experiment_example.py:compare"
    # Both designs run with the same 20 seeds, so they are compared seed by seed
    "pairing": "common",
    "measures": ["tasks.pack.wait_mean", "resources.packers.utilization_avg"],
    "variants": {"two": {}, "three": {"Shop.resources.packers.current_cap": 3}},
    "compare": [{"baseline": "two", "variant": "three"}],
    # The upper end of the interval must be under 2 seconds
    "checks": [{"measure": "tasks.pack.wait_mean", "variant": "three", "max": 2}],
    # The mean wait measured in the real shop, which has two packers
    "observed": {"file": str(HERE.parent / "observed_waits.csv"), "variant": "two"},
    ```

    The whole file is [`examples/low-level/experiment_example.py`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/low-level/experiment_example.py).
