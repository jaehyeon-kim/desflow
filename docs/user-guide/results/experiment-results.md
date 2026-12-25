# Experiment Results

This page shows what an [experiment](experiments.md) compares, checks and writes: the comparison of designs, the checks, the observed values, the files and the report.

The tutorial page [Parameter Sweeps](../../learn/studies/parameter-sweeps.md) teaches these features step by step.

---

## What It Is

An experiment gives the numbers that answer a question about the shop: which design keeps the wait under a target, how much one design differs from another, and whether the model agrees with values measured in the real shop. It writes them to files and a report.

---

## How to Use It

### Compare Designs

For each measure and each sweep point, a `compare` pair gives three things: the variant's value minus the baseline's in each [replication](../../learn/concepts/output-analysis.md#replications), the mean of those differences, and the mean's [Student t](../../learn/concepts/output-analysis.md#interval-and-half-width) half-width. An interval that does not contain 0 says the designs differ at that confidence level.

### Check Results

A check bounds one measure of one variant, or of every variant when `variant` is left out:

- **`max` and `min`:** the bound, or both for a range.
- **`on: interval`**, the default, compares the far end of the interval with the bound: the upper end with `max` and the lower end with `min`. A mean below the bound only by chance does not pass.
- **`on: mean`** compares the mean, for a quick look, not a decision.

A check whose measure is not in `measures` is refused. The experiment writes every file before it reports a failed check, so the report shows what failed.

### Compare With Observed Values

`observed` names a CSV of values measured in the real system, with the columns `measure`, `value`, `unit`, `population` and `horizon`. Each row is placed beside the simulated interval of `variant` (the first variant when it is not given), and the report says whether the value lies inside it. That interval is for a mean, so one observed period can lie outside it while the model is right, as [Checking and Validating](../../learn/concepts/checking-and-validating.md#compare-with-the-real-shop) explains. A value means something only beside a simulated value of the same kind, so the experiment refuses a row whose unit, population or horizon differs from the measure's:

| Statistic | Unit | Population |
|---|---|---|
| `wait_*` of a task, recorded when an instance starts work | `s` | `started instances` |
| `service_*` of a task, recorded when an instance finishes | `s` | `finished instances` |
| `utilization` and `utilization_avg` | `percent` | `end of run` and `time average` |
| `downtime` of a resource | `s` | `sum over the horizon` |
| other `*_avg`, such as `queue_length_avg` | `count`, or `amount` for a container | `time average` |
| task and flow counts, such as `finished` and `started` | `count` | `count over the horizon` |
| `in_system` of a flow and `in_progress` of a task | `count` | `end of run` |
| other readings, such as `queue_length` | `count`, or `amount` for a container | `end of run` |

The horizon is `until` minus the [warm-up](../../learn/concepts/output-analysis.md#one-run-starts-empty), in seconds or a duration such as `57 min`. The horizon describes a run that ends at `until`, so with a `stop` or a `drain`, the observed values must cover the same entities as the simulated ones. The observed comparison checks the model's output against the real system's. [Fit a Model to Observed Values](experiments.md#fit-a-model-to-observed-values) looks for the inputs that agree with it, and [Input Fitting](../model-parts/input-fitting.md) fits a distribution to measured times.

### Files

An experiment writes the first six files to its output folder, and the others when it has what they hold:

| File | Holds |
|---|---|
| `experiment.json` | the settings, the question, assumptions, inputs and limits; the model's source and its SHA-256, its sim id and its compiled parameters; desflow, SimPy, NumPy and Python versions; each design's registry values, seeds and the streams each run drew from; the counts' names; the observed comparison; with a `precision`, where it stopped |
| `results.csv` | one row per design, replication and statistic: `design`, `variant`, a column per swept path, `replication`, `seed`, `statistic`, `kind` (`measure` or `count`), `unit`, `population` and `value` |
| `summary.csv` | one row per design and statistic: `unit`, `population`, `n`, `mean`, `half_width`, `low`, `high` and `level` |
| `comparisons.csv` | one row per compared pair, sweep point and measure: both means, `difference`, `half_width`, `low`, `high`, and the streams in `streams_both`, `streams_baseline_only` and `streams_variant_only` |
| `checks.csv` | one row per check, design and bound: `on`, `bound`, `limit`, the checked `value` and `passed` |
| `report.md` | the report, built from the other files |
| `trials.csv` | with a `search`: one row per setting tried, with its controls, goal, measures and whether it kept the limits |
| `best.yaml` | with a `search`: the answer, as registry paths and values that a variant of another experiment can take |
| `effects.csv` | with a sweep of two values for each path: one row per effect and interaction, with its interval |
| `uncertainty.csv` | with `inputs_range`: one row per design, measure and input, with the range from 5% to 95% of the replications and the rank correlation |

### Read the Report

`report.md` has the sections below, and a section with nothing to report says so:

- Question, Model and Assumptions.
- Inputs and Provenance: every distribution of the model with its parameters, and its provenance from `inputs` or "not stated".
- Run Settings.
- Search, for an experiment with one: the answer, the settings that were run again, and the limits that hold the answer back. For a `match`, also the remaining differences and the range of each input that fits as well.
- Counts: the mean of each count the statistics publish, such as finished orders, for each design.
- Results, with the population each measure is taken over, and what the intervals claim together.
- Uncertain Inputs and Effects, for an experiment that has them.
- Comparisons, with the differences that exclude 0 alone but not when all are claimed together.
- Checks, Observed Comparison and Limits.
- Missing Inputs: what the experiment does not state, such as an input without a provenance. The report names it rather than filling it in.

The middle of the example's report follows. It is for the example's own shop, not the busy hour of the tutorials:

<!-- records: experiment-report -->
```text
## Results

Each measure's mean over the replications, with its 95% confidence interval.

| Design | Measure | Population | Mean | Half-width | Interval | n |
|---|---|---|---|---|---|---|
| two | `tasks.pack.wait_mean` | started instances | 4.524 | 0.5731 | 3.951 to 5.097 | 20 |
| two | `resources.packers.utilization_avg` | time average | 80.14 | 1.104 | 79.04 to 81.25 | 20 |
| three | `tasks.pack.wait_mean` | started instances | 0.534 | 0.0476 | 0.4864 to 0.5816 | 20 |
| three | `resources.packers.utilization_avg` | time average | 53.46 | 0.7236 | 52.73 to 54.18 | 20 |

Each of these 4 intervals holds its true value with 95% confidence. The confidence that all 4 do so at once is at least 80%.

## Comparisons

Each difference is the variant's value minus the baseline's, seed by seed, with the confidence interval of the mean difference.

| Baseline | Variant | Measure | Difference | Half-width | Interval | Random streams |
|---|---|---|---|---|---|---|
| two | three | `tasks.pack.wait_mean` | -3.99 | 0.5316 | -4.521 to -3.458 | 2 shared |
| two | three | `resources.packers.utilization_avg` | -26.69 | 0.39 | -27.08 to -26.3 | 2 shared |

Each of these 2 intervals holds its true value with 95% confidence. The confidence that all 2 do so at once is at least 90%. With intervals wide enough to claim all of them at 95%, every difference that excludes 0 still does.

## Checks

Checks passed: 1 of 1.

| Design | Measure | Checked | Bound | Value | Result |
|---|---|---|---|---|---|
| three | `tasks.pack.wait_mean` | the upper end | max 2 | 0.5816 | passed |

## Observed Comparison

| Design | Measure | Observed | Unit | Simulated interval | Inside |
|---|---|---|---|---|---|
| two | `tasks.pack.wait_mean` | 4.6 | s | 3.951 to 5.097 | yes |
```



`desflow report results/packers` builds the report again from the other files, such as after editing `experiment.json` by hand.

---

## How It Works

Each replication of each design gives one row per statistic in `results.csv`, and `summary.csv` holds each design's mean and interval over its replications. A comparison pairs the replications of two designs that ran with the same seed, so the two runs of a pair draw the same times wherever they share a random stream. `comparisons.csv` holds the mean difference and its interval, and lists the streams both designs drew from and those only one did. The checks and the observed comparison read these intervals. `report.md` is built from the other files. The experiment writes every file before it reports a failed check, so the report shows what failed.
