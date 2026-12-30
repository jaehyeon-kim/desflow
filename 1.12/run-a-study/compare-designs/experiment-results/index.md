# Experiment Results

An [experiment](https://jaehyeon.me/desflow/latest/run-a-study/compare-designs/run-experiments/index.md) writes a report and CSV files to its output folder. This page describes them with one example: does a third packer keep the mean wait under 2 seconds?

______________________________________________________________________

## Read the Report

`report.md` is a text file. Any editor opens it, and VS Code shows its tables with **Open Preview**. This is the middle of the report:

```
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

Its sections say:

1. **Results:** with two packers an order waits 4.5 seconds on average, with three only 0.5.
1. **Comparisons:** the difference is 4 seconds, and its interval goes from -4.5 to -3.5. 0 is not in it, so chance alone hardly explains the difference.
1. **Checks:** even the upper end of the interval, 0.58, is below 2. The answer is yes.
1. **Observed Comparison:** the real shop has two packers and a wait of 4.6 seconds. The model says 4.0 to 5.1, so it agrees.

**All of this is about averages over many runs.** A single day can lie far outside the interval: `results.csv` has each run.

**All times are in seconds.** Divide by 60 for minutes. Large numbers are short: `5.946e+05` is 594,600 seconds, about 165 hours. With `drain: true` each run goes on until the last order has left, so what is still open at the end is always 0. [Summary for a Decision](https://jaehyeon.me/desflow/latest/learn/concepts/readiness-and-reporting/#summary-for-a-decision) shows how to put the answer in plain words.

Around this, the report has the question, the assumptions, every distribution with where it came from, the settings and the counts. **Missing Inputs** names what you have not said, such as where a number comes from. The line `Drain: no unless the model's own run sets one` means that the experiment sets no drain itself: a model with `drain: true` still drains.

______________________________________________________________________

## Limits of an Interval

**The interval holds only the variation of the simulated runs.** When the arrival rate and the times come from a short log, they are known only roughly themselves. [Uncertain Inputs and Effects](https://jaehyeon.me/desflow/latest/run-a-study/compare-designs/run-experiments/#uncertain-inputs-and-effects) shows how to give such a value as a range.

**A wait can depend on the length of the run.** When a resource has as much work as it can do, or more, the queue grows for as long as the run lasts. The mean wait then has no fixed value, however narrow its interval is. To find out, run again with twice the `until`. If the wait is about twice as long, report that the queue keeps growing, and not the wait alone.

______________________________________________________________________

## Compare Designs

Each run with two packers is compared with the run with three that had the same customers. The report shows the mean of these differences.

- **0 is outside the interval:** the designs differ.
- **0 is inside:** you cannot tell. That does not mean that they are equal. More runs may show a difference.

**Be careful with many comparisons.** If you make twenty, one will look like a difference by luck. The report says which ones hold when you claim all of them together.

______________________________________________________________________

## Check Results

A check passes or fails, so that a program can read it. Give `max`, `min` or both. Without `variant`, it holds for all variants.

By default the **far end of the interval** must keep the limit, not only the mean. So a check seldom passes by luck. If you want only a quick look, write `on: mean`.

All files are written even if a check fails, so you can see why.

______________________________________________________________________

## Compare with Observed Values

To compare the model with a real system, put your measured values into a CSV file with the columns `measure`, `value`, `unit`, `population` and `horizon`, and name it under `observed`. The report says whether each value lies inside the interval of the model.

Each row states its unit and population, and a row that does not fit its statistic is refused:

| Statistic                                                                                                                      | Unit                                 | Population                      |
| ------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------ | ------------------------------- |
| `wait_*` of a task: one value for each instance that has started work, the sum of all its waits, also those after a preemption | `s`                                  | `started instances`             |
| `service_*` of a task, recorded when an instance finishes                                                                      | `s`                                  | `finished instances`            |
| `utilization` and `utilization_avg`                                                                                            | `percent`                            | `end of run` and `time average` |
| `downtime` of a resource                                                                                                       | `s`                                  | `sum over the horizon`          |
| other `*_avg`, such as `queue_length_avg`                                                                                      | `count`, or `amount` for a container | `time average`                  |
| task and flow counts, such as `finished` and `started`                                                                         | `count`                              | `count over the horizon`        |
| `in_system` of a flow and `in_progress` of a task                                                                              | `count`                              | `end of run`                    |
| other readings, such as `queue_length`                                                                                         | `count`, or `amount` for a container | `end of run`                    |

`horizon` is how long you measured: `until` minus the warm-up, such as `57 min`. When the model has an `initial_time`, take that away too.

**One value outside does not prove the model wrong.** The interval is for the mean of many days, and you measured one. [Checking a Model](https://jaehyeon.me/desflow/latest/learn/studies/checking-a-model/#compare-with-observed-data) explains what to conclude. If the model is really off, [calibrate it](https://jaehyeon.me/desflow/latest/run-a-study/compare-designs/search-and-calibrate/#fit-a-model-to-observed-values).

______________________________________________________________________

## Files

Everything in the report is also in a file, for a notebook or another program:

| File              | Holds                                                                                                                                                                                                                                                                                                                                        |
| ----------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `experiment.json` | the settings, the question, assumptions, inputs and limits; the model's source and its SHA-256, its sim id and its compiled parameters; desflow, SimPy, NumPy and Python versions; each design's registry values, seeds and the streams each run drew from; the counts' names; the observed comparison; with a `precision`, where it stopped |
| `results.csv`     | one row per design, replication and statistic: `design`, `variant`, a column per swept path, `replication`, `seed`, `statistic`, `kind` (`measure` or `count`), `unit`, `population` and `value`                                                                                                                                             |
| `summary.csv`     | one row per design and statistic: `unit`, `population`, `n`, `mean`, `half_width`, `low`, `high` and `level`                                                                                                                                                                                                                                 |
| `comparisons.csv` | one row per compared pair, sweep point and measure: both means, `difference`, `half_width`, `low`, `high`, and the streams in `streams_both`, `streams_baseline_only` and `streams_variant_only`                                                                                                                                             |
| `checks.csv`      | one row per check, design and bound: `on`, `bound`, `limit`, the checked `value` and `passed`                                                                                                                                                                                                                                                |
| `report.md`       | the report, built from the other files                                                                                                                                                                                                                                                                                                       |
| `trials.csv`      | with a `search`: one row per setting tried, with its controls, goal, measures and whether it kept the limits                                                                                                                                                                                                                                 |
| `best.yaml`       | with a `search`: the answer, as registry paths and values that a variant of another experiment can take                                                                                                                                                                                                                                      |
| `effects.csv`     | with a sweep of two values for each path: one row per effect and interaction, with its interval                                                                                                                                                                                                                                              |
| `uncertainty.csv` | with `inputs_range`: one row per design, measure and input, with the range from 5% to 95% of the replications and the rank correlation                                                                                                                                                                                                       |

An experiment that ends with an error keeps the runs that had ended in `results.partial.csv`, and a search keeps its trials in `trials.partial.csv`. The next complete experiment in the folder deletes both.

`desflow report results/packers` writes the report again from the other files. This helps when you have corrected a sentence in `experiment.json`.
