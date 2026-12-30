# Run a Study

A study turns a model into figures with a known precision. It has four steps, and each builds on the one before:

1. **Check the model.** [Tests](https://jaehyeon.me/desflow/latest/run-a-study/check-the-model/test-a-model/index.md) and [queueing theory](https://jaehyeon.me/desflow/latest/run-a-study/check-the-model/check-against-theory/index.md) show whether it does what you intend.
1. **Measure one run.** [Built-in Statistics](https://jaehyeon.me/desflow/latest/run-a-study/measure-one-run/built-in-statistics/index.md) gives the waits, the queues and the use of each resource.
1. **Repeat the run.** One run is one sample. Twenty runs show the mean, and how much the runs differ. [Number of Runs and Warm-up](https://jaehyeon.me/desflow/latest/run-a-study/repeat-the-run/number-of-runs-and-warm-up/index.md) shows how.
1. **Compare designs.** An [experiment](https://jaehyeon.me/desflow/latest/run-a-study/compare-designs/run-experiments/index.md) runs each design under the same conditions and writes a report.

**A finished study to copy:** [Example: Number of Workers](https://jaehyeon.me/desflow/latest/run-a-study/compare-designs/number-of-workers/index.md).

______________________________________________________________________

## Pages

### Check the Model

| You want to                                                       | Read                                                                                                                 |
| ----------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------- |
| test that a model does what you expect                            | [Test a Model](https://jaehyeon.me/desflow/latest/run-a-study/check-the-model/test-a-model/index.md)                 |
| compare a model with the formulas of queueing theory              | [Check Against Theory](https://jaehyeon.me/desflow/latest/run-a-study/check-the-model/check-against-theory/index.md) |
| find the bottleneck of several tasks, without a run               | [Read a Network of Tasks](https://jaehyeon.me/desflow/latest/cli/explain/#read-a-network-of-tasks)                   |
| know how `desflow explain` calculates, and which models it covers | [Calculation Method](https://jaehyeon.me/desflow/latest/cli/explain/#calculation-method)                             |
| see whether the capacity is enough at each hour of the day        | [Read a Model with Opening Hours](https://jaehyeon.me/desflow/latest/cli/explain/#read-a-model-with-opening-hours)   |
| compare a run with the event log of the real process              | [desflow compare](https://jaehyeon.me/desflow/latest/cli/compare/index.md)                                           |

### Measure One Run

| You want to                                                            | Read                                                                                                                                  |
| ---------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------- |
| switch on the statistics                                               | [Built-in Statistics](https://jaehyeon.me/desflow/latest/run-a-study/measure-one-run/built-in-statistics/#choose-a-level)             |
| know how long an order spends in the shop, from its arrival to its end | [Time in the System](https://jaehyeon.me/desflow/latest/run-a-study/measure-one-run/built-in-statistics/#time-in-the-system)          |
| add a number of your own                                               | [Custom Readings](https://jaehyeon.me/desflow/latest/run-a-study/measure-one-run/built-in-statistics/#custom-readings)                |
| know exactly what a number counts                                      | [Statistic Definitions](https://jaehyeon.me/desflow/latest/run-a-study/measure-one-run/statistic-definitions/index.md)                |
| follow single orders, and find the one that waited longest             | [Analyse the Event Log](https://jaehyeon.me/desflow/latest/run-a-study/measure-one-run/analyse-the-event-log/index.md)                |
| have the records of a run in pandas                                    | [Keep Records in Memory](https://jaehyeon.me/desflow/latest/generate-and-send-data/write-records-out/keep-records-in-memory/index.md) |

### Repeat the Run

| You want to                         | Read                                                                                                                            |
| ----------------------------------- | ------------------------------------------------------------------------------------------------------------------------------- |
| get a mean and how exact it is      | [Number of Runs and Warm-up](https://jaehyeon.me/desflow/latest/run-a-study/repeat-the-run/number-of-runs-and-warm-up/index.md) |
| know how long the warm-up should be | [Find the Warm-up](https://jaehyeon.me/desflow/latest/run-a-study/repeat-the-run/number-of-runs-and-warm-up/#find-the-warm-up)  |

### Compare Designs

| You want to                                                            | Read                                                                                                                        |
| ---------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------- |
| compare two or more designs                                            | [Run Experiments](https://jaehyeon.me/desflow/latest/run-a-study/compare-designs/run-experiments/index.md)                  |
| read the report and the files                                          | [Experiment Results](https://jaehyeon.me/desflow/latest/run-a-study/compare-designs/experiment-results/index.md)            |
| have the results of an experiment in pandas                            | the CSV files under [Files](https://jaehyeon.me/desflow/latest/run-a-study/compare-designs/experiment-results/#files)       |
| let desflow find the best setting, or the value that matches real data | [Search and Calibrate](https://jaehyeon.me/desflow/latest/run-a-study/compare-designs/search-and-calibrate/index.md)        |
| summarise the result for a decision                                    | [Summary for a Decision](https://jaehyeon.me/desflow/latest/learn/concepts/readiness-and-reporting/#summary-for-a-decision) |

______________________________________________________________________

## Troubleshooting

| Problem                                    | What to do                                                                                                                                        |
| ------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------- |
| a queue only grows                         | [desflow explain](https://jaehyeon.me/desflow/latest/cli/explain/index.md) shows the load and how many units are enough                           |
| the run never ends                         | give the [drain](https://jaehyeon.me/desflow/latest/build-a-model/time-and-run-control/start-end-and-warm-up/#drain) a limit                      |
| the blueprint is refused                   | [desflow check](https://jaehyeon.me/desflow/latest/cli/check/index.md) names the line and the correction                                          |
| records are missing in Kafka or a database | [Backpressure and Failures](https://jaehyeon.me/desflow/latest/generate-and-send-data/write-records-out/choose-a-sink/#backpressure-and-failures) |
| the same model gives other numbers         | [Keep the Draws Repeatable](https://jaehyeon.me/desflow/latest/build-a-model/best-practices/#keep-the-draws-repeatable)                           |
| the numbers look wrong                     | [Checking a Model](https://jaehyeon.me/desflow/latest/learn/studies/checking-a-model/index.md)                                                    |

The tutorial teaches these steps on one shop, from [Measuring a Run](https://jaehyeon.me/desflow/latest/learn/first-model/measuring-a-run/index.md) to [Comparing Designs](https://jaehyeon.me/desflow/latest/learn/studies/comparing-designs/index.md).
