# Run a Study

A study turns a model into figures with a known precision. It has four steps, and each builds on the one before:

1. **Check the model.** [Tests](check-the-model/test-a-model.md) and [queueing theory](check-the-model/check-against-theory.md) show whether it does what you intend.
2. **Measure one run.** [Built-in Statistics](measure-one-run/built-in-statistics.md) gives the waits, the queues and the use of each resource.
3. **Repeat the run.** One run is one sample. Twenty runs show the mean, and how much the runs differ. [Number of Runs and Warm-up](repeat-the-run/number-of-runs-and-warm-up.md) shows how.
4. **Compare designs.** An [experiment](compare-designs/run-experiments.md) runs each design under the same conditions and writes a report.

**A finished study to copy:** [Example: Number of Workers](compare-designs/number-of-workers.md).

---

## Pages

### Check the Model

| You want to | Read |
|---|---|
| test that a model does what you expect | [Test a Model](check-the-model/test-a-model.md) |
| compare a model with the formulas of queueing theory | [Check Against Theory](check-the-model/check-against-theory.md) |
| find the bottleneck of several tasks, without a run | [Read a Network of Tasks](../cli/explain.md#read-a-network-of-tasks) |
| know how `desflow explain` calculates, and which models it covers | [Calculation Method](../cli/explain.md#calculation-method) |
| see whether the capacity is enough at each hour of the day | [Read a Model with Opening Hours](../cli/explain.md#read-a-model-with-opening-hours) |
| compare a run with the event log of the real process | [desflow compare](../cli/compare.md) |

### Measure One Run

| You want to | Read |
|---|---|
| switch on the statistics | [Built-in Statistics](measure-one-run/built-in-statistics.md#choose-a-level) |
| know how long an order spends in the shop, from its arrival to its end | [Time in the System](measure-one-run/built-in-statistics.md#time-in-the-system) |
| add a number of your own | [Custom Readings](measure-one-run/built-in-statistics.md#custom-readings) |
| know exactly what a number counts | [Statistic Definitions](measure-one-run/statistic-definitions.md) |
| follow single orders, and find the one that waited longest | [Analyse the Event Log](measure-one-run/analyse-the-event-log.md) |
| have the records of a run in pandas | [Keep Records in Memory](../generate-and-send-data/write-records-out/keep-records-in-memory.md) |

### Repeat the Run

| You want to | Read |
|---|---|
| get a mean and how exact it is | [Number of Runs and Warm-up](repeat-the-run/number-of-runs-and-warm-up.md) |
| know how long the warm-up should be | [Find the Warm-up](repeat-the-run/number-of-runs-and-warm-up.md#find-the-warm-up) |

### Compare Designs

| You want to | Read |
|---|---|
| compare two or more designs | [Run Experiments](compare-designs/run-experiments.md) |
| read the report and the files | [Experiment Results](compare-designs/experiment-results.md) |
| have the results of an experiment in pandas | the CSV files under [Files](compare-designs/experiment-results.md#files) |
| let desflow find the best setting, or the value that matches real data | [Search and Calibrate](compare-designs/search-and-calibrate.md) |
| summarise the result for a decision | [Summary for a Decision](../learn/concepts/readiness-and-reporting.md#summary-for-a-decision) |

---

## Troubleshooting

| Problem | What to do |
|---|---|
| a queue only grows | [desflow explain](../cli/explain.md) shows the load and how many units are enough |
| the run never ends | give the [drain](../build-a-model/time-and-run-control/start-end-and-warm-up.md#drain) a limit |
| the blueprint is refused | [desflow check](../cli/check.md) names the line and the correction |
| records are missing in Kafka or a database | [Backpressure and Failures](../generate-and-send-data/write-records-out/choose-a-sink.md#backpressure-and-failures) |
| the same model gives other numbers | [Keep the Draws Repeatable](../build-a-model/best-practices.md#keep-the-draws-repeatable) |
| the numbers look wrong | [Checking a Model](../learn/studies/checking-a-model.md) |

The tutorial teaches these steps on one shop, from [Measuring a Run](../learn/first-model/measuring-a-run.md) to [Comparing Designs](../learn/studies/comparing-designs.md).
