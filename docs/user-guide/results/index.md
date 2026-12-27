# Run a Study

A study turns a model into figures with a known precision. It has four steps, and each builds on the one before:

1. **Check the model.** [Tests](../../how-to/analysis/test-a-model.md) and [queueing theory](../../how-to/analysis/check-against-theory.md) show whether it does what you intend.
2. **Measure one run.** [Built-in Statistics](statistics.md) gives the waits, the queues and the use of each resource.
3. **Repeat the run.** One run is one sample. Twenty runs show the mean, and how much the runs differ. [Number of Runs and Warm-up](replications.md) shows how.
4. **Compare designs.** An [experiment](experiments.md) runs each design under the same conditions and writes a report.

**A finished study to copy:** [Choose the Number of Workers](../../how-to/analysis/how-many-people.md).

---

## Pages

### Check the Model

| You want to | Read |
|---|---|
| test that a model does what you expect | [Test a Model](../../how-to/analysis/test-a-model.md) |
| compare a model with the formulas of queueing theory | [Check Against Theory](../../how-to/analysis/check-against-theory.md) |
| find out why a queue only grows, and how many units are enough | [desflow explain](../../cli/explain.md) |

### Measure One Run

| You want to | Read |
|---|---|
| switch on the statistics | [Built-in Statistics](statistics.md#choose-a-level) |
| add a number of your own | [Custom Readings](statistics.md#custom-readings) |
| know exactly what a number counts | [What the Statistics Count](what-statistics-count.md) |
| follow single orders, and find the one that waited longest | [Analyse the Event Log](../../how-to/analysis/analyse-the-event-log.md) |
| have the records of a run in pandas | [Keep Records in Memory](../../how-to/storage-and-tables/keep-records-in-memory.md) |

### Repeat the Run

| You want to | Read |
|---|---|
| get a mean and how exact it is | [Number of Runs and Warm-up](replications.md) |
| know how long the warm-up should be | [Find the Warm-up](replications.md#find-the-warm-up) |

### Compare Designs

| You want to | Read |
|---|---|
| compare two or more designs | [Compare Designs (Experiments)](experiments.md) |
| read the report and the files | [Experiment Results](experiment-results.md) |
| have the results of an experiment in pandas | the CSV files under [Files](experiment-results.md#files) |
| let desflow find the best setting, or the value that matches real data | [Search and Calibrate](search-and-calibrate.md) |
| summarise the result for a decision | [Summary for a Decision](../../learn/concepts/readiness-and-reporting.md#summary-for-a-decision) |

---

## Troubleshooting

| Problem | What to do |
|---|---|
| a queue only grows | [desflow explain](../../cli/explain.md) shows the load and how many units are enough |
| the run never ends | give the [drain](../time-and-pacing/run-length.md#drain) a limit |
| the blueprint is refused | [desflow check](../../cli/check.md) names the line and the correction |
| records are missing in Kafka or a database | [Backpressure and Failures](../live-runs-and-connectors/egress.md#backpressure-and-failures) |
| the same model gives other numbers | [Keep the Draws Repeatable](../writing-a-model/best-practices.md#keep-the-draws-repeatable) |
| the numbers look wrong | [Checking and Validating](../../learn/concepts/checking-and-validating.md) |

The tutorial teaches these steps on one shop, from [Measuring a Run](../../learn/first-model/measuring-a-run.md) to [Comparing Designs](../../learn/studies/comparing-designs.md).
