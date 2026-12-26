# Run a Study

You have a model. Now you want numbers, and you want to know whether you can trust them. There are three steps, and each builds on the one before:

1. **Measure one run.** How long did the orders wait? How busy were the packers? [Built-in Statistics](statistics.md) tells you.
2. **Repeat it.** One run is one possible day. Twenty runs show what a normal day is, and how much the days differ. [Replications: Number of Runs and Warm-up](replications.md) do this.
3. **Compare.** Is a third packer worth it? An [experiment](experiments.md) runs both shops under the same conditions and writes a report.

---

## Find Your Page

| You want to | Read |
|---|---|
| know how many people you need, with a finished model to copy | [How Many People Do I Need?](../../how-to/analysis/how-many-people.md) |
| switch on the statistics | [Built-in Statistics](statistics.md#choose-a-level) |
| find out why a queue only grows, and how many units are enough | [desflow explain](../../cli/explain.md) |
| add a number of your own | [Add Readings of Your Own](statistics.md#add-readings-of-your-own) |
| know exactly what a number counts | [What the Statistics Count](what-statistics-count.md) |
| get a mean and how exact it is | [Replications: Number of Runs and Warm-up](replications.md) |
| know how long the warm-up should be | [Find the Warm-up](replications.md#find-the-warm-up) |
| compare two or more designs | [Compare Designs (Experiments)](experiments.md) |
| let desflow find the best setting | [Search and Calibrate: Best Setting, Match Real Data](search-and-calibrate.md) |
| read the report and the files | [Experiment Results](experiment-results.md) |
| show the answer to somebody else | [Tell It to a Manager](../../learn/concepts/readiness-and-reporting.md#tell-it-to-a-manager) |
| have the results of an experiment in pandas | the CSV files under [Files](experiment-results.md#files) |
| have the records of a run in pandas | [Keep Records in Memory](../../how-to/storage-and-tables/keep-records-in-memory.md) |
| test that a model does what you expect | [Test a Model](../../how-to/analysis/test-a-model.md) |

**Something is wrong?** Start from what you see:

| What you see | What to do |
|---|---|
| a queue only grows | [desflow explain](../../cli/explain.md) shows the load and how many units are enough |
| the run never ends | give the [drain](../time-and-pacing/run-length.md#drain) a limit |
| the blueprint is refused | [desflow check](../../cli/check.md) names the line and the correction |
| records are missing in Kafka or a database | [When a Sink Is Slow](../live-runs-and-connectors/egress.md#when-a-sink-is-slow) |
| the same model gives other numbers | [Keep the Draws Repeatable](../writing-a-model/best-practices.md#keep-the-draws-repeatable) |
| the numbers look wrong | [Checking and Validating](../../learn/concepts/checking-and-validating.md) |

New to this? The tutorial explains it on the shop, from [Measuring a Run](../../learn/first-model/measuring-a-run.md) to [Comparing Designs](../../learn/studies/comparing-designs.md).
