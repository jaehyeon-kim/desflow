# Is desflow Right for You?

This page helps you decide: what desflow does well, when another tool is better, what its limits are, and who stands behind it.

---

## When It Fits

- **You need data in which one thing causes another**, such as a queue that grows because orders come too fast, to feed or test a pipeline, a model or a dashboard.
- **You have a question about a process**, such as how many packers a shop needs, and want an answer with a margin of error.
- **You want to change a simulation while it runs**, from Kafka, a browser or a program.
- **You use SimPy** and are tired of writing statistics, repeated runs and output by hand.

---

## When Another Tool Is Better

| You need | Use |
|---|---|
| a table of plausible names, dates and numbers, with nothing behind them | [Faker](https://faker.readthedocs.io/), which is simpler |
| the shortest run time for one model, and you write the rest yourself | [SimPy](https://simpy.readthedocs.io/), which is about 6 times faster for each order, as [What It Costs](../simpy/coming-from-simpy.md#what-it-costs) shows |
| to draw a factory in 3D, let people or vehicles move through a space, or buy support with a contract | a commercial simulation tool |
| quantities that change all the time, such as heat or a flow of water | a tool for differential equations. desflow jumps from event to event |

---

## Limits

- **One run uses one CPU core.** Several runs use several cores: `--workers` for a study, and one process for each run on the server.
- **Speed:** a laptop makes about 35,000 to 45,000 orders a second in a shop with one step, without a sink. More steps and lookups make it slower. [Tune Performance](../how-to/tools/performance-tuning.md) has the numbers with each sink, and a script to measure your own computer.
- **Memory:** 180,000 orders took about 120 MB, the same as 36,000. It grows with the orders that are in the shop at one time, not with the length of the run. The `all` level of the statistics and records kept in memory do grow.
- **Lost records:** a sink that cannot write loses records, and the run then fails. [When a Sink Is Slow](../user-guide/live-runs-and-connectors/egress.md#when-a-sink-is-slow) says which sinks try again and which can write a record twice.
- **One login, and no HTTPS of its own:** this is all the server has, and whoever may upload a model can run code on it. [Settings and Security](../server/settings-and-security.md) shows how to protect it.

---

## Can You Trust the Numbers?

- Each modelling feature of SimPy is run in SimPy and in desflow, and the times must be equal. [SimPy Compatibility](../simpy/compatibility.md) lists all of them, with the few that differ.
- Simple queues are compared with the formulas of queueing theory. You can do the same with your model: [Check Against Theory](../how-to/analysis/check-against-theory.md).
- Each release must give the same records as the one before it, unless the [Changelog](changelog.md) says otherwise.

---

## Licence and Support

desflow is free, under the [MIT licence](https://github.com/jaehyeon-kim/desflow/blob/main/LICENSE). You may use it at work and change it.

**One person maintains it**, Jaehyeon Kim, in the open on [GitHub](https://github.com/jaehyeon-kim/desflow). There is no company behind it and no paid support. Ask a question or report a fault as an [issue](https://github.com/jaehyeon-kim/desflow/issues), and a security problem [in private](https://github.com/jaehyeon-kim/desflow/blob/main/SECURITY.md). The [projects](../gallery/projects.md) listed on this site are the maintainer's own.

From 1.0, a model that runs on one 1.x version runs on the later ones. The [Compatibility Policy](compatibility.md) has the exact promises, and the [Changelog](changelog.md) has the date of each release.
