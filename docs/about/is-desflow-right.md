# Is desflow Right for You?

This page helps you decide: what desflow does well, when another tool is better, what its limits are, and who stands behind it.

---

## When It Fits

- **You need data in which one thing causes another**, such as a queue that grows because orders come too fast, to feed or test a pipeline, a model or a dashboard.
- **You have a question about a process**, such as how many packers a shop needs, and want an answer with a margin of error.
- **You do not write programs.** A model can be a text file in YAML. Somebody must type a few commands in a terminal, or run the [server](../server/index.md), which you then use in a browser.
- **You want to change a simulation while it runs**, from Kafka, a browser or a program.
- **You use SimPy** and are tired of writing statistics, repeated runs and output by hand.

---

## When Another Tool Is Better

| You need | Use |
|---|---|
| a table of plausible names, dates and numbers, with nothing behind them | [Faker](https://faker.readthedocs.io/), which is simpler. desflow [uses it too](../how-to/generate-data/realistic-fields.md), for names inside the records of a simulation |
| the shortest run time for one model, and you write the rest yourself | [SimPy](https://simpy.readthedocs.io/), which is 6 to 8 times faster for each order, without and with statistics, as [What It Costs](../simpy/coming-from-simpy.md#what-it-costs) shows |
| to draw a factory in 3D, let people or vehicles move through a space, use ready-made conveyors and cranes, or buy support with a contract | a commercial simulation tool, such as Arena, AnyLogic or Simio |
| people who each decide for themselves and influence each other, such as a crowd or a market | an agent-based tool, such as [Mesa](https://mesa.readthedocs.io/) |
| quantities that change all the time, such as heat or a flow of water | a tool for differential equations. desflow jumps from event to event |

---

## Limits

- **One run uses one CPU core.** Several runs use several cores: `--workers` for a study, and one process for each run on the server.
- **Speed:** a laptop makes about 35,000 to 45,000 orders a second in a shop with one step, without a sink. With a sink, each order makes three records, and it is about 20,000 to 33,000 orders. More steps and lookups make it slower. [Tune Performance](../how-to/tools/performance-tuning.md) has the numbers with each sink, and a script to measure your own computer.
- **Memory:** without a sink, 180,000 orders took about 120 MB, the same as 36,000. It grows with the orders that are in the shop at one time, not with the length of the run. The `all` level of the statistics and records kept in memory do grow. Records that wait for a sink take up to about 1 GB, as [the sizes we measured](../server/workers.md) show.
- **Size of one run:** one that we measured made 2,160,000 records in 31 seconds. Nothing limits the number, but a run that has ended or failed cannot be continued: it starts again from the beginning, and gives the same records with the same seed. [Several runs at once](../how-to/records-and-kafka/data-at-scale.md) keep each one short.
- **Lost records:** a sink that cannot write loses records, and `desflow run` then ends with exit code 1. In Python, `app.run()` returns as usual, so read `app.env.lost_records` after it. [When a Sink Is Slow](../user-guide/live-runs-and-connectors/egress.md#when-a-sink-is-slow) says which sinks try again and which can write a record twice.
- **Statistics:** a study repeats the run, with a warm-up, intervals, the same random numbers for each design, a search and a sensitivity analysis. It repeats and compares the [built-in statistics](../reference/statistics.md) only. A reading of your own, such as a cost, has no interval: work it out from the statistics, or from the records of each run. desflow has no batch means for one long run, no antithetic or control variates, and no ranking and selection.
- **Python 3.11 to 3.15**, on Linux, macOS and Windows. [Supported Versions and Platforms](compatibility.md#supported-versions-and-platforms) says what is tested where.
- **One login, and no HTTPS of its own:** this is all the server has, and whoever may upload a model can run code on it. [Settings and Security](../server/settings-and-security.md) shows how to protect it.

---

## Can You Trust the Numbers?

- Each modelling feature of SimPy is run in SimPy and in desflow, and the times must be equal. [SimPy Compatibility](../simpy/compatibility.md) lists all of them, with the few that differ.
- The queues that have an exact formula, with one or several servers and random times (M/M/1 and M/M/c), are compared with it. For one server that is busy 75% of the time, the formula says a wait of 3.000 seconds, and the runs 3.020 ± 0.217. [Check Against Theory](../how-to/analysis/check-against-theory.md) has this example, and does the same with your model.
- Priorities, breakdowns and blocking are not compared with a formula. They are compared with SimPy, event by event.
- Each release must give the same records as the one before it, unless the [Changelog](changelog.md) says otherwise.

---

## Licence and Support

desflow is free, under the [MIT licence](https://github.com/jaehyeon-kim/desflow/blob/main/LICENSE). You may use it at work and change it.

**One person maintains it**, Jaehyeon Kim, in the open on [GitHub](https://github.com/jaehyeon-kim/desflow). There is no company behind it and no paid support. Ask a question or report a fault as an [issue](https://github.com/jaehyeon-kim/desflow/issues), and a security problem [in private](https://github.com/jaehyeon-kim/desflow/blob/main/SECURITY.md). The [projects](../gallery/projects.md) listed on this site are the maintainer's own.

From 1.0, a model that runs on one 1.x version runs on the later ones, apart from a few corrections. The [Compatibility Policy](compatibility.md) has the exact promises and lists the [corrections](compatibility.md#changes-since-10), and the [Changelog](changelog.md) what each release brought.

**1.0 is young:** it came out on 15 November 2026, and a new 1.x version came every few days to weeks since then. Pin the version, such as `desflow==1.8.0`, and read **Upgrading** in the Changelog before you change it.
