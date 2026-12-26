# How desflow Works

You can use desflow without this page. Read it when you wonder what happens inside: why a slow database slows your run, or why a change does not come at once.

---

## One Run from Start to End

![The three ways to write a simulation build one DynamicRealtimeEnvironment. Its registry holds every live parameter; ingress connectors on a thread of their own update it from a file you edit, Kafka, Redis, PostgreSQL or a local schedule, and the resources follow it. Telemetry and events go to egress connectors on their own thread, which write them to Kafka, Redis, PostgreSQL, Parquet or JSONL files, Iceberg, an HTTP address, an OpenTelemetry receiver or the console, or keep them in memory](../assets/diagrams/architecture.png)

- **You describe the shop** in [YAML or Python](writing-a-model/index.md). All ways build the same thing, one *environment*. It holds the clock, the packers and everything else.
- **A registry** holds each number that can change, under a [path](live-runs-and-connectors/live-parameters.md#find-the-path). [Change Values from Outside](live-runs-and-connectors/ingress.md) writes to it.
- **Tasks run**, and each publishes records. [Choose a Sink (Egress)](live-runs-and-connectors/egress.md) writes them out.
- **Statistics** are [counted during the run](results/what-statistics-count.md#averages-over-time).

### What run() Does

`run()` checks the model, builds everything, runs it, and closes the connections at the end:

![The steps of run(), top to bottom. Check the tasks, call run.before and build the environment. Make the Sampler from random_seed, or from a seed drawn and logged. Switch on statistics and register the parameters. Start ingress, then egress with its warm-up. Build resources, stores and containers, start loops and processes, and call env.run(until). In finally, tear down](../assets/diagrams/run-sequence.png)

The last step happens also after an error or Ctrl+C, so every sink still gets the records that were waiting. Before `run()` there is only a description. Helpers such as `context.spawn` work only while the model runs, and raise a `RuntimeError` before that.

---

## What desflow Adds to SimPy

desflow is built on [SimPy](https://simpy.readthedocs.io/), a Python library for simulations. The clock, the processes and the resources are SimPy's. This is what you would have to write yourself:

| Left to the modeller in SimPy | What desflow adds | Read |
|---|---|---|
| the code around a model: a class of parameters, an entity class, a model class and a loop over runs | three ways to write a model, each built on the one below | [YAML or Python](writing-a-model/index.md) |
| one pacing `factor`, fixed when the environment is made | one environment that runs history at full speed, then switches to the wall clock | [Clocks, Start and End of a Run](time-and-pacing/index.md#three-clocks) |
| random times, drawn by the model's own code | twelve checked distributions, each with a random stream of its own | [Arrivals and Services](model-parts/arrivals-and-services.md#each-distribution-has-its-own-random-numbers) |
| parameters that only the model's code changes | a registry of named paths that connectors, scenarios and processes change during a run | [Change Values During a Run](live-runs-and-connectors/live-parameters.md#how-a-value-gets-in) |
| resources, stores and containers that keep the capacity they were made with | resources, stores and containers whose capacity follows the registry | [Resources](resources/index.md#find-your-page) |
| output, which the model prints or logs | records of a fixed shape, written to sinks on a thread of their own | [Choose a Sink (Egress)](live-runs-and-connectors/egress.md#when-a-sink-is-slow-or-breaks) |
| statistics, replications and confidence intervals | statistics collected during the run, replications, experiments and `explain` | [What the Statistics Count](results/what-statistics-count.md) |

SimPy can follow the real clock too, but only at one speed for the whole run. desflow can run a day of history at full speed and then [go live](time-and-pacing/clocks-and-pacing.md#go-live). [Coming from SimPy](../simpy/coming-from-simpy.md) compares the two in code.

---

## Threads and Queues

A thread is a part of a program that works beside the others. A run has three, so that the shop does not wait for the network:

![The ingress thread puts parameter changes on a queue that the ingress monitor applies to the registry; the SimPy thread buffers records and hands full batches to a queue per egress, which the egress thread writes to the sinks](../assets/diagrams/runtime-threads.png)

- **Simulation:** runs the shop, and puts its records into a buffer.
- **Egress:** takes full buffers and writes them to Kafka, files or a database.
- **Ingress:** listens for changes and puts them into a queue. The simulation looks there ten times in each simulated second.

The simulation does one thing after the other, even when two are due at the same time. [Two Things at the Same Moment](time-and-pacing/run-length.md#two-things-at-the-same-moment) says which comes first.

### Rules of the Simulation

| Question | Rule | More |
|---|---|---|
| Two events are due at the same time | the one that was planned first runs first | [Two Things at the Same Moment](time-and-pacing/run-length.md#two-things-at-the-same-moment) |
| An urgent order takes the packer | the other order goes back to the queue, behind all with its number, and later needs only the time that was left | [Priority and Urgent Orders](resources/priority-and-preemption.md) |
| What counts as a wait | one value for each order and task: the sum of all its waits | [Waits and Services](results/what-statistics-count.md#waits-and-services) |
| Which random numbers a distribution gets | a stream of its own, made from the seed and its name | [Arrivals and Services](model-parts/arrivals-and-services.md#each-distribution-has-its-own-random-numbers) |

### Two Kinds of Queue

You will meet the word "queue" twice:

![Left: waiting lines in the model. Orders wait in resource.queue, in fifo, lifo or priority order, until they are granted a packer in resource.users; a request past queue_limit raises QueueFull. They are part of the model, and their length and waits are in the records. Right: hand-off queues between threads. The ingress queue has no limit and is applied to the registry every 0.1 simulation seconds; each sink has a buffer on the SimPy thread, then a queue of at most max_queued_batches that the egress thread writes from. They are not part of the model](../assets/diagrams/two-queues.png)

- **Orders that wait for a packer.** This queue is part of the shop. How long it gets is what you want to know.
- **Records that wait to be written.** This one has nothing to do with the shop. It only connects two threads. When it is full, the simulation waits, as [When a Sink Is Slow or Breaks](live-runs-and-connectors/egress.md#when-a-sink-is-slow-or-breaks) explains. The records arrive later, but they are the same.

### Processes That desflow Starts

If you step through a run yourself, you may wonder what else is going on. desflow has a few processes of its own: one looks for changes, one measures the [lag](time-and-pacing/clocks-and-pacing.md#lag), one writes buffers on time, one publishes the statistics, and one resets them after the warm-up. `step()` and `peek()` leave them out. A subclass of the environment with its own `step()` does see them inside `run()`.

---

## Read the Code

[ARCHITECTURE.md](https://github.com/jaehyeon-kim/desflow/blob/main/ARCHITECTURE.md) has a map of the packages, for anyone who wants to change desflow itself.
