# Find Bottlenecks with Explain

[`desflow explain`](../../cli/explain.md) finds the bottleneck of a model with no run. This page is for the moment when it leaves a value out, or gives one that you did not expect: it says how each figure is made, and which models the formulas do not cover.

![desflow explain loads the model, builds the graph from what the model declares, works out each task's rate by flow balance, marks the tasks the formulas do not cover, then gives each resource its utilisation, status and wait by Kingman's formula or Erlang C, and names the bottleneck and the hints. --verify runs the model unpaced with no ingress or egress and compares utilisation, queue length, wait and throughput with the analysis, within 10% for one run, or for replications within the 95% interval's half-width or 1%, whichever is larger](../../assets/diagrams/explain-steps.png)

---

## Graph

`explain` builds the graph from what the model declares: its arrivals, tasks, resources, stores, containers and `next` shares. It builds and runs nothing. Code the model does not declare, such as a hand-written arrival loop or an `add_process` function, becomes an opaque node. The graph also has an edge with no share from a task to each task it starts by an `on:` or `listen` spawn, a `task` branch of any other `wait`, `open` or `subscribe`, a spawn in the `on:` of a signal it fires, and `on_interrupt_next` and `on_interrupt_run`. `next` weights, fixed or computed, end no flow.

---

## Rates

Each task's arrival rate comes from flow balance: the rate from its arrivals plus the share of each task that sends work to it. A `next` function or a hand-written arrival loop makes the rates unknown, because the graph cannot see where the work goes. A task that waits for all of its child flows, and for nothing else, passes its rate to each of them and to the task after it. A task reached by an edge with no share has no rate either, with the reason "how often <task> starts it is not known before a run" or "the split after <task> depends on the run".

---

## What the Formulas Cover

The formulas hold for a plain network of queues:

- Each task holds at most one resource.
- Each queue serves in arrival order, `fifo` or `lifo`, which give the same mean wait.
- Nothing blocks, removes, delays or reorders work by priority.

Anything else marks tasks, and the rate of a marked task is unknown. These mark tasks:

- A task feature, such as `put`, `patience`, `decide`, `fail`, a `service_time` (`computed service time`) or an `interrupt` that names the task (`interruptions (an interrupt names it)`), marks that task and every task after it.
- An arrival feature gives the arrival no rate, so the tasks it starts have none: a `gap` (`computed gaps`), a `count`, `keys`, a `key` that can repeat or `max_events` (`limited or repeated arrivals`), a `group` other than 1, and `active: false`. A spawn `count` other than 1 is a feature too.
- A resource feature, such as `queue_limit`, breakdowns, a capacity that an `on:` entry sets, a resource family, or a resource picked by `key` or `lowest`, marks the tasks that use it and every task after them.
- A router with a weight that is an expression ends no flow and has no shares.
- A priority queue whose tasks have different priorities marks every task after its tasks. The resource keeps its utilisation but has no wait.
- An unstable resource marks every task after its tasks. The resource keeps its status.
- A scenario step, an `on:` entry that sets an arrival or a service, live ingress or an `add_process` function marks every arrival and every task. When the only changes are scenario steps that set an arrival, a service or a resource's capacity to a constant, or turn an arrival on or off, `explain` gives the work and the units of each resource between the steps instead, as [Check Against Theory](../../how-to/analysis/check-against-theory.md#read-a-model-with-opening-hours) shows.

A resource used by a marked task has no supported utilisation, status or wait, and the output names the reason under `Not estimated`.

---

## Utilisation and Waits

The utilisation ρ is λ ÷ (c × μ): the arrival rate divided by the units times the rate one unit serves. The status follows from it. The wait depends on the units and the input:

- With no unit limit, the wait is 0.
- At one unit, the wait comes from Kingman's formula. It is exact when the input is Poisson, and an approximation when one arrival with other gaps feeds the resource's only task.
- At more than one unit, the wait comes from Erlang C, which needs Poisson arrivals and one exponential service time shared by every task that uses the resource.
- With any other input or times there is no wait, and the output says to run `--verify`.

Little's law then gives the queue length and the number in the system. The bottleneck is the resource with the highest supported utilisation. The hints solve the utilisation alone for the units and the arrival rate that reach `--target`.

---

## What Verify Compares

`--verify` runs the model as one replication does: unpaced, with no ingress or egress, and with the `typical` statistics. It measures from the end of the warm-up to `--until`, or to the blueprint's `run.until` when `--until` is not given. It compares four measures with the analysis: each resource's utilisation and queue length, the wait of each task that holds one resource, and each arrival's throughput. A measure agrees with the analysis:

- For one run, when it is within 10% of the analysis, or measures 0 where the analysis gives 0.
- For replications, when it is within the 95% interval's half-width or 1%, whichever is larger.

A measure is not compared in these cases:

- The analysis has no value for it.
- Its resource is unstable.
- Its wait comes from Kingman's formula as an approximation.
- For a throughput, the arrival starts no task the graph shows, its flow passes a marked task or an unstable resource, or the blueprint has a `run.stop` that can end a run before `until`.
- With scenario steps, a queue length or a wait. Also a utilisation when a resource is closed or overloaded between two steps, its own units change, or the tasks before it take long, and a throughput when the model has no `run.drain: true`, or a resource has no units at the end.
- With a warm-up, every measure but the wait, when the drain lasts longer than 1% of the measured time.
