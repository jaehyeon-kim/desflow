# How Explain Works

[`desflow explain`](../../cli/explain.md) finds the bottleneck of a model with no run. This page describes how it calculates each figure, and which models the formulas do not cover.

![desflow explain loads the model, builds the graph from what the model declares, works out each task's rate by flow balance, marks the tasks the formulas do not cover, then gives each resource its utilisation, status and wait by Kingman's formula or Erlang C, and names the bottleneck and the hints. --verify runs the model unpaced with no ingress or egress and compares utilisation, queue length, wait and throughput with the analysis, within 10% for one run, or for replications within the 95% interval's half-width or 1%, whichever is larger](../../assets/diagrams/explain-steps.png)

---

## Graph

`explain` builds the graph from what the model declares: its arrivals, tasks, resources, stores, containers and `next` shares. It builds and runs nothing. That is why it cannot read a [low-level model](../writing-a-model/low-level-api.md), which declares none of these. In a builder model, code that the model does not declare, such as a hand-written arrival loop or an `add_process` function, becomes an opaque node. The graph also has an edge with no share from a task to each task it starts by an `on:` or `listen` spawn, a `task` branch of any other `wait`, `open` or `subscribe`, a spawn in the `on:` of a signal it fires, and `on_interrupt_next` and `on_interrupt_run`. `next` weights, fixed or computed, end no flow.

---

## Rates

Each task's arrival rate comes from flow balance: the rate from its arrivals plus the share of each task that sends work to it. A `next` function or a hand-written arrival loop makes the rates unknown, because the graph cannot see where the work goes. A task that waits for all of its child flows, and for nothing else, passes its rate to each of them and to the task after it. A task reached by an edge with no share has no rate either, with the reason `how often <task> starts it is not known before a run` or `the split after <task> depends on the run`.

---

## Formulas

The formulas hold for a plain network of queues:

- Each task holds at most one resource.
- Each queue serves in arrival order, `fifo` or `lifo`, which give the same mean wait.
- Nothing blocks, removes, delays or reorders work by priority.

Anything else marks tasks, and the rate of a marked task is unknown. **Three things do that most often:** entities that lose patience, a resource that breaks down, and priorities. This is the whole list:

| What the model has | What it marks |
|---|---|
| a task's `patience`, `balk`, `fail`, `keep`, `get`, `put`, `decide`, `signal`, `subscribe`, `interrupt` or `on` actions, preemption, or several resources held at once | that task and every task after it |
| a `service_time` that is computed (`computed service time`) | that task and every task after it |
| a task that an `interrupt` names, in a task, an `on:` or `listen` entry, or a scenario step (`interruptions (an interrupt names it)`) | that task and every task after it |
| a `wait` other than a single `request` or a wait for all of the task's child flows | that task and every task after it |
| a spawn `count` other than 1, or a resource picked by `key` or `lowest` | that task and every task after it |
| an arrival with a `gap` (`computed gaps`), a `count`, `keys`, a `key` that can repeat, `max_events` (`limited or repeated arrivals`), a `group` other than 1, or `active: false` | the tasks it starts and every task after them |
| a resource's `queue_limit`, custom type or breakdowns, a resource family, or a capacity that an `on:` entry sets | the tasks that use it and every task after them |
| an unstable resource | every task after its tasks. The resource keeps its utilisation and status |
| a priority queue whose tasks have different priorities | every task after its tasks. The resource keeps its utilisation but has no wait |
| an `on:` entry that sets an arrival or a service, live ingress, or an `add_process` function | every arrival and every task |
| a scenario step | every arrival and every task. When the steps only set an arrival, a service or a capacity to a constant, or turn an arrival on or off, `explain` gives the work and the units between the steps, as [Check Against Theory](../../how-to/analysis/check-against-theory.md#read-a-model-with-opening-hours) shows |
| a replayed arrival, a hand-written arrival loop or a `next` function | every rate they could change |
| a router with a weight that is an expression | it ends no flow and has no shares |
| a task started by an `on:` or `listen` entry, by a branch of any other `wait`, `open` or `subscribe`, or by `on_interrupt_next` or `on_interrupt_run` | it has no rate, because how often it starts is known only in a run |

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

## Verification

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
