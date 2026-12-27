# Clocks, Start and End of a Run

A run has three clocks. This page explains them, gives the rules for events at the same time, and lists the pages on the start, the speed and the end of a run.

---

## Three Clocks

- **Simulation time** counts seconds from 0, and a model uses it for all its times. In a record it is `sim_ts`.
- **Logical time** is the date and time in the model, such as Monday, 09:00. In a record it is `timestamp`.
- **Real time** is the time that the run takes on your machine.

`logical_start_time` connects the first two: it is the date at simulation time 0. `factor` connects the first and the last: 1 means that a simulated second takes a real second, and 0 means that the run goes as fast as it can.

![Simulation time 0 to 3,600 seconds maps to logical time 09:00 to 10:00; on the wall clock it takes an hour at factor 1.0, 30 minutes at 0.5, and no waiting at 0.0](../../assets/diagrams/two-clocks.png)

---

## Pages

| You want to | Read |
|---|---|
| give the records a date and a time zone | [Dates and Speed of a Run](clocks-and-pacing.md#logical-start-time) |
| run as fast as possible, or in real time | [Dates and Speed of a Run](clocks-and-pacing.md#factor) |
| write last week's history and then go on live | [Go Live](clocks-and-pacing.md#go-live) |
| end after a time, or when something happens | [Start, End and Warm-up](run-length.md) |
| finish the open orders after closing time | [Drain](run-length.md#drain) |
| leave out the empty start | [Warm-up](run-length.md#warm-up) |
| start with the orders that are open now | [Start with Open Work](open-work.md) |
| stop, look and go on from a script | [Drive a Run from Python](drive-a-run.md) |

---

## Rules of the Simulation

The simulation does one thing after the other, even when two are due at the same time. These rules decide what happens:

| Question | Rule | More |
|---|---|---|
| Two events are due at the same time | the one that was planned first runs first | [Order at One Instant](run-length.md#order-at-one-instant) |
| An urgent order takes the packer | the other order goes back to the queue, behind all with its number, and later needs only the time that was left | [Priority and Urgent Orders](../resources/priority-and-preemption.md) |
| What counts as a wait | one value for each order and task: the sum of all its waits | [Waits and Services](../results/what-statistics-count.md#waits-and-services) |
| Which random numbers a distribution gets | a stream of its own, made from the seed and its name | [Arrivals and Services](../model-parts/arrivals-and-services.md#each-distribution-has-its-own-random-numbers) |

---

## Read the Current Time

An expression reads the simulation time as `t`. For example, orders before 110 seconds go one way, and later ones another: `next: {when: [{condition: "t < 110", task: early}], default: late}`. In Python it is `context.env.now`, or `env.now` in the low-level API.

**Do not wait for a time with a condition.** A condition is checked when something changes, and the passing of time is no change. Use a [`timeout`](../tasks-and-processes/signals-and-waiting.md) instead.
