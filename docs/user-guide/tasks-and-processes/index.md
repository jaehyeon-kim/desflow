# Tasks and Processes

A **task** is what one order does: it waits for a packer, is packed, and goes on. A **process** is everything else that takes time: a lunch break, a machine that slows down, a delivery every morning. Most of a model is tasks.

---

## Find Your Page

| You want to | Read |
|---|---|
| describe the work that an order needs | [Tasks](tasks.md) |
| let a customer give up waiting | [Customers Who Leave a Queue](../../how-to/modelling/reneging-and-balking.md) |
| say what happens when work is interrupted | [Tasks](tasks.md#interrupts) |
| choose what an order does next | [Task Flow, Routing and Rework](../model-parts/task-flow.md) |
| draw values and read earlier records | [Values and Records](../model-parts/values-and-records.md) |
| add a step, or replace one, part-way through a run | [Switch a Task On Mid-run](../../how-to/modelling/switch-a-task-on.md) |
| serve several orders together | [Serve in Batches](../../how-to/modelling/serve-entities-together.md) |
| wait for another task, a signal or a time | [Signals and Waiting](signals-and-waiting.md) |
| wait for the first of several things, or for all | [Wait for One or All](../../how-to/modelling/wait-for-one-or-all.md) |
| put an order aside, cancel a request, or pick a queue | [Advanced Waiting](advanced-waiting.md) |
| let one event cause another at the same moment | [Actions on Events](actions-on-events.md) |
| handle work that goes wrong | [Failures and Errors](failures.md) |
| run a break or a schedule | [Processes](processes.md) |
| let a program outside the model decide | [Decisions by Other Programs](decisions.md) |

---

## One Task in Eight Steps

Every task goes through the same eight steps, and most tasks use only a few of them. The box with the thick outline shows where the order is, and below it you see the records so far:

![One task instance in eight steps. 1 arrives: balk, then the queued record. 2 waits: open, cancel, seize and wait. 3 joins a batch: batch. 4 takes its units: resource and get, then the started record. 5 is served: the function and the service time. 6 ends: put and fail, then the finished or failed record. 7 acts: signal, interrupt, set and release. 8 goes on: next or on_fail](../../assets/diagrams/task-steps.gif)

The small words are the keys that act at each step. A step without any of its keys is skipped. [Tasks](tasks.md#what-a-task-does-step-by-step) lists the eight steps with their records.
