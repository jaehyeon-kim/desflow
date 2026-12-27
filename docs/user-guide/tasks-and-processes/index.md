# Tasks and Processes

A **task** is one step of an entity: it waits for a resource, is served, and goes on. A **process** runs beside the entities, such as a break, a machine that slows down or a daily delivery. Most models consist mainly of tasks.

---

## Pages

| You want to | Read |
|---|---|
| describe the work that an order needs | [Tasks](tasks.md) |
| let an entity leave a queue | [Customers Who Leave a Queue](../../how-to/modelling/reneging-and-balking.md) |
| say what happens when work is interrupted | [Tasks](tasks.md#interrupts) |
| choose what an order does next | [Task Flow, Routing and Rework](../model-parts/task-flow.md) |
| draw values and read earlier records | [Values and Records](../model-parts/values-and-records.md) |
| add a step, or replace one, part-way through a run | [Switch a Task On Mid-run](../../how-to/modelling/switch-a-task-on.md) |
| serve several orders together | [Serve in Batches](../../how-to/modelling/serve-entities-together.md) |
| wait for another task, a signal or a time | [Signals and Waiting](signals-and-waiting.md) |
| wait for the first of several things, or for all | [Wait for One or All](../../how-to/modelling/wait-for-one-or-all.md) |
| park a task, cancel a request, or choose a queue | [Advanced Waiting](advanced-waiting.md) |
| let one event cause another at the same moment | [Actions on Events](actions-on-events.md) |
| handle failures | [Failures and Errors](failures.md) |
| run a break or a schedule | [Processes](processes.md) |
| let a program outside the model decide | [Decisions by Other Programs](decisions.md) |

---

## One Task in Eight Steps

Every task goes through the same eight steps, and most tasks use only a few of them. The picture shows what happens at each step, and which record the task publishes there:

![One task instance in eight steps. 1 arrives: balk, then the queued record. 2 waits: open, cancel, seize and wait. 3 joins a batch: batch. 4 takes its units: resource and get, then the started record. 5 is served: the function and the service time. 6 ends: put and fail, then the finished or failed record. 7 acts: signal, interrupt, set and release. 8 goes on: next or on_fail](../../assets/diagrams/task-steps.png)

The words in italics are the keys that act at each step. A step without any of its keys is skipped. [Tasks](tasks.md#steps-of-a-task) lists the eight steps with their records.
