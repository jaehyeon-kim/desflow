# Tasks and Routes

A **task** is one step of an entity: it waits for a resource, is served, and goes on to the next task. For work that belongs to no entity, such as a break every hour, write a [process](../custom-logic-in-code/processes.md).

---

## Pages

| You want to | Read |
|---|---|
| describe the work that an order needs | [Tasks](tasks.md) |
| say what happens when work is interrupted | [Interrupts](tasks.md#interrupts) |
| choose what an order does next | [Task Flow, Routing, Rework](task-flow-routing-rework.md) |
| handle failures | [Failures and Errors](failures-and-errors.md) |
| serve several orders together | [Serve in Batches](serve-in-batches.md) |
| add a step, or replace one, part-way through a run | [Switch a Task On Mid-run](switch-a-task-on-mid-run.md) |

Waits, signals and actions have a group of their own, which starts with [Signals and Waiting](../waiting-and-signals/signals-and-waiting.md).

---

## One Task in Eight Steps

Every task goes through the same eight steps, and most tasks use only a few of them. The picture shows what happens at each step, and which record the task publishes there:

![One task instance in eight steps. 1 arrives: balk, then the queued record. 2 waits: open, cancel, seize and wait. 3 joins a batch: batch. 4 takes its units: resource and get, then the started record. 5 is served: the function and the service time. 6 ends: put and fail, then the finished or failed record. 7 acts: signal, interrupt, set and release. 8 goes on: next or on_fail](../../assets/diagrams/task-steps.png)

The words in italics are the keys that act at each step. A step without any of its keys is skipped. [Tasks](tasks.md#steps-of-a-task) lists the eight steps with their records.
