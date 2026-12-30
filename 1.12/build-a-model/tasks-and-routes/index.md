# Tasks and Routes

A **task** is one step of an entity: it waits for a resource, is served, and goes on to the next task. For work that belongs to no entity, such as a break every hour, write a [process](https://jaehyeon.me/desflow/latest/build-a-model/custom-logic-in-code/processes/index.md).

______________________________________________________________________

## Pages

| You want to                                        | Read                                                                                                                              |
| -------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------- |
| describe the work that an order needs              | [Tasks](https://jaehyeon.me/desflow/latest/build-a-model/tasks-and-routes/tasks/index.md)                                         |
| say what happens when work is interrupted          | [Interrupts](https://jaehyeon.me/desflow/latest/build-a-model/tasks-and-routes/tasks/#interrupts)                                 |
| choose what an order does next                     | [Task Flow, Routing, Rework](https://jaehyeon.me/desflow/latest/build-a-model/tasks-and-routes/task-flow-routing-rework/index.md) |
| handle failures                                    | [Failures and Errors](https://jaehyeon.me/desflow/latest/build-a-model/tasks-and-routes/failures-and-errors/index.md)             |
| serve several orders together                      | [Serve in Batches](https://jaehyeon.me/desflow/latest/build-a-model/tasks-and-routes/serve-in-batches/index.md)                   |
| add a step, or replace one, part-way through a run | [Switch a Task On Mid-run](https://jaehyeon.me/desflow/latest/build-a-model/tasks-and-routes/switch-a-task-on-mid-run/index.md)   |

Waits, signals and actions have a group of their own, which starts with [Signals and Waiting](https://jaehyeon.me/desflow/latest/build-a-model/waiting-and-signals/signals-and-waiting/index.md).

______________________________________________________________________

## One Task in Eight Steps

Every task goes through the same eight steps, and most tasks use only a few of them. The picture shows what happens at each step, and which record the task publishes there:

The words in italics are the keys that act at each step. A step without any of its keys is skipped. [Tasks](https://jaehyeon.me/desflow/latest/build-a-model/tasks-and-routes/tasks/#steps-of-a-task) lists the eight steps with their records.
