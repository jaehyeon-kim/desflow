# Statistic Definitions

This page lists every statistic of a run by its name, and says which entities and which times it counts. [Built-in Statistics](https://jaehyeon.me/desflow/latest/run-a-study/measure-one-run/built-in-statistics/index.md) shows how to switch the statistics on and read them.

A published name is `<sim_id>.stats.` and one of the names below, such as `Shop.stats.tasks.pack.wait_mean`. **In a measure, leave the first part out:** `desflow run --replications`, `desflow warmup`, an experiment and a test take `tasks.pack.wait_mean`.

The level is the lowest one that has the statistic. Each level also has the statistics of the levels before it: `minimal`, `basic`, `typical`, `all`.

______________________________________________________________________

## Resources and Units

| Name                                      | Level     | Measures                                                                              |
| ----------------------------------------- | --------- | ------------------------------------------------------------------------------------- |
| `resources.<name>.capacity`               | `minimal` | units now. `null` when there is no limit                                              |
| `resources.<name>.in_use`                 | `minimal` | units held by tasks. It is above `capacity` after a drop, until the busy units finish |
| `resources.<name>.queue_length`           | `minimal` | requests that wait now                                                                |
| `resources.<name>.utilization`            | `minimal` | `in_use` as a percentage of `capacity`, now. 0 when there is no limit                 |
| `resources.<name>.utilization_avg`        | `basic`   | the average of `utilization` over time                                                |
| `resources.<name>.queue_length_avg`       | `basic`   | the average of `queue_length` over time                                               |
| `resources.<name>.down`                   | `minimal` | 1 while a resource with a `breakdown` is down, 0 otherwise                            |
| `resources.<name>.downtime`               | `basic`   | seconds that a resource with a `breakdown` has been down                              |
| `resources.<name>.failures`               | `basic`   | failures of a resource with a `breakdown`                                             |
| `units.<resource>.<unit>.capacity`        | `minimal` | 1 while the named unit is on duty, 0 otherwise                                        |
| `units.<resource>.<unit>.in_use`          | `minimal` | 1 while the unit works, 0 otherwise                                                   |
| `units.<resource>.<unit>.utilization`     | `minimal` | 100 while the unit works, 0 otherwise                                                 |
| `units.<resource>.<unit>.utilization_avg` | `basic`   | the share of its time on duty, or at work, in which the unit works, in percent        |
| `units.<resource>.<unit>.finished`        | `basic`   | requests that the unit has served, without the preempted ones                         |

**An average over time gives each value the weight of the time it lasted.** Here 1, 3 and 2 packers are busy for 2, 4 and 4 seconds:

At 10 seconds, `in_use` is 2, but the average is 2.2. `queue_length_avg` and `level_avg` are calculated in the same way. These averages are exact, whatever the `interval` is.

**Utilisation above 100%** means that the capacity was lowered while more units were busy.

**A machine that is down is not busy.** One that always has work, but is down half the time, has a `utilization_avg` of 50%.

______________________________________________________________________

## Stores and Containers

| Name                                | Level     | Measures                                      |
| ----------------------------------- | --------- | --------------------------------------------- |
| `stores.<name>.capacity`            | `minimal` | items that the store can hold now             |
| `stores.<name>.level`               | `minimal` | items held now                                |
| `stores.<name>.getters_waiting`     | `minimal` | tasks that wait to get an item                |
| `stores.<name>.putters_waiting`     | `minimal` | tasks that wait to put an item                |
| `stores.<name>.level_avg`           | `basic`   | the average of `level` over time              |
| `containers.<name>.capacity`        | `minimal` | the largest amount the container can hold now |
| `containers.<name>.level`           | `minimal` | the amount held now                           |
| `containers.<name>.getters_waiting` | `minimal` | tasks that wait to take an amount             |
| `containers.<name>.putters_waiting` | `minimal` | tasks that wait to add an amount              |
| `containers.<name>.level_avg`       | `basic`   | the average of `level` over time              |

______________________________________________________________________

## Tasks

An **instance** is one run of a task for one entity. The counts from `balked` to `resumed` are published once the first one happens.

| Name                        | Level     | Measures                                                                |
| --------------------------- | --------- | ----------------------------------------------------------------------- |
| `tasks.<task>.in_progress`  | `minimal` | instances that are queued or started, and have not ended                |
| `tasks.<task>.finished`     | `basic`   | instances that finished                                                 |
| `tasks.<task>.balked`       | `basic`   | instances that refused to join the queue, as their `balk` held          |
| `tasks.<task>.reneged`      | `basic`   | instances that left the queue when their `patience` ran out             |
| `tasks.<task>.failed`       | `basic`   | instances whose `fail` held, whose function raised or whose wait failed |
| `tasks.<task>.interrupted`  | `basic`   | interrupts, without preemptions                                         |
| `tasks.<task>.preempted`    | `basic`   | times a request of higher priority took the unit of an instance         |
| `tasks.<task>.resumed`      | `basic`   | times an interrupted instance got its units back and went on            |
| `tasks.<task>.wait_mean`    | `typical` | mean wait of an instance                                                |
| `tasks.<task>.wait_max`     | `typical` | longest wait of one instance                                            |
| `tasks.<task>.service_mean` | `typical` | mean time in which an instance was worked on                            |
| `tasks.<task>.service_max`  | `typical` | longest time in which one instance was worked on                        |
| `tasks.<task>.wait_p50`     | `all`     | median wait                                                             |
| `tasks.<task>.wait_p95`     | `all`     | the wait that 95% of instances stay under                               |
| `tasks.<task>.wait_p99`     | `all`     | the wait that 99% of instances stay under                               |
| `tasks.<task>.service_p50`  | `all`     | median service time                                                     |
| `tasks.<task>.service_p95`  | `all`     | the service time that 95% of instances stay under                       |
| `tasks.<task>.service_p99`  | `all`     | the service time that 99% of instances stay under                       |

**The wait** is the time from `queued` to `started`, and **the service time** is the time from `started` to `finished`. These rules say what is in the mean:

- **Only instances whose service has started have a wait.** Those that still wait, or left the queue, are not in the mean, so read `in_progress`, `balked` and `reneged` beside it.
- **A task that needs nothing waits 0 seconds,** and this 0 is in the mean.
- **An interrupted instance has one wait,** the sum of all its waits, also after a preemption or a breakdown. Its service time is the time in which it was worked on. A wait that has not ended when the run ends is not counted.
- **An instance that balked, reneged or failed adds no wait and no service time.** There is one exception: an instance that started, lost its unit and then found the queue full keeps its wait in the mean.

A task has no statistics before its first start with `typical` and `all`, or its first finish with `basic`.

______________________________________________________________________

## Flows

A **flow** is one entity from its arrival to the end of its last task. The statistics have the name of the arrival that started it:

| Name                        | Level   | Measures                                                                                                     |
| --------------------------- | ------- | ------------------------------------------------------------------------------------------------------------ |
| `flows.<arrival>.started`   | `basic` | entities whose first task has started                                                                        |
| `flows.<arrival>.in_system` | `basic` | entities in the model now                                                                                    |
| `flows.<arrival>.finished`  | `basic` | entities that left the model after their last task                                                           |
| `flows.<arrival>.failed`    | `basic` | entities whose flow ended in a failure that no `on_fail` handled. It is published once the first one happens |

An entity that gives up, because its patience ran out or an interrupt ended it under `on_interrupt: abandon`, leaves `in_system` and is in neither `finished` nor `failed`. Without a warm-up, `started` is therefore `finished`, `in_system`, `failed` and those that gave up, added together.

A flow that you started with [`spawn`](https://jaehyeon.me/desflow/latest/build-a-model/waiting-and-signals/signals-and-waiting/#start-a-process-without-waiting) counts for itself, under the name of its first task.

No statistic holds the time of a whole flow. [Time in the System](https://jaehyeon.me/desflow/latest/run-a-study/measure-one-run/built-in-statistics/#time-in-the-system) shows the one task that measures it.

______________________________________________________________________

## Entities at the End of a Warm-up

A warm-up sets the statistics back when it ends, but the entities in the model stay. They count like this:

- **`finished` can be larger than `started`,** because orders that came in before the end of the warm-up are finished after it.
- **An instance that still waits at the end of the warm-up** adds its whole wait.
- **An instance that is worked on at that moment** adds its whole service time and no wait. If it was preempted before and resumes later, it adds no wait either, because its first wait belongs to the statistics that were set back.

______________________________________________________________________

## Calls of the Low-level API

Resources, stores and containers report by themselves. Your own processes report the tasks and the flows, with these methods of `env.stats`:

| When                                      | Call                                                                         |
| ----------------------------------------- | ---------------------------------------------------------------------------- |
| an entity comes in                        | `flow_started(arrival)`                                                      |
| it leaves, done                           | `flow_finished(arrival)`                                                     |
| it leaves without being done              | `flow_ended(arrival)`, or `flow_failed(arrival)`                             |
| a task begins to wait, is served, is done | `task_queued(task, id)`, `task_started(task, id)`, `task_finished(task, id)` |
| it goes away or fails                     | `task_balked(task, id)`, `task_reneged(task, id)`, `task_failed(task, id)`   |
| it is interrupted and goes on             | `task_interrupted(task, id, preempted=...)`, `task_resumed(task, id)`        |
