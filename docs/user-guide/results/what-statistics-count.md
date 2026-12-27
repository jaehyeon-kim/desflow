# What the Statistics Count

Two people read "mean wait: 4 minutes". One thinks of all customers, the other only of those who were served. This page says exactly what each [statistic](statistics.md) counts, so that you can explain your numbers.

---

## Which Orders Are in the Number?

**A mean wait covers only the orders that got their turn.** Who still waits, or went away, is not in it. So always look at the counts too:

| Population | Which entities | Counts |
|---|---|---|
| completed | left the model after their last task | `flows.<arrival>.finished`; `tasks.<task>.finished` per task |
| still present | started and not yet ended when the statistics are read | `flows.<arrival>.in_system`; `tasks.<task>.in_progress`, the instances queued or started, from `minimal` |
| rejected | refused to join a queue, as their `balk` held | `tasks.<task>.balked` |
| abandoned | left a queue when their `patience` ran out, or ended by an interrupt under `on_interrupt: abandon` | `tasks.<task>.reneged`; an abandoned flow leaves `in_system` without adding to `finished` or `failed`, and `tasks.<task>.interrupted` counts the interrupts |
| failed | ended in a failure that no `on_fail` handled | `flows.<arrival>.failed`; `tasks.<task>.failed` counts failed instances |
| warm-up-crossing | started before the warm-up ended and ended after it | in `finished` but not in `started`; an instance still queued at the end of the warm-up adds its whole wait, and one in service adds its whole service time and no wait; an instance that started before the warm-up ended, was preempted and resumes after it adds no wait for the time since the preemption, because its first wait belongs to the statistics that the reset replaced |

Without a warm-up, this always adds up: `started` = `finished` + `in_system` + all who went away or failed.

After a warm-up, `finished` can be larger than `started`. Orders that came in before the warm-up ended are finished later.

A flow that you started with [`spawn`](../tasks-and-processes/signals-and-waiting.md#start-work-and-do-not-wait) counts for itself, under the name of its first task.

---

## Averages over Time

Is a resource "60% busy"? `utilization` is what you see at one moment. `utilization_avg` is the average over the whole time, and each value counts for as long as it lasted:

![Busy packers over 10 seconds: 1 for 2 seconds, 3 for 4 seconds, 2 for 4 seconds; the areas 2, 12 and 8 add up to 22, so the time-weighted average is 2.2 busy packers, while a reading at 10 seconds sees 2](../../assets/diagrams/stats-time-weighted.png)

At 10 seconds you see 2 busy packers, but the average is 2.2. The same holds for `queue_length_avg` and `level_avg`. These averages are exact, whatever the `interval` is.

---

## Waits and Services

- **Wait** is the time from `queued` to `started`, and **service** from `started` to `finished`, for an order that nothing interrupts.
- A task that needs nothing waits 0 seconds, and this 0 is in the mean.
- An order that is interrupted has one wait, the sum of all its waits. Its service time is the time in which somebody worked on it. A wait that has not ended when the run ends is not counted.
- An order that balked, reneged or failed adds neither. There is one exception: an order that was started, lost its unit and then found the queue full keeps its wait in the mean.
- An order that was in the queue when the warm-up ended counts with its whole wait.
- **Time in the system**, from the arrival to the end of the last task, needs one more task. Let the arrival start a task that only waits for the others: `visit: {wait: {all: {done: {task: pack_order}}}, payload: null}`. Its wait ends when the order has finished `pack_order` and every task after it, so `tasks.visit.wait_mean` is the mean time in the system, in replications and experiments too. An order that balked or reneged counts too, with the short time until it left, so with a `queue_limit` or `patience` the mean is too low. For a run you have already, [Analyse the Event Log](../../how-to/analysis/analyse-the-event-log.md) works out the time from the records.

---

## Special Cases

- **Utilisation above 100%:** you took packers away while they were busy, and they are finishing their last order.
- **`capacity` is `null`:** there is no limit. Then `utilization` is 0.
- **A task is missing:** it appears after its first start (`typical` and `all`) or its first finish (`basic`). Counts such as `balked` or `failed` appear when they are above 0.
- **Breakdowns:** `down` is 1 during a repair, `failures` counts them, and `downtime` adds up the seconds. A machine that is down does not count as busy, so one that always has work but is down half the time shows a `utilization_avg` of 50%.

---

## Statistics in the Low-level API

Resources and stores report by themselves. Your own processes have to say what they do, with these methods of `env.stats`:

| When | Call |
|---|---|
| an entity comes in | `flow_started(arrival)` |
| it leaves, done | `flow_finished(arrival)` |
| it leaves without being done | `flow_ended(arrival)`, or `flow_failed(arrival)` |
| a task begins to wait, is served, is done | `task_queued(task, id)`, `task_started(task, id)`, `task_finished(task, id)` |
| it goes away or fails | `task_balked(task, id)`, `task_reneged(task, id)`, `task_failed(task, id)` |
| it is interrupted and goes on | `task_interrupted(task, id, preempted=...)`, `task_resumed(task, id)` |
