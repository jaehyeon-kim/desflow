# How Discovery Works

`desflow discover` derives a model from an event log. This page describes the method for each part of the model. To use the command, read [Discover a Model](../build-a-model/build-from-a-log/discover-a-model.md).

---

## Order of the Steps

desflow splits the steps into groups that form a sequence, a choice, parallel branches or a loop. Each group is split further, until single steps are left. The method is called the Inductive Miner. Its advantage: in such a model, every case can reach the end.

The report prints the result as a tree, with `seq`, `xor`, `par` and `loop`. `tau` means that nothing happens on this branch.

- **Rare steps** are left out when no split is found, as `--noise` says.
- **Parallel** are two steps that overlap in more than 10% of the cases. `--overlap` changes this share.
- **A branch** gets a condition such as `attr.tier == 'gold'` when a field of the case decides it, and otherwise a share.

---

## Service Times, People and Hours

- **Service time** is the time from start to end, without the hours in which the place was closed. A [distribution](../build-a-model/when-things-happen/arrivals-and-services.md) is fitted to it. With few values, or when none is close, the values themselves are used. With more than 20,000 values, it is fitted to 20,000 of them, because more take longer and change little.
- **Pools:** people who do mostly the same steps are one group. It is as large as the number who work at the same time.
- **Hours:** a pool is open in the hours of the week in which it works in the log. An hour at the end of the day in which people only finish work, and nobody starts any, counts as closed. When fewer people work in some hours, the report names those hours too, such as `only 1 on Tue 16:00-17:00`. The model opens and closes it with a [step for each day](../build-a-model/when-things-happen/scenarios-and-incidents.md#repeat-a-step-every-day).
- **Unexplained waits** become a delay, when at least half of the cases have it and it takes more than 5% of the whole time. An example is paint that must dry.
- **Queue order:** if a pool serves some cases before others, its queue becomes a priority queue. The report then says that the pool does not serve in the order of arrival. Confirm this with the people who do the work. If it is not so, remove `queue: priority` and the `priority` of each task.

A log can give a `truncated_normal` with a mean below 0. That is correct: it is the mean of the normal curve before the part below 0 is cut off. The mean of the times that it draws is in the column **Mean, seconds** of the report.

---

## Batches

A step is a [batch](../build-a-model/tasks-and-routes/serve-in-batches.md) when somebody starts it for several cases at the same moment and ends them together, in at least half of the cases. It starts when it is full, when the first has waited long enough, or when the resource is free, whichever fits the log.

Logs with rounded times can look like batches that are none. desflow compares with times mixed at random, and an unclear case is only named in the report.

---

## Differences Between Workers

With `--workers-differ`, a person gets a speed of their own only if there is good evidence: at least 20 services, and a difference that chance hardly explains (more than 2 standard errors). The difficulty of the steps is taken into account. 1 is the mean of the group. A person has one speed for all steps.

---

## Fields

Every other column becomes a [generator](../generators/index.md). The first kind in this list that fits is used:

| The values are | The model writes |
|---|---|
| the case itself | the key of the entity |
| UUIDs | a new UUID |
| emails, IP addresses, phone numbers, street addresses or names of people | invented ones |
| names of people that many cases share, such as the staff | labels such as `person_1`, with their shares |
| one value | that value |
| a fixed text with a number that rises, such as `T-00017` | a counter with the same text |
| times | a time, with the measured offset from the end of the activity |
| true and false | true or false, with the measured share |
| a few values that each occur often | a choice with their shares |
| other numbers | a fitted distribution, or a histogram; with fewer than 20 values, an even draw between rounded limits |
| texts of one form, such as `K-4821` | texts of that form |
| any other text | invented text |

**Place of a value.** One that stays the same for the whole case is drawn at the arrival. One that a step changes, such as a status, is set by that step.

**Values that depend on each other.** If the boxes of large orders cost more than those of small ones, the model draws the cost separately for each size. It needs at least 100 records for that. A total that is a sum or a product is computed.

---

## Tuning

`--tune` changes one part of the model after the other, and looks each time whether a run comes closer to the log:

| Stage | Settings | Distance |
|---|---|---|
| Arrivals | `arrival_period`: the part of the log that the arrivals are measured on, which is all of it, the part since their rate last changed, the last half or the last quarter | cases a day |
| Order | `noise` and `overlap` | `order` |
| Hours | `confidence`: the share of its working days on which a resource must work in an hour for the hour to be open; `participation`: a resource that does less than this share of its activities gets the hours of its pool | `resource_use` |
| Workers | `workers_differ`: whether each worker gets a speed, hours and skills of its own | `cycle_time` |
| Delays | `long_delay`: how long an unexplained wait must be, as a share of the mean cycle time, to become a delay; `delay_size`: what the length of each delay is multiplied by | `cycle_time` |

**No model is judged by the cases it was made from.** The last 20% of the cases are kept for the score. Of the rest, the first 80% make the trial models, and the others choose between them.

**Threshold for a change.** The distance must fall by at least 5%, and by more than chance explains. A part for which the log is too short is left as it is, and the report says so.

The score is the mean of ten runs with its 95% interval. Next to it stand the default settings and a simple model with exponential times. A distance of more than 3 times the noise of the log names the part to look at.
