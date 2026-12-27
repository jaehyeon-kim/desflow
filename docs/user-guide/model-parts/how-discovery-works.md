# How Discovery Works

`desflow discover` turns a list of times into a model. This page explains how it finds each part, so that you can judge the result and explain it to others. To use the command, read [Discover Models and Compare Logs](event-logs.md).

---

## Order of the Steps

desflow looks for a way to split the steps into groups: first these, then those (a sequence), one or the other (a choice), both at once (parallel), or again and again (a loop). Each group is split further, until single steps are left. The method is called the Inductive Miner. Its advantage: in such a model, every case can reach the end.

The report prints the result as a tree, with `seq`, `xor`, `par` and `loop`. `tau` means that nothing happens on this branch.

- **Rare steps** are left out when no split is found, as `--noise` says.
- **Parallel** are two steps that overlap in more than 10% of the cases. `--overlap` changes this share.
- **A branch** gets a condition such as `attr.tier == 'gold'` when a field of the case decides it, and otherwise a share.

---

## Service Times, People and Hours

- **Service time** is the time from start to end, without the hours in which the place was closed. A [distribution](arrivals-and-services.md) is fitted to it. With few values, or when none is close, the values themselves are used.
- **Pools:** people who do mostly the same steps are one group. It is as large as the number who work at the same time.
- **Hours:** a pool is open in the hours of the week in which it works in the log. An hour at the end of the day in which people only finish work, and nobody starts any, counts as closed. When fewer people work in some hours, the report names those hours too, such as `only 1 on Tue 16:00-17:00`. The model opens and closes it with a [step for each day](../live-runs-and-connectors/scenarios.md#repeat-a-step-every-day).
- **Waits that nobody explains** become a delay, when at least half of the cases have it and it takes more than 5% of the whole time. Think of paint that must dry.
- **Who goes first:** if a pool serves some cases before others, its queue becomes a priority queue. The report then says that the pool does not serve in the order of arrival. Ask the staff whether that is so. If not, remove `queue: priority` and the `priority` of each task.

---

## Batches

A van takes twenty parcels at once. A step is a [batch](../../how-to/modelling/serve-entities-together.md) when somebody starts it for several cases at the same moment and ends them together, in at least half of the cases. It starts when it is full, when the first has waited long enough, or when the van is free, whichever suits the log.

Logs with rounded times can look like batches that are none. desflow compares with times mixed at random, and in doubt it only names the step in the report. You decide.

---

## People Who Differ

With `--workers-differ`, a person gets a speed of their own only if there is good evidence: at least 20 services, and a difference that chance hardly explains (more than 2 standard errors). The difficulty of the steps is taken into account. 1 is the mean of the group. A person has one speed for all steps.

---

## Fields

Every other column becomes a [generator](../../generators/index.md). The first kind in this list that fits is used:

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

**Where does a value belong?** One that stays the same for the whole case is drawn at the arrival. One that a step changes, such as a status, is set by that step.

**What belongs together?** If the boxes of large orders cost more than those of small ones, the model draws the cost separately for each size. It needs at least 100 records for that. A total that is a sum or a product is computed.

---

## What a Log Cannot Tell

Check these with the people who do the work, before you ask the model a question:

- **Service times that depend on the case.** Each step gets one service time for all cases, and the report does not say when the log shows that they differ. So compare the mean time of a step for each kind of case first, for example with a pivot table in a spreadsheet. If a large order takes longer to pack than a small one, add that to the model yourself. Draw the work of each case on the arrival, with `attributes: {work: {gen: sample, dist: gamma, shape: 4, scale: 1}}`. Then give the task `service_time: "attr.work * (300 if attr.size == 'large' else 200)"` in place of its `service`: a large order takes 4 × 300 seconds on average, and any other 4 × 200.
- **Why somebody was away.** Breaks, meetings and sick days look like hours without work.
- **Spare people.** Somebody who was there and had nothing to do is not in the log, so a pool can be larger than it looks.
- **Waiting before the first step.** Without `enabled_time`, a case arrives when its first step starts. In a shop where orders wait two minutes for the first check, the model shows less than one. Add the column if you can.
- **Whether a case is over.** With `--open-at`, a finished case can look like an open one. [Start from the Open Cases](event-logs.md#start-from-the-open-cases) shows the row that tells them apart.
- **Cases that gave up** before their first step, and work that nobody wrote down.
- **What people would do differently** with more cases or fewer colleagues.

---

## What Is Copied from Your Log

A log may hold names and other private data. So a text gets into the model only when at least 5 cases have it. The same holds for a number that is one of a few. Rare highest and lowest amounts are left out, because one unusual amount can point to a person. At the end desflow checks every text of the model against this rule and stops if one breaks it.

These are written even when they are rare:

- the names of the steps and of all columns;
- the name of somebody who works alone in a pool;
- with `--open-at`, the open cases with their data.

**This lowers the risk, but does not remove it.** A rare order of steps can also point to a person. Read the list in the report before you share the file.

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

**A change must be worth it.** The distance must fall by at least 5%, and by more than chance explains. A part for which the log is too short is left as it is, and the report says so.

The score is the mean of ten runs with its 95% interval. Next to it stand the default settings and a simple model with exponential times. A distance of more than 3 times the noise of the log names the part to look at.
