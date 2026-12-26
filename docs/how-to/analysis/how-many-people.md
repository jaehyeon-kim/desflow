# How Many People Do I Need?

How many nurses does a clinic need, so that nobody waits long on a Monday morning? This page answers it from start to end. Copy the two files and change the numbers: the same steps work for a shop, a bank or a support desk.

---

## Before You Start

You need desflow, from [Installation](../../installation.md), and four numbers about your place:

| What to find out | In the clinic |
|---|---|
| How often does somebody come? | every 5 minutes on average |
| How long does the work take: the shortest, the usual and the longest time? | 6, 10 and 20 minutes |
| How long are you open? | 4 hours |
| How long may people wait? | 10 minutes on average |

An estimate is enough to start. Say in your report that it is one.

---

## Steps

### Work It Out on Paper

A visit takes (6 + 10 + 20) ÷ 3 = 12 minutes on average, and a patient comes every 5 minutes. That is 12 ÷ 5 = 2.4 nurses who work without a pause. So two nurses are too few, and you need **at least three**. How long people wait with three, paper cannot say, because patients do not come evenly.

### Write the Model

Save this as `clinic.yaml`. Your numbers go into the four lines `low`, `mean`, `current_cap` and `until`:

```yaml title="docs/snippets/yaml/clinic.yaml"
# The How Many People Do I Need page: a clinic on a Monday morning.
#
# Patients come at random, wait for a nurse and are seen. The clinic opens empty, takes
# patients for four hours, and then sees everybody who is still there.
# Run it with: desflow run clinic.yaml
simulation: {sim_id: Clinic, factor: 0, random_seed: 42}

resources:
  nurses: {current_cap: 2, max_cap: 10}

services:
  # The shortest visit, the usual one and the longest
  visit: {dist: triangular, low: 6 min, mode: 10 min, high: 20 min}

arrivals:
  # A patient every 5 minutes on average
  patients: {dist: exponential, mean: 5 min, spawn: see_nurse}

tasks:
  see_nurse:
    service: visit
    resource: nurses
    payload: {event_type: patient_seen}

stats: typical

run: {until: 4 h, drain: true}
```

`until: 4 h` is the whole morning. Do not make it shorter: with two nurses the queue grows slowly, and after one hour it still looks harmless. `drain: true` lets the patients who are inside at the end be seen.

### Try Two, Three and Four

One morning can be a lucky one. So this study runs 40 mornings with each number of nurses. Save it as `clinic_experiment.yaml` in the same folder:

```yaml title="docs/snippets/yaml/clinic_experiment.yaml"
# The How Many People Do I Need page: 2, 3 and 4 nurses on 40 Monday mornings.
# Run it with: desflow experiment clinic_experiment.yaml
experiment: monday-nurses

question: How many nurses keep the average wait under 10 minutes on a Monday morning?

model: clinic.yaml

until: 4 h

replications: 40

seed: 42

measures: [tasks.see_nurse.wait_mean, resources.nurses.utilization_avg]

variants:
  two: {Clinic.resources.nurses.current_cap: 2}
  three: {Clinic.resources.nurses.current_cap: 3}
  four: {Clinic.resources.nurses.current_cap: 4}

compare:
  - {baseline: three, variant: four}

assumptions:
  - A patient comes every 5 minutes on average, at random.
  - A visit takes 6 to 20 minutes, usually 10. This is an estimate, not a measurement.

limits: [Monday mornings only]
```

Run it:

```bash
desflow experiment clinic_experiment.yaml
```

### Read the Answer

The report is `results/monday-nurses/report.md`. It is a text file, so any editor opens it, and VS Code shows its tables with **Open Preview**. `summary.csv` beside it has the same numbers for a spreadsheet. All times are in seconds, so divide them by 60:

| Nurses | Average wait | 95% interval | Nurses busy |
|---|---|---|---|
| 2 | 33.5 minutes | 28.1 to 38.9 | 94% |
| 3 | 5.2 minutes | 3.9 to 6.5 | 76% |
| 4 | 1.2 minutes | 0.9 to 1.6 | 58% |

**Three nurses are enough.** The average wait is well under 10 minutes. A fourth nurse saves 3.9 minutes for each patient.

---

## Check the Result

- **Is the average all that counts?** `results.csv` has every single morning. With three nurses, the average was over 10 minutes on 7 of the 40 mornings, and 15.3 minutes on the worst. If that is too much, take four, or a fourth only for the busy hours.
- **What if your estimate is wrong?** Change the longest visit to 25 minutes and run it again. If the answer changes, measure the visits before you decide. [Choosing Inputs](../../learn/inputs/choosing-inputs.md) shows how to use measured times.
- **Does it look like a real morning?** Run it with the nurses you have today, and compare the wait with what you see.
- **What do I tell others?** [Tell It to a Manager](../../learn/concepts/readiness-and-reporting.md#tell-it-to-a-manager) writes this answer in five sentences.

More questions of the same kind: [patients who leave the queue](../modelling/reneging-and-balking.md), [busy and quiet hours](../modelling/time-varying-arrivals.md), and [urgent patients first](../../user-guide/resources/priority-and-preemption.md). [Trusting Results](../../learn/studies/trusting-results.md) explains why 40 mornings and not one.

---

## Full Files

Both files are shown in full above. The names `Clinic`, `nurses`, `patients` and `see_nurse` are free to change, and the study uses them too, as in `Clinic.resources.nurses.current_cap`.
