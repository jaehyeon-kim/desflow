# Build a Model from a Log

Your system already records what happens: who did what, and when. desflow can read that log and write the model for you. This page does it for a repair desk, checks how close the model is to the log, and then asks it a question that the log cannot answer: what if there was one technician fewer?

---

## Before You Start

- [Event Logs: Discover and Compare](../../user-guide/model-parts/event-logs.md) lists the files and columns that desflow reads.
- Install three extras: `pip install "desflow[fit,parquet,fake]"`. They are for the discovery, the files of the log and the names in it.

---

## Steps

### Get a Log

You would use your own log. Here we make one with a model, `repair_desk.yaml`, so that we know the right answer and can compare. A clerk takes in each device and hands it back. Three technicians inspect, repair and test it. Save the file from [Full Files](#full-files) and run it once:

```bash
desflow run repair_desk.yaml
```

Four weeks of events are now in the folder `repair_log/`, and we use nothing else. **Run it only once.** A second run adds its events to the folder, and `desflow discover` refuses a folder with two runs.

### Discover a Model

```bash
desflow discover repair_log --out first.yaml
```

This log was written by desflow, so its fields are known. For a CSV file of your own, say which column is which:

```bash
desflow discover tickets.csv --case ticket --activity step --start began --end ended --resource who --out first.yaml
```

The report first says how well the model fits, and which order of steps it found:

<!-- records: desk-first -->
```text
1324 cases. 108 of them (8.2%) take an order that the blueprint does not allow.

seq(Receive, Inspect, xor(seq(Repair, Test), tau), Hand Back)
```

`seq` means one after the other, `xor` means one of these, and `tau` means do nothing. So a device is repaired and tested at most once. Some devices do not fit: they failed the test and were repaired again. That is rare, and rare steps are left out unless you say otherwise.

### Let the Log Choose the Settings

How rare is too rare? That is the setting `--noise`, and there are others. With `--tune`, desflow tries several values and keeps those that bring the model closer to the log:

```bash
desflow discover repair_log --tune --out desk.yaml --report desk.md
```

`desk.md` says what it tried and why it chose:

<!-- records: desk-tuning -->
```text
| Setting | At first | Chosen |
| --- | --- | --- |
| noise | 0.2 | 0.1 |
| overlap | 0.1 | 0.1 |
| confidence | 0.1 | 0.1 |
| participation | 0.4 | 0.4 |
| long_delay | 0.05 | 0.05 |
| delay_size | 1.0 | 1.0 |
| arrival_period | all | all |
| workers_differ | no | no |

Each stage makes one distance smaller. For the hours it is the mean of the pools, where 1 is the distance at the start.

| Stage | Distance | Before | After | Noise | Result |
| --- | --- | --- | --- | --- | --- |
| arrivals | cases a day |  |  |  | the part of the log that decides is shorter than a week |
| order | order | 0.039 | 0.021 | 0.0277 | noise 0.1 |
| hours | resource_use |  |  |  | the part of the log that decides is shorter than a week |
| workers | cycle_time | 28.8 | 28.8 | 4.11 | no other value is better |
| delays | cycle_time | 28.8 | 28.8 | 4.11 | no other value is better |
```

**Noise has two meanings here.** The setting `noise` says how rare a step must be to be left out. The column **Noise** says how far one half of the log is from the other half, so no model can be expected to get closer.

A noise of 0.1 makes the order almost twice as good, so it is kept. The other settings stay as they are. [Tuning](../../user-guide/model-parts/how-discovery-works.md#tuning) explains each. The last fifth of the devices is not used here. It is kept for the final score.

Now there is a `loop` around the repair and the test, and every device fits. The report counts 1059 of the 1324 devices, because the other fifth is kept back:

<!-- records: desk-order -->
```text
1059 cases. 0 of them (0.0%) take an order that the blueprint does not allow.

seq(Receive, Inspect, xor(loop(seq(Repair, Test), tau), tau), Hand Back)

| After | Next | Count | Share | Condition |
| --- | --- | --- | --- | --- |
| inspect | hand_back |  |  | `attr.verdict == 'reject'` |
| inspect | repair |  |  | otherwise |
| test | hand_back | 751 | 88.5% |  |
| test | repair | 98 | 11.5% |  |
```

Look at the first branch. It is a condition, not a share: the model found out by itself that the inspection decides whether a device is repaired.

You can set a value yourself, such as `--noise 0.1`. Do not use 0 for a real log, because then every mistake in the log becomes a part of the model.

### Read the Numbers

Next come the times and the people:

<!-- records: desk-times -->
```text
## Service Times

| Activity | Measured | Mean, seconds | Distribution | Note |
| --- | --- | --- | --- | --- |
| Hand Back | 1059 | 300.3 | exponential, mean 300.3 |  |
| Inspect | 1059 | 946 | gamma, shape 3.856, scale 245.3 |  |
| Receive | 1059 | 348.6 | exponential, mean 348.6 |  |
| Repair | 849 | 2658 | lognormal, mean 2658, std 1466 |  |
| Test | 849 | 602 | exponential, mean 602 |  |

## Pools

| Pool | Members | Most units | Activities | Hours |
| --- | --- | --- | --- | --- |
| clerks | 1 | 1 | Hand Back, Receive | always |
| technicians | 1 | 3 | Inspect, Repair, Test | always |
```

Is it right? We know the truth: 5 minutes for a hand-back, 16 for an inspection, 6 to take in a device, 45 for a repair and 10 for a test. All are within 4%. One clerk and three technicians are right too.

Your log can show a `truncated_normal` with a mean below 0. That is no mistake: it is the mean of the normal curve before the part below 0 is cut off. The mean of the times that it draws is in the column **Mean, seconds**.

### Read the Fields

The log also has a ticket, a customer, a device, a verdict and the cost of the parts. The model makes such fields too:

<!-- records: desk-fields -->
```text
## Fields

| Record | Field | Kind | Written as | Note |
| --- | --- | --- | --- | --- |
| every case | device | category | phone 49.1%, laptop 29.1%, tablet 21.8% |  |
| every case | verdict | category | repair 70.9%, reject 29.1% |  |
| Receive | ticket | numbered identifier | a counter from 1 |  |
| Receive | customer | personal | invented |  |
| Repair | parts_cost | number | mean 112.7, standard deviation 95.59 | follows device |

## Values Copied From the Log

- the names of the activities
- the name of the only member of a pool: clerks and technicians
- the values of device and verdict, each of which 5 or more cases have, with their counts
- the fixed part of the identifiers in ticket of Receive
```

- `device` and `verdict` have few values, so they are drawn with the shares of the log.
- `ticket` has a fixed text and a number that rises, so it is a counter.
- `customer` holds names of people, so the model invents names. No name of the log is in the file.
- `parts_cost` follows the device: the model has one distribution for a phone, one for a tablet and one for a laptop.

The last list says which values of your log are in the blueprint. **Read it before you share the file.**

### Ask a Question

Now use the model. `desk.yaml` is a normal blueprint, so every command works on it. This experiment runs it ten times with three technicians and ten times with two:

```yaml title="docs/snippets/guides/two_technicians.yaml"
# What would the waits be with two technicians instead of three?
#
# The model is desk.yaml, which desflow discover wrote from the log of the repair desk.
# Run it with: desflow experiment two_technicians.yaml

experiment: two-technicians

question: How long do devices wait with two technicians instead of three?

model: desk.yaml

until: 28 days

replications: 10

seed: 42

measures: [resources.technicians.utilization_avg, tasks.inspect.wait_mean,
           tasks.repair.wait_mean]

variants:
  three: {}
  two: {Discovered.resources.technicians.current_cap: 2}

compare:
  - {baseline: three, variant: two}
```

```bash
desflow experiment two_technicians.yaml
```

The answer is in `results/two-technicians/report.md`. The waits are in seconds:

<!-- records: desk-experiment -->
```text
| Design | Measure | Population | Mean | Half-width | Interval | n |
|---|---|---|---|---|---|---|
| three | `resources.technicians.utilization_avg` | time average | 63.99 | 1.781 | 62.2 to 65.77 | 10 |
| three | `tasks.inspect.wait_mean` | started instances | 495.4 | 93.2 | 402.2 to 588.6 | 10 |
| three | `tasks.repair.wait_mean` | started instances | 497.4 | 96.07 | 401.3 to 593.4 | 10 |
| two | `resources.technicians.utilization_avg` | time average | 94.97 | 2.254 | 92.71 to 97.22 | 10 |
| two | `tasks.inspect.wait_mean` | started instances | 1.291e+04 | 5578 | 7327 to 1.848e+04 | 10 |
| two | `tasks.repair.wait_mean` | started instances | 1.278e+04 | 5452 | 7327 to 1.823e+04 | 10 |

Each of these 6 intervals holds its true value with 95% confidence. The confidence that all 6 do so at once is at least 70%.
```

With three technicians, a device waits about 8 minutes for its inspection. With two, it waits about 3.6 hours in these four weeks, because they are busy 95% of the time. The interval is wide, 2 to 5 hours, but the decision is clear: two technicians are not enough.

**One technician more?** The model allows as many as the log has, so raise the limit first: `four: {Discovered.resources.technicians.max_cap: 4, Discovered.resources.technicians.current_cap: 4}`. Without it, desflow refuses the variant with `it must be within [0, max_cap 3]`.

**Does the wait depend on how long you run it?** When people have as much work as they can do, or more, the queue grows for as long as the run lasts. Then the mean wait is no answer, however narrow its interval is. To find out, run again with twice the `until`. With two technicians and 56 days, the wait is almost twice as long. So do not report 3.6 hours alone. Report that the queue keeps growing for weeks.

**What does the interval leave out?** It holds only the luck of the simulated days. The arrival rate and the times come from a log, and a short log gives them only roughly. [Uncertain Inputs](../../user-guide/results/experiments.md#uncertain-inputs-and-effects) shows how to give such a value as a range.

**How long does a whole case take?** An experiment measures each step, not the case from its first to its last. With a little Python, [Analyse the Event Log](analyse-the-event-log.md) works out the time of each case from the records of a run.

### Ask About an Office That Closes

The repair desk never closes. For a process with opening hours, four things differ:

- **Look at the hours first.** Compare the column **Hours** under **Pools** with the real opening hours. When they are wrong, the waits are wrong too. Correct the `daily` steps in `scenario`.
- **Closed hours count.** `wait_mean` includes nights and weekends. So does `utilization_avg`: people who have too much to do can show 30%.
- **Judge people by their queue,** with twice the `until` as above. `desflow explain` also has a table **Load over the run**, which counts only the open hours: 1 or more is too much work. It is there when no branch has a condition.
- **Daily steps write over your variant,** because they set `current_cap` each morning, and desflow warns about it.

So write the two usual questions like this:

- **One worker fewer:** set the limit, `Discovered.resources.technicians.max_cap: 2`. The morning step then gets two.
- **20% more cases, when `scenario` only switches the arrivals on and off:** the arrival has one `mean`, in seconds. Set its rate, which is 1.2 divided by that mean. With `mean: 2538`, the variant is `Discovered.arrival.cases.rate: 0.000473`.
- **20% more cases, when `scenario` sets a rate for each hour:** add a [variable](../../user-guide/live-runs-and-connectors/live-parameters.md) `variables: {busier: 1}` to the model, and multiply each rate in the scenario by it, such as `value: {gen: expr, expr: "0.00063 * registry['Discovered.variables.busier']"}`. The variant is `Discovered.variables.busier: 1.2`. `desflow explain` cannot read a rate from an expression, so use it before this change. 20% more cases make each load 1.2 times as large.

---

## Check the Result

How far can you trust it? The score in `desk.md` compares the model with the last fifth of the devices, which it has never seen:

<!-- records: desk-score -->
```text
| Measure | Unit | At first | Tuned | Exponential | Noise | Verdict |
| --- | --- | --- | --- | --- | --- | --- |
| order | 0 to 1 | 0.0325 ± 0.0014 | 0.00761 ± 0.0027 | 0.00759 ± 0.0027 | 0.00574 | 1.3 times the noise |
| arrival_gaps | min | 2.97 ± 0.52 | 2.97 ± 0.52 | 2.97 ± 0.52 | 3.28 | within the noise |
| arrivals_by_hour | cases an hour | 1.37 ± 0.048 | 1.37 ± 0.048 | 1.37 ± 0.048 |  | no noise to compare with |
| cycle_time | min | 19.7 ± 2.3 | 10.2 ± 2.7 | 12.9 ± 2.2 | 9.41 | 1.1 times the noise |
| resource_use clerks | busy units | 0.208 ± 0.0049 | 0.206 ± 0.0057 | 0.207 ± 0.0058 |  | no noise to compare with |
| resource_use technicians | busy units | 0.886 ± 0.034 | 0.859 ± 0.035 | 0.869 ± 0.032 |  | no noise to compare with |
```

Each number is a distance from the log, so 0 is perfect. [Compare Two Logs](../../user-guide/model-parts/event-logs.md#compare-two-logs) explains each row. The columns are:

- **At first:** the model with the default settings.
- **Tuned:** the model in `desk.yaml`.
- **Exponential:** the same model with the simplest service times. If it is as good, the fitted times add little. Here they add little: 10.2 against 12.9 minutes, with intervals that overlap.
- **Noise:** how far one half of these devices is from the other half. You cannot get closer than that. The two rows by the hour have none here, because the last fifth of the devices covers less than two weeks. Compare them with the size of the pool: 0.86 busy units is a lot for three technicians.

The tuned model is much closer than the first one, and about as close as the noise. If a distance is more than 3 times the noise, look at that part of the model:

| Distance | What to look at |
|---|---|
| `order` | another `--noise`, or the `next` of the tasks |
| `arrival_gaps`, `arrivals_by_hour` | the `arrivals`: do the cases come at other hours than the model has? |
| `cycle_time` | the `services`, then the capacity and the hours of the `resources`. A wait that no person causes, such as for a delivery, needs a step of its own |
| `resource_use` | the pools: who works on what, and at which hours |

**Is the noise itself large?** Then the log is too short to judge the model, and `within the noise` proves little. Compare the waits of the log and of a run in the table **Waits by Cause** of the report too. They are totals, so divide each by its number of cases, which the report gives under **Log Against a Run**.

**Ask the people who do the work.** [What a Log Cannot Tell](../../user-guide/model-parts/how-discovery-works.md#what-a-log-cannot-tell) lists what to check with them.

**A good score says that the model repeats the past.** It does not prove the answer about two technicians, because the desk never worked that way. Show it to the people who do the work, or try it for a week.

If you change the model yourself, you can compare it with the log again. Give `desk.yaml` a sink:

```yaml title="docs/snippets/guides/changed_log.yaml"
egress:
  - type: Jsonl
    config: {default_path: changed_log/events.jsonl}
```

Then run `desflow run desk.yaml`, and compare the two folders:

```bash
desflow compare repair_log changed_log
```

Does your log name people? A model has pools in their place, so say who belongs to which pool with [`--pools`](../../user-guide/model-parts/event-logs.md#compare-two-logs). Without it, the use of the resources is not compared.

---

## Full Files

=== "YAML"

    ```yaml title="docs/snippets/yaml/repair_desk.yaml"
    # A repair desk that writes the event log of the Build a Model from a Log guide.
    #
    # A clerk receives each device and hands it back, and technicians inspect, repair and
    # test it. The inspection rejects three devices in ten, and one repair in eight fails
    # its test and is done again. What the parts cost depends on the device. The events go
    # to repair_log/ as JSON Lines. Run it with: desflow run repair_desk.yaml
    simulation:
      sim_id: Desk
      factor: 0
      random_seed: 42
      logical_start_time: 2026-03-02T00:00:00

    resources:
      clerks: {current_cap: 1}
      technicians: {current_cap: 3}

    services:
      receive: {dist: exponential, mean: 6 min}
      inspect: {dist: gamma, shape: 4, scale: 240}
      repair: {dist: lognormal, mean: 2700, std: 1500}
      test: {dist: exponential, mean: 10 min}
      hand_back: {dist: exponential, mean: 5 min}

    arrivals:
      devices:
        dist: exponential
        mean: 30 min
        spawn: receive
        attributes:
          device:
            gen: weighted
            options: {phone: 5, laptop: 3, tablet: 2}

    tasks:
      receive:
        service: receive
        resource: clerks
        attributes: [device]
        payload:
          activity: Receive
          resource: clerks
          ticket: {gen: sequence, start: 1, format: "T-{:05d}"}
          customer: {gen: fake, method: name}
        next: inspect
      inspect:
        service: inspect
        resource: technicians
        vars:
          verdict:
            gen: weighted
            options: {repair: 7, reject: 3}
        payload:
          activity: Inspect
          resource: technicians
          verdict: {gen: var, name: verdict}
        # The verdict is kept, so that the next step can follow it
        set:
          verdict: {gen: var, name: verdict}
        next:
          when:
            - {condition: attr.verdict == 'repair', task: repair}
          default: hand_back
      repair:
        service: repair
        resource: technicians
        attributes: [device]
        payload:
          activity: Repair
          resource: technicians
          parts_cost:
            gen: switch
            on: {gen: attr, name: device}
            cases:
              phone: {gen: sample, dist: gamma, shape: 4, scale: 15, decimals: 2}
              tablet: {gen: sample, dist: gamma, shape: 4, scale: 25, decimals: 2}
              laptop: {gen: sample, dist: gamma, shape: 4, scale: 50, decimals: 2}
        next: test
      test:
        service: test
        resource: technicians
        payload: {activity: Test, resource: technicians}
        next:
          weights: {hand_back: 7, repair: 1}
      hand_back:
        service: hand_back
        resource: clerks
        payload: {activity: Hand Back, resource: clerks}

    egress:
      # One file for each batch of events, in a folder of its own
      - type: Jsonl
        config: {default_path: repair_log/events.jsonl}

    run: {until: 28 days, drain: true}
    ```

=== "Builder"

    `desflow discover` writes YAML. Load the file it writes with `SimulationContext.from_yaml("desk.yaml")` to go on in Python.

=== "Low-level"

    A blueprint cannot be loaded into a low-level script. Copy the fitted times and the shares of the branches from the report.
