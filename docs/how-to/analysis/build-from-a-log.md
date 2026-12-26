# Build a Model from a Log

Turn the event log of a repair desk into a model, check how close the model is to the log, and use it to measure what one technician fewer would mean.

---

## Before You Start

- [Event Logs](../../user-guide/model-parts/event-logs.md) lists the files and columns desflow reads, and every part of the report.
- `desflow discover` needs the `fit` extra. The model that writes the log needs `parquet`, and the names of its customers need `fake`: `pip install "desflow[fit,parquet,fake]"`.

---

## Steps

### Get a Log

A real log comes from the system that runs the process. So that you can compare the result with the truth, the log of this guide comes from a model whose numbers are known: `repair_desk.yaml`, under [Full Files](#full-files). A clerk receives each device and hands it back. Three technicians inspect, repair and test it. Save the file and run it once:

```bash
desflow run repair_desk.yaml
```

It writes four weeks of events to the folder `repair_log/`. From here on, only that folder is used. Run it once only, because a second run adds its events to the same folder, and `desflow discover` refuses a folder with two runs.

### Discover a Model

```bash
desflow discover repair_log --out first.yaml
```

The report starts with how well the model fits the log, and the order it found:

<!-- records: desk-first -->
```text
1324 cases. 108 of them (8.2%) take an order that the blueprint does not allow.

seq(Receive, Inspect, xor(seq(Repair, Test), tau), Hand Back)
```

`seq` is a sequence, `xor` a choice, and `tau` a branch that does nothing. In this order a device is repaired and tested once at most. The devices that do not fit failed their test and were repaired again. That is a rare step, and by default a rare step is left out.

### Let the Log Choose the Settings

How rare a step must be to be left out is a setting, `--noise`, and there are others. With `--tune`, desflow tries several values of each, and keeps a value only when runs of the model come closer to the log with it:

```bash
desflow discover repair_log --tune --out desk.yaml --report desk.md
```

The section Tuning of `desk.md` shows what was tried and why each choice was made:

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

A noise of 0.1 almost halved the distance of the order, so it replaced the default. The arrivals and the hours were not tuned, because the part of the log that decides is shorter than a week. For the delays, no other value was better. [Tuning](../../user-guide/model-parts/how-discovery-works.md#tuning) says what each setting means. The last fifth of the cases took no part in any of this. It is used only for the score, in [Check the Result](#check-the-result).

With the new noise, the order has a `loop` around the repair and the test, and every device fits. The report counts 1059 of the 1324 cases, because the model is made from the first 80% of them and the rest are kept for the score:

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

The first branch is a condition and not a share. The model found that the verdict of the inspection decides whether a device is repaired.

You can also set a value yourself, such as `--noise 0.1`. Do not set the noise to 0 for a real log, because every mistake in the log then becomes a branch of the model.

### Read the Numbers

The next parts of the report hold the times and the pools:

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

The desk that wrote the log has a mean of 5 minutes for a hand-back, 16 for an inspection, 6 to receive a device, 45 for a repair and 10 for a test. The measured means are within 4% of these. The two pools and their units are right as well: one clerk and three technicians.

### Read the Fields

The desk's records also hold a ticket, a customer, a device, a verdict and the cost of the parts. Each becomes a generator, so the model writes records with the same fields:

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

The last list says what of the log itself is in the blueprint. Read it before you share the file.

### Ask a Question

`desk.yaml` is a blueprint like any other, so every command works on it. This experiment runs the model ten times with three technicians and ten times with two:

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

`results/two-technicians/report.md` holds the answer. The waits are in seconds:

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

With three technicians, a device waits about 8 minutes for its inspection. With two, they are busy 95% of the time, and the mean wait is about 3.6 hours. The interval is wide, from 2 to 5 hours, because the queue seldom empties. The next step would be more replications, but the decision is already clear: two technicians are not enough.

---

## Check the Result

The section Score of `desk.md` compares the model with the last fifth of the cases, which it has not seen:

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

Each number is the mean distance of ten runs from the log, with half the width of its 95% interval after ±. A distance of 0 means equal. [Compare Two Logs](../../user-guide/model-parts/event-logs.md#compare-two-logs) explains each measure. The columns are:

- **At first:** the model with the default settings.
- **Tuned:** the model in `desk.yaml`.
- **Exponential:** the same model with exponential service times of the same means. It shows what the fitted distributions are worth. Here the two are close: 10.2 and 12.9 minutes for the cycle time, with intervals that overlap, so the fitted distributions add little.
- **Noise:** how far one half of these cases is from the other half. A distance at or below it shows no difference between the model and the log that chance could not make.

The tuned model is much closer in the order and in the cycle time than the first one, and both are about as close as the noise. A distance of more than 3 times the noise names a part of the model to look at: the order, the arrivals, the times, or the pools and their hours.

A good score says that the model repeats the past. It does not prove the answer about two technicians, because the desk never worked that way. Check such an answer with the people who do the work, or with a short trial.

To compare a model that you have changed, give `desk.yaml` a sink:

```yaml title="docs/snippets/guides/changed_log.yaml"
egress:
  - type: Jsonl
    config: {default_path: changed_log/events.jsonl}
```

Then run it with `desflow run desk.yaml` and compare the two folders:

```bash
desflow compare repair_log changed_log
```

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
