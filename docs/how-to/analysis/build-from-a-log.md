# Build a Model from a Log

`desflow discover` reads the event log of a system and writes a model from it. This page builds a model of the packing line of an online shop, measures how close it is to the log, and uses it to test a design that the log does not contain: one packer fewer.

---

## Before You Start

- [Discover Models and Compare Logs](../../user-guide/model-parts/event-logs.md) lists the files and columns that desflow reads.
- Install three extras: `pip install "desflow[fit,parquet,fake]"`. They are for the discovery, the files of the log and the names in it.

---

## Steps

### Get a Log

The log of this page comes from a model, `packing_line.yaml`, so the true values are known and can be compared. Use your own log in its place. A picker fetches each order from the shelves and sends it off at the end. Three packers sort, pack and check it. Save the file from [Full Files](#full-files) and run it once:

```bash
desflow run packing_line.yaml
```

The folder `packing_log/` now holds ten days of events, and the steps below use nothing else. **Run it only once.** A second run adds its events to the folder, and `desflow discover` refuses a folder with two runs.

### Discover a Model

```bash
desflow discover packing_log --out first.yaml
```

This log was written by desflow, so its fields are known. For a CSV file of your own, say which column is which:

```bash
desflow discover orders.csv --case order --activity step --start began --end ended --resource who --out first.yaml
```

The report first says how well the model fits, and which order of steps it found:

<!-- records: packing-first -->
```text
1462 cases. 128 of them (8.8%) take an order that the blueprint does not allow.

seq(Pick, Sort, xor(seq(Pack, Check), tau), Send)
```

`seq` means one after the other, `xor` means one of these, and `tau` means do nothing. So an order is packed and checked at most once. Some orders do not fit: they failed the check and were packed again. That is rare, and rare steps are left out unless you say otherwise.

### Tune the Settings

The setting `--noise` decides how rare a step must be to be left out, and there are others. With `--tune`, desflow tries several values and keeps those that bring the model closer to the log:

```bash
desflow discover packing_log --tune --out found.yaml --report found.md
```

`found.md` lists the values it tried and the reason for its choice:

<!-- records: packing-tuning -->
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

Each stage makes one distance smaller. For the hours, each pool counts as a share of its own first distance, and the row shows the mean of the shares.

| Stage | Distance | Before | After | Noise | Result |
| --- | --- | --- | --- | --- | --- |
| arrivals | cases a day |  |  |  | the part of the log that decides is shorter than a week |
| order | order | 0.0475 | 0.029 | 0.0169 | noise 0.1 |
| hours | resource_use |  |  |  | the part of the log that decides is shorter than a week |
| workers | cycle_time | 4.03 | 4.03 | 4.04 | already within the noise |
| delays | cycle_time | 4.03 | 4.03 | 4.04 | already within the noise |
```

**Noise has two meanings here.** The setting `noise` says how rare a step must be to be left out. The column **Noise** says how far one half of the log is from the other half, so no model can be expected to get closer.

A noise of 0.1 brings the order much closer to the log, so it is kept. The other settings stay as they are. [Tuning](../../user-guide/model-parts/how-discovery-works.md#tuning) explains each. The last fifth of the orders is not used here. It is kept for the final score.

Now there is a `loop` around packing and checking, and every order fits. The report counts 1170 of the 1462 orders, because the other fifth is kept back:

<!-- records: packing-order -->
```text
1170 cases. 0 of them (0.0%) take an order that the blueprint does not allow.

seq(Pick, Sort, xor(loop(seq(Pack, Check), tau), tau), Send)

| After | Next | Count | Share | Condition |
| --- | --- | --- | --- | --- |
| sort | send |  |  | `attr.wrapping != 'box'` |
| sort | pack |  |  | otherwise |
| check | send | 825 | 87.4% |  |
| check | pack | 119 | 12.6% |  |
```

The first branch is a condition and not a share: the discovery found that the result of the sorting decides whether an order needs a box.

You can set a value yourself, such as `--noise 0.1`. Do not use 0 for a real log, because then every mistake in the log becomes a part of the model.

### Read the Numbers

The report then lists the times and the pools:

<!-- records: packing-times -->
```text
## Service Times

| Activity | Measured | Mean, seconds | Distribution | Note |
| --- | --- | --- | --- | --- |
| Check | 944 | 197.9 | exponential, mean 197.9 |  |
| Pack | 944 | 906.9 | lognormal, mean 906.5, std 510.2 |  |
| Pick | 1170 | 122.3 | exponential, mean 122.3 |  |
| Send | 1170 | 97.72 | exponential, mean 97.72 |  |
| Sort | 1170 | 321.9 | gamma, shape 4.19, scale 76.84 |  |

## Pools

| Pool | Members | Most units | Activities | Hours |
| --- | --- | --- | --- | --- |
| packers | 1 | 3 | Check, Pack, Sort | always |
| pickers | 1 | 1 | Pick, Send | always |
```

The true values are known, in seconds: 120 to pick, 320 to sort, 900 to pack, 200 to check and 100 to send. All are within 3%. One picker and three packers are right too. **Members** counts the names in the log, and this one names only the pool, so it is 1. **Most units** is how many worked at once, and that is the size of the pool in the model.

A log can give a `truncated_normal` with a mean below 0. That is correct: it is the mean of the normal curve before the part below 0 is cut off. The mean of the times that it draws is in the column **Mean, seconds**. The arrivals have no such column: divide the length of the log by its number of cases.

### Read the Fields

The log also has an order number, a customer, a size, the wrapping and the cost of the box. The model makes such fields too:

<!-- records: packing-fields -->
```text
## Fields

| Record | Field | Kind | Written as | Note |
| --- | --- | --- | --- | --- |
| every case | size | category | small 49.1%, medium 30.5%, large 20.3% |  |
| every case | wrapping | category | box 70.5%, none 29.5% |  |
| Pack | box_cost | number | mean 1.059, standard deviation 0.8051 | follows size |
| Pick | order_number | numbered identifier | a counter from 1 |  |
| Pick | customer | personal | invented |  |

## Values Copied From the Log

- the names of the activities
- the name of the only member of a pool: packers and pickers
- the values of size and wrapping, each of which 5 or more cases have, with their counts
- the fixed part of the identifiers in order_number of Pick
```

- `size` and `wrapping` have few values, so they are drawn with the shares of the log.
- `order_number` has a fixed text and a number that rises, so it is a counter.
- `customer` holds names of people, so the model invents names. No name of the log is in the file.
- `box_cost` follows the size: the model has one distribution for a small order, one for a medium one and one for a large one.

The last list says which values of your log are in the blueprint. **Read it before you share the file.**

### Change the Capacity

**For a process that closes at night,** read [Model Opening Hours](#model-opening-hours) first, because its waits include the closed hours.

`found.yaml` is a normal blueprint, so every command works on it. This experiment runs it ten times with three packers and ten times with two:

=== "YAML"

    ```yaml title="docs/snippets/guides/two_packers.yaml"
    # What would the waits be with two packers instead of three?
    #
    # The model is found.yaml, which desflow discover wrote from the log of the packing
    # line. Run it with: desflow experiment two_packers.yaml

    experiment: two-packers

    question: How long do orders wait with two packers instead of three?

    model: found.yaml

    until: 10 days

    replications: 10

    seed: 42

    measures: [resources.packers.utilization_avg, tasks.sort.wait_mean,
               tasks.pack.wait_mean]

    variants:
      three: {}
      two: {Discovered.resources.packers.current_cap: 2}

    compare:
      - {baseline: three, variant: two}
    ```

    ```bash
    desflow experiment two_packers.yaml
    ```

=== "Builder"

    ```python title="docs/snippets/guides/two_packers.py"
    """What would the waits be with two packers instead of three?

    The Python form of two_packers.yaml: the model is found.yaml, which desflow discover
    wrote from the log of the packing line. Run it with: python two_packers.py
    """

    from desflow import Compare, ExperimentSpec, run_experiment

    EXPERIMENT = ExperimentSpec(
        experiment="two-packers",
        question="How long do orders wait with two packers instead of three?",
        model="found.yaml",
        until="10 days",
        replications=10,
        seed=42,
        measures=[
            "resources.packers.utilization_avg",
            "tasks.sort.wait_mean",
            "tasks.pack.wait_mean",
        ],
        variants={"three": {}, "two": {"Discovered.resources.packers.current_cap": 2}},
        compare=[Compare(baseline="three", variant="two")],
    )

    if __name__ == "__main__":
        run_experiment(EXPERIMENT)
    ```

    ```bash
    python two_packers.py
    ```

=== "Low-level"

    Discovery writes a blueprint, and a low-level script cannot load one. Run the experiment as in the YAML or the Builder tab. To write the model by hand, copy the fitted times and the shares of the branches from the report.

The answer is in `results/two-packers/report.md`. The waits are in seconds, over the orders that started the step. The interval is the mean plus and minus the half-width, and `n` is the number of runs:

<!-- records: packing-experiment -->
```report
| Design | Measure | Population | Mean | Half-width | Interval | n |
|---|---|---|---|---|---|---|
| three | `resources.packers.utilization_avg` | time average | 67.63 | 0.9187 | 66.71 to 68.55 | 10 |
| three | `tasks.sort.wait_mean` | started instances | 224.3 | 41.19 | 183.1 to 265.5 | 10 |
| three | `tasks.pack.wait_mean` | started instances | 226.5 | 45.74 | 180.8 to 272.3 | 10 |
| two | `resources.packers.utilization_avg` | time average | 98.38 | 0.862 | 97.52 to 99.24 | 10 |
| two | `tasks.sort.wait_mean` | started instances | 6736 | 1272 | 5464 to 8008 | 10 |
| two | `tasks.pack.wait_mean` | started instances | 6806 | 1318 | 5488 to 8123 | 10 |

Each of these 6 intervals holds its true value with 95% confidence. The confidence that all 6 do so at once is at least 70%.
```

With three packers, an order waits about 4 minutes to be sorted. With two, it waits about 1.9 hours in these ten days, because they are busy 98% of the time. The interval is wide, 1.5 to 2.2 hours, but the decision is clear: two packers are not enough.

**To test one packer more,** raise the limit first. The model allows as many as the log has: `four: {Discovered.resources.packers.max_cap: 4, Discovered.resources.packers.current_cap: 4}`. Without it, desflow refuses the variant with `it must be within [0, max_cap 3]`.

**A wait that depends on the length of the run.** When a pool has as much work as it can do, or more, the queue grows for as long as the run lasts. The mean wait then has no fixed value, however narrow its interval is. To find out, run again with twice the `until`. With two packers and 20 days, the wait is about twice as long. So do not report 1.9 hours alone. Report that the queue keeps growing.

**What the interval leaves out.** It holds only the variation of the simulated days. The arrival rate and the times come from a log, and a short log gives them only roughly. [Uncertain Inputs and Effects](../../user-guide/results/experiments.md#uncertain-inputs-and-effects) shows how to give such a value as a range.

**The time of a whole case.** An experiment measures each step, not the case from its first to its last. This script reads the folder of a run and prints it:

```python title="docs/snippets/guides/case_times.py"
"""How long does a whole case take? Reads the records of a run, a folder of JSON Lines,
and prints the time from the first to the last record of each case.

Run it with: python case_times.py packing_log
"""

import json
import sys
from pathlib import Path
from statistics import mean, quantiles

moments: dict[str, list[float]] = {}
for file in Path(sys.argv[1]).glob("*.jsonl"):
    for line in file.read_text("utf-8").splitlines():
        record = json.loads(line)
        moments.setdefault(record["key"], []).append(record["sim_ts"])

minutes = [(max(times) - min(times)) / 60 for times in moments.values()]
print("cases:", len(minutes))
print("mean, minutes:", round(mean(minutes), 1))
print("nine in ten take less than, minutes:", round(quantiles(minutes, n=10)[-1], 1))
```

For `packing_log` the mean is 35.1 minutes, and nine in ten orders take less than 64.4. For a design of your own, change `found.yaml`, give it the sink under [Check the Result](#check-the-result), and run the script on that folder.

### Model Opening Hours

This packing line never closes. For a process with opening hours, four things differ:

- **Look at the hours first.** Compare the column **Hours** under **Pools** with the real opening hours. When they are wrong, the waits are wrong too. Correct the `daily` steps in `scenario`.
- **Closed hours count.** `wait_mean` includes nights and weekends. So does `utilization_avg`: a pool with too much work can show 30%.
- **Judge a pool by its queue,** with twice the `until` as above. `desflow explain` also has a table **Load over the run**, which counts only the open hours: 1 or more is too much work. It is there when no branch has a condition.
- **Daily steps write over your variant,** because they set `current_cap` each morning, and desflow warns about it.

So write the two usual questions like this:

- **One worker fewer:** set the limit, `Discovered.resources.packers.max_cap: 2`. The morning step then gets two.
- **20% more cases, when `scenario` only switches the arrivals on and off:** the arrival has one `mean`, in seconds. Set its rate, which is 1.2 divided by that mean. With `mean: 2538`, the variant is `Discovered.arrival.cases.rate: 0.000473`.
- **20% more cases, when `scenario` sets a rate for each hour:** add a [variable](../../user-guide/live-runs-and-connectors/live-parameters.md) `variables: {busier: 1}` to the model, and multiply each rate in the scenario by it, such as `value: {gen: expr, expr: "0.00063 * registry['Discovered.variables.busier']"}`. The variant is `Discovered.variables.busier: 1.2`. `desflow explain` cannot read a rate from an expression, so use it before this change. 20% more cases make each load 1.2 times as large.

---

## Check the Result

The score in `found.md` compares the model with the last fifth of the orders, which it has never seen:

<!-- records: packing-score -->
```text
| Measure | Unit | At first | Tuned | Exponential | Noise | Verdict |
| --- | --- | --- | --- | --- | --- | --- |
| order | 0 to 1 | 0.0333 ± 0.0015 | 0.00518 ± 0.003 | 0.00512 ± 0.0028 | 0.0489 | within the noise |
| arrival_gaps | min | 0.556 ± 0.031 | 0.556 ± 0.031 | 0.618 ± 0.037 | 1.21 | within the noise |
| arrivals_by_hour | cases an hour | 2.51 ± 0.13 | 2.51 ± 0.13 | 2.41 ± 0.17 |  | no noise to compare with |
| cycle_time | min | 6.88 ± 1.3 | 2.81 ± 0.55 | 2.8 ± 0.84 | 3.61 | within the noise |
| resource_use packers | busy units | 0.779 ± 0.042 | 0.76 ± 0.062 | 0.783 ± 0.045 |  | no noise to compare with |
| resource_use pickers | busy units | 0.167 ± 0.0077 | 0.166 ± 0.0099 | 0.162 ± 0.0091 |  | no noise to compare with |
```

Each number is a distance from the log, so 0 is perfect. [Compare Two Logs](../../user-guide/model-parts/event-logs.md#compare-two-logs) explains each row. The columns are:

- **At first:** the model with the default settings.
- **Tuned:** the model in `found.yaml`.
- **Exponential:** the same model with the simplest service times. If it is as good, the fitted times add little. Here they add nothing: 2.81 against 2.8 minutes.
- **Noise:** how far one half of these orders is from the other half. No model can be closer than that. The two rows by the hour have none here, because the last fifth of the orders covers less than two weeks. Compare them with the size of the pool: 0.76 busy units is a lot for three packers.

The tuned model is much closer than the first one in `order` and `cycle_time`, and both are within the noise. Between 1 and 3 times the noise, the model is a little off: use it, and check whether your answer changes with a slightly different value. If a distance is more than 3 times the noise, look at that part of the model:

| Distance | What to look at |
|---|---|
| `order` | another `--noise`, or the `next` of the tasks |
| `arrival_gaps`, `arrivals_by_hour` | the `arrivals`: do the cases come at other hours than the model has? |
| `cycle_time` | the `services`, then the capacity and the hours of the `resources`. A wait that no person causes, such as for a delivery, needs a step of its own |
| `resource_use` | the pools: who works on what, and at which hours |

**The distance to report** is the one of this score, because the model has not seen these orders. **Log Against a Run** in the same report compares with the orders that it was made from. To say how much 2.81 minutes are, compare them with the mean time of a case, which the script `case_times.py` above prints: 35.1 minutes, so the model is off by 8%. For a CSV file, a spreadsheet gives it: the last end of each case minus its first start.

**When the noise itself is large,** the log is too short to judge the model, and `within the noise` proves little. Compare the waits of the log and of a run in the table **Waits by Cause** of the report too. They are totals, so divide each by its number of cases, which the report gives under **Log Against a Run**.

**Ask the people who do the work.** [Limits of a Log](../../user-guide/model-parts/how-discovery-works.md#limits-of-a-log) lists what to check with them.

**A good score says that the model repeats the past.** It does not prove the answer about two packers, because the log has no such period. Confirm it with the people who do the work, or with a trial.

If you change the model yourself, you can compare it with the log again. Run it with a sink:

=== "YAML"

    Add this to `found.yaml`:

    ```yaml title="docs/snippets/guides/changed_log.yaml"
    egress:
      - type: Jsonl
        config: {default_path: changed_log/events.jsonl}
    ```

    ```bash
    desflow run found.yaml
    ```

=== "Builder"

    ```python title="docs/snippets/guides/changed_log.py"
    """Runs the discovered model with a sink, to compare its events with the log again.

    Run it beside found.yaml with: python changed_log.py
    """

    from desflow import JsonlStorageEgress, SimulationContext

    app = SimulationContext.from_yaml("found.yaml")
    app.add_egress(JsonlStorageEgress(default_path="changed_log/events.jsonl"))
    app.run()
    ```

    ```bash
    python changed_log.py
    ```

=== "Low-level"

    In a low-level model of your own, add the same sink with `env.setup_egress([JsonlStorageEgress(default_path="changed_log/events.jsonl")])`.

Then compare the two folders:

```bash
desflow compare packing_log changed_log
```

A log can name people, where the model has pools. Set who belongs to which pool with [`--pools`](../../user-guide/model-parts/event-logs.md#compare-two-logs). Without it, the use of the resources is not compared.

**To forecast the cases that are open now,** [Start from the Open Cases](../../user-guide/model-parts/event-logs.md#start-from-the-open-cases) shows how to start the model with them.

---

## Full Files

??? example "Get a Log"

    === "YAML"

        ```yaml title="docs/snippets/yaml/packing_line.yaml"
        # A packing line that writes the event log of the Build a Model from a Log guide.
        #
        # A picker fetches each order from the shelves and sends it off at the end. Packers
        # sort, pack and check it. Three orders in ten need no box, and one packed order in
        # eight fails its check and is packed again. What the box costs depends on the size. The
        # events go to packing_log/ as JSON Lines. Run it with: desflow run packing_line.yaml
        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 4
          logical_start_time: 2026-03-02T00:00:00

        resources:
          pickers: {current_cap: 1}
          packers: {current_cap: 3}

        services:
          pick: {dist: exponential, mean: 2 min}
          sort: {dist: gamma, shape: 4, scale: 80}
          pack: {dist: lognormal, mean: 900, std: 500}
          check: {dist: exponential, mean: 200}
          send: {dist: exponential, mean: 100}

        arrivals:
          orders:
            dist: exponential
            mean: 10 min
            spawn: pick
            attributes:
              size:
                gen: weighted
                options: {small: 5, medium: 3, large: 2}

        tasks:
          pick:
            service: pick
            resource: pickers
            attributes: [size]
            payload:
              activity: Pick
              resource: pickers
              order_number: {gen: sequence, start: 1, format: "O-{:05d}"}
              customer: {gen: fake, method: name}
            next: sort
          sort:
            service: sort
            resource: packers
            vars:
              wrapping:
                gen: weighted
                options: {box: 7, none: 3}
            payload:
              activity: Sort
              resource: packers
              wrapping: {gen: var, name: wrapping}
            # The answer is kept, so that the next step can follow it
            set:
              wrapping: {gen: var, name: wrapping}
            next:
              when:
                - {condition: attr.wrapping == 'box', task: pack}
              default: send
          pack:
            service: pack
            resource: packers
            attributes: [size]
            payload:
              activity: Pack
              resource: packers
              box_cost:
                gen: switch
                on: {gen: attr, name: size}
                cases:
                  small: {gen: sample, dist: gamma, shape: 4, scale: 0.15, decimals: 2}
                  medium: {gen: sample, dist: gamma, shape: 4, scale: 0.25, decimals: 2}
                  large: {gen: sample, dist: gamma, shape: 4, scale: 0.5, decimals: 2}
            next: check
          check:
            service: check
            resource: packers
            payload: {activity: Check, resource: packers}
            next:
              weights: {send: 7, pack: 1}
          send:
            service: send
            resource: pickers
            payload: {activity: Send, resource: pickers}

        egress:
          # One file for each batch of events, in a folder of its own
          - type: Jsonl
            config: {default_path: packing_log/events.jsonl}

        run: {until: 10 days, drain: true}
        ```

    === "Builder"

        `desflow discover` writes YAML. Load the file it writes with `SimulationContext.from_yaml("found.yaml")` to go on in Python.

    === "Low-level"

        A blueprint cannot be loaded into a low-level script. Copy the fitted times and the shares of the branches from the report.

??? example "Change the Capacity, and Check the Result: Models"

    === "YAML"

        ```yaml title="docs/snippets/guides/two_packers.yaml"
        # What would the waits be with two packers instead of three?
        #
        # The model is found.yaml, which desflow discover wrote from the log of the packing
        # line. Run it with: desflow experiment two_packers.yaml

        experiment: two-packers

        question: How long do orders wait with two packers instead of three?

        model: found.yaml

        until: 10 days

        replications: 10

        seed: 42

        measures: [resources.packers.utilization_avg, tasks.sort.wait_mean,
                   tasks.pack.wait_mean]

        variants:
          three: {}
          two: {Discovered.resources.packers.current_cap: 2}

        compare:
          - {baseline: three, variant: two}
        ```

        ```yaml title="docs/snippets/guides/changed_log.yaml"
        egress:
          - type: Jsonl
            config: {default_path: changed_log/events.jsonl}
        ```

    === "Builder"

        ```python title="docs/snippets/guides/two_packers.py"
        """What would the waits be with two packers instead of three?

        The Python form of two_packers.yaml: the model is found.yaml, which desflow discover
        wrote from the log of the packing line. Run it with: python two_packers.py
        """

        from desflow import Compare, ExperimentSpec, run_experiment

        EXPERIMENT = ExperimentSpec(
            experiment="two-packers",
            question="How long do orders wait with two packers instead of three?",
            model="found.yaml",
            until="10 days",
            replications=10,
            seed=42,
            measures=[
                "resources.packers.utilization_avg",
                "tasks.sort.wait_mean",
                "tasks.pack.wait_mean",
            ],
            variants={"three": {}, "two": {"Discovered.resources.packers.current_cap": 2}},
            compare=[Compare(baseline="three", variant="two")],
        )

        if __name__ == "__main__":
            run_experiment(EXPERIMENT)
        ```

        ```python title="docs/snippets/guides/changed_log.py"
        """Runs the discovered model with a sink, to compare its events with the log again.

        Run it beside found.yaml with: python changed_log.py
        """

        from desflow import JsonlStorageEgress, SimulationContext

        app = SimulationContext.from_yaml("found.yaml")
        app.add_egress(JsonlStorageEgress(default_path="changed_log/events.jsonl"))
        app.run()
        ```

    === "Low-level"

        The steps change a model that `desflow discover` wrote, and it writes YAML. The low-level API does not read YAML.

??? example "Change the Capacity, and Check the Result: case_times.py"

    ```python title="docs/snippets/guides/case_times.py"
    """How long does a whole case take? Reads the records of a run, a folder of JSON Lines,
    and prints the time from the first to the last record of each case.

    Run it with: python case_times.py packing_log
    """

    import json
    import sys
    from pathlib import Path
    from statistics import mean, quantiles

    moments: dict[str, list[float]] = {}
    for file in Path(sys.argv[1]).glob("*.jsonl"):
        for line in file.read_text("utf-8").splitlines():
            record = json.loads(line)
            moments.setdefault(record["key"], []).append(record["sim_ts"])

    minutes = [(max(times) - min(times)) / 60 for times in moments.values()]
    print("cases:", len(minutes))
    print("mean, minutes:", round(mean(minutes), 1))
    print("nine in ten take less than, minutes:", round(quantiles(minutes, n=10)[-1], 1))
    ```
