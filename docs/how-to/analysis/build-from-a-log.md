# Build a Model from a Log

Turn the event log of a repair desk into a model, check how close the model is to the log, and use it to ask what happens with one technician fewer.

---

## Before You Start

- [Event Logs](../../user-guide/model-parts/event-logs.md) lists the files and columns desflow reads, and every part of the report.
- `desflow discover` needs the `fit` extra, and the model that writes the log needs the `parquet` extra: `pip install "desflow[fit,parquet]"`.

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
1324 cases. 116 of them (8.8%) take an order that the blueprint does not allow.

seq(Receive, Inspect, xor(seq(Repair, Test), tau), Hand Back)
```

`seq` is a sequence, `xor` a choice, and `tau` a branch that does nothing. In this order a device is repaired and tested once at most. 8.8% of the devices do something else, and that is worth a look before the numbers are used.

### Allow the Rare Step

Some devices fail their test and are repaired again. That happens after 11.8% of the tests, which is below the 20% under which a rare step is left out. Lower the limit with `--noise`:

```bash
desflow discover repair_log --noise 0.1 --out desk.yaml --report desk.md
```

`desk.md` now shows a `loop` around the repair and the test, and every device fits:

<!-- records: desk-order -->
```text
1324 cases. 0 of them (0.0%) take an order that the blueprint does not allow.

seq(Receive, Inspect, xor(loop(seq(Repair, Test), tau), tau), Hand Back)

| After | Next | Count | Share | Condition |
| --- | --- | --- | --- | --- |
| inspect | repair | 938 | 70.8% |  |
| inspect | hand_back | 386 | 29.2% |  |
| test | hand_back | 938 | 88.2% |  |
| test | repair | 125 | 11.8% |  |
```

Do not set `--noise` to 0 for a real log. Every mistake in the log then becomes a branch of the model. Lower it until the steps you know to be real are there.

### Read the Numbers

The next parts of the report hold the times and the pools:

<!-- records: desk-times -->
```text
## Service Times

| Activity | Measured | Mean, seconds | Distribution | Note |
| --- | --- | --- | --- | --- |
| Hand Back | 1324 | 297.5 | exponential, mean 297.5 |  |
| Inspect | 1324 | 942.3 | gamma, shape 3.781, scale 249.2 |  |
| Receive | 1324 | 351.7 | exponential, mean 351.7 |  |
| Repair | 1063 | 2684 | lognormal, mean 2681, std 1504 |  |
| Test | 1063 | 591.4 | gamma, shape 0.9456, scale 625.4 |  |

## Pools

| Pool | Members | Most units | Activities | Hours |
| --- | --- | --- | --- | --- |
| clerks | clerks | 1 | Hand Back, Receive | always |
| technicians | technicians | 3 | Inspect, Repair, Test | always |
```

The desk that wrote the log has a mean of 5 minutes for a hand-back, 16 for an inspection, 6 to receive a device, 45 for a repair and 10 for a test. The measured means are within 3% of these. The two pools and their units are right as well: one clerk and three technicians.

### Ask a Question

`desk.yaml` is a blueprint like any other, so every command works on it. `desflow explain` shows the load of each pool, and what it would be with other numbers of units:

```bash
desflow explain desk.yaml
```

<!-- records: desk-explain -->
```text
Resources
+-------------------------------------------------------------------+
| resource    |        λ |         μ | c |      ρ | Wq | L | status |
|-------------+----------+-----------+---+--------+----+---+--------|
| clerks      | 0.001094 |   0.00308 | 1 | 0.3552 |  - | - | OK     |
| technicians | 0.001426 | 0.0007299 | 3 | 0.6511 |  - | - | OK     |
+-------------------------------------------------------------------+
technicians by units
+------------------------+
| c |      ρ | status    |
|---+--------+-----------|
| 1 |  1.953 | UNSTABLE  |
| 2 | 0.9766 | CONGESTED |
| 3 | 0.6511 | OK        |
+------------------------+
Bottleneck: technicians
```

With two technicians instead of three, they would be busy 98% of the time, and devices would wait long in every busy period. To measure those waits, set `current_cap` of `technicians` to 2 in the file, and compare the two designs as [Replications](../../user-guide/results/replications.md) shows.

---

## Check the Result

The last part of `desk.md` runs the model once and compares its records with the log:

<!-- records: desk-compare -->
```text
log: 1324 cases, 47.3 a day
simulated: 1384 cases, 49.5 a day

measure                   distance   noise  unit
order                      0.00448  0.0146  0 to 1
arrival_gaps                  1.45    2.55  min
arrivals_by_hour             0.732    1.19  cases an hour
cycle_time                    4.51    8.97  min
resource_use clerks          0.127   0.187  busy units
resource_use technicians     0.475   0.702  busy units
```

Each `distance` says how far the run is from the log in that measure, and 0 is equal. The `noise` is how far the first half of the log is from the second half. Every distance here is below its noise, so the model is as close to the log as the log is to itself. A distance well above its noise names the part of the model to look at. An `order` above its noise means missing steps or wrong shares of the branches, and a `cycle_time` above it means wrong times, pools or hours.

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
    # test it. Three devices in ten are not worth a repair, and one repair in eight fails
    # its test and is done again. The events go to repair_log/ as JSON Lines. Run it with:
    # desflow run repair_desk.yaml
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
      devices: {dist: exponential, mean: 30 min, spawn: receive}

    tasks:
      receive:
        service: receive
        resource: clerks
        payload: {activity: Receive, resource: clerks}
        next: inspect
      inspect:
        service: inspect
        resource: technicians
        payload: {activity: Inspect, resource: technicians}
        next:
          weights: {repair: 7, hand_back: 3}
      repair:
        service: repair
        resource: technicians
        payload: {activity: Repair, resource: technicians}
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
