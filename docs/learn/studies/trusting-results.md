# Trusting Results

[Measuring a Run](../first-model/measuring-a-run.md) read five numbers from one run of the busy hour. The run started with an empty shop: no orders waiting and every packer free. A real shop at that hour is never empty. The first orders of the run find free packers, so they wait less than orders in the real shop would. This page asks: **is one run enough?**

- **Decision:** how much of the start to leave out, and how many runs give an answer precise enough to act on.
- **Measures:** the mean wait and the packers' [utilisation](../concepts/queueing-basics.md#utilisation), and how much each varies from run to run.
- **Runs:** the busy hour with 3 packers, run once with the seed 42, then 40 times with seeds spawned from 42, then 5 times after each of three warm-ups.
- **Assumptions:** those of Measuring a Run: orders at random at 1.8 a second, and the 40 packing times measured at the bench.

## What You Will Learn

This page shows how to:

- leave a warm-up out of a run's statistics;
- run replications with spawned seeds and read the mean with its interval;
- choose a warm-up and a number of replications.

## What You Add

This page adds a `warmup` to the run, then [replications](../concepts/output-analysis.md#replications): the same run repeated with other seeds. The model simulates the same busy hour as Measuring a Run.

---

## Plot the Start

Some runs have a natural start and end, such as a shop that opens empty at 9:00 and closes at 17:00. These are **[terminating](../concepts/output-analysis.md#terminating-or-steady-state)** runs, and the empty start is part of what they measure. Other runs stand for a system that keeps going, such as the shop in the middle of its busy hour. These are **steady-state** runs, and their empty start is a distortion called **[initialisation bias](../concepts/output-analysis.md#one-run-starts-empty)**. The busy hour is a steady-state run.

To see how long the distortion lasts, plot an output over time and look for where it stops trending. Save the files from [Full Files](#full-files) in one folder and run the commands there. Publish the statistics every 10 seconds: `wait_mean` is then the mean wait of every order so far, and `queue_length` is the queue at that moment.

=== "YAML"

    ```yaml title="docs/snippets/yaml/trusting_results.yaml:plot"
    # Every 10 seconds, wait_mean is the mean wait so far: plot it against sim_ts
    stats: {level: typical, interval: 10}

    egress:
      - {type: Console}
    ```

    `WARMUP=0` keeps the first minutes, and `--until` stops the run at 15 minutes. `head -4` keeps the first four lines, the queue and the mean wait at 10 and 20 seconds:

    ```bash
    WARMUP=0 desflow run trusting_results.yaml --until "15 min" --stdout | grep -E 'packers\.queue_length"|pack_order\.wait_mean"' | head -4
    ```

    ```text
    {"stream_type":"telemetry","sim_ts":10.0,"timestamp":"...","path_id":"Shop.stats.resources.packers.queue_length","value":0}
    {"stream_type":"telemetry","sim_ts":10.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.wait_mean","value":0.058519544055964254}
    {"stream_type":"telemetry","sim_ts":20.0,"timestamp":"...","path_id":"Shop.stats.resources.packers.queue_length","value":0}
    {"stream_type":"telemetry","sim_ts":20.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.wait_mean","value":0.03277094467133998}
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/trusting_results.py:plot"
    # Every 10 seconds, wait_mean is the mean wait so far: plot it against sim_ts
    .with_stats("typical", interval=10)
    .add_egress(ConsoleEgress())
    ```

    The script runs the first 15 minutes without a warm-up when it is given the argument `start`. `head -4` keeps the first four lines, the queue and the mean wait at 10 and 20 seconds:

    ```bash
    python trusting_results.py start 2>&1 | grep -E "packers\.queue_length'|pack_order\.wait_mean'" | head -4
    ```

    ```text
    [TEL] {'sim_ts': 10.0, 'timestamp': '...', 'path_id': 'Shop.stats.resources.packers.queue_length', 'value': 0}
    [TEL] {'sim_ts': 10.0, 'timestamp': '...', 'path_id': 'Shop.stats.tasks.pack_order.wait_mean', 'value': 0.058519544055964254}
    [TEL] {'sim_ts': 20.0, 'timestamp': '...', 'path_id': 'Shop.stats.resources.packers.queue_length', 'value': 0}
    [TEL] {'sim_ts': 20.0, 'timestamp': '...', 'path_id': 'Shop.stats.tasks.pack_order.wait_mean', 'value': 0.03277094467133998}
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/trusting_results_low_level.py:plot"
    # Every 10 seconds, wait_mean is the mean wait so far: plot it against sim_ts
    env.setup_stats("Shop", "typical", interval=10)
    # The warm-up is set with the sinks: no sink receives a record stamped before it
    # ends, and the statistics start again from zero when it ends
    env.setup_egress([ConsoleEgress()], warmup=warmup)
    ```

    The script runs the first 15 minutes without a warm-up when it is given the argument `start`. `head -4` keeps the first four lines, the queue and the mean wait at 10 and 20 seconds:

    ```bash
    python trusting_results_low_level.py start 2>&1 | grep -E "packers\.queue_length'|pack_order\.wait_mean'" | head -4
    ```

    ```text
    [TEL] {'sim_ts': 10.0, 'timestamp': '...', 'path_id': 'Shop.stats.resources.packers.queue_length', 'value': 0}
    [TEL] {'sim_ts': 10.0, 'timestamp': '...', 'path_id': 'Shop.stats.tasks.pack_order.wait_mean', 'value': 0.058519544055964254}
    [TEL] {'sim_ts': 20.0, 'timestamp': '...', 'path_id': 'Shop.stats.resources.packers.queue_length', 'value': 0}
    [TEL] {'sim_ts': 20.0, 'timestamp': '...', 'path_id': 'Shop.stats.tasks.pack_order.wait_mean', 'value': 0.03277094467133998}
    ```

Without `head -4`, each tab prints the two values every 10 seconds of the first 15 minutes, 90 lines for each path. Plot the `value` of the two paths against `sim_ts`. Some of the values:

| `sim_ts` (s) | Queue | Mean wait so far (s) |
|---|---|---|
| 10 | 0 | 0.06 |
| 30 | 0 | 0.21 |
| 60 | 2 | 0.65 |
| 90 | 1 | 0.60 |
| 120 | 0 | 0.59 |
| 300 | 0 | 1.31 |
| 600 | 10 | 2.60 |
| 900 | 0 | 2.35 |

The plot of all 90 readings:

![Over the first 15 minutes of the busy hour, the queue read every 10 seconds is 0 for the first 40 seconds and then moves between 0 and 17. The mean wait so far climbs from 0.06 seconds to 0.65 seconds in the first minute and stays near 0.6 seconds until two minutes. It then climbs in steps to about 2.5 seconds at eight minutes and moves up and down between 2.35 and 2.71 seconds after that. A dashed line marks the end of a 2-minute warm-up](../../assets/charts/trusting-warmup.png)

The queue is empty for the first 40 seconds and then moves between 0 and 17 orders. The mean wait so far climbs for about a minute, because the first orders found free packers, and stays near 0.6 seconds until two minutes. After that it climbs in steps, each after a burst of orders, to about 2.5 seconds at eight minutes, and then moves up and down with no trend. The plot shows one seed only, and another seed could climb for longer. So the plot alone cannot settle the [warm-up](../concepts/output-analysis.md#one-run-starts-empty). It suggests three candidates:

- 1 minute, when the first orders have queued and the first climb of the mean wait has ended;
- 2 minutes, twice that, to cover the first climb with a margin;
- 4 minutes, twice that again, to see whether a longer warm-up still moves the mean.

The next section sets 2 minutes. [Compare Warm-ups](#compare-warm-ups), after the replications, checks the three candidates with five seeds.

---

## Leave Out the Start

A `warmup` time leaves the start out of everything the run reports:

=== "YAML"

    ```yaml title="docs/snippets/yaml/trusting_results.yaml:warmup"
    # Records and statistics start after the first 2 minutes; 0 keeps everything
    warmup: ${WARMUP:-2 min}
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/trusting_results.py:warmup"
    # Records and statistics start after the first 2 minutes; None keeps everything
    SimulationContext(sim_id="Shop", factor=0, random_seed=42, warmup=warmup)
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/trusting_results_low_level.py:warmup"
    # Records and statistics start after the first 2 minutes; None keeps everything
    WARMUP = 120.0  # seconds, passed to setup_egress in run below
    ```

    In the low-level API the warm-up is an argument of `env.setup_egress`, as the `plot` step above shows, because the sinks are what leave the records out.

A run has one warm-up, in simulation time. Every sink leaves out the records and telemetry stamped before the warm-up ends. The built-in statistics start again from zero when it ends, so they describe only the rest of the run. An order that queued before the warm-up ended and started after it counts with its whole wait. The warm-up differs from `go_live_at`, a setting of `simulation` that names the time when records stop counting as history and count as live, so that one sink can take the earlier records and another the later ones. `go_live_at` drops nothing. [Time and Pacing](../../user-guide/time-and-pacing/index.md) compares the two.

Run the hour without and with the warm-up. Each tab prints the mean wait without it, then with it:

=== "YAML"

    `WARMUP=0` runs the blueprint without the warm-up.

    ```bash
    # The mean wait without the warm-up, then with it
    WARMUP=0 desflow run trusting_results.yaml --stdout | grep -E 'pack_order\.wait_mean"' | tail -1
    desflow run trusting_results.yaml --stdout | grep -E 'pack_order\.wait_mean"' | tail -1
    ```

    <!-- records: trusting-yaml -->
    ```text
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.wait_mean","value":2.0065204395584315}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.wait_mean","value":2.050372976906103}
    ```

=== "Builder"

    ```bash
    python trusting_results.py 2>/dev/null | grep -E '^(without|with a)'
    ```

    <!-- records: trusting-table -->
    ```text
    without a warm-up: mean wait 2.007 s
    with a 2 min warm-up: mean wait 2.050 s
    ```

=== "Low-level"

    ```bash
    python trusting_results_low_level.py 2>/dev/null | grep -E '^(without|with a)'
    ```

    <!-- records: trusting-table -->
    ```text
    without a warm-up: mean wait 2.007 s
    with a 2 min warm-up: mean wait 2.050 s
    ```

---

## Run It With Other Seeds

The run in [Leave Out the Start](#leave-out-the-start) used one seed, 42. Another seed draws other arrival gaps and packing times, and gives another mean wait. One run cannot show how far apart those answers are. Within one run, an order's wait depends on the orders queued ahead of it, so the waits are not independent samples. **Replications** show it: the same run repeated with other seeds, each giving one independent value of every statistic.

Run the busy hour 40 times. The 40 seeds are spawned from the seed 42, so every run of the command uses the same 40 seeds. Each replication leaves out the same 2-minute warm-up:

=== "YAML"

    ```bash
    # 5, 10, 20 and 40 runs: the mean wait and the packers' utilisation, each with its interval
    for n in 5 10 20 40; do
      desflow run trusting_results.yaml --replications $n --measure tasks.pack_order.wait_mean --measure resources.packers.utilization_avg 2>/dev/null | grep -E '^(tasks|resources)'
    done
    ```

    ```text
    tasks.pack_order.wait_mean            5         2.006              0.4289
    resources.packers.utilization_avg     5          89.6               1.779
    tasks.pack_order.wait_mean           10         2.147              0.3011
    resources.packers.utilization_avg    10            90              1.084
    tasks.pack_order.wait_mean           20         2.151              0.1518
    resources.packers.utilization_avg    20         89.99              0.6034
    tasks.pack_order.wait_mean           40           2.1              0.1004
    resources.packers.utilization_avg    40         89.82              0.3858
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/trusting_results.py:replicate"
    MEASURES = ["tasks.pack_order.wait_mean", "resources.packers.utilization_avg"]


    def replications(n=40):
        """Runs the busy hour n times, each after the warm-up, with seeds spawned from 42."""
        return replicate(shop, n, seed=42, until="1 h", measures=MEASURES)
    ```

    ```bash
    python trusting_results.py 2>/dev/null | grep ' runs: '
    ```

    ```text
    tasks.pack_order.wait_mean, 5 runs: 2.01 ± 0.43 (21.4%)
    tasks.pack_order.wait_mean, 10 runs: 2.15 ± 0.30 (14.0%)
    tasks.pack_order.wait_mean, 20 runs: 2.15 ± 0.15 (7.1%)
    tasks.pack_order.wait_mean, 40 runs: 2.10 ± 0.10 (4.8%)
    resources.packers.utilization_avg, 5 runs: 89.60 ± 1.78 (2.0%)
    resources.packers.utilization_avg, 10 runs: 90.00 ± 1.08 (1.2%)
    resources.packers.utilization_avg, 20 runs: 89.99 ± 0.60 (0.7%)
    resources.packers.utilization_avg, 40 runs: 89.82 ± 0.39 (0.4%)
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/trusting_results_low_level.py:replicate"
    MEASURES = ["tasks.pack_order.wait_mean", "resources.packers.utilization_avg"]


    def model(env, sampler):
        """The busy hour in a given environment: replicate sets the statistics."""
        env.registry.register_sim_parameter(PARAMS)
        packers = DynamicResource(env, "Shop", "packers")
        env.process(order_generator(env, sampler, packers))


    def replications(n=40):
        """Runs the busy hour n times, each after the warm-up, with seeds spawned from 42."""
        shop = LowLevelModel(model, sim_id="Shop")
        return replicate(shop, n, seed=42, until=3600, warmup=WARMUP, measures=MEASURES)
    ```

    ```bash
    python trusting_results_low_level.py 2>/dev/null | grep ' runs: '
    ```

    It prints the same eight lines as the Builder script.

    `LowLevelModel` names the function that builds the model in an environment it is given, and the warm-up is an argument of `replicate`, because a replication has no sinks.

Each replication runs unpaced with no sinks and reads the built-in statistics at its end. [Replications](../../user-guide/results/replications.md) describes every option.

The mean of the 40 values is the estimate. Its **[95% interval](../concepts/output-analysis.md#interval-and-half-width)** says how far off it may be: with 95% confidence, the true mean lies within the estimate plus or minus the **half-width**. The seeds are spawned in order, so the first 10 of the 40 replications are the 10 a run with `--replications 10` makes. Each tab prints the estimate after the first 5, 10 and 20 replications and after all 40, which the table gives with the half-width as a share of the mean:

| Replications | Mean wait (s) | Half-width (s) | Wait half-width share | Utilisation (%) | Half-width (%) | Utilisation half-width share |
|---|---|---|---|---|---|---|
| 5 | 2.01 | 0.43 | 21.4% | 89.60 | 1.78 | 2.0% |
| 10 | 2.15 | 0.30 | 14.0% | 90.00 | 1.08 | 1.2% |
| 20 | 2.15 | 0.15 | 7.1% | 89.99 | 0.60 | 0.7% |
| 40 | 2.10 | 0.10 | 4.8% | 89.82 | 0.39 | 0.4% |

The mean waits of the 40 replications range from 1.52 to 3.05 seconds. The [single run with the seed 42](../concepts/output-analysis.md#busy-hour-figures) measured 2.01 seconds, inside that range and close to the mean of the 40.

---

## Choose the Precision

How many replications are enough depends on the decision, not on a fixed number such as 30. Choose the precision each output needs. Here it is a half-width within 10% of the mean. [Utilisation](../concepts/queueing-basics.md#utilisation) meets it with 5 replications. Of the replication counts in the table of [Run It With Other Seeds](#run-it-with-other-seeds), the mean wait first meets it at 20, because waits vary far more from run to run than how busy the packers are. Each output therefore needs its own number of replications, and the study needs enough replications for the least precise output the decision uses.

The half-width shrinks in proportion to 1 ÷ √n, so a half-width k times smaller needs about k² times as many replications. 10 replications gave 14.0%, so 10% needs about 10 × (14.0 ÷ 10)² ≈ 20. That figure is a guide, not a promise: the half-width is itself an estimate, and 20 replications gave 7.1%. Add replications, then read the half-width again.

desflow can do this for you. `--precision 0.1` starts with 10 replications and adds more until the half-width is within 10% of the mean:

```bash
# As many runs as 10% precision needs
desflow run trusting_results.yaml --replications 10 --measure tasks.pack_order.wait_mean --precision 0.1
```

It stops at 20 replications, with the same 2.15 ± 0.15 seconds as the table. [Replications](../../user-guide/results/replications.md#stop-at-a-precision) describes the rule.

The precision also depends on the confidence level, which is 95% unless you choose another. `--level 0.9` gives 90% intervals from the same 40 runs (`level=0.9` in `replicate`, for a builder or a low-level model):

```bash
# 40 runs with a 90% interval
desflow run trusting_results.yaml --replications 40 --measure tasks.pack_order.wait_mean --level 0.9
```

<!-- records: trusting-level -->
```text
measure                        n          mean    half-width (90%)
tasks.pack_order.wait_mean    40           2.1             0.08363
```

The run also prints its seeds and how to repeat one replication. The half-width falls from 0.10 to 0.084 seconds, 4.0% of the mean, with no extra run. A 90% interval misses the true mean more often, 1 study in 10 instead of 1 in 20, so choose the level with the precision, before the runs.

---

## Compare Warm-ups

One seed gives one path through the hour. Run five replications after each candidate warm-up, with the same five seeds spawned from 42, and compare the mean waits. Five replications are few, and the mean wait needs 20 for 10% precision. The comparison does not need a precise mean: it asks only whether a longer warm-up moves the mean by a visible amount. Each candidate runs the same five seeds, so a difference between candidates comes from the warm-up and not from the seeds:

=== "YAML"

    ```bash
    # 5 runs with each candidate warm-up
    for w in "1 min" "2 min" "4 min"; do
      WARMUP="$w" desflow run trusting_results.yaml --replications 5 --measure tasks.pack_order.wait_mean 2>/dev/null | grep '^tasks'
    done
    ```

    ```text
    tasks.pack_order.wait_mean     5          2.01              0.4146
    tasks.pack_order.wait_mean     5         2.006              0.4289
    tasks.pack_order.wait_mean     5         2.005              0.4918
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/trusting_results.py:warmups"
    def warmups(n=5) -> dict:
        """The mean wait of n runs after each candidate warm-up, with seeds spawned from 42."""
        wait = ["tasks.pack_order.wait_mean"]
        return {
            warmup: replicate(shop, n, seed=42, until="1 h", warmup=warmup, measures=wait)
            for warmup in ("1 min", "2 min", "4 min")
        }
    ```

    ```bash
    python trusting_results.py 2>/dev/null | grep '^warm-up'
    ```

    ```text
    warm-up 1 min: mean wait 2.010 ± 0.41 s
    warm-up 2 min: mean wait 2.006 ± 0.43 s
    warm-up 4 min: mean wait 2.005 ± 0.49 s
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/trusting_results_low_level.py:warmups"
    def warmups(n=5) -> dict:
        """The mean wait of n runs after each candidate warm-up, with seeds spawned from 42."""
        shop = LowLevelModel(model, sim_id="Shop")
        wait = ["tasks.pack_order.wait_mean"]
        return {
            warmup: replicate(shop, n, seed=42, until=3600, warmup=warmup, measures=wait)
            for warmup in (60, WARMUP, 240)
        }
    ```

    ```bash
    python trusting_results_low_level.py 2>/dev/null | grep '^warm-up'
    ```

    ```text
    warm-up 60 s: mean wait 2.010 ± 0.41 s
    warm-up 120 s: mean wait 2.006 ± 0.43 s
    warm-up 240 s: mean wait 2.005 ± 0.49 s
    ```

    `model` is the function from [Run It With Other Seeds](#run-it-with-other-seeds) above.

The mean wait over the five replications, in seconds, with its 95% half-width:

| Warm-up | Mean wait (s) |
|---|---|
| 1 minute | 2.010 ± 0.41 |
| 2 minutes | 2.006 ± 0.43 |
| 4 minutes | 2.005 ± 0.49 |

[Output Analysis](../concepts/output-analysis.md#one-run-starts-empty) keeps the shortest candidate that passes this comparison and covers the first climb in the plot with a margin. After 1 minute, the longer warm-ups move the mean by 0.004 and 0.005 seconds, under 0.3% of the mean wait, so no candidate shows a visible change in the mean. The first climb in the plot ends at about a minute, which 1 minute only just covers, so the warm-up is **2 minutes**, which covers the climb with a minute to spare. The plotted wait goes on rising in steps after 2 minutes, to about 2.5 seconds at 8 minutes. A 4-minute warm-up, which leaves out half of that rise, moves the mean by only 0.001 seconds from the 2-minute one, so the rise changes the estimate little. This comparison does not show whether the rise is part of the start-up or ordinary variation, because both warm-ups keep the part after 4 minutes.

---

## What You Get and Why

Is one run enough? No, because one run's answer depends on its seed. The 40 replications range from 1.52 to 3.05 seconds, so a run with another seed could have given a very different answer, even though the run with the seed 42 measured 2.01 seconds, close to their mean. Over 40 replications the mean wait is **2.10 ± 0.10 seconds** with 95% confidence, within the chosen 10% precision, and the packers are busy **89.82 ± 0.39%** of the time.

The empty start is not the problem. The warm-up is **2 minutes**: 1 minute passes the comparison over five seeds but only just covers the climb in the plot, and 2 minutes covers it with a margin. In the run with the seed 42, a 2-minute warm-up changes the mean wait only from 2.007 to 2.050 seconds. The shop fills within a minute or two, and those minutes are a small part of one hour. A shorter run, or a start further from the usual state, such as a shop that opens with a backlog of orders, needs the warm-up much more.

Initialisation bias ([Output Analysis](../concepts/output-analysis.md#one-run-starts-empty) explains it) fades once the state of the shop no longer depends on how the run started. Here the queue, empty for the first orders, reaches its usual range within about two minutes. The warmed-up numbers still pass the [Little's law](../concepts/queueing-basics.md#littles-law) check from Measuring a Run. In the 3,480 seconds after the warm-up, 6,294 orders were packed, 1.81 a second. 1.81 orders a second × 2.050 seconds of mean wait = 3.71 orders waiting on average, which matches the `queue_length_avg` of 3.71 that the same statistics report. Each tab prints the two counts:

=== "YAML"

    ```bash
    desflow run trusting_results.yaml --stdout | grep -E 'pack_order\.finished"|queue_length_avg"' | tail -2
    ```

    ```text
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.resources.packers.queue_length_avg","value":3.7095253628163287}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.finished","value":6294}
    ```

=== "Builder"

    ```bash
    python trusting_results.py 2>/dev/null | grep '^after'
    ```

    ```text
    after the warm-up: 6294 orders packed, queue_length_avg 3.71
    ```

=== "Low-level"

    ```bash
    python trusting_results_low_level.py 2>/dev/null | grep '^after'
    ```

    ```text
    after the warm-up: 6294 orders packed, queue_length_avg 3.71
    ```

[Statistics](../../user-guide/results/statistics.md) describes how the reset works.

Replications ([Output Analysis](../concepts/output-analysis.md#replications) explains them) are independent of each other, because each has its own seed. So the spread of their values measures how much the answer depends on chance. With few replications the spread itself is uncertain. The [Student t quantile](../concepts/output-analysis.md#interval-and-half-width) allows for it: the half-width is the standard error times 2.776 for 5 replications, and times 2.023 for 40.

## Key Takeaways

- One run's answer depends on its seed. Replications measure how much.
- Report the mean of the replications with its 95% interval, not the value of one run.
- A warm-up removes the start of a run, which begins empty. Choose the shortest warm-up that gives the same answer as longer ones.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/yaml/trusting_results.yaml"
        # The Trusting Results tutorial: the busy hour, measured after a warm-up.
        # Run it with: desflow run trusting_results.yaml
        # Without the warm-up: WARMUP=0 desflow run trusting_results.yaml
        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          # Records and statistics start after the first 2 minutes; 0 keeps everything
          warmup: ${WARMUP:-2 min}

        resources:
          packers: {current_cap: 3, max_cap: 10}

        arrivals:
          orders: {dist: exponential, rate: 1.8, spawn: pack_order}

        services:
          # The 40 packing times measured at the bench, in seconds
          packing:
            dist: empirical
            values: [1.5, 2.5, 2.4, 1.2, 1.3, 1.2, 1.8, 1.4, 2.0, 0.7, 2.7, 1.4, 1.9, 1.4, 1.3,
                     1.8, 2.0, 1.4, 1.4, 1.9, 1.1, 0.8, 1.7, 1.1, 0.7, 1.1, 1.2, 0.9, 0.8, 1.5,
                     2.1, 1.3, 1.1, 1.7, 1.9, 1.3, 1.8, 2.2, 1.4, 1.1]

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload: {event_type: order_packed}

        # Every 10 seconds, wait_mean is the mean wait so far: plot it against sim_ts
        stats: {level: typical, interval: 10}

        egress:
          - {type: Console}

        run: {until: 1 h}
        ```

    === "Builder"

        ```python title="docs/snippets/tutorials/trusting_results.py"
        """The Trusting Results tutorial: the busy hour, measured after a warm-up, builder.

        Three packers pack orders that arrive at 1.8 a second on average, with the packing
        times measured at the bench. Every record is printed to the terminal. At the end the
        script prints the mean wait without and with the warm-up, the mean wait of 5 runs
        after each of three candidate warm-ups, then the mean and half-width of two outputs
        over 5, 10, 20 and 40 replications. To see only those lines, run:
        python trusting_results.py 2>/dev/null
        With the argument start, it runs the first 15 minutes without a warm-up, to plot:
        python trusting_results.py start 2>&1
        """

        import logging
        import sys

        from desflow import ConsoleEgress, SimulationContext, replicate
        from desflow.analysis import interval

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )

        # The 40 packing times measured at the bench, in seconds
        MEASURED = [
            1.5, 2.5, 2.4, 1.2, 1.3, 1.2, 1.8, 1.4, 2.0, 0.7,
            2.7, 1.4, 1.9, 1.4, 1.3, 1.8, 2.0, 1.4, 1.4, 1.9,
            1.1, 0.8, 1.7, 1.1, 0.7, 1.1, 1.2, 0.9, 0.8, 1.5,
            2.1, 1.3, 1.1, 1.7, 1.9, 1.3, 1.8, 2.2, 1.4, 1.1,
        ]  # fmt: skip


        def shop(warmup="2 min") -> SimulationContext:
            """The busy hour; records and statistics start after `warmup`."""
            app = (
                # Records and statistics start after the first 2 minutes; None keeps everything
                SimulationContext(sim_id="Shop", factor=0, random_seed=42, warmup=warmup)
                .add_resource("packers", current_cap=3, max_cap=10)
                .add_arrival("orders", dist="exponential", rate=1.8)
                .add_service("packing", dist="empirical", values=MEASURED)
                # Every 10 seconds, wait_mean is the mean wait so far: plot it against sim_ts
                .with_stats("typical", interval=10)
                .add_egress(ConsoleEgress())
            )

            @app.task(service_id="packing", resource_id="packers")
            def pack_order(task_id: int):
                return {"event_type": "order_packed"}

            @app.arrival_loop("orders")
            def order_generator(context: SimulationContext):
                task_id = 0
                while True:
                    order = yield context.wait_for_arrival("orders")
                    context.spawn(pack_order(task_id, entity=order))
                    task_id += 1

            return app


        def busy_hour(warmup) -> dict:
            """Runs the busy hour and returns the statistics it measured."""
            app = shop(warmup)
            app.run(until="1 h")
            return app.env.stats.readings()


        def mean_wait(warmup) -> float:
            """Runs the busy hour and returns the mean wait it measured."""
            return busy_hour(warmup)["Shop.stats.tasks.pack_order.wait_mean"]


        MEASURES = ["tasks.pack_order.wait_mean", "resources.packers.utilization_avg"]


        def replications(n=40):
            """Runs the busy hour n times, each after the warm-up, with seeds spawned from 42."""
            return replicate(shop, n, seed=42, until="1 h", measures=MEASURES)


        def warmups(n=5) -> dict:
            """The mean wait of n runs after each candidate warm-up, with seeds spawned from 42."""
            wait = ["tasks.pack_order.wait_mean"]
            return {
                warmup: replicate(shop, n, seed=42, until="1 h", warmup=warmup, measures=wait)
                for warmup in ("1 min", "2 min", "4 min")
            }


        def precision(result) -> dict:
            """Each output's mean and half-width over the first 5, 10, 20 and 40 replications."""
            return {
                (measure, n): interval(result.values[measure][:n])
                for measure in MEASURES
                for n in (5, 10, 20, 40)
            }


        WAIT = "Shop.stats.tasks.pack_order.wait_mean"
        PACKED = "Shop.stats.tasks.pack_order.finished"
        QUEUE = "Shop.stats.resources.packers.queue_length_avg"


        def report() -> None:
            """Prints the mean waits, the Little's law figures and the precision."""
            print(f"without a warm-up: mean wait {mean_wait(None):.3f} s")
            warmed = busy_hour("2 min")
            print(f"with a 2 min warm-up: mean wait {warmed[WAIT]:.3f} s")
            print(
                f"after the warm-up: {warmed[PACKED]} orders packed, "
                f"queue_length_avg {warmed[QUEUE]:.2f}"
            )
            for warmup, result in warmups().items():
                row = result.summary[0]
                print(
                    f"warm-up {warmup}: mean wait {row['mean']:.3f} ± {row['half_width']:.2f} s"
                )
            for (measure, n), result in precision(replications()).items():
                share = result.half_width / result.mean
                print(
                    f"{measure}, {n} runs: {result.mean:.2f} ± {result.half_width:.2f} ({share:.1%})"
                )


        if __name__ == "__main__":
            if sys.argv[1:] == ["start"]:
                # The statistics every 10 seconds of the first 15 minutes, without a warm-up
                shop(None).run(until="15 min")
            else:
                report()
        ```

    === "Low-level"

        ```python title="docs/snippets/tutorials/trusting_results_low_level.py"
        """The Trusting Results tutorial: the busy hour, measured after a warm-up, low-level.

        Three packers pack orders that arrive at 1.8 a second on average, with the packing
        times measured at the bench. Every record is printed to the terminal. At the end the
        script prints the mean wait without and with the warm-up, the mean wait of 5 runs
        after each of three candidate warm-ups, then the mean and half-width of two outputs
        over 5, 10, 20 and 40 replications. To see only those lines, run:
        python trusting_results_low_level.py 2>/dev/null
        With the argument start, it runs the first 15 minutes without a warm-up, to plot:
        python trusting_results_low_level.py start 2>&1
        """

        import logging
        import sys

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            LowLevelModel,
            Sampler,
            SimParameter,
            replicate,
        )
        from desflow.analysis import interval

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )

        # The 40 packing times measured at the bench, in seconds
        MEASURED = [
            1.5, 2.5, 2.4, 1.2, 1.3, 1.2, 1.8, 1.4, 2.0, 0.7,
            2.7, 1.4, 1.9, 1.4, 1.3, 1.8, 2.0, 1.4, 1.4, 1.9,
            1.1, 0.8, 1.7, 1.1, 0.7, 1.1, 1.2, 0.9, 0.8, 1.5,
            2.1, 1.3, 1.1, 1.7, 1.9, 1.3, 1.8, 2.2, 1.4, 1.1,
        ]  # fmt: skip

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=1.8)},
            service={"packing": DistributionConfig(dist="empirical", values=MEASURED)},
            resources={"packers": CapacityConfig(current_cap=3, max_cap=10)},
        )


        def pack_order(env, sampler, packers, key, task_id):
            """One order, which reports each step to the statistics."""
            path_id = "Shop.service.packing"

            def publish(value):
                env.publish_event(key, value, task="pack_order", instance=task_id)

            publish(
                {"path_id": path_id, "sim_id": "Shop", "service": "packing", "status": "queued"}
            )
            env.stats.flow_started("orders")  # the order enters the shop
            env.stats.task_queued("pack_order", task_id)
            with packers.request() as request:
                yield request
                publish(
                    {
                        "path_id": path_id,
                        "sim_id": "Shop",
                        "service": "packing",
                        "status": "started",
                    }
                )
                env.stats.task_started("pack_order", task_id)
                yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
                publish({"event_type": "order_packed"})
            env.stats.task_finished("pack_order", task_id)
            env.stats.flow_finished("orders")  # the order leaves the shop


        def order_generator(env, sampler, packers):
            arrival = env.registry.get_config("Shop.arrival.orders")
            task_id = 0
            while True:
                yield env.timeout(sampler.sample(arrival))
                env.process(pack_order(env, sampler, packers, f"orders-{task_id + 1}", task_id))
                task_id += 1


        # Records and statistics start after the first 2 minutes; None keeps everything
        WARMUP = 120.0  # seconds, passed to setup_egress in run below


        def run(warmup=WARMUP, until=3600, factor=0.0):
            env = DynamicRealtimeEnvironment(factor=factor)
            env.registry.register_sim_parameter(PARAMS)
            # Every 10 seconds, wait_mean is the mean wait so far: plot it against sim_ts
            env.setup_stats("Shop", "typical", interval=10)
            # The warm-up is set with the sinks: no sink receives a record stamped before it
            # ends, and the statistics start again from zero when it ends
            env.setup_egress([ConsoleEgress()], warmup=warmup)
            packers = DynamicResource(env, "Shop", "packers")
            env.process(order_generator(env, Sampler(seed=42), packers))
            try:
                env.run(until=until)
            finally:
                env.teardown()
            return env


        def mean_wait(warmup) -> float:
            """Runs the busy hour and returns the mean wait it measured."""
            return run(warmup).stats.readings()["Shop.stats.tasks.pack_order.wait_mean"]


        MEASURES = ["tasks.pack_order.wait_mean", "resources.packers.utilization_avg"]


        def model(env, sampler):
            """The busy hour in a given environment: replicate sets the statistics."""
            env.registry.register_sim_parameter(PARAMS)
            packers = DynamicResource(env, "Shop", "packers")
            env.process(order_generator(env, sampler, packers))


        def replications(n=40):
            """Runs the busy hour n times, each after the warm-up, with seeds spawned from 42."""
            shop = LowLevelModel(model, sim_id="Shop")
            return replicate(shop, n, seed=42, until=3600, warmup=WARMUP, measures=MEASURES)


        def warmups(n=5) -> dict:
            """The mean wait of n runs after each candidate warm-up, with seeds spawned from 42."""
            shop = LowLevelModel(model, sim_id="Shop")
            wait = ["tasks.pack_order.wait_mean"]
            return {
                warmup: replicate(shop, n, seed=42, until=3600, warmup=warmup, measures=wait)
                for warmup in (60, WARMUP, 240)
            }


        def precision(result) -> dict:
            """Each output's mean and half-width over the first 5, 10, 20 and 40 replications."""
            return {
                (measure, n): interval(result.values[measure][:n])
                for measure in MEASURES
                for n in (5, 10, 20, 40)
            }


        WAIT = "Shop.stats.tasks.pack_order.wait_mean"
        PACKED = "Shop.stats.tasks.pack_order.finished"
        QUEUE = "Shop.stats.resources.packers.queue_length_avg"


        def report() -> None:
            """Prints the mean waits, the Little's law figures and the precision."""
            print(f"without a warm-up: mean wait {mean_wait(None):.3f} s")
            warmed = run(WARMUP).stats.readings()
            print(f"with a 2 min warm-up: mean wait {warmed[WAIT]:.3f} s")
            print(
                f"after the warm-up: {warmed[PACKED]} orders packed, "
                f"queue_length_avg {warmed[QUEUE]:.2f}"
            )
            for warmup, result in warmups().items():
                row = result.summary[0]
                print(
                    f"warm-up {warmup:g} s: mean wait {row['mean']:.3f} ± {row['half_width']:.2f} s"
                )
            for (measure, n), result in precision(replications()).items():
                share = result.half_width / result.mean
                print(
                    f"{measure}, {n} runs: {result.mean:.2f} ± {result.half_width:.2f} ({share:.1%})"
                )


        if __name__ == "__main__":
            if sys.argv[1:] == ["start"]:
                # The statistics every 10 seconds of the first 15 minutes, without a warm-up
                run(None, until=900)
            else:
                report()
        ```
