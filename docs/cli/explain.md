# desflow explain

Works out how busy each resource will be, without a run. Use it to find the bottleneck before you wait for a long simulation. The examples use the [shop in three forms](index.md#shop-of-these-pages): two packers, an order every 2.5 seconds on average, and 4 seconds of packing on average.

=== "YAML"

    ```bash
    desflow explain experiment/yaml/experiment_shop.yaml
    ```

=== "Builder"

    ```bash
    desflow explain shop.py
    ```

    It reads what the builder declares, so start your tasks with `spawn=` on the arrival, as `shop.py` does. It cannot read an arrival loop written by hand, and gives no figures for its tasks.

=== "Low-level"

    `desflow explain` does not read a low-level script, because nothing in it declares which task follows which. Calculate the utilisation yourself: 0.4 orders a second, times 4 seconds, divided by 2 packers, is 0.8. [`replicate`](run.md#repeat-a-run) then measures it.

<!-- records: cli-explain -->
```text
Shop
`-- orders (arrival, rate 0.4/s)
    `-- spawn -> pack (task, rate 0.4/s)
        +-- uses packers (resource)
        `-- next (share 1) -> exit
Resources
+---------------------------------------------------+
| resource |   λ |    μ | c |   ρ | Wq | L | status |
|----------+-----+------+---+-----+----+---+--------|
| packers  | 0.4 | 0.25 | 2 | 0.8 |  - | - | OK     |
+---------------------------------------------------+
packers by units
+-----------------------+
| c |      ρ | status   |
|---+--------+----------|
| 1 |    1.6 | UNSTABLE |
| 2 |    0.8 | OK       |
| 3 | 0.5333 | OK       |
| 4 |    0.4 | OK       |
+-----------------------+
Bottleneck: packers
Not estimated:
  wait at packers: no closed formula for c > 1 with non-exponential times; run --verify to measure it
Hints for utilisation 0.85:
  packers with 2 units: utilisation 0.8, at most 0.85
  packers with 2 units: utilisation 0.85 at a request every 2.35 seconds (25.5 a minute, 0.425 a second)
```

The blueprint and the builder file give the same output. The packers are busy 80% of the time. The columns have the usual symbols of queueing:

| Column | Meaning | Here |
|---|---|---|
| λ (lambda) | orders that arrive each second | 0.4 |
| μ (mu) | orders that one packer can pack each second | 0.25 |
| c | number of packers | 2 |
| ρ (rho) | [utilisation](../learn/concepts/queueing-basics.md#utilisation): the share of the time they are busy | 0.8 |
| Wq | mean wait in the queue | `-`, because no formula applies |
| L | mean number of orders in the shop | `-` |

The status is `OK` below 0.85, `CONGESTED` from 0.85, and `UNSTABLE` from 1, where the queue grows without end. The table by units shows that one packer would not be enough.

## Aim for Another Load

The first hint is the smallest number of packers that keeps the utilisation at or below 0.85. The second keeps the packers you have, and says how often orders, which it calls requests, may come. `--target` aims for another utilisation, also above 1 when you want an overload on purpose. This uses the shop of [Queues and Capacity](../learn/first-model/queues-and-capacity.md):

=== "YAML"

    ```bash
    desflow explain queues_and_capacity.yaml --target 1.2
    ```

=== "Builder"

    ```bash
    desflow explain queues_and_capacity.py --target 1.2
    ```

=== "Low-level"

    Work it out by hand: 1.8 orders a second × 1.5 seconds = 2.7 packers' worth of work. With two packers that is a utilisation of 1.35.

<!-- records: queues-overload -->
```text
Hints for utilisation 1.2:
  packers with 2 units: utilisation 1.35, at least 1.2, for deliberate overload
  packers with 1 unit: utilisation 1.2 at a request every 1.25 seconds (48 a minute, 0.8 a second)
```

## Compare with Real Runs

`--verify` runs the model and compares the measured figures with the calculated ones:

=== "YAML"

    ```bash
    # Ten one-hour runs compared with the analysis, and hints for utilisation 0.9
    desflow explain experiment/yaml/experiment_shop.yaml --verify --replications 10 --seed 42 --until 1h --target 0.9
    ```

=== "Builder"

    ```bash
    # Ten one-hour runs compared with the analysis, and hints for utilisation 0.9
    desflow explain shop.py --verify --replications 10 --seed 42 --until 1h --target 0.9
    ```

=== "Low-level"

    Compare what [`replicate`](run.md#repeat-a-run) measured with your own calculation: 80.17% of the time, plus or minus 1.89, agrees with 80%.

<!-- records: cli-verify -->
```text
Shop
`-- orders (arrival, rate 0.4/s)
    `-- spawn -> pack (task, rate 0.4/s)
        +-- uses packers (resource)
        `-- next (share 1) -> exit
Resources
+---------------------------------------------------+
| resource |   λ |    μ | c |   ρ | Wq | L | status |
|----------+-----+------+---+-----+----+---+--------|
| packers  | 0.4 | 0.25 | 2 | 0.8 |  - | - | OK     |
+---------------------------------------------------+
packers by units
+-----------------------+
| c |      ρ | status   |
|---+--------+----------|
| 1 |    1.6 | UNSTABLE |
| 2 |    0.8 | OK       |
| 3 | 0.5333 | OK       |
| 4 |    0.4 | OK       |
+-----------------------+
Bottleneck: packers
Not estimated:
  wait at packers: no closed formula for c > 1 with non-exponential times
Hints for utilisation 0.9:
  packers with 2 units: utilisation 0.8, at most 0.9
  packers with 2 units: utilisation 0.9 at a request every 2.22 seconds (27 a minute, 0.45 a second)
Verify: 10 runs to 3600 s, seed 42
+------------------------------------------------------------------------+
| node    | measure      | analysis | measured |        ± | result       |
|---------+--------------+----------+----------+----------+--------------|
| packers | utilization  |      0.8 |   0.8017 |  0.01893 | agrees       |
| packers | queue_length |        - |    1.753 |   0.2404 | not compared |
| pack    | wait         |        - |    4.354 |   0.5143 | not compared |
| orders  | throughput   |      0.4 |   0.3992 | 0.009612 | agrees       |
+------------------------------------------------------------------------+
Not compared:
  packers queue_length: no closed formula for c > 1 with non-exponential times
  pack wait: no closed formula for c > 1 with non-exponential times
--verify checks the implementation against the queueing analysis where it applies; it does not show that the model is close enough to the real system
```

The utilisation and the throughput agree, so the model does what the formulas say. The wait has no formula here, so the runs only measure it: 4.354 seconds.

A row can read `differs` although the model is right. The formulas describe a shop that has run for a long time, and a short run begins with an empty one. So try a longer `--until` before you look for a mistake. [Check Against Theory](../how-to/analysis/check-against-theory.md) goes through such a comparison.

## Set a Variable of the File

`explain` has no `--var`. It reads a variable such as `${PACKERS}` of a blueprint from the environment: `PACKERS=3 desflow explain queues_and_capacity.yaml`. A builder file can read the same variable with `os.environ`.

## Use It in a Script

`--json` prints the same as one JSON object. Its shape can change in 1.x, and its `schema_version` changes with it:

=== "YAML"

    ```bash
    desflow explain experiment/yaml/experiment_shop.yaml --json > explain.json
    ```

=== "Builder"

    ```bash
    desflow explain shop.py --json > explain.json
    ```

=== "Low-level"

    `desflow explain` does not read a low-level script.

[How Explain Works](../user-guide/results/how-explain-works.md) says which models the formulas cover, and why a value can be missing.

## Help

<!-- help: desflow explain -->
