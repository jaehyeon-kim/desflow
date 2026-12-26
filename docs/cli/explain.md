# desflow explain

Works out how busy each resource will be, without a run. Use it to find the bottleneck before you wait for a long simulation. The commands below use the shop of `desflow examples get experiment --api yaml`: two packers, an order every 2.5 seconds on average, and 4 seconds of packing on average.

```bash
desflow explain experiment/yaml/experiment_shop.yaml
```

![desflow explain on the experiment's shop: the graph of orders, pack and packers, the resources table with utilisation 0.8, the table of 1 to 4 packers and the hints](../assets/charts/explain.gif)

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

The packers are busy 80% of the time. The columns have the usual symbols of queueing:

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

```bash
desflow explain queues_and_capacity.yaml --target 1.2
```

<!-- records: queues-overload -->
```text
Hints for utilisation 1.2:
  packers with 2 units: utilisation 1.35, at least 1.2, for deliberate overload
  packers with 1 unit: utilisation 1.2 at a request every 1.25 seconds (48 a minute, 0.8 a second)
```

## Compare with Real Runs

`--verify` runs the model and compares the measured figures with the calculated ones:

```bash
# Ten one-hour runs compared with the analysis, and hints for utilisation 0.9
desflow explain experiment/yaml/experiment_shop.yaml --verify --replications 10 --seed 42 --until 1h --target 0.9
```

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

`explain` has no `--var`. It reads a variable such as `${PACKERS}` from the environment: `PACKERS=3 desflow explain queues_and_capacity.yaml`.

## Use It in a Script

`--json` prints the same as one JSON object. Its shape can change in 1.x, and its `schema_version` changes with it:

```bash
desflow explain experiment/yaml/experiment_shop.yaml --json > explain.json
```

[Find Bottlenecks with Explain](../user-guide/results/how-explain-works.md) says which models the formulas cover, and why a value can be missing.

## Help

<!-- help: desflow explain -->
