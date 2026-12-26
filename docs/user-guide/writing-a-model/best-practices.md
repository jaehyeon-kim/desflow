# Best Practices

desflow stops a model that cannot run. It cannot know that you wrote `t / 3600` where you meant `t / 86400`. Only a person who reads the model can find that, so write it for that person. In a month, it is you.

---

## Write One Formula for Each Var

Nobody can check a long formula by looking at it. Give each step a name under [`vars`](../model-parts/values-and-records.md#draw-a-value-once-and-use-it-again), and say in a comment what it means and in which unit:

```yaml title="docs/snippets/yaml/readable_formulas.yaml"
# What the courier charges for a parcel, with one short formula for each var.
#
# A large, light parcel takes much room in the van, so the courier charges for its size.
# Lengths are in cm, weights in kg and the fee in dollars.
#
# Run it with: desflow run docs/snippets/yaml/readable_formulas.yaml

simulation: {sim_id: Shop, factor: 0, random_seed: 7}

egress:
  - {type: Console}

arrivals:
  parcels: {gap: 90 s, max_events: 3, spawn: price_parcel}

tasks:
  price_parcel:
    vars:
      # Measured at the packing bench
      length: {gen: uniform, low: 20, high: 60, decimals: 0}
      width: {gen: uniform, low: 15, high: 40, decimals: 0}
      height: {gen: uniform, low: 5, high: 30, decimals: 0}
      weight: {gen: uniform, low: 0.5, high: 6, decimals: 1}
      # The size as a weight: the courier counts 5,000 cubic cm as 1 kg
      size_weight: {gen: expr, expr: "length * width * height / 5000"}
      # The courier charges for the larger of the two weights
      charged: {gen: expr, expr: "max(weight, size_weight)"}
      # 1.20 for each kg, but at least 4 and at most 15
      fee: {gen: expr, expr: "clamp(1.2 * charged, 4, 15)"}
    payload:
      size_cm: {gen: expr, expr: "[length, width, height]"}
      weight_kg: {gen: var, name: weight}
      charged_kg: {gen: expr, expr: charged, decimals: 2}
      fee: {gen: expr, expr: fee, decimals: 2}
```

Now each line can be checked with a pocket calculator. The second parcel is 33 × 38 × 16 cm, which counts as 4.01 kg. That is more than its 3.2 kg, so the fee is 1.2 × 4.01 = 4.82:

<!-- records: readable-formulas -->
```text
[EVT] {'sim_ts': 90.0, 'timestamp': '...', 'key': 'parcels-1', 'task': 'price_parcel', 'instance': 0, 'value': {'size_cm': [49, 24, 5], 'weight_kg': 2.6, 'charged_kg': 2.6, 'fee': 4}}
[EVT] {'sim_ts': 180.0, 'timestamp': '...', 'key': 'parcels-2', 'task': 'price_parcel', 'instance': 1, 'value': {'size_cm': [33, 38, 16], 'weight_kg': 3.2, 'charged_kg': 4.01, 'fee': 4.82}}
[EVT] {'sim_ts': 270.0, 'timestamp': '...', 'key': 'parcels-3', 'task': 'price_parcel', 'instance': 2, 'value': {'size_cm': [50, 19, 22], 'weight_kg': 1.0, 'charged_kg': 4.18, 'fee': 5.02}}
```

There are generators for sums too, such as `multiply` and `divide`. They are fine for one step. For several, they are harder to read than the formula. This is only the `fee` line:

```yaml title="docs/snippets/yaml/maths_generators.yaml:fee"
# 1.20 for each kg, but at least 4 and at most 15
fee:
  gen: min
  args:
    - gen: max
      args: [{gen: multiply, args: [1.2, {gen: var, name: charged}]}, 4]
    - 15
```

---

## Use a Generator with a Good Name

A [generator](../../generators/index.md) called `wave` tells the reader more than a sine formula:

| Instead of | Write |
|---|---|
| `100 + 20 * sin(2 * pi * t / 86400)` | [`wave`](../../generators/time/wave.md) with a `base`, an `amplitude` and a `period` of `1 day` |
| `clamp(drawn, 1, 30)` on a var drawn from a distribution | [`sample`](../../generators/random-numbers/sample.md) with `clip: [1, 30]` |
| `10 if size == "S" else 20 if size == "M" else 30` | [`switch`](../../generators/conditions/switch.md) with one case for each size |
| a random number compared with 0.2, 0.5 and 0.9 | [`weighted`](../../generators/choices/weighted.md) with the weight of each option |

The first two in a model:

```yaml title="docs/snippets/yaml/named_generators.yaml" hl_lines="11 18"
# Two generators whose names say what an expression would only compute.
simulation: {sim_id: Shop, factor: 0, random_seed: 42}

arrivals:
  readings: {gap: 6 hours, max_events: 4, spawn: read_shop}

tasks:
  read_shop:
    payload:
      # Orders an hour: 100 on average, most after 6 hours and fewest after 18
      demand: {gen: wave, base: 100, amplitude: 20, period: 1 day, decimals: 1}
      # The distance of a delivery, never below 1 km or above 30 km
      distance_km:
        gen: sample
        dist: lognormal
        mean: 2.5
        std: 0.9
        clip: [1, 30]
        decimals: 1

egress:
  - {type: Console}
```

The demand goes up to 120, back to 100 and down to 80 within the day:

<!-- records: named-generators -->
```text
[EVT] {'sim_ts': 21600.0, 'timestamp': '...', 'key': 'readings-1', 'task': 'read_shop', 'instance': 0, 'value': {'demand': 120.0, 'distance_km': 1.6}}
[EVT] {'sim_ts': 43200.0, 'timestamp': '...', 'key': 'readings-2', 'task': 'read_shop', 'instance': 1, 'value': {'demand': 100.0, 'distance_km': 3.6}}
[EVT] {'sim_ts': 64800.0, 'timestamp': '...', 'key': 'readings-3', 'task': 'read_shop', 'instance': 2, 'value': {'demand': 80.0, 'distance_km': 2.5}}
[EVT] {'sim_ts': 86400.0, 'timestamp': '...', 'key': 'readings-4', 'task': 'read_shop', 'instance': 3, 'value': {'demand': 100.0, 'distance_km': 1.6}}
```

---

## Move Logic to Python

A formula is fine in YAML. When you need a loop or many branches, write a Python function beside the file. It can have a name, an explanation and a test. [Call Python from YAML](../../how-to/tools/yaml-advanced.md) shows how. When most values need a function, [the builder is the better form](which-form.md#write-it-with-the-builder).

---

## Check the File Before a Run

Run [`desflow check`](../../cli/check.md) after each change. It takes a moment, and it finds mistakes that a run would find only after hours, such as text added to a number in a branch that is rarely taken. It also warns when a formula has more than 5 operations.

It cannot find a formula that fails only sometimes, such as a division by a number that is zero once in a thousand orders. So also run the model for a short time.

---

## Keep the Draws Repeatable

- **Set a `random_seed`.** Otherwise nobody can repeat your result, not even you.
- **Do not use Python's `random` in your functions.** It does not follow the seed. Let desflow draw.
- **Give each kind of time its own distribution.** Each has its own random numbers, so a change to packing leaves the arrivals as they were. Then you compare two shops with the same customers.
- **Add new items at the end of a list.** One in the middle changes the random numbers of those after it.

[Randomness and Seeds](../../learn/first-model/randomness-and-seeds.md) shows why.

---

## Plan What Changes During a Run

Only a number with a [path](../live-runs-and-connectors/live-parameters.md#find-the-path) can change while the shop runs. A number inside a formula has none. So put it under `variables`, and read it with [`{gen: param}`](../../generators/model-state/param.md) or, in an expression, `registry["..."]`. [Change Values During a Run](../live-runs-and-connectors/live-parameters.md) shows both.

Choose names that you can keep. `packers` is part of the path `Shop.resources.packers.current_cap`, and a new name breaks every dashboard and scenario that uses it.

---

## Test the Model

Write what you expect under `tests`, and run [`desflow test`](../../cli/test.md). It fails when a change moves a result more than you allow. [Test a Model](../../how-to/analysis/test-a-model.md) shows this, and how to test [your own Python functions](../../how-to/analysis/test-a-model.md#write-a-unit-test).

Is the result itself right? [Common Mistakes](../../learn/concepts/common-mistakes.md) covers studies, such as trusting a single run.
