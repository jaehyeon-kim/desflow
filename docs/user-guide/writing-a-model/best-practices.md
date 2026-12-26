# Best Practices

desflow stops a model that cannot run. It cannot know that you wrote `t / 3600` where you meant `t / 86400`. Only a person who reads the model can find that, so write it for that person. In a month, it is you.

---

## Write One Formula for Each Var

Nobody can check a long formula by looking at it. Give each step a name under `vars`, and say in a comment what it means and in which unit:

```yaml title="docs/snippets/yaml/readable_formulas.yaml"
# One pass of a rolling mill, with one short formula for each var.
#
# A steel strip goes in thick and slow, and comes out thin and fast. Lengths are in mm,
# speeds in m/s and temperatures in degrees C.
#
# Run it with: desflow run docs/snippets/yaml/readable_formulas.yaml

simulation: {sim_id: Mill, factor: 0, random_seed: 7}

egress:
  - {type: Console}

arrivals:
  strips: {gap: 90 s, max_events: 3, spawn: roll}

tasks:
  roll:
    vars:
      # Measured before the pass
      thickness_in: {gen: uniform, low: 28, high: 32, decimals: 1}
      speed_in: {gen: uniform, low: 1.8, high: 2.2, decimals: 2}
      temperature_in: {gen: uniform, low: 1040, high: 1080, decimals: 0}
      # The pass takes away 35% of the thickness
      thickness_out: {gen: expr, expr: "thickness_in * (1 - 0.35)"}
      # The volume is the same on both sides, so a thinner strip moves faster
      speed_out: {gen: expr, expr: "speed_in * thickness_in / thickness_out"}
      # The rolls cool a slow strip more: from 10 to 40 degrees
      cooling: {gen: expr, expr: "clamp(60 / speed_out, 10, 40)"}
    payload:
      thickness_mm: {gen: expr, expr: thickness_out, decimals: 2}
      speed_m_s: {gen: expr, expr: speed_out, decimals: 2}
      temperature_c: {gen: expr, expr: "temperature_in - cooling", decimals: 1}
```

Now each line can be checked with a pocket calculator: 65% of 30.2 mm is 19.63 mm, and that is what the first record says:

<!-- records: readable-formulas -->
```text
[EVT] {'sim_ts': 90.0, 'timestamp': '...', 'key': 'strips-1', 'task': 'roll', 'instance': 0, 'value': {'thickness_mm': 19.63, 'speed_m_s': 3.32, 'temperature_c': 1021.9}}
[EVT] {'sim_ts': 180.0, 'timestamp': '...', 'key': 'strips-2', 'task': 'roll', 'instance': 1, 'value': {'thickness_mm': 18.39, 'speed_m_s': 3.02, 'temperature_c': 1020.1}}
[EVT] {'sim_ts': 270.0, 'timestamp': '...', 'key': 'strips-3', 'task': 'roll', 'instance': 2, 'value': {'thickness_mm': 20.48, 'speed_m_s': 3.29, 'temperature_c': 1053.8}}
```

There are generators for sums too, such as `multiply` and `divide`. They are fine for one step. For several, they are harder to read than the formula. This is only the `cooling` line:

```yaml title="docs/snippets/yaml/maths_generators.yaml:cooling"
# The rolls cool a slow strip more: from 10 to 40 degrees
cooling:
  gen: min
  args:
    - gen: max
      args: [{gen: divide, args: [60, {gen: var, name: speed_out}]}, 10]
    - 40
```

---

## Use a Generator with a Good Name

A [generator](../../generators/index.md) called `wave` tells the reader more than a sine formula:

| Instead of | Write |
|---|---|
| `100 + 20 * sin(2 * pi * t / 86400)` | [`wave`](../../generators/maths/wave.md) with a `base`, an `amplitude` and a `period` of `1 day` |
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

A formula is fine in YAML. When you need a loop or many branches, write a Python function beside the file. It can have a name, an explanation and a test. [Call Python from YAML](../../how-to/tools/yaml-advanced.md) shows how.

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

Only a number with a [path](../live-runs-and-connectors/live-parameters.md#find-the-path) can change while the shop runs. A number inside a formula has none. So put it under `variables`, and read it with `{gen: param}` or `registry["..."]`.

Choose names that you can keep. `packers` is part of the path `Shop.resources.packers.current_cap`, and a new name breaks every dashboard and scenario that uses it.

---

## Test the Model

Write what you expect under `tests`, and run [`desflow test`](../../cli/test.md). It fails when a change moves a result more than you allow. [Test a Model](../../how-to/analysis/test-a-model.md) shows this, and how to test [your own Python functions](../../how-to/analysis/test-a-model.md#write-a-unit-test).

Is the result itself right? [Common Mistakes](../../learn/concepts/common-mistakes.md) covers studies, such as trusting a single run.
