# Best Practices

A model is read more often than it is written: by a colleague who reviews it, by an AI assistant that changes it, and by you a month later. This page says how to write one that each of them can follow, repeat and test.

______________________________________________________________________

## What It Is

These are habits for the parts of a model that desflow leaves to you: which form to write, how to split a formula, which values to change during a run, and what to test. desflow refuses a model that cannot run, but it cannot know that `t / 3600` should have been `t / 86400`. A model that is easy to read is the check for that.

[Common Mistakes](https://jaehyeon.me/desflow/latest/learn/concepts/common-mistakes/index.md) covers the mistakes of a study, such as an answer from one run. This page covers the file itself.

______________________________________________________________________

## How to Use It

### Choose the Form

- **YAML** for most models. A file is short, a change to it is easy to review, and `desflow run` needs no program.
- **Builder** when most of the model is logic that you test in Python, or when a loop builds the configuration.
- **Low-level** when you need full control of every event, as in SimPy.

[Writing a Model](https://jaehyeon.me/desflow/latest/user-guide/writing-a-model/#which-to-choose) compares the three. Start with YAML: a blueprint can call Python where it needs to, so you rarely have to rewrite it.

### Write One Formula for Each Var

An expression can be long, but nobody can check a long one by reading it. Give each step of a calculation a name under `vars`, as you would in Python. Vars are drawn in order, and each can read the vars above it:

```yaml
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

Each line can be checked on its own: 65% of 30.2 mm is 19.63 mm. A comment says what the formula means and which unit it gives, because the name alone cannot say both.

The maths generators, such as `multiply` and `divide`, suit one operation. For a chain of them, the same calculation is harder to follow. This is the `cooling` var of the same model without an expression:

```yaml
# The rolls cool a slow strip more: from 10 to 40 degrees
cooling:
  gen: min
  args:
    - gen: max
      args: [{gen: divide, args: [60, {gen: var, name: speed_out}]}, 10]
    - 40
```

[`maths_generators.yaml`](https://github.com/jaehyeon-kim/desflow/blob/v1.11.0/docs/snippets/yaml/maths_generators.yaml) holds the whole model in that form, and it publishes the same records. Both files print:

```text
[EVT] {'sim_ts': 90.0, 'timestamp': '...', 'key': 'strips-1', 'task': 'roll', 'instance': 0, 'value': {'thickness_mm': 19.63, 'speed_m_s': 3.32, 'temperature_c': 1021.9}}
[EVT] {'sim_ts': 180.0, 'timestamp': '...', 'key': 'strips-2', 'task': 'roll', 'instance': 1, 'value': {'thickness_mm': 18.39, 'speed_m_s': 3.02, 'temperature_c': 1020.1}}
[EVT] {'sim_ts': 270.0, 'timestamp': '...', 'key': 'strips-3', 'task': 'roll', 'instance': 2, 'value': {'thickness_mm': 20.48, 'speed_m_s': 3.29, 'temperature_c': 1053.8}}
```

### Use a Generator Before an Expression

A [generator](https://jaehyeon.me/desflow/latest/generators/index.md) whose name says what it does is easier to read than an expression that does the same:

| Instead of                                               | Write                                                                                                                               |
| -------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------- |
| `100 + 20 * sin(2 * pi * t / 86400)`                     | [`wave`](https://jaehyeon.me/desflow/latest/generators/maths/wave/index.md) with a `base`, an `amplitude` and a `period` of `1 day` |
| `clamp(drawn, 1, 30)` on a var drawn from a distribution | [`sample`](https://jaehyeon.me/desflow/latest/generators/random-numbers/sample/index.md) with `clip: [1, 30]`                       |
| `10 if size == "S" else 20 if size == "M" else 30`       | [`switch`](https://jaehyeon.me/desflow/latest/generators/conditions/switch/index.md) with one case for each size                    |
| a random number compared with 0.2, 0.5 and 0.9           | [`weighted`](https://jaehyeon.me/desflow/latest/generators/choices/weighted/index.md) with the weight of each option                |

This blueprint uses the first two:

```yaml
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

```text
[EVT] {'sim_ts': 21600.0, 'timestamp': '...', 'key': 'readings-1', 'task': 'read_shop', 'instance': 0, 'value': {'demand': 120.0, 'distance_km': 1.6}}
[EVT] {'sim_ts': 43200.0, 'timestamp': '...', 'key': 'readings-2', 'task': 'read_shop', 'instance': 1, 'value': {'demand': 100.0, 'distance_km': 3.6}}
[EVT] {'sim_ts': 64800.0, 'timestamp': '...', 'key': 'readings-3', 'task': 'read_shop', 'instance': 2, 'value': {'demand': 80.0, 'distance_km': 2.5}}
[EVT] {'sim_ts': 86400.0, 'timestamp': '...', 'key': 'readings-4', 'task': 'read_shop', 'instance': 3, 'value': {'demand': 100.0, 'distance_km': 1.6}}
```

### Move Logic to Python

A formula belongs in the blueprint. Logic with a loop, a state of its own or several branches belongs in a function beside it, which a `{gen: call}` value or a process under `processes` runs. The function has a name, a docstring and a test. [Call Python from YAML](https://jaehyeon.me/desflow/latest/how-to/tools/yaml-advanced/index.md) shows how, and [Processes](https://jaehyeon.me/desflow/latest/user-guide/tasks-and-processes/processes/#a-process) shows a function that reads and changes the live parameters.

### Check the File Before a Run

Run [`desflow check`](https://jaehyeon.me/desflow/latest/cli/check/index.md) after each change. It finds two problems of expressions that a run finds late or not at all:

- An expression with a part that always fails, such as text added to a number, is an error. A run would stop only when it reaches that part, which may be hours in. The expression is refused even when a condition can skip the part, such as a `1 / 0` after an `else`.
- An expression with more than 5 operations gives a warning, and the message says to name part of it as a var.

It cannot find an expression that fails for some draws only, such as a division by a number that is zero once in a thousand orders. Run the model for a short time as well.

### Keep the Draws Repeatable

- Give the model a `random_seed`, so that a second run gives the same records. A result nobody can repeat cannot be checked.
- Draw every random value through desflow. Python's `random` module in a function of yours is not under the seed.
- Use one distribution for each kind of time. Each service, arrival and generator draws from a random stream of its own, so a change to one leaves the draws of the others as they were, and two designs can be compared on the same customers.
- A generator's stream follows its place in the file. A new field in a mapping moves no other draw, but an item inserted into a list moves the draws of the items after it, so add new items at the end.

[Randomness and Seeds](https://jaehyeon.me/desflow/latest/learn/first-model/randomness-and-seeds/index.md) explains the streams.

### Plan What Changes During a Run

- Put a number that you may want to change during a run where it has a registry path: the parameters of a service or an arrival, the capacity of a resource, or an entry under `variables`. A number inside an expression has no path.
- Read a variable with `{gen: param}`, or with `registry["..."]` in an expression.
- Keep the names of resources, services and variables stable. A name is part of its path, such as `Shop.resources.packers.current_cap`, and dashboards, scenarios and the programs that send changes use that path.

[Live Parameters](https://jaehyeon.me/desflow/latest/user-guide/live-runs-and-connectors/live-parameters/index.md) lists every path.

### Test the Model

- Write the statistics you expect under `tests`, and run [`desflow test`](https://jaehyeon.me/desflow/latest/cli/test/index.md). It fails when a change to the model moves a result further than you allow.
- Test a function that the model calls with pytest, without a simulation.
- When a model exists in two forms, compare their records at the same seed. They are equal when the forms agree.

[Test a Model](https://jaehyeon.me/desflow/latest/how-to/analysis/test-a-model/index.md) writes both kinds of test step by step.

______________________________________________________________________

## How It Works

`desflow check` builds the model as `desflow run` does, and then tries each expression with what is known of the values it reads:

1. A constant is known exactly. A generator gives a type: `uniform` a number, `uuid` text, `one_of` the types of its choices. A var has the type of its generator.
1. Each operator and call is tried with sample values of those types. It is an error only when no combination works. An error in one part refuses the expression, even when a condition can skip that part.
1. A value that depends on the entity or the run, such as `attr.size` or `payload.total`, is unknown, and so is everything computed from it.

A part of an expression that a condition guards is tried without the exact constants. In `0 if n == 0 else total / n`, the condition keeps the division away from zero.
