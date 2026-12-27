# YAML Blueprints

You can write a whole simulation as one YAML file and run it from a terminal, without any Python. Such a file is called a **blueprint**. This page shows how to run one, look at its first records, and use one file in several places. [First Simulation](../../learn/first-model/first-simulation.md) writes one from nothing.

---

## Run a Blueprint

```bash
desflow examples get local --api yaml    # downloads an example, a small shop named local
cd local/yaml
desflow run local.yaml                   # runs until run.until
desflow run local.yaml --until 10min     # stops earlier or later than the file says
desflow run local.yaml --seed 7          # uses other random numbers
```

The same file runs from Python too:

```python title="docs/snippets/pages/yaml_loading.py:from-yaml"
from desflow import SimulationContext

app = SimulationContext.from_yaml("local.yaml")
app.run()  # calls run.before, then runs until run.until
```

Each section of the file does what one builder call does in Python, so nothing is lost by choosing YAML, and you can change your mind later:

![simulation becomes SimulationContext, resources add_resource, stores and containers add_store and add_container, services add_service, arrivals add_arrival and spawn, tasks @app.task with get, put, next and set, stats with_stats, ingress and egress add_ingress and add_egress, scenario registry updates and labels at set times, and run run(until)](../../assets/diagrams/blueprint-sections.png)

---

## Look Before You Run

Two commands save you from waiting for a run that is wrong:

```bash
desflow check local.yaml                 # reads the file and names its mistakes
desflow run local.yaml --sample 5        # prints the first five events and stops
```

`--sample` runs as fast as it can and prints to the terminal. It does not touch the Kafka topic or the database that the file names, so you can use it on any file.

`--stdout` prints every record of a normal run in the same way. The records are JSON and the messages of the run go elsewhere (stderr), so another program can read them: `desflow run local.yaml --sample 10 | jq .value`.

---

## When Something Is Wrong

desflow reads the whole file before the run starts. A mistake stops it there, with the file and the line. This blueprint gives a task a priority, but its packers serve orders in the order they came:

```yaml title="docs/snippets/pages/blueprint_error.yaml"
# A blueprint with a mistake, for the YAML Blueprints page: pack_order has a priority,
# but its resource serves its queue in the default order, fifo.
simulation: {sim_id: Shop, factor: 0}

resources:
  packers: {current_cap: 1, max_cap: 2}

services:
  packing: {dist: constant, value: 1.5 s}

arrivals:
  orders: {dist: exponential, rate: 0.5, spawn: pack_order}

tasks:
  pack_order:
    service: packing
    resource: packers
    priority: 0
    payload: {event_type: order_packed}
```

```python title="docs/snippets/pages/blueprint_errors.py:load"
try:
    SimulationContext.from_yaml("blueprint_error.yaml")
except BlueprintError as error:
    print(f"Error: {error}")  # what desflow run prints, before exiting with code 1
```

<!-- records: blueprint-error -->
```text
Error: blueprint_error.yaml:18: task 'pack_order' has a priority, but resource 'packers' does not set queue: priority; set it, or remove the priority
```

A misspelt key is a mistake too, and is not ignored. With a [schema in your editor](../../how-to/tools/set-up-your-editor.md) you see it while you type.

---

## Use One File in Several Places

You may want to run the same model fast on your laptop and slowly on a server, or with two packers and then three. Put `${NAME:-value}` where the value may change. desflow takes it from the environment variable `NAME`, and uses the value after `:-` when there is none:

```yaml title="docs/snippets/yaml/environment.yaml"
# Settings that change per environment, read from environment variables.
# Run it with: SIM_FACTOR=1 desflow run environment.yaml
simulation:
  sim_id: ${SIM_ID:-Shop}
  # An unquoted value is read after the replacement, so this is the number 0
  factor: ${SIM_FACTOR:-0}
  # Read against the moment the file is loaded: a day of history up to now
  logical_start_time: -1d
  # Under simulation: timestamps written in Sydney time, with its offset; the
  # start and now are read in it. UTC by default
  timezone: ${SIM_TIMEZONE:-Australia/Sydney}
  # Under simulation: how far the run is behind the wall clock, every 10 s; by
  # default off at factor 0 and every second otherwise, and 0 turns it off
  lag_interval: 10 s
  # Under simulation: true by default for a paced run and false at factor 0; false
  # lets a live run go on when a slow sink makes it fall behind the wall clock
  strict: false
  # Under simulation: how much desflow logs, one of debug, info, warning and error;
  # desflow run --log-level overrides it for one run
  log_level: ${SIM_LOG_LEVEL:-info}

egress:
  - {type: Console}

resources:
  # Quoted, because ${...} inside {...} would end the mapping early; the check
  # turns the text into a number
  packers: {current_cap: "${PACKERS:-2}", max_cap: 5}

run:
  # A duration, such as 1 week, or a number of seconds
  until: ${RUN_FOR:-1 hour}
```

`desflow run environment.yaml --var PACKERS=3` runs it with three packers, and so does `PACKERS=3 desflow run environment.yaml`. A name without a default, such as `${PASSWORD}`, must be set, or the run does not start. That is what you want for a password.

**Quote it or not?** Without quotes the text becomes a number when it looks like one. With quotes it stays text. Inside `{...}` you need the quotes, because YAML would read the closing bracket wrongly.

---

## Split a Long File

`!include` puts another YAML file in place. It is handy for settings that a tool writes, such as the fitted times of `desflow fit`:

```text
services:
  packing: !include fitted/packing.yaml
```

The path starts from the file that names it. [All Fitting Options](../model-parts/input-fitting.md#load-the-result) has a full example.

---

## Times and Durations

Write a time as you would say it: `90 s`, `10 min`, `2 hours`, `1 week`. A plain number is seconds. The only exception is `rate`: it is how many per second, and it takes no unit.

A date can be a real one, such as `2026-01-01T00:00:00`, or relative to now: `now`, `-10m`, `-1d`. [Dates and Speed of a Run](../time-and-pacing/clocks-and-pacing.md#time-zone) explains time zones.

---

## Values That Change

A field can be a fixed value or a **generator**, a small mapping with a `gen` key that makes a new value for each record. It stands where the value would stand, such as in a task: `payload: {event_type: order_packed, items: {gen: integer, bounds: [1, 5]}}` gives each order 1 to 5 items. These fields of a payload make up a customer:

```yaml title="docs/snippets/yaml/generated_values.yaml:fake"
customer: {gen: fake, method: name, locale: en_AU}
phone: {gen: fake, method: numerify, args: ["04## ### ###"]}
email:
  gen: fake
  method: email
  kwargs: {domain: example.com}
```

There are about forty kinds. These are used most:

| You want | Generator |
|---|---|
| a name, an address, an email | [`fake`](../../generators/text-and-ids/fake.md) |
| a number between two others | [`integer`](../../generators/random-numbers/integer.md), [`uniform`](../../generators/random-numbers/uniform.md) |
| one of a few values, some more often | [`weighted`](../../generators/choices/weighted.md) |
| an id that counts up | [`sequence`](../../generators/text-and-ids/sequence.md) |
| the time of the event | [`now`](../../generators/time/now.md) |
| a value worked out from others | [`expr`](../../generators/calculations/expr.md) |
| a field of an earlier record | [`lookup`](../../generators/related-records/lookup.md) |

[Choices, Numbers and Nulls](../../how-to/generate-data/choices-and-numbers.md) is the best place to start with them, and [Generators](../../generators/index.md) lists all. One file that uses nearly every kind is on [Blueprint Rules](../../reference/blueprint-rules.md#every-generator-in-one-file).

---

## Add Python Where You Need It

A blueprint covers almost everything, also breakdowns, priorities and signals. For the rest, name a Python function with `!python my_file.my_function`. [Call Python from YAML](../../how-to/tools/yaml-advanced.md) shows how. What still needs Python is logic that no generator or [expression](../../reference/expressions.md) covers.

**Security.** A file with `!python` runs code, so treat it like a script: run it only if you trust who wrote it. A file without `!python` cannot run any code of its own. Look also into the files that it reads with `!include`, because they can hold `!python` too.

---

## Log Level

Too many messages, or too few? Choose `debug`, `info`, `warning` or `error`:

=== "YAML"

    ```yaml title="docs/snippets/yaml/environment.yaml:log-level"
    # Under simulation: how much desflow logs, one of debug, info, warning and error;
    # desflow run --log-level overrides it for one run
    log_level: ${SIM_LOG_LEVEL:-info}
    ```

=== "Builder"

    The context takes no argument for it: the script sets the level of the `desflow` logger with Python's `logging` module:

    ```python title="docs/snippets/pages/log_level.py:builder"
    app = SimulationContext(sim_id="Shop", factor=0.0)
    # What simulation.log_level: warning sets in a blueprint
    logging.getLogger("desflow").setLevel(logging.WARNING)
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/log_level.py:low-level"
    env = DynamicRealtimeEnvironment(factor=0.0)
    # The same logger: the environment and its connectors log under desflow
    logging.getLogger("desflow").setLevel(logging.WARNING)
    ```

`desflow run FILE --log-level warning` changes it for one run. Note that a plain `Console` prints its records as messages of the level `info`, so `warning` hides those too. `{type: Console, config: {format: json}}` always prints.

---

## Look Things Up

- [YAML Keys](../../reference/yaml-keys.md): every key and what it accepts.
- [Expressions](../../reference/expressions.md): every name and function that a condition or `expr` can use.
- [Blueprint Rules](../../reference/blueprint-rules.md): how a file is read, step by step, and the rules for rare cases.
- [Command Line](../../cli/index.md): every command and option.
