# YAML Blueprints

A **blueprint** is a whole simulation in one YAML file, which runs from a terminal without any Python. This page shows how to run one, look at its first records, and use one file in several places. [First Simulation](../../learn/first-model/first-simulation.md) writes one step by step.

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

```python title="docs/snippets/full/blueprints/run_local.py:from-yaml"
from desflow import SimulationContext

app = SimulationContext.from_yaml("local.yaml")
app.run()  # calls run.before, then runs until run.until
```

Each section of the file does what one builder call does in Python, so a model can move from YAML to Python later:

![simulation becomes SimulationContext, resources add_resource, stores and containers add_store and add_container, services add_service, arrivals add_arrival and spawn, tasks @app.task with get, put, next and set, stats with_stats, ingress and egress add_ingress and add_egress, scenario registry updates and labels at set times, and run run(until)](../../assets/diagrams/blueprint-sections.png)

---

## Preview a Run

Two options show the first records before a long run:

```bash
desflow check local.yaml                 # reads the file and names its mistakes
desflow run local.yaml --sample 5        # prints the first five events and stops
```

`--sample` runs as fast as it can and prints to the terminal. It does not touch the Kafka topic or the database that the file names, so you can use it on any file.

`--stdout` prints every record of a normal run in the same way. The records are JSON and the messages of the run go elsewhere (stderr), so another program can read them: `desflow run local.yaml --sample 10 | jq .value`.

---

## Error Messages

desflow reads the whole file before the run starts. A mistake stops it there, with the file and the line. This blueprint gives a task a priority, but its packers serve orders in the order they came:

```yaml title="docs/snippets/full/blueprints/blueprint_error.yaml"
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

```python title="docs/snippets/full/blueprints/blueprint_errors.py:load"
try:
    SimulationContext.from_yaml("blueprint_error.yaml")
except BlueprintError as error:
    print(f"Error: {error}")  # what desflow run prints, before exiting with code 1
```

<!-- records: blueprint-error -->
```text
Error: blueprint_error.yaml:18: task 'pack_order' has a priority, but resource 'packers' does not set queue: priority; set it, or remove the priority
```

A misspelt key is a mistake too, and is not ignored. With a [schema in your editor](set-up-your-editor.md) you see it while you type.

### Order of the Checks

A file goes through five steps, and any of them can stop it with a `BlueprintError`:

![from_yaml and desflow run read the file, check every field, check the names, build the context and check the paths, in that order, and return a SimulationContext; any step that fails raises BlueprintError with the file and line](../../assets/diagrams/blueprint-loading.png)

1. **Read the file.** `${VAR}` is replaced while each scalar is read, `!python module.attribute` imports the module and returns the attribute, `!include path` reads a mapping from another YAML file relative to this one, and every key's line is kept in a source map. The rest is plain YAML, except that the key `on` of a task, a signal, an experiment check and a `switch` is read as text, and so are the keys `yes`, `no`, `on` and `off` of a `switch`'s `cases` and a `weighted`'s `options`. A key written twice in one mapping is refused at its second line, and the error names both lines. Elsewhere, two keys that YAML reads as one value, such as `yes` and `true`, are refused the same way.
2. **Check every field.** Unknown keys are refused, so a misspelt key is reported rather than ignored. A distribution parameter out of range, `true`, NaN, or one the family does not take, is refused here. Every expression place is checked at its line, a capacity below 0 is refused, and a refusal under a field that takes a name or a mapping reports only the member that matches, with no type or class name. Every relative time is read against one `now`. A `spawn` `after` and a `fire` `after` must be above 0. `simulation.environment` must be a subclass of `DynamicRealtimeEnvironment`. All validation errors are reported at once.
3. **Check the names.** Each name in the file must exist and fit where it is used. The list below has every rule.
4. **Build the context.** The builder calls are made in the order a script would make them: the simulation, ingress, egress, batching, stats, resources, stores, containers, variables, services, arrivals, tasks, arrival loops, processes, telemetry, the scenario and the incidents.
5. **Check the paths.** Every scenario `path`, and every `registry["..."]` that an expression reads, is checked against the paths the run will have. Every scenario `value` must convert to the type its path holds.

??? note "Rules for the names in a file"

    - Every service, resource, store, container and next task that a task names exists.
    - Every task's `spawn` and `on:` spawn names a task that does not share an arrival's name.
    - A `subscribe` names a task or a signal.
    - An `on:` fire names a signal, and an `on:` interrupt names a task.
    - An `on:` `fire ... from` names a signal or a task. The task must run on the same entity as the `on:` list. For a task's list, that is the entity of the task that holds the list. For a signal's list, it is the entity of a task that fires the signal.
    - Every `level.<name>` in an expression names a store or a container, and every `users.<name>` and `queue.<name>` names a resource.
    - A name is used in one of resources, stores, containers and signals, and holds no dot or space.
    - A task's `priority` needs a resource with `queue: priority`.
    - Resources and stores have whole-number capacities.
    - An `on:` fire with `urgent`, `after` or `priority` names a signal with `once: true`. A `priority` is a whole number and is refused with `urgent`.
    - A `fail` is refused with `from`, and `defused` needs `fail`. A `fail_reason` needs a `fail` condition.
    - A `listen` names one of `signal` and `handle`, an `index` needs a `handle`, and the signal or handle is declared.
    - A `when` or a generator `value` in a signal's `on:` that reads `wait.<branch>` is refused, because a signal's entries run with no wait in scope. So is an `each.index` or `each.value` read outside the branch of an `each`.
    - A scenario step's interrupt `where` reads `wait.<branch>` only for a branch of the wait of the task it interrupts.

---

## Use One File in Several Places

One file can hold values that differ between places or runs, such as the speed or the number of packers. Put `${NAME:-value}` where the value may change. desflow takes it from the environment variable `NAME`, and uses the value after `:-` when there is none:

```yaml title="docs/snippets/full/blueprints/environment.yaml:settings"
simulation:
  sim_id: ${SIM_ID:-Shop}
  # An unquoted value is read after the replacement, so this is the number 0
  factor: ${SIM_FACTOR:-0}
  random_seed: 42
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

`desflow run environment.yaml --var PACKERS=3` runs it with three packers, and so does `PACKERS=3 desflow run environment.yaml`. A name without a default, such as `${PASSWORD}`, must be set, or the run does not start. Use this form for a password.

**Special cases.** An empty variable counts as one that is not set. A default cannot hold another `${`, and `$${` writes the text `${`.

**Quotes.** Without quotes the text becomes a number when it looks like one. With quotes it stays text. Inside `{...}` you need the quotes, because YAML would read the closing bracket wrongly.

---

## Split a Long File

`!include` puts another YAML file in place. It suits settings that a tool writes, such as the fitted times of `desflow fit`:

```text
services:
  packing: !include fitted/packing.yaml
```

The path starts from the file that names it. `!include {file: path, spawn: pack}` adds keys to what it reads, and a key that the file already has is refused. `${NAME}`, `!python` and `!include` work in an included file too, but a file cannot include itself.

[Fit a Distribution](../build-from-your-data/fit-a-distribution.md#put-the-fits-into-the-model) has a full example.

---

## Times and Durations

Write a time as a number and a unit: `90 s`, `10 min`, `2 hours`, `1 week`. A plain number is seconds, also as text, such as `"5"`. Two keys take no unit: `rate` is how many per second, and `factor` is a number. A negative time is refused, and so is an infinite one where a time must end, such as a scenario `at`.

A date can be a real one, such as `2026-01-01T00:00:00`, or relative to now: `now`, `-10m`, `-1d`. `now` is the moment when the file is loaded, and the same for the whole file. [Time and Run Control](../time-and-run-control/index.md#time-zone) explains time zones.

---

## Generated Values

A field can be a fixed value or a **generator**, a small mapping with a `gen` key that makes a new value for each record. It stands where the value would stand, such as in a task: `payload: {event_type: order_packed, items: {gen: integer, bounds: [1, 5]}}` gives each order 1 to 5 items. These fields of a payload make up a customer:

```yaml title="docs/snippets/full/blueprints/customers.yaml:fake"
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

[Choices, Numbers and Nulls](../../generate-and-send-data/fields-and-values/choices-numbers-and-nulls.md) introduces them, and [Generators](../../generators/index.md) lists all.

### Rules for Generators

A generator works in a `payload`, `attributes`, `set`, a store's `items`, the `value` of an `on:` entry, a `fire`, a timeout and a scenario step, an interrupt's `cause`, and a scenario `record`.

- **Depth.** In a `payload`, `set`, `attributes` or scenario `record`, a mapping with a `gen` key is a generator at any depth. A `gen` key directly under `set`, `attributes` or a `record` is a field name. A nested mapping keeps any key other than `gen`, such as a number or a date.
- **Data.** `{gen: literal, value: ...}` keeps a mapping as data. A mapping with no `gen` key in an `on:` or `fire` value is data, and a generator nested in it, or a nested `gen` inside an `on:` value, is stored as written. A mapping or list in a `put.item` is read as a payload is, so a generator nested at any depth is evaluated as the put is made.
- **Text.** Text in a value place stays text. `"attr.k * 3"` is that string, and `{gen: expr, expr: "attr.k * 3"}` evaluates it.
- **Files.** A `row` reads its file from the blueprint's folder when the file loads. A cell of digits is a number, so leading zeros are lost: write them with `{gen: format, template: "{n:05d}"}`.
- **Seeds.** Each generator draws from a random stream of its own, made from the run's seed and the generator's place in the file. Adding a field to a mapping moves no other generator's draws. Inserting an item into a list, a scenario step or an `on:` entry moves the draws of the items after it. Each `fake` has its own Faker, and a `sample` of a service draws from the generator's own stream, so the service's draws stay as they were.
- **Templates.** A `format` fills a `template` from `names` and the task's vars. It reads an attribute of the entity as `{attr.<name>}`, and an item or field of one as `{attr.pair[0]}` or `{attr.delivery[slot]}`. A missing attribute fails the run with an error that names it. An arrival's `vars`, `key` and `count` run before the entity has attributes, so a template there that reads `attr` is refused when the blueprint loads. A name that starts with `_`, such as `{attr.__class__}`, is refused too.

---

## Python Functions

A blueprint covers almost everything, also breakdowns, priorities and signals. For the rest, name a Python function with `!python my_file.my_function`. [Call Python from YAML](../custom-logic-in-code/call-python-from-yaml.md) shows how. What still needs Python is logic that no generator or [expression](expressions.md) covers.

**Security.** A file with `!python` runs code, so treat it like a script: run it only if you trust who wrote it. A file without `!python` cannot run any code of its own. Look also into the files that it reads with `!include`, because they can hold `!python` too.

---

## Log Level

The log level is `debug`, `info`, `warning` or `error`:

=== "YAML"

    ```yaml title="docs/snippets/full/blueprints/environment.yaml:log-level"
    # Under simulation: how much desflow logs, one of debug, info, warning and error;
    # desflow run --log-level overrides it for one run
    log_level: ${SIM_LOG_LEVEL:-info}
    ```

=== "Builder"

    The context takes no argument for it: the script sets the level of the `desflow` logger with Python's `logging` module:

    ```python title="docs/snippets/full/blueprints/environment.py:log-level"
    # What simulation.log_level sets in a blueprint
    logging.getLogger("desflow").setLevel(os.environ.get("SIM_LOG_LEVEL", "info").upper())
    ```

=== "Low-level"

    ```python title="docs/snippets/full/blueprints/environment_low_level.py:log-level"
    # What simulation.log_level sets in a blueprint. The environment and its
    # connectors log under the same logger
    logging.getLogger("desflow").setLevel(os.environ.get("SIM_LOG_LEVEL", "info").upper())
    ```

`desflow run FILE --log-level warning` changes it for one run. Note that a plain `Console` prints its records as messages of the level `info`, so `warning` hides those too. `{type: Console, config: {format: json}}` always prints.

---

## More About Blueprints

- [YAML Keys](../../reference/yaml-keys.md): every key and what it accepts.
- [Expressions](expressions.md): every name and function that a condition or `expr` can use.
- [Command Line](../../cli/index.md): every command and option.

---

## Full Files

??? example "Run a Blueprint"

    ```yaml title="examples/yaml/local.yaml"
    # Local simulation in YAML, with no Python and no containers.
    #
    # The YAML version of local_example.py, which --api builder downloads. This simulation
    # models a shop packing orders. ConsoleEgress prints events and telemetry to the
    # terminal. A scenario adds packers at 10 seconds and removes one at 20 seconds.
    # The run ends on its own after 30 simulation seconds.
    #
    # Run it from its folder with: desflow run local.yaml

    simulation: {sim_id: Shop, factor: 1.0, random_seed: 42}

    egress:
      - {type: Console}

    resources:
      packers: {current_cap: 1, max_cap: 5}

    services:
      packing: {dist: normal, mean: 3.0, std: 0.5}

    arrivals:
      # Each order spawns one pack_order task.
      orders: {dist: exponential, rate: 1.0, spawn: pack_order}

    tasks:
      pack_order:
        service: packing
        resource: packers
        # The value of the task's finished event. id_field adds the task id as order_id.
        payload: {event_type: order_packed, shipping: standard}
        id_field: order_id

    # Publishes the packers' capacity, in_use, queue_length and utilization every 2
    # simulation seconds, as Shop.stats.resources.packers.<reading>.
    stats: {level: minimal, interval: 2}

    scenario:
      # Three packers from 10 seconds, then two from 20 seconds.
      - {at: 10, path: Shop.resources.packers.current_cap, value: 3}
      - {at: 20, path: Shop.resources.packers.current_cap, value: 2}

    run: {until: 30}
    ```

    ```python title="docs/snippets/full/blueprints/run_local.py"
    """Runs the blueprint local.yaml from Python.

    Needs local.yaml beside it. The run takes 30 seconds.
    Run it with: python run_local.py
    """

    from desflow import SimulationContext

    app = SimulationContext.from_yaml("local.yaml")
    app.run()  # calls run.before, then runs until run.until
    ```

??? example "Error Messages"

    ```yaml title="docs/snippets/full/blueprints/blueprint_error.yaml"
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

    ```python title="docs/snippets/full/blueprints/blueprint_errors.py"
    """Loads a blueprint with a mistake, and prints what is wrong with it.

    Needs blueprint_error.yaml beside it.
    Run it with: python blueprint_errors.py
    """

    from desflow import SimulationContext
    from desflow.blueprint import BlueprintError

    try:
        SimulationContext.from_yaml("blueprint_error.yaml")
    except BlueprintError as error:
        print(f"Error: {error}")  # what desflow run prints, before exiting with code 1
    ```

??? example "Use One File in Several Places"

    === "YAML"

        ```yaml title="docs/snippets/full/blueprints/environment.yaml"
        # A shop with settings that change per environment, read from environment variables.
        # Run it with: PACKERS=3 desflow run environment.yaml
        simulation:
          sim_id: ${SIM_ID:-Shop}
          # An unquoted value is read after the replacement, so this is the number 0
          factor: ${SIM_FACTOR:-0}
          random_seed: 42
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

        services:
          packing: {dist: constant, value: 90 s}

        arrivals:
          # An order every minute on average
          orders: {dist: exponential, mean: 1 min, spawn: pack}

        tasks:
          pack:
            service: packing
            resource: packers
            payload: {event_type: order_packed}
        ```

    === "Builder"

        ```python title="docs/snippets/full/blueprints/environment.py"
        """A shop with settings that change per environment, builder API.

        Run it with: PACKERS=3 python environment.py
        """

        import logging
        import os
        from datetime import datetime, timedelta, timezone

        from desflow import ConsoleEgress, SimulationContext


        def setting(name, default):
            """An environment variable, or the default when it is not set."""
            return os.environ.get(name, default)


        SIM_ID = setting("SIM_ID", "Shop")
        app = SimulationContext(
            sim_id=SIM_ID,
            factor=float(setting("SIM_FACTOR", "0")),
            random_seed=42,
            # A day of history up to now, in Sydney time
            logical_start_time=datetime.now(timezone.utc) - timedelta(days=1),
            timezone=setting("SIM_TIMEZONE", "Australia/Sydney"),
            lag_interval="10 s",
            strict=False,
        )
        # What simulation.log_level sets in a blueprint
        logging.getLogger("desflow").setLevel(os.environ.get("SIM_LOG_LEVEL", "info").upper())
        app.add_resource("packers", current_cap=int(setting("PACKERS", "2")), max_cap=5)
        app.add_service("packing", dist="constant", value=90)
        app.add_arrival("orders", dist="exponential", mean=60, spawn="pack")


        @app.task(service_id="packing", resource_id="packers")
        def pack(task_id):
            return {"event_type": "order_packed"}


        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until=setting("RUN_FOR", "1 hour"))
        ```

    === "Low-level"

        ```python title="docs/snippets/full/blueprints/environment_low_level.py"
        """A shop with settings that change per environment, low-level API.

        Run it with: PACKERS=3 python environment_low_level.py
        """

        import itertools
        import logging
        import os
        from datetime import datetime, timedelta, timezone

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicResource,
            SimParameter,
            SimulationContext,
        )


        def setting(name, default):
            """An environment variable, or the default when it is not set."""
            return os.environ.get(name, default)


        SIM_ID = setting("SIM_ID", "Shop")
        # What simulation.log_level sets in a blueprint. The environment and its
        # connectors log under the same logger
        logging.getLogger("desflow").setLevel(os.environ.get("SIM_LOG_LEVEL", "info").upper())
        PARAMS = SimParameter(
            sim_id=SIM_ID,
            arrival={"orders": DistributionConfig(dist="exponential", mean=60)},
            service={"packing": DistributionConfig(dist="constant", value=90)},
            resources={
                "packers": CapacityConfig(current_cap=int(setting("PACKERS", "2")), max_cap=5)
            },
        )


        def pack(env, sampler, packers, key, task_id):
            """One order: it waits for a packer, is packed, and reports each step."""
            path = f"{SIM_ID}.service.packing"

            def publish(value):
                env.publish_event(key, value, task="pack", instance=task_id)

            step = {"path_id": path, "sim_id": SIM_ID, "service": "packing"}
            publish({**step, "status": "queued"})
            env.stats.task_queued("pack", task_id)
            with packers.request() as request:
                yield request
                publish({**step, "status": "started"})
                env.stats.task_started("pack", task_id)
                yield env.timeout(sampler.sample(env.registry.get_config(path)))
                publish({"event_type": "order_packed"})
                env.stats.task_finished("pack", task_id)


        def orders(env, sampler, packers):
            gap = env.registry.get_config(f"{SIM_ID}.arrival.orders")
            for task_id in itertools.count():
                yield env.timeout(sampler.sample(gap))
                env.process(pack(env, sampler, packers, f"orders-{task_id + 1}", task_id))


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            packers = DynamicResource(env, SIM_ID, "packers")
            return [env.process(orders(env, sampler, packers))]


        app = SimulationContext(
            sim_id=SIM_ID,
            factor=float(setting("SIM_FACTOR", "0")),
            random_seed=42,
            # A day of history up to now, in Sydney time
            logical_start_time=datetime.now(timezone.utc) - timedelta(days=1),
            timezone=setting("SIM_TIMEZONE", "Australia/Sydney"),
            lag_interval="10 s",
            strict=False,
        )
        app.add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until=setting("RUN_FOR", "1 hour"))
        ```

??? example "Generated Values"

    === "YAML"

        ```yaml title="docs/snippets/full/blueprints/customers.yaml"
        # Five customers sign up, one a minute, with made-up names, phone numbers and emails.
        # Needs the fake extra. Run it with: desflow run customers.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        arrivals:
          customers: {gap: 1 min, max_events: 5, spawn: sign_up}

        tasks:
          sign_up:
            payload:
              customer: {gen: fake, method: name, locale: en_AU}
              phone: {gen: fake, method: numerify, args: ["04## ### ###"]}
              email:
                gen: fake
                method: email
                kwargs: {domain: example.com}

        run: {until: 10 min}
        ```

    === "Builder"

        ```python title="docs/snippets/full/blueprints/customers.py"
        """Five customers sign up, one a minute, with made-up names, phones and emails, builder API.

        Needs the fake extra. Run it with: python customers.py
        """

        from desflow import ConsoleEgress, SimulationContext
        from desflow.values import Template

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_arrival("customers", gap="1 min", max_events=5, spawn="sign_up")

        customer = Template(
            {
                "customer": {"gen": "fake", "method": "name", "locale": "en_AU"},
                "phone": {"gen": "fake", "method": "numerify", "args": ["04## ### ###"]},
                "email": {
                    "gen": "fake",
                    "method": "email",
                    "kwargs": {"domain": "example.com"},
                },
            },
            name="tasks.sign_up",
        )


        @app.task()
        def sign_up(task_id):
            return customer


        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="10 min")
        ```

    === "Low-level"

        ```python title="docs/snippets/full/blueprints/customers_low_level.py"
        """Five customers sign up, one a minute, with made-up names, phones and emails, low-level API.

        Needs the fake extra. Run it with: python customers_low_level.py
        """

        from faker import Faker

        from desflow import ConsoleEgress, SimParameter, SimulationContext


        def seeded_faker(sampler, field, locale="en_US"):
            """A Faker for one field, which gives the same values on every run."""
            faker = Faker(locale)
            seeds = sampler.generator(f"tasks.sign_up.payload.{field}#fake")
            faker.seed_instance(int(seeds.integers(2**32)))
            return faker


        def customers(env, sampler):
            names = seeded_faker(sampler, "customer", "en_AU")
            phones = seeded_faker(sampler, "phone")
            emails = seeded_faker(sampler, "email")
            for task_id in range(5):
                yield env.timeout(60)
                value = {
                    "customer": names.name(),
                    "phone": phones.numerify("04## ### ###"),
                    "email": emails.email(domain="example.com"),
                }
                key = f"customers-{task_id + 1}"
                env.publish_event(key, value, task="sign_up", instance=task_id)
                env.stats.task_finished("sign_up", task_id)


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(SimParameter(sim_id="Shop"))
            return [env.process(customers(env, sampler))]


        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="10 min")
        ```
