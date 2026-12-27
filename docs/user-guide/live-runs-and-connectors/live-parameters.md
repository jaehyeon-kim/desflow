# Change Values During a Run

The shop is running, and you want to know what happens when a packer goes home. You do not have to stop it. Every number of the model has an address, its **path**, and you can send a new value there while the run goes on.

---

## Three Steps

Find the path, send the value, and look at the result:

![Find the registry path, send the new value from a scenario, LocalIngress, FileIngress, Kafka, Redis or PostgreSQL, and see it in the telemetry](../../assets/diagrams/live-change-steps.png)

The tutorial does this on the shop in [Live Changes](../../learn/running-live/live-changes.md).

---

## Find the Path

A path is made from the name of the simulation, the kind of thing, its name and the setting. `Shop.resources.packers.current_cap` is the number of packers in `Shop`.

| Declared with | Paths |
|---|---|
| an arrival or a service | `<sim_id>.arrival.<name>.<parameter>` and `<sim_id>.service.<name>.<parameter>`, one per scalar parameter of its family: `.rate` for an exponential, `.mean` and `.std` for a normal, `.low`, `.mode` and `.high` for a triangular, and so on; an `empirical` has none |
| a resource | `<sim_id>.resources.<name>.current_cap`, `.max_cap` and `.queue_limit` (`None` while the resource has no limit) |
| a container | `<sim_id>.containers.<name>.current_cap`, `.max_cap` and `.level` |
| a store | `<sim_id>.stores.<name>.current_cap` and `.max_cap` |
| a breakdown of a resource | `<sim_id>.breakdown.<resource>.time_to_failure.<parameter>` and `<sim_id>.breakdown.<resource>.repair.<parameter>`, one per scalar parameter of each distribution's family, as for a service |
| a variable | `<sim_id>.variables.<name>` |

You need not guess. The program lists all paths with their values:

=== "YAML"

    A blueprint's paths follow from the names it declares, as the table above shows. To list them with their starting values, load the file in Python:

    ```python title="docs/snippets/pages/yaml_in_python.py:paths"
    app = SimulationContext.from_yaml("shop.yaml")
    print(app.registry_paths())  # every path, with its starting value
    ```

=== "Builder"

    `compile_parameters()` returns the `SimParameter` a `SimulationContext` will register, which shows the names to use. A resource appears in it as a `ResourceConfig` with `current_cap`, `max_cap` and `queue_limit`:

    ```python title="docs/snippets/pages/live_parameters.py:compile"
    print(app.compile_parameters())
    ```

    `registry_paths()` returns the paths a run will register with their starting values, in the order a run registers them. It runs no model code and starts no connector. A capacity with no limit has the value `math.inf`, which JSON cannot hold, so convert it before you write JSON:

    ```python title="docs/snippets/pages/live_parameters.py:paths"
    print(app.registry_paths())
    ```

=== "Low-level"

    You register the parameters yourself, and read a value with `registry.get(path).value`:

    ```python title="docs/snippets/pages/registry.py:paths"
    params = SimParameter(
        sim_id="Shop",
        # An order every 2 s on average (rate 0.5)
        arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
        service={"packing": DistributionConfig(dist="normal", mean=3.0, std=0.5)},
        resources={"packers": CapacityConfig(current_cap=2, max_cap=5)},
        containers={"stock": ContainerConfig(current_cap=100, max_cap=100, level=40)},
        variables={"conveyor_speed": 1.5, "prices": {"small": 3.5, "medium": 2.0}},
    )
    env = DynamicRealtimeEnvironment(factor=0.0)
    env.registry.register_sim_parameter(params)
    # Registered paths include:
    #   Shop.arrival.orders.rate
    #   Shop.service.packing.mean, Shop.service.packing.std
    #   Shop.resources.packers.current_cap, .max_cap and .queue_limit (None: no limit)
    #   Shop.containers.stock.current_cap, .max_cap and .level
    #   Shop.variables.conveyor_speed and Shop.variables.prices
    print(env.registry.get("Shop.resources.packers.current_cap").value)  # 2
    ```

**An exponential always has `rate`**, even if you wrote a `mean`. A mean of 5 seconds is a rate of 0.2. An arrival with a fixed `gap` has no path, so write it as `dist: constant` if you want to change it.

---

## Send a Value

| Who sends it | Good for | When it lands |
|---|---|---|
| a [scenario](scenarios.md) in the model | an experiment that must be the same each time | at exactly the time you wrote |
| you, by saving a [file](ingress.md) | playing with a model on your computer | a moment after you save |
| Kafka, Redis or PostgreSQL | another program, or a person with a dashboard | when the message comes |
| [`LocalIngress`](ingress.md) | a demo that runs by itself | after some real seconds |
| a [process](../tasks-and-processes/processes.md) of the model | a change that depends on the state | when the process makes it |

![A YAML scenario lands at the exact simulation time, LocalIngress after a wall-clock delay, FileIngress when you save a file, the Kafka, Redis and PostgreSQL connectors when a message arrives, and a process when it runs](../../assets/diagrams/change-sources.png)

A message from outside lands at whatever time the run has reached. If the exact time matters, use a scenario. From Python code you call `update`:

=== "YAML"

    A Python function changes the value, and the blueprint names it under `processes`:

    ```python title="docs/snippets/yaml/changes_from_code_logic.py:update"
    def second_packer(context):
        """A second packer starts after 30 seconds."""
        yield context.env.timeout(30)
        context.env.registry.update("Shop.resources.packers.current_cap", 2)
    ```

    ```yaml title="docs/snippets/yaml/changes_from_code.yaml:processes"
    processes:
      - {function: !python changes_from_code_logic.second_packer}
      - {function: !python changes_from_code_logic.send_home}
      - {function: !python changes_from_code_logic.watch_speed}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/changes_from_code.py:update"
    def second_packer(context):
        """A second packer starts after 30 seconds."""
        yield context.env.timeout(30)
        context.env.registry.update("Shop.resources.packers.current_cap", 2)


    app.add_process(second_packer)
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/registry.py:update"
    env.registry.update("Shop.resources.packers.current_cap", 3)  # applied
    env.registry.update("Shop.resources.packers.current_cap", 9)  # stored as 5, the max_cap
    env.registry.update("Shop.service.packing.std", -1.0)  # refused, the old 0.5 stays
    env.registry.update("Shop.resources.packer.current_cap", 3)  # no such path: ignored
    env.registry.update("Shop.service.packing.rate", 2.0)  # normal has no rate: ignored
    env.registry.update("Shop.containers.stock.level", 150)  # stored as 100, the capacity
    ```

---

## What Happens Then

- **Times and gaps:** the next draw uses the new value. An order that is being packed keeps the time it has.
- **Packers, room and stock:** the new number counts at once, but [no work is stopped](../resources/units-and-queues.md#change-the-capacity-during-a-run).
- **Variables:** whoever reads them next gets the new value.

To see it, switch on the statistics. Here a second packer starts at 30 seconds:

<!-- records: change-lands -->
```text
[TEL] {'sim_ts': 20.0, 'timestamp': '...', 'path_id': 'Shop.stats.resources.packers.capacity', 'value': 1}
[TEL] {'sim_ts': 30.0, 'timestamp': '...', 'path_id': 'Shop.stats.resources.packers.capacity', 'value': 1}
[TEL] {'sim_ts': 40.0, 'timestamp': '...', 'path_id': 'Shop.stats.resources.packers.capacity', 'value': 2}
```

Why does the line at 30 seconds still say 1? The reading was taken at the same moment, just before the change took effect.

=== "YAML"

    ```yaml title="docs/snippets/yaml/changes_from_code.yaml:stats"
    # The packers' capacity, in use, queue and utilization every 10 seconds
    stats: {level: minimal, interval: 10 s}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/live_parameters.py:telemetry"
    # The packers' capacity, in use, queue and utilization every 10 seconds
    app.with_stats("minimal", interval=10.0)
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/changes_from_code.py:stats-low-level"
    # The packers' capacity, in use, queue and utilization every 10 seconds
    env.setup_stats("Shop", "minimal", interval=10.0)
    ```

---

## Which Values Are Allowed

Nonsense does not get in. The old value stays, and a message in the log says why:

| Path | What it takes |
|---|---|
| `current_cap`, `max_cap`, `queue_limit` of a resource or a store | whole numbers from 0. A `current_cap` above `max_cap` is set to `max_cap`, with a warning. A `queue_limit` of null means no limit |
| `level` of a container | a number. Above the capacity, it is set to the capacity |
| a number of a distribution | what the distribution allows, so no negative `std`. A fraction is kept as it is |
| true or false | `true`, `false`, or these words as text |

=== "YAML"

    An `on:` entry with a `path` needs a `value`, and so does a scenario step with a `path`. A value that the path's rule refuses, such as `many` for a capacity, is refused when the blueprint loads, with the line of the entry. So is a path that does not exist.

=== "Builder"

    `registry.change`, which a process calls, raises `ParamRejected` for a value that breaks these rules. The next section shows it.

=== "Low-level"

    ```python title="docs/snippets/pages/registry.py:rules"
    # Each path checks a value by its own rule; `change` raises where `update` logs
    env.registry.update("Shop.resources.packers.max_cap", "6")  # text of a whole number: 6
    env.registry.update(
        "Shop.resources.packers.queue_limit", 4
    )  # a limit: whole, 0 or more
    env.registry.update("Shop.resources.packers.queue_limit", None)  # no limit again
    env.registry.update("Shop.resources.packers.current_cap", 2.5)  # refused: not whole
    env.registry.update("Shop.containers.stock.level", float("nan"))  # refused: not finite
    ```

A path that does not exist changes nothing and gives a warning. **So look at the log when a change seems to do nothing.** In a scenario or an `on:` action you find out earlier, because the file is refused when it loads.

You can change the numbers of a distribution, but not its kind. From `normal` to `exponential` is a new model.

---

## Change One Entry of a Mapping

A variable can hold a price list, here of the shop's boxes. To change only the medium box, add a `key`. A null value removes the entry:

=== "YAML"

    ```yaml title="docs/snippets/yaml/change_one_entry.yaml" hl_lines="31 32"
    # A scenario step that changes one entry of a mapping: a medium box costs more
    # from 1 min, and large boxes are no longer sold from 2 min. The other prices stay.
    #
    # Run it with: desflow run docs/snippets/yaml/change_one_entry.yaml

    simulation: {sim_id: Shop, factor: 0, random_seed: 5}

    egress:
      - {type: Console}

    variables:
      prices: {small: 3.5, medium: 2.0, large: 4.0}

    arrivals:
      orders: {gap: 50 s, max_events: 3, spawn: place_order}

    tasks:
      place_order:
        vars:
          prices: {gen: expr, expr: "registry['Shop.variables.prices']"}
          boxes:
            gen: repeat
            times: 2
            value: {gen: integer, bounds: [1, 3]}
        payload:
          prices: {gen: var, name: prices}
          # Small and medium boxes, times their prices
          total: {gen: expr, expr: "sumprod(boxes, [prices['small'], prices['medium']])"}

    scenario:
      - {at: 1 min, path: Shop.variables.prices, key: medium, value: 2.5}
      - {at: 2 min, path: Shop.variables.prices, key: large, value: null}

    run: {until: 3 min}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/changes_from_code.py:key"
    app.add_step("1 min", "Shop.variables.prices", 2.5, key="medium")  # one entry
    app.add_step("2 min", "Shop.variables.prices", key="large")  # removes the entry
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/registry.py:key"
    env.registry.update("Shop.variables.prices", 2.5, key="medium")  # one entry
    env.registry.update("Shop.variables.prices", None, key="small")  # removes the entry
    print(env.registry.get("Shop.variables.prices").value)  # {'medium': 2.5}
    ```

A medium box costs 2.5 from the second order on, and the third order cannot have a large one:

<!-- records: change-one-entry -->
```text
[EVT] {'sim_ts': 50.0, 'timestamp': '...', 'key': 'orders-1', 'task': 'place_order', 'instance': 0, 'value': {'prices': {'small': 3.5, 'medium': 2.0, 'large': 4.0}, 'total': 11.0}}
[EVT] {'sim_ts': 100.0, 'timestamp': '...', 'key': 'orders-2', 'task': 'place_order', 'instance': 1, 'value': {'prices': {'small': 3.5, 'medium': 2.5, 'large': 4.0}, 'total': 9.5}}
[EVT] {'sim_ts': 150.0, 'timestamp': '...', 'key': 'orders-3', 'task': 'place_order', 'instance': 2, 'value': {'prices': {'small': 3.5, 'medium': 2.5}, 'total': 9.5}}
```

A message from Kafka or Redis has a `key` too: `{"path": "Shop.variables.prices", "key": "medium", "value": 2.5}`. A change from the pages or the API of the [server](../../server/runs.md) always replaces the whole list.

[Use an Outside Model](outside-models.md) uses this to show each visitor the products that another program recommends.

---

## Changes from Python Code

### Know Whether a Change Was Refused

`update` only writes to the log. `change` does the same and tells you: it returns what was changed, or raises `ParamRejected` with the `reason`:

=== "YAML"

    A Python function changes the value, and the blueprint names it under `processes`:

    ```python title="docs/snippets/yaml/changes_from_code_logic.py:change"
    def send_home(context):
        """One packer leaves after a minute; a value that is not allowed is reported."""
        yield context.env.timeout(60)
        registry = context.env.registry
        change = registry.change(
            "Shop.resources.packers.current_cap", 1, reason="one packer is ill"
        )
        print(change.old, change.new, change.changed)  # 2 1 True
        try:
            registry.change("Shop.service.packing.std", -1.0)
        except ParamRejected as exc:
            print(exc.reason)
    ```

    ```yaml title="docs/snippets/yaml/changes_from_code.yaml:processes"
    processes:
      - {function: !python changes_from_code_logic.second_packer}
      - {function: !python changes_from_code_logic.send_home}
      - {function: !python changes_from_code_logic.watch_speed}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/changes_from_code.py:change"
    def send_home(context):
        """One packer leaves after a minute; a value that is not allowed is reported."""
        yield context.env.timeout(60)
        registry = context.env.registry
        change = registry.change(
            "Shop.resources.packers.current_cap", 1, reason="one packer is ill"
        )
        print(change.old, change.new, change.changed)  # 2 1 True
        try:
            registry.change("Shop.service.packing.std", -1.0)
        except ParamRejected as exc:
            print(exc.reason)


    app.add_process(send_home)
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/registry.py:change"
    change = env.registry.change(
        "Shop.resources.packers.current_cap",
        4,
        source="user",
        actor="alice",
        reason="two packers are on leave",
    )
    print(change.old, change.new, change.changed)  # 5 4 True
    try:
        env.registry.change("Shop.service.packing.std", -1.0)
    except ParamRejected as exc:
        # invalid value for 'Shop.service.packing.std': normal std must be 0 or more ...
        print(exc.reason)
    ```

The `ParamChange` you get has `path`, `old`, `new`, `requested`, `key`, `at`, `source`, `actor`, `reason` and `changed`. `new` can differ from `requested`, when a number was above the limit.

### Follow Every Change

To keep a log of who changed what, add a function to `on_change`. It is called after each accepted change:

=== "YAML"

    Run the blueprint from Python:

    ```python title="docs/snippets/pages/follow_a_blueprint.py:on_change"
    context = SimulationContext.from_yaml(FILE)
    changes: list = []
    context.on_change.append(changes.append)  # called with every accepted change
    context.run()
    for change in changes:
        print(change.path, change.old, change.new, change.source)
    ```

=== "Builder"

    ```python title="docs/snippets/pages/changes_from_code.py:on_change"
    changes: list = []
    app.on_change.append(changes.append)  # called with every accepted change
    app.run(until=120)
    for change in changes:
        print(change.path, change.old, change.new, change.source)
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/registry.py:on_change"
    changes: list = []
    env.registry.on_change.append(changes.append)  # called with every accepted change
    env.registry.update("Shop.resources.packers.current_cap", 3, source="user")
    # Shop.resources.packers.current_cap 4 3
    print(changes[0].path, changes[0].old, changes[0].new)
    ```

`source` is `"ingress"` or `"scenario"` for changes from there, with the name of the connector in `actor`. A process gives its own.

### Wait for a Change

A process can sleep until a value changes:

=== "YAML"

    A Python function waits, and the blueprint names it under `processes`:

    ```python title="docs/snippets/yaml/changes_from_code_logic.py:wait"
    def watch_speed(context):
        """Prints the conveyor speed every time it changes."""
        speed = context.env.registry.get("Shop.variables.conveyor_speed")
        while True:
            yield speed.wait_for_change()
            print(f"t={context.env.now}: conveyor speed is now {speed.value}")
    ```

    ```yaml title="docs/snippets/yaml/changes_from_code.yaml:processes"
    processes:
      - {function: !python changes_from_code_logic.second_packer}
      - {function: !python changes_from_code_logic.send_home}
      - {function: !python changes_from_code_logic.watch_speed}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/changes_from_code.py:wait"
    def watch_speed(context):
        """Prints the conveyor speed every time it changes."""
        speed = context.env.registry.get("Shop.variables.conveyor_speed")
        while True:
            yield speed.wait_for_change()
            print(f"t={context.env.now}: conveyor speed is now {speed.value}")


    app.add_process(watch_speed)
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/registry.py:wait"
    def watch_speed(env):
        """Logs the conveyor speed every time it changes."""
        speed = env.registry.get("Shop.variables.conveyor_speed")
        while True:
            yield speed.wait_for_change()
            print(f"t={env.now}: conveyor speed is now {speed.value}")


    env.process(watch_speed(env))
    ```

Several changes at the same moment wake it once. Only one process may wait for a path, and resources and stores already wait for theirs, so use this for variables.

---

## How a Value Gets In

All values live in the `SimulationRegistry`, at `env.registry`. Each new one passes the same checks, whoever sends it:

![An update from an ingress connector, a scenario or a process passes the checks in order, then the registry stores the value and updates the parameter's config; the sampler, the resources, stores and containers, waiting processes and the on_change callbacks follow](../../assets/diagrams/registry-update.png)
