# Live Parameters: `SimulationRegistry`

Every parameter of a run can change while the run goes on: an arrival rate, a number of packers, a stock level. This page shows how to name a parameter, the ways to change it, how to record what a change was for, and what happens to a value once it arrives.

---

## What It Is

Every run has one `SimulationRegistry`, at `env.registry`. It maps dot-notation paths, such as `Shop.resources.packers.current_cap`, to the values the simulation reads. A scenario, an ingress connector or a process changes a parameter by updating its path, and the simulation follows the change without restarting. Changing a parameter takes three steps:

![Find the registry path, send the new value from a scenario, LocalIngress, FileIngress, Kafka, Redis or PostgreSQL, and see it in the telemetry](../../assets/diagrams/live-change-steps.png)

The tutorial page [Live Changes](../../learn/running-live/live-changes.md) teaches these features step by step.

---

## How to Use It

### Find the Path

A path is the `sim_id`, the kind of parameter, its name and the field:

| Declared with | Paths |
|---|---|
| an arrival or a service | `<sim_id>.arrival.<name>.<parameter>` and `<sim_id>.service.<name>.<parameter>`, one per scalar parameter of its family: `.rate` for an exponential, `.mean` and `.std` for a normal, `.low`, `.mode` and `.high` for a triangular, and so on; an `empirical` has none |
| a resource | `<sim_id>.resources.<name>.current_cap`, `.max_cap` and `.queue_limit` (`None` while the resource has no limit) |
| a container | `<sim_id>.containers.<name>.current_cap`, `.max_cap` and `.level` |
| a store | `<sim_id>.stores.<name>.current_cap` and `.max_cap` |
| a breakdown of a resource | `<sim_id>.breakdown.<resource>.time_to_failure.<parameter>` and `<sim_id>.breakdown.<resource>.repair.<parameter>`, one per scalar parameter of each distribution's family, as for a service |
| a variable | `<sim_id>.variables.<name>` |

[Arrivals and Services](../model-parts/arrivals-and-services.md) lists each family's parameters. An update to a path that does not exist, including a parameter the family does not take, is logged as a warning and ignored, so a misspelt path changes nothing.

=== "YAML"

    A blueprint's paths follow from the names it declares, as the table above shows. To list them with their starting values, load it with `SimulationContext.from_yaml` and call `registry_paths()` on the context it returns, as the Builder tab does.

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
        variables={"conveyor_speed": 1.5, "prices": {"coffee": 3.5, "tea": 2.0}},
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

### Send a Value

Each source of a change suits a different job and lands at a different moment:

| Source | Use it for | Lands at |
|---|---|---|
| a scenario: YAML `scenario`, builder `add_scenario`, low-level `run_scenario` | an experiment that must repeat exactly | the exact simulation time given |
| `LocalIngress` | a local run with changes after set wall-clock delays | a wall-clock delay from the start |
| `FileIngress` | a local run steered by editing a file | within one poll of the save |
| `KafkaIngress`, `RedisIngress`, `PostgresIngress` | an operator or another program steering a running model | when the message arrives |
| a process calling `env.registry.update` or `env.registry.change` | a change that depends on the state of the simulation | when the process makes it |

![A YAML scenario lands at the exact simulation time, LocalIngress after a wall-clock delay, FileIngress when you save a file, the Kafka, Redis and PostgreSQL connectors when a message arrives, and a process when it runs](../../assets/diagrams/change-sources.png)

[Ingress](ingress.md) gives the message each connector reads. A process changes a value directly:

=== "YAML"

    A blueprint's process function, listed under `processes`, calls the same `registry.update` on `context.env.registry`, as [Processes](../tasks-and-processes/processes.md#a-process) shows.

=== "Builder"

    A builder process calls the same `registry.update` on `context.env.registry`, as [Processes](../tasks-and-processes/processes.md#a-process) shows.

=== "Low-level"

    ```python title="docs/snippets/pages/registry.py:update"
    env.registry.update("Shop.resources.packers.current_cap", 3)  # applied
    env.registry.update("Shop.resources.packers.current_cap", 9)  # stored as 5, the max_cap
    env.registry.update("Shop.service.packing.std", -1.0)  # refused, the old 0.5 stays
    env.registry.update("Shop.resources.lath.current_cap", 3)  # no such path: ignored
    env.registry.update("Shop.service.packing.rate", 2.0)  # normal has no rate: ignored
    env.registry.update("Shop.containers.stock.level", 150)  # stored as 100, the capacity
    ```

### Know What a Path Accepts

Each path checks a value by its own rule before it stores it:

- A resource's or a store's `max_cap`, and a resource's `queue_limit`, are whole numbers of 0 or more, and a `current_cap` is a whole number, stored clamped to 0 to `max_cap` with a warning. Text is accepted only if the whole text is such a number, so `"6"` is 6 and `"abc"` is refused. A store capacity with a fraction, such as 2.5, is refused and not rounded down. A `queue_limit` of `None` means no limit.
- A container's `level` is a finite number. A level above the capacity is stored as the capacity.
- A path that holds true or false takes `true`, `false` or that text. Any other text is refused. `true` written over a path that holds a number is stored as 1.

A resource's limit changes through its path. `DynamicResource.queue_limit` is a read-only property that shows the value now, so assigning to it raises `AttributeError`.

=== "YAML"

    An `on:` entry with a `path` needs a `value`, and so does a scenario step with a `path`. A value that the path's rule refuses, such as `many` for a capacity, is refused when the blueprint loads, with the line of the entry. A path that is not in the registry is logged as a warning with the entry's line.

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

### Change One Entry of a Mapping

A variable can hold a mapping, such as a price for each product, or a trained model for each one. A change with a `key` replaces the entry of that key and leaves the others as they are, so a program that updates one product sends only that product. A null value removes the entry:

=== "YAML"

    ```yaml title="docs/snippets/yaml/change_one_entry.yaml" hl_lines="31 32"
    # A scenario step that changes one entry of a mapping: the price of tea rises at 1 min,
    # and juice is no longer sold from 2 min. The other prices stay.
    #
    # Run it with: desflow run docs/snippets/yaml/change_one_entry.yaml

    simulation: {sim_id: Shop, factor: 0, random_seed: 5}

    egress:
      - {type: Console}

    variables:
      prices: {coffee: 3.5, tea: 2.0, juice: 4.0}

    arrivals:
      orders: {gap: 50 s, max_events: 3, spawn: place_order}

    tasks:
      place_order:
        vars:
          prices: {gen: expr, expr: "registry['Shop.variables.prices']"}
          cups:
            gen: repeat
            times: 2
            value: {gen: integer, bounds: [1, 3]}
        payload:
          prices: {gen: var, name: prices}
          # Cups of coffee and tea, times their prices
          total: {gen: expr, expr: "sumprod(cups, [prices['coffee'], prices['tea']])"}

    scenario:
      - {at: 1 min, path: Shop.variables.prices, key: tea, value: 2.5}
      - {at: 2 min, path: Shop.variables.prices, key: juice, value: null}

    run: {until: 3 min}
    ```

=== "Builder"

    `add_step(60, "Shop.variables.prices", 2.5, key="tea")` adds the same step, and `add_step(120, "Shop.variables.prices", key="juice")` removes an entry. `add_scenario` takes `key` in its mappings.

=== "Low-level"

    ```python title="docs/snippets/pages/registry.py:key"
    env.registry.update("Shop.variables.prices", 2.5, key="tea")  # one entry
    env.registry.update("Shop.variables.prices", None, key="coffee")  # removes the entry
    print(env.registry.get("Shop.variables.prices").value)  # {'tea': 2.5}
    ```

The tea costs 2.5 from the second order on, and the third order has no juice to buy:

<!-- records: change-one-entry -->
```text
[EVT] {'sim_ts': 50.0, 'timestamp': '...', 'key': 'orders-1', 'task': 'place_order', 'instance': 0, 'value': {'prices': {'coffee': 3.5, 'tea': 2.0, 'juice': 4.0}, 'total': 14.5}}
[EVT] {'sim_ts': 100.0, 'timestamp': '...', 'key': 'orders-2', 'task': 'place_order', 'instance': 1, 'value': {'prices': {'coffee': 3.5, 'tea': 2.5, 'juice': 4.0}, 'total': 15.5}}
[EVT] {'sim_ts': 150.0, 'timestamp': '...', 'key': 'orders-3', 'task': 'place_order', 'instance': 2, 'value': {'prices': {'coffee': 3.5, 'tea': 2.5}, 'total': 9.5}}
```

A Kafka or Redis ingress message takes the same `key`, as in `{"path": "Shop.variables.prices", "key": "tea", "value": 2.5}`. A change sent from the pages or the API of the [server](../../server/runs.md) takes no `key` and replaces the whole mapping. A key is text. The `ParamChange` of a keyed change has the key in `key` and the whole mapping before and after in `old` and `new`.

The blueprint [`rank_products.yaml`](https://github.com/jaehyeon-kim/desflow/blob/main/docs/snippets/yaml/rank_products.yaml) uses this to rank products with models that another program trains. Each message on a Kafka topic replaces the model of one product, and each visit is shown the three products with the highest score at that moment:

=== "YAML"

    ```yaml title="docs/snippets/yaml/rank_products.yaml:models"
    variables:
      # How much a product with few visits is preferred
      alpha: 0.5
      # One model for each product: its weights and the inverse of its covariance matrix
      models:
        p1: {theta: [0.2, 0.1, 0.4], a_inv: [[1, 0, 0], [0, 1, 0], [0, 0, 1]]}
        p2: {theta: [0.5, 0.0, 0.1], a_inv: [[1, 0, 0], [0, 1, 0], [0, 0, 1]]}
        p3: {theta: [0.1, 0.3, 0.3], a_inv: [[1, 0, 0], [0, 1, 0], [0, 0, 1]]}
        p4: {theta: [0.0, 0.6, 0.2], a_inv: [[1, 0, 0], [0, 1, 0], [0, 0, 1]]}
    ```

    ```yaml title="docs/snippets/yaml/rank_products.yaml:ingress"
    ingress:
      # {"path": "Shop.variables.models", "key": "p2", "value": {"theta": ..., ...}}
      - type: Kafka
        config:
          topic: shop-models
          bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}
    ```

    ```yaml title="docs/snippets/yaml/rank_products.yaml:task"
    tasks:
      recommend:
        vars:
          # The visitor's three features, each between 0 and 1
          x:
            gen: repeat
            times: 3
            value: {gen: uniform, low: 0, high: 1, decimals: 3}
          models: {gen: expr, expr: "registry['Shop.variables.models']"}
          alpha: {gen: expr, expr: "registry['Shop.variables.alpha']"}
          names: {gen: expr, expr: "[name for name in models]"}
          expected: {gen: expr, expr: "[sumprod(models[p]['theta'], x) for p in models]"}
          # The square root of x times a_inv times x
          uncertainty:
            gen: expr
            expr: "[sqrt(sumprod([sumprod(row, x) for row in models[p]['a_inv']], x)) for p
              in models]"
          scores:
            gen: expr
            expr: "[expected[n] + alpha * uncertainty[n] for n in range(len(names))]"
          ranked:
            gen: expr
            expr: "sorted([[-scores[n], names[n]] for n in range(len(names))])"
        payload:
          features: {gen: var, name: x}
          shown: {gen: expr, expr: "[pair[1] for pair in ranked[:3]]"}
          score: {gen: expr, expr: "round(-ranked[0][0], 4)"}
    ```

=== "Builder"

    The variable is `add_variable("models", {...})`, the connector `KafkaIngress("shop-models", "127.0.0.1:9092")`, and the task a function that reads `context.env.registry.get("Shop.variables.models").value` and ranks with NumPy.

=== "Low-level"

    The process reads `env.registry.get("Shop.variables.models").value` and ranks with NumPy.

### Know Whether a Change Was Refused

`update` logs a refused value and goes on, so its caller cannot tell whether the value landed. `registry.change(path, value)` runs the same checks and returns a `ParamChange` for an accepted value. For a refused value it raises `ParamRejected`, a `ValueError` whose `path`, `value` and `reason` say what the registry refused. A value that the registry converts or clamps is accepted, and `new` shows the value it stored.

A `ParamChange` has these fields:

- `path`: the path that changed.
- `old`: the value before the change.
- `new`: the value stored.
- `requested`: the value asked for.
- `key`: the entry of a mapping that changed, or None when the whole value did.
- `at`: the simulation time of the change.
- `source`, `actor` and `reason`: who made the change and why, which `change` takes as keywords.

Its `changed` property is True when `new` differs from `old`.

=== "YAML"

    A blueprint's process function, listed under `processes`, calls the same `registry.change` on `context.env.registry`, as [Processes](../tasks-and-processes/processes.md#a-process) shows for `update`.

=== "Builder"

    A builder process calls the same `registry.change` on `context.env.registry`, as [Processes](../tasks-and-processes/processes.md#a-process) shows for `update`.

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

### Follow Every Change

`on_change` is a list of callbacks. The registry calls each one with the `ParamChange` of every accepted change, in the order they were added, after it has stored the value. A change that leaves the value as it was is reported too, with `changed` False. A lower `max_cap` that lowers the `current_cap` beside it gives two changes, the `current_cap` first. A callback that raises is logged, and the other callbacks still run.

The `source` and `actor` of a change say where it came from:

- An ingress connector's change has the source `"ingress"` and the connector's class name as actor, such as `LocalIngress`.
- A scenario step has the source `"scenario"`.
- The overrides of `start()` have the `source`, `actor` and `reason` that `start()` takes.
- A change that a process or an `on:` action makes has no source unless the process passes one.

=== "YAML"

    The context that `SimulationContext.from_yaml` returns takes the callbacks on `context.on_change`.

=== "Builder"

    `app.on_change` takes the same callbacks for every run `start()` builds, as [Builder API](../writing-a-model/builder-api.md#run-it) says.

=== "Low-level"

    ```python title="docs/snippets/pages/registry.py:on_change"
    changes: list = []
    env.registry.on_change.append(changes.append)  # called with every accepted change
    env.registry.update("Shop.resources.packers.current_cap", 3, source="user")
    # Shop.resources.packers.current_cap 4 3
    print(changes[0].path, changes[0].old, changes[0].new)
    ```

### Script an Experiment

A blueprint's `scenario` lists changes, each with the simulation time it applies at. Here a second packer starts at 30 seconds. From one minute, orders arrive twice as fast: the average gap between orders falls from 5 seconds to 2.5 seconds (`rate` from 0.2 to 0.4). The extra packer leaves at two minutes:

=== "YAML"

    ```yaml title="docs/snippets/yaml/scenario.yaml"
    # The first blueprint with a scripted experiment: a second packer starts at 30 s.
    # From 1 min, orders arrive twice as fast: the average gap falls from 5 s to 2.5 s
    # (rate 0.2 to 0.4). The extra packer leaves at 2 min. Every change lands at
    # exactly that simulation time, on every run.
    simulation: {sim_id: Shop, factor: 0, random_seed: 1}

    egress:
      - {type: Console}

    resources:
      packers: {current_cap: 1, max_cap: 3}

    services:
      packing: {dist: normal, mean: 4 s, std: 1 s}

    arrivals:
      # An order every 5 s on average (rate 0.2), 2.5 s from 1 min
      orders: {dist: exponential, rate: 0.2, spawn: pack_order}

    tasks:
      pack_order:
        service: packing
        resource: packers
        payload: {event_type: order_packed}

    # The packers' capacity and queue every 10 seconds, to see each change land
    stats: minimal

    scenario:
      - {at: 30, path: Shop.resources.packers.current_cap, value: 2}
      - {at: 1 min, path: Shop.arrival.orders.rate, value: 0.4}
      - {at: 2 min, path: Shop.resources.packers.current_cap, value: 1}

    run: {until: 3 min}
    ```

=== "Builder"

    `add_scenario` takes the same steps as a list of mappings, as [Vary Arrivals by Time](../../how-to/modelling/time-varying-arrivals.md#steps) shows.

=== "Low-level"

    `run_scenario` takes the same steps as a list of mappings, and runs as a SimPy process, as [Vary Arrivals by Time](../../how-to/modelling/time-varying-arrivals.md#steps) shows.

The builder and the low-level API take the same steps, as a list of mappings. [Vary Arrivals by Time](../../how-to/modelling/time-varying-arrivals.md#steps) shows one schedule in each API.

A scenario is not a connector. It is a SimPy process that waits on the simulation clock, so each step lands at exactly its `at`, on every run and at any `factor`, including 0. Its steps follow these rules, and [Vary Arrivals by Time](../../how-to/modelling/time-varying-arrivals.md#boundaries) shows each case:

- A step applies before every other event at its time, so an arrival gap drawn at that moment uses the new value.
- Steps at the same time apply in the order written.
- A step at or after `until` never applies.
- A scenario's paths and values are checked before the run, as [Stability and Limits](#stability-and-limits) says.

A step also turns an arrival on or off, as a task's `activate` and `deactivate` do: `activate` or `deactivate` takes an arrival name, or a list of them, in place of `path` and `value`. Each must be an arrival with a `spawn`, and a step that has both a `path` and a switch is refused when the blueprint loads. A `record` on such a step publishes a label with no path, old or new value, so name the arrival in the `record`. Here the phone line closes at one minute and opens again at two, while web orders keep arriving:

=== "YAML"

    ```yaml title="docs/snippets/yaml/scenario_switch.yaml" hl_lines="20 21"
    # A scenario step that turns an arrival off and on: the phone line closes at 1 min
    # and opens again at 2 min, while web orders keep arriving.
    #
    # Run it with: desflow run docs/snippets/yaml/scenario_switch.yaml

    simulation: {sim_id: Shop, factor: 0, random_seed: 3}

    egress:
      - {type: Console}

    arrivals:
      web_orders: {dist: exponential, mean: 20 s, spawn: place_order}
      phone_orders: {dist: exponential, mean: 20 s, spawn: place_order}

    tasks:
      place_order:
        payload: {event_type: order_placed}

    scenario:
      - {at: 1 min, deactivate: phone_orders}
      - {at: 2 min, activate: phone_orders}

    run: {until: 3 min}
    ```

=== "Builder"

    `add_step(60, deactivate="phone_orders")` and `add_step(120, activate="phone_orders")` add the same steps, and `add_scenario` takes `activate` and `deactivate` in its mappings.

=== "Low-level"

    A low-level model has no arrival sources to turn on or off: its arrivals are SimPy processes of its own, which stop themselves. `run_scenario` takes `switch`, a function of the names and `True` or `False`, which the builder passes.

No phone order arrives between 60 and 120 seconds:

<!-- records: scenario-switch -->
```text
[EVT] {'sim_ts': 18.264006173899638, 'timestamp': '...', 'key': 'phone_orders-1', 'task': 'place_order', 'instance': 1, 'value': {'event_type': 'order_placed'}}
[EVT] {'sim_ts': 19.85578493577281, 'timestamp': '...', 'key': 'phone_orders-2', 'task': 'place_order', 'instance': 2, 'value': {'event_type': 'order_placed'}}
[EVT] {'sim_ts': 139.70428939404243, 'timestamp': '...', 'key': 'phone_orders-3', 'task': 'place_order', 'instance': 12, 'value': {'event_type': 'order_placed'}}
[EVT] {'sim_ts': 160.45539863386455, 'timestamp': '...', 'key': 'phone_orders-4', 'task': 'place_order', 'instance': 13, 'value': {'event_type': 'order_placed'}}
[EVT] {'sim_ts': 162.24733156198488, 'timestamp': '...', 'key': 'phone_orders-5', 'task': 'place_order', 'instance': 15, 'value': {'event_type': 'order_placed'}}
[EVT] {'sim_ts': 175.39337133463846, 'timestamp': '...', 'key': 'phone_orders-6', 'task': 'place_order', 'instance': 16, 'value': {'event_type': 'order_placed'}}
```

`LocalIngress` waits on the wall clock instead, and an unknown path is only logged when it is due. A scenario and an ingress connector can run together, so a scripted baseline can run while an operator changes values over Kafka. When both change the same path, the later write wins.

### Repeat a Step Every Day

A step with `daily`, a time of day, in place of `at` applies every day at that time. `days` limits it to some days: a day from `mon` to `sun`, a range such as `mon-fri`, or a list of them. This desk has two clerks from 09:00 to 17:00 on weekdays, one on Saturday morning, and nobody at other times:

=== "YAML"

    ```yaml title="docs/snippets/yaml/opening_hours.yaml:daily"
    scenario:
      - {daily: "09:00", days: mon-fri, path: Desk.resources.clerks.current_cap, value: 2}
      - {daily: "17:00", days: mon-fri, path: Desk.resources.clerks.current_cap, value: 0}
      - {daily: "09:00", days: [sat], path: Desk.resources.clerks.current_cap, value: 1}
      - {daily: "12:00", days: [sat], path: Desk.resources.clerks.current_cap, value: 0}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/hours_incidents_skills.py:daily-builder"
    CLERKS = "Desk.resources.clerks.current_cap"
    desk = SimulationContext(
        sim_id="Desk",
        factor=0,
        random_seed=4,
        logical_start_time=datetime(2026, 3, 2),  # a Monday
        timezone="Australia/Sydney",
    )
    desk.add_resource("clerks", current_cap=0, max_cap=2)
    desk.add_step(daily="09:00", days="mon-fri", path=CLERKS, value=2)
    desk.add_step(daily="17:00", days="mon-fri", path=CLERKS, value=0)
    desk.add_step(daily="09:00", days=["sat"], path=CLERKS, value=1)
    desk.add_step(daily="12:00", days=["sat"], path=CLERKS, value=0)
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/hours_incidents_skills.py:daily-low-level"
    env = DynamicRealtimeEnvironment(
        factor=0, logical_start_time=datetime(2026, 3, 2), timezone="Australia/Sydney"
    )
    env.registry.register_sim_parameter(
        SimParameter(
            sim_id="Desk", resources={"clerks": CapacityConfig(current_cap=0, max_cap=2)}
        )
    )
    clerks = DynamicResource(env, "Desk", "clerks")
    steps = [
        {"daily": "09:00", "days": "mon-fri", "path": CLERKS, "value": 2},
        {"daily": "17:00", "days": "mon-fri", "path": CLERKS, "value": 0},
    ]
    env.process(run_scenario(env, steps, until=14 * DAY))
    env.run(until=14 * DAY)
    ```

The times are those of the clocks in the simulation's `timezone`, so 09:00 stays 09:00 when summer time starts or ends. A daily step needs `logical_start_time`, because without it the run has no date. It also needs an end, `until`. With a `drain`, daily steps go on after `until` until the model is empty, so a closed desk opens again and serves the requests that still wait.

### Random Incidents

An incident is a fault that comes at random, lasts for a drawn time and ends, again and again: a payment provider that answers slowly, or a till out of order. A scenario step changes a value at a time you choose, and an incident at times that the seed draws:

=== "YAML"

    ```yaml title="docs/snippets/yaml/incidents.yaml:incidents"
    incidents:
      slow_payments:
        targets: [Shop.service.pay]
        # from the end of one to the start of the next
        every: {dist: exponential, mean: 3 h}
        lasts: {dist: lognormal, mean: 20 min, std: 10 min}
        factor: 5  # each payment takes five times as long
        record: {cause: payment provider}
      till_down:
        targets: [Shop.resources.north.current_cap, Shop.resources.south.current_cap]
        hits: 1  # one of the two, drawn each time
        active: true  # the default; false starts the run with it off
        every: {dist: exponential, mean: 4 h}
        lasts: {dist: uniform, low: 15 min, high: 45 min}
        value: 1
    ```

=== "Builder"

    ```python title="docs/snippets/pages/hours_incidents_skills.py:incident-builder"
    shop = SimulationContext(sim_id="Shop", factor=0, random_seed=2)
    shop.add_resource("north", current_cap=2, max_cap=2)
    shop.add_resource("south", current_cap=2, max_cap=2)
    shop.add_service("pay", dist="exponential", mean="40 s")
    shop.add_incident(
        "slow_payments",
        targets=["Shop.service.pay"],
        every={"dist": "exponential", "mean": "3 h"},
        lasts={"dist": "lognormal", "mean": "20 min", "std": "10 min"},
        factor=5,  # each payment takes five times as long
        record={"cause": "payment provider"},
    )
    shop.add_incident(
        "till_down",
        targets=["Shop.resources.north.current_cap", "Shop.resources.south.current_cap"],
        hits=1,  # one of the two, drawn each time
        every={"dist": "exponential", "mean": "4 h"},
        lasts={"dist": "uniform", "low": "15 min", "high": "45 min"},
        value=1,
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/hours_incidents_skills.py:incident-low-level"
    env = DynamicRealtimeEnvironment(factor=0)
    slow = IncidentConfig(
        targets=["Shop.service.pay"],
        every=DistributionConfig(dist="exponential", rate=1 / 10800),
        lasts=DistributionConfig(dist="uniform", low=900, high=2700),
        factor=5,
    )
    env.registry.register_sim_parameter(
        SimParameter(
            sim_id="Shop",
            service={"pay": DistributionConfig(dist="exponential", rate=1 / 40)},
            incidents={"slow_payments": slow},
        )
    )
    # Its timer alone does not keep a run going
    env.start_internal(run_incident(env, "Shop", "slow_payments", slow, Sampler(seed=2)))
    env.run(until=DAY)
    ```

- **`every` and `lasts`:** two distributions. `every` is the time from the end of one incident to the start of the next.
- **`factor`:** multiplies each time drawn from its `targets`, which are services or arrivals, such as `Shop.service.pay`.
- **`value`:** sets its `targets`, which are registry paths. At the end each gets back the value it had, unless something else changed it meanwhile. An incident has either a `factor` or a `value`.
- **`hits`:** how many of the targets each incident takes, drawn when it starts. Left out, it takes all of them.
- **`active`:** `active: false` starts the run with the incident off. A step or a message then turns it on at `Shop.incidents.slow_payments.active`. The two distributions are live as well, such as `Shop.incidents.slow_payments.every.mean`.

Each start and each end publishes a [label](#record-what-a-change-was-for) for every target, with the incident's name, the `phase` (`start` or `end`) and what `record` holds. For a machine that breaks down and is repaired, use [Breakdowns](../../how-to/modelling/breakdowns.md), which also interrupt the work in progress.

### Record What a Change Was For

A detector or an agent that watches the data is scored against what really happened. A scenario step with a `record` publishes a **ground-truth record** of it: `stream_type: "label"`, with the step's `path`, the value before (`old`) and after (`new`), and the step's `record` mapping as `label`. A step can have a `record` and no `path`, for something that happened outside the model, and then `path`, `old` and `new` are null.

=== "YAML"

    ```yaml title="docs/snippets/yaml/ground_truth.yaml:record"
    scenario:
      # Changes the rate and publishes a ground-truth record of the change
      - at: 30
        path: Shop.arrival.orders.rate
        value: 1.5
        record: {fault: order_surge, cause: flash sale}
      # A record with no change, such as a fault planted outside the model
      - at: 45
        record: {fault: label_printer_offline}
    ```

=== "Builder"

    `add_scenario` takes the same steps, `record` included. A process publishes a label itself with `context.env.publish_label(label, path=..., old=..., new=...)`.

=== "Low-level"

    `run_scenario` takes the same steps, `record` included. A process publishes a label itself with `env.publish_label(label, path=..., old=..., new=...)`.

Labels go only to sinks with `when: labels`, and those sinks receive nothing else. The labels therefore never reach the pipeline under test, and a scorer reads them apart from the data. [Choose What Each Sink Gets](egress.md#choose-what-each-sink-gets) shows the sinks of this blueprint.

![A scenario step at 30 seconds updates the registry, which raises the order rate the data sink sees, and publishes a label with path, old, new and label to the when: labels sink only](../../assets/diagrams/ground-truth.png)

The labels sink writes one file per batch under `labels/`, such as `labels/labels_1a2b3c4d.jsonl`, with one line per label:

<!-- records: label-records -->
```text
{"stream_type":"label","sim_ts":30.0,"timestamp":"...","path":"Shop.arrival.orders.rate","old":0.5,"new":1.5,"label":{"fault":"order_surge","cause":"flash sale"}}
{"stream_type":"label","sim_ts":45.0,"timestamp":"...","path":null,"old":null,"new":null,"label":{"fault":"label_printer_offline"}}
```

In Python, `env.publish_label(label, path=..., old=..., new=...)` publishes one, and `add_egress(sink, when="labels")` or `setup_egress(..., labels=[...])` makes a labels sink, as the [measuring example](../results/statistics.md#example-measuring-a-run) shows.

---

## How It Works

**Registration.** `run()`, or `register_sim_parameter` in the low-level API, flattens the `SimParameter` into the registry. The registry holds one `DynamicValue` per path, with the value and a change signal. Beside them, it keeps the configuration objects that the paths belong to, such as each `DistributionConfig`.

**An update.** `registry.update(path, value)` and `registry.change(path, value)` apply one change by the same checks. `update` logs a refused value, and `change` raises `ParamRejected`. The checks run in order, and an accepted value reaches the parts that read it:

![An update from an ingress connector, a scenario or a process passes the checks in order, then the registry stores the value and updates the parameter's config; the sampler, the resources, stores and containers, waiting processes and the on_change callbacks follow](../../assets/diagrams/registry-update.png)

- A path that does not exist is logged as a warning, and the update is ignored.
- A value of another type is converted to the type the path holds, so the string `"5"` sent to an integer path becomes 5. Python's conversion is used, so 2.5 sent to an integer path becomes 2. A value that cannot be converted is logged as an error and ignored.
- A distribution parameter is checked on a copy of its configuration, by the rules used at build. One out of range is logged as an error, and the old value stays.
- A `current_cap` outside 0 to `max_cap`, or a container `level` outside 0 to `current_cap`, is stored clamped to that range, with a warning. A lower `max_cap` clamps the stored `current_cap` the same way.
- A value equal to the current one gives no change signal.
- Otherwise the value is stored, and the attribute of the configuration object is set too, found by splitting the path at its last dot: `Shop.service.packing.mean` sets `mean` on the object at `Shop.service.packing`. The `Sampler` reads that object at every draw, so it sees the new value.
- Then each `on_change` callback receives the change, in the order they were added; a callback that raises is logged and the others still run.

**Change Signal.** Each value has a SimPy `Store` with one slot as its signal. An update puts a token in it if it is empty, and `wait_for_change()` waits for that token. The slot holds one token, so several changes before a waiter wakes give one signal, and only one waiting process takes it. Resources, stores and containers already wait on their own paths, and a token that your process takes does not reach them. Wait only on paths that nothing else waits on, such as variables:

=== "YAML"

    Waiting on a change needs process code: a process function listed under `processes` waits on `context.env.registry` in the same way, as [Processes](../tasks-and-processes/processes.md#a-process) shows for a process.

=== "Builder"

    A builder process waits on `context.env.registry` in the same way, as [Processes](../tasks-and-processes/processes.md#a-process) shows for a process.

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

A container's level also changes with every put and get. The registry keeps that level, so a reader sees it, but does not signal the container again.

---

## Under Live Changes

What follows a change:

- **Distributions.** The next draw uses the new value. The arrival already being waited for keeps its gap, and a task that has drawn its service time keeps it.
- **Resources, stores and containers.** The capacity follows at once, and a container's level follows its path, as [Resources](../resources/units-and-queues.md#under-live-changes) and [Stores and Containers](../model-parts/stores-and-containers.md#under-live-changes) describe.
- **Variables.** The new value is stored, and a process reads it with `env.registry.get(path).value`.

A change is easiest to see in the telemetry. With `stats: minimal`, the scenario above shows the second packer land:

<!-- records: change-lands -->
```text
[TEL] {'sim_ts': 20.0, 'timestamp': '...', 'path_id': 'Shop.stats.resources.packers.capacity', 'value': 1}
[TEL] {'sim_ts': 30.0, 'timestamp': '...', 'path_id': 'Shop.stats.resources.packers.capacity', 'value': 1}
[TEL] {'sim_ts': 40.0, 'timestamp': '...', 'path_id': 'Shop.stats.resources.packers.capacity', 'value': 2}
```

The reading at 30 seconds still shows 1. The resource applies a change within the same simulation instant, but after the step that made it. The reading was taken before that. The builder publishes the same readings with `with_stats`:

=== "YAML"

    `stats: minimal` in the blueprint above publishes these readings every 10 seconds.

=== "Builder"

    ```python title="docs/snippets/pages/live_parameters.py:telemetry"
    # The packers' capacity, in use, queue and utilization every 2 seconds
    app.with_stats("minimal", interval=2.0)
    ```

=== "Low-level"

    `env.setup_stats("Shop", "minimal", interval=2.0)` publishes the same readings, as [Statistics](../results/statistics.md) shows.

---

## Stability and Limits

- **An unknown path is a warning, not an error,** for an ingress message or a process that calls `update`; `change` raises `ParamRejected`. The paths of a scenario and of every `on:` action, and a scenario's values, are checked when the model loads.
- **A scenario's values are checked before the run.** Every path and value of a blueprint's scenario is checked against the model's registry when the file loads, so a misspelt path, a path on a family member the family can never have (`desk[7]` of a family with `members: 2` that no task picks by `key`), or a refused value stops the load with its line. A member that a task can make at its first use is accepted, and a step on it before it is made ends the run with `KeyError`. `start()` checks them again with its overrides, and that is where a builder model's scenario is checked. A run still stops with `ParamRejected` at a step's time when an ingress message, an `on:` action or a process has changed a related value before the step, because the check cannot know those values. A low-level `run_scenario` checks nothing in advance, so it raises `ParamRejected` whenever it reaches a refused value.
- **A family is fixed.** There is no path that turns a `normal` into an `exponential`. That is a new model.
- **Several changes, one signal.** A process waiting on a path wakes once for several changes made before it runs, and reads the latest value.
- **Ingress lands on the wall clock.** A message's change lands at whatever simulation time the run has reached when it arrives. A change that must happen at an exact simulation time needs a scenario step.
