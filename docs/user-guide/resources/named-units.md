# Named Units: Skills, Speeds and Hours

Ana is fast, Ben is new, and Cy starts at noon. When people or machines differ, give them names. Then each has a speed, a time on duty and skills of their own, and every record can say who did the work.

---

## Speeds and Working Hours

Write `units` in place of `current_cap`:

=== "YAML"

    ```yaml title="docs/snippets/yaml/named_units.yaml:units"
    simulation: {sim_id: Shop, factor: 0, random_seed: 7}

    resources:
      clerks:
        units:
          ana: {speed: 1.25}  # does 60 seconds of work in 48
          ben: {speed: 0.8}
          cy: {on_duty: false}  # speed 1, and takes no work yet
        choose: longest_idle  # the default; in_order takes the first free one as written

    arrivals:
      orders: {gap: 20, first_at: 0, max_events: 6, spawn: approve}

    tasks:
      approve:
        resource: clerks
        service_time: 60
        payload:
          event_type: approved
          clerk: {gen: expr, expr: unit.name}
          speed: {gen: expr, expr: unit.speed}

    scenario:
      # Cy starts work after a minute, and Ana goes home once she has ended her order
      - {at: 1 min, path: Shop.resources.clerks.units.cy.on_duty, value: true}
      - {at: 1 min, path: Shop.resources.clerks.units.ana.on_duty, value: false}

    run: {until: 10 min}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/named_units.py:builder"
    app = SimulationContext(sim_id="Shop", factor=0.0, random_seed=7)
    app.add_resource(
        "clerks",
        units={
            "ana": Unit(speed=1.25),  # does 60 seconds of work in 48
            "ben": Unit(speed=0.8),
            "cy": Unit(on_duty=False),  # speed 1, and takes no work yet
        },
        choose="longest_idle",  # the default; in_order takes the first free one as written
    )
    app.add_scenario(
        [
            # Cy starts work after a minute, and Ana goes home once she has ended her order
            {
                "at": "1 min",
                "path": "Shop.resources.clerks.units.cy.on_duty",
                "value": True,
            },
            {
                "at": "1 min",
                "path": "Shop.resources.clerks.units.ana.on_duty",
                "value": False,
            },
        ]
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/named_units.py:low-level"
    env = DynamicRealtimeEnvironment(factor=0.0)
    clerks = UnitResource(
        env, "Shop", "clerks", units={"ana": Unit(speed=1.25), "ben": Unit(speed=0.8)}
    )
    served = []


    def approve(order_id):
        with clerks.request() as request:
            yield request
            clerk = request.unit  # a ResourceUnit, with its name and its present speed
            yield env.timeout(60 / clerk.speed)  # the process divides the time itself
            served.append((order_id, clerk.name, env.now))


    for number in range(1, 4):
        env.process(approve(f"orders-{number}"))
    env.run()
    print(served)
    ```

The first order goes to Ana, who needs 48 seconds and then takes the third. Ben needs 75 seconds for the second. After a minute Cy starts and takes the fourth at once. Ana finishes her order at 96 seconds and goes home.

| Setting | What it means |
|---|---|
| `speed` | 1.25 does 60 seconds of work in 48. The default is 1 |
| `on_duty` | whether the unit takes work. One that goes off duty finishes its order first |
| `skills` | what the unit can do, as the next part shows |

A task reads who serves it as `unit.name` and `unit.speed`.

---

## Skills

Ana repairs phones and laptops, and Ben only phones. The task says with `skill` what it needs:

=== "YAML"

    ```yaml title="docs/snippets/yaml/skills.yaml:skills"
    simulation: {sim_id: Shop, factor: 0, random_seed: 30}

    resources:
      technicians:
        units:
          ana: {skills: [phone, laptop]}
          ben: {skills: [phone]}
          cy: {}  # no skills written: does everything
        choose: fewest_skills  # keeps Ana and Cy free for the work that needs them

    arrivals:
      repairs:
        gap: 10
        first_at: 0
        max_events: 6
        attributes:
          device: {gen: one_of, choices: [phone, laptop]}
        spawn: repair

    tasks:
      repair:
        resource: technicians
        skill: attr.device  # an expression; write a fixed skill as "'laptop'"
        service_time: 60
        payload:
          event_type: repaired
          device: {gen: attr, name: device}
          technician: {gen: expr, expr: unit.name}

    run: {until: 10 min}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/hours_incidents_skills.py:skills-builder"
    app = SimulationContext(sim_id="Shop", factor=0, random_seed=30)
    app.add_resource(
        "technicians",
        units={
            "ana": Unit(skills=["phone", "laptop"]),
            "ben": Unit(skills=["phone"]),
            "cy": Unit(),  # no skills written: does everything
        },
        choose="fewest_skills",
    )


    @app.task(resource_id="technicians", skill="attr.device", service_time=60)
    def repair(task_id):
        return {"event_type": "repaired"}
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/hours_incidents_skills.py:skills-low-level"
    env = DynamicRealtimeEnvironment(factor=0)
    technicians = UnitResource(
        env,
        "Shop",
        "technicians",
        units={"ana": Unit(skills=["phone", "laptop"]), "ben": Unit(skills=["phone"])},
        choose="fewest_skills",
    )


    def fix(device):
        with technicians.request(skill=device) as request:
            yield request
            yield env.timeout(60)
            print(device, request.unit.name, env.now)


    for device in ("phone", "laptop", "laptop", "phone"):
        env.process(fix(device))
    env.run()
    ```

A repair that waits for Ana does not hold up the ones behind it. In the YAML model the fourth repair is a laptop and the fifth a phone. Ben is free at 60 seconds and takes the fifth, while the fourth still waits.

- A unit without `skills` can do everything. A task without `skill` can go to anybody.
- `skill` is an expression. `attr.device` reads the device of the order. A fixed skill needs quotes within quotes: `"'laptop'"`.
- A skill that nobody has stops the run, because the order would wait for ever.

---

## Who Takes the Next Order?

When several are free, `choose` decides:

| Value | Who |
|---|---|
| `longest_idle` | who has been free the longest. This is the default |
| `in_order` | the first in your list |
| `fastest` | who has the highest speed |
| `least_busy` | who has worked the smallest share of the time on duty |
| `fewest_skills` | who can do the least, so that the others stay free for special work |

---

## Good to Know

- **A new speed counts from the next order.** After an interruption, the rest of the work is done at the speed of whoever takes it over.
- **With several resources**, the slowest one sets the speed. A task with a `skill` can use only one resource: `resource: [clerks, till]` beside `skill` is refused.
- **Capacity follows from who is on duty**, so you cannot set it. The paths are `<sim_id>.resources.<name>.units.<unit>.speed` and `.on_duty`.
- **Each unit reports** its own `capacity`, `in_use` and `utilization`, such as `Shop.stats.units.clerks.ana.utilization`.
- **A [breakdown](priority-and-preemption.md#breakdowns) stops all of them**, and `keep` keeps a place for the next task, not the same person.
- `units` does not go together with `family` or `type`.
- `desflow explain` cannot estimate the waits, because its formulas need equal units. Use [`replicate`](../results/replications.md).

---

## Example: Open Orders

When will the orders that are in the shop now be done? The run starts with [open work](../time-and-pacing/open-work.md#list-the-open-orders): Ana and Ben have each begun an order, and two more wait. Cy comes to help after 25 minutes. It needs no other service and ends on its own.

=== "YAML"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get open-orders --api yaml
        cd open-orders/yaml

        # 3. Run it
        desflow run open_orders.yaml
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get open-orders --api yaml
        cd open-orders/yaml

        # 3. Run it
        desflow run open_orders.yaml
        ```

    ```yaml title="examples/yaml/open_orders.yaml:open"
    resources:
      clerks:
        units:
          ana: {speed: 1.25}  # does 10 minutes of work in 8
          ben: {speed: 0.8}
          cy: {on_duty: false}

    start_state:
      entities:
        - {key: open-1, task: approve, in_service: 2 min, unit: ana}
        - {key: open-2, task: approve, in_service: 4 min, unit: ben}
        - {key: open-3, task: approve, waiting: 20 min}
        - {key: open-4, task: approve, waiting: 5 min}
    ```

    ```yaml title="examples/yaml/open_orders.yaml:approve"
    tasks:
      approve:
        resource: clerks
        service_time: 10 min
        payload:
          event_type: order_approved
          clerk: {gen: expr, expr: unit.name}

    scenario:
      # Cy starts work
      - {at: 25 min, path: Shop.resources.clerks.units.cy.on_duty, value: true}
    ```

    The whole file is [`examples/yaml/open_orders.yaml`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/yaml/open_orders.yaml).

=== "Builder"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get open-orders --api builder
        cd open-orders/builder

        # 3. Run it
        uv run --no-project --with desflow open_orders_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get open-orders --api builder
        cd open-orders/builder

        # 3. Run it
        python open_orders_example.py
        ```

    ```python title="examples/builder/open_orders_example.py:open"
    app.add_resource(
        "clerks",
        units={
            "ana": Unit(speed=1.25),  # does 10 minutes of work in 8
            "ben": Unit(speed=0.8),
            "cy": Unit(on_duty=False),
        },
    )
    app.add_start_state(
        [
            {"key": "open-1", "task": "approve", "in_service": "2 min", "unit": "ana"},
            {"key": "open-2", "task": "approve", "in_service": "4 min", "unit": "ben"},
            {"key": "open-3", "task": "approve", "waiting": "20 min"},
            {"key": "open-4", "task": "approve", "waiting": "5 min"},
        ]
    )
    # Cy starts work
    app.add_scenario(
        [{"at": "25 min", "path": "Shop.resources.clerks.units.cy.on_duty", "value": True}]
    )


    approved = Template(
        {"event_type": "order_approved", "clerk": {"gen": "expr", "expr": "unit.name"}},
        name="tasks.approve",
    )


    @app.task(resource_id="clerks", service_time="10 min")
    def approve(task_id):
        """Approves one order."""
        return approved
    ```

    The whole file is [`examples/builder/open_orders_example.py`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/builder/open_orders_example.py).

=== "Low-level"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get open-orders --api low-level
        cd open-orders/low-level

        # 3. Run it
        uv run --no-project --with desflow open_orders_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get open-orders --api low-level
        cd open-orders/low-level

        # 3. Run it
        python open_orders_example.py
        ```

    ```python title="examples/low-level/open_orders_example.py:open"
    UNITS = {
        "ana": Unit(speed=1.25),  # does 10 minutes of work in 8
        "ben": Unit(speed=0.8),
        "cy": Unit(on_duty=False),
    }
    # The orders in service come first, so Ana and Ben take them. The others wait in the
    # order of their arrival.
    IN_SERVICE = {"open-1": 120, "open-2": 240}
    WAITING = ["open-3", "open-4"]


    def approve(env, clerks, key, task_id, passed=0, new=True):
        """Approves one order, whose service has gone on for `passed` seconds."""

        def publish(value):
            env.publish_event(key, value, task="approve", instance=task_id)

        if new:
            publish({"status": "queued"})
        with clerks.request() as request:
            yield request
            publish({"status": "started"})
            yield env.timeout(WORK / request.unit.speed - passed)
            publish({"event_type": "order_approved", "clerk": request.unit.name})


    def start_cy(env):
        """Cy starts work after 25 minutes."""
        yield env.timeout(1500)
        env.registry.update("Shop.resources.clerks.units.cy.on_duty", True)


    def processes(env, sampler, clerks):
        """The open orders, then the arrivals and the change."""
        numbers = itertools.count()
        in_service = [
            approve(env, clerks, key, next(numbers), passed, new=False)
            for key, passed in IN_SERVICE.items()
        ]
        waiting = [approve(env, clerks, key, next(numbers), new=False) for key in WAITING]
        arrivals = order_generator(env, sampler, clerks, numbers)
        return [*in_service, *waiting, arrivals, start_cy(env)]
    ```

    The whole file is [`examples/low-level/open_orders_example.py`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/low-level/open_orders_example.py).

Ana approves the third order after 14 minutes, and Ben the fourth after 21. New orders arrive all the while, and wait behind the four.
