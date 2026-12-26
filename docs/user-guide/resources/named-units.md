# Worker Skills, Speeds and Hours

Ana is fast, Ben is new, and Cy starts at noon. When people or machines differ, give them names. desflow calls them **named units**. Each has a speed, a time on duty and skills of their own, and every record can say who did the work.

---

## Speeds and Working Hours

Write `units` in place of `current_cap`:

=== "YAML"

    ```yaml title="docs/snippets/yaml/named_units.yaml:units"
    simulation: {sim_id: Shop, factor: 0, random_seed: 7}

    resources:
      packers:
        units:
          ana: {speed: 1.25}  # does 60 seconds of work in 48
          ben: {speed: 0.8}
          cy: {on_duty: false}  # speed 1, and takes no work yet
        choose: longest_idle  # the default; in_order takes the first free one as written

    arrivals:
      orders: {gap: 20, first_at: 0, max_events: 6, spawn: pack_order}

    tasks:
      pack_order:
        resource: packers
        service_time: 60
        payload:
          event_type: order_packed
          packer: {gen: expr, expr: unit.name}
          speed: {gen: expr, expr: unit.speed}

    scenario:
      # Cy starts work after a minute, and Ana goes home once she has ended her order
      - {at: 1 min, path: Shop.resources.packers.units.cy.on_duty, value: true}
      - {at: 1 min, path: Shop.resources.packers.units.ana.on_duty, value: false}

    run: {until: 10 min}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/named_units.py:builder"
    app = SimulationContext(sim_id="Shop", factor=0.0, random_seed=7)
    app.add_resource(
        "packers",
        units={
            "ana": Unit(speed=1.25),  # does 60 seconds of work in 48
            "ben": Unit(speed=0.8),
            "cy": Unit(on_duty=False),  # speed 1, and takes no work yet
        },
        choose="longest_idle",  # the default; in_order takes the first free one as written
    )
    # Cy starts work after a minute, and Ana goes home once she has ended her order
    app.add_step(
        at="1 min",
        path="Shop.resources.packers.units.cy.on_duty",
        value=True,
    )
    app.add_step(
        at="1 min",
        path="Shop.resources.packers.units.ana.on_duty",
        value=False,
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/named_units.py:low-level"
    env = DynamicRealtimeEnvironment(factor=0.0)
    packers = UnitResource(
        env, "Shop", "packers", units={"ana": Unit(speed=1.25), "ben": Unit(speed=0.8)}
    )
    served = []


    def pack_order(order_id):
        with packers.request() as request:
            yield request
            packer = request.unit  # a ResourceUnit, with its name and its present speed
            yield env.timeout(60 / packer.speed)  # the process divides the time itself
            served.append((order_id, packer.name, env.now))


    for number in range(1, 4):
        env.process(pack_order(f"orders-{number}"))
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

Ana packs standard and fragile orders, and Ben only standard ones. The task says with `skill` what it needs:

=== "YAML"

    ```yaml title="docs/snippets/yaml/skills.yaml:skills"
    simulation: {sim_id: Shop, factor: 0, random_seed: 4}

    resources:
      packers:
        units:
          ana: {skills: [standard, fragile]}
          ben: {skills: [standard]}
          cy: {}  # no skills written: does everything
        choose: fewest_skills  # keeps Ana and Cy free for the work that needs them

    arrivals:
      orders:
        gap: 10
        first_at: 0
        max_events: 6
        attributes:
          kind: {gen: one_of, choices: [standard, fragile]}
        spawn: pack_order

    tasks:
      pack_order:
        resource: packers
        skill: attr.kind  # an expression; write a fixed skill as "'fragile'"
        service_time: 60
        payload:
          event_type: order_packed
          kind: {gen: attr, name: kind}
          packer: {gen: expr, expr: unit.name}

    run: {until: 10 min}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/hours_incidents_skills.py:skills-builder"
    app = SimulationContext(sim_id="Shop", factor=0, random_seed=4)
    app.add_resource(
        "packers",
        units={
            "ana": Unit(skills=["standard", "fragile"]),
            "ben": Unit(skills=["standard"]),
            "cy": Unit(),  # no skills written: does everything
        },
        choose="fewest_skills",
    )


    @app.task(resource_id="packers", skill="attr.kind", service_time=60)
    def pack_order(task_id):
        return {"event_type": "order_packed"}
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/hours_incidents_skills.py:skills-low-level"
    env = DynamicRealtimeEnvironment(factor=0)
    packers = UnitResource(
        env,
        "Shop",
        "packers",
        units={
            "ana": Unit(skills=["standard", "fragile"]),
            "ben": Unit(skills=["standard"]),
        },
        choose="fewest_skills",
    )


    def pack(kind):
        with packers.request(skill=kind) as request:
            yield request
            yield env.timeout(60)
            print(kind, request.unit.name, env.now)


    for kind in ("standard", "fragile", "fragile", "standard"):
        env.process(pack(kind))
    env.run()
    ```

An order that waits for Ana does not hold up the ones behind it. In the YAML model the fourth order is fragile and the fifth is standard. Ben is free at 60 seconds and takes the fifth, while the fourth still waits.

- A unit without `skills` can do everything. A task without `skill` can go to anybody.
- `skill` is an expression. `attr.kind` reads the kind of the order. A fixed skill needs quotes within quotes: `"'fragile'"`.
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
- **With several resources**, the slowest one sets the speed. A task with a `skill` can use only one resource: `resource: [packers, bench]` beside `skill` is refused.
- **Capacity follows from who is on duty**, so you cannot set it. The paths are `<sim_id>.resources.<name>.units.<unit>.speed` and `.on_duty`.
- **Each unit reports** its own `capacity`, `in_use` and `utilization`, such as `Shop.stats.units.packers.ana.utilization`.
- **A [breakdown](../../how-to/modelling/breakdowns.md) stops all of them**, and `keep` keeps a place for the next task, not the same person.
- `units` does not go together with `family` or `type`.
- `desflow explain` cannot estimate the waits, because its formulas need equal units. Use [`replicate`](../results/replications.md).

A whole example with named packers is [Example: Open Orders](../time-and-pacing/open-work.md#example-open-orders).
