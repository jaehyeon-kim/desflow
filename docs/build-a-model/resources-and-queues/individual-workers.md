# Individual Workers

The units of a resource can differ. A **named unit** has a name, a speed, a time on duty and skills, and each record can name the unit that did the work.

---

## Speeds and Working Hours

Write `units` in place of `current_cap`:

=== "YAML"

    ```yaml title="docs/snippets/full/named-units/speeds.yaml:units"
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

    ```python title="docs/snippets/full/named-units/speeds.py:units"
    app = SimulationContext(sim_id="Shop", factor=0, random_seed=7)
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

    ```python title="docs/snippets/full/named-units/speeds_low_level.py:units"
    packers = UnitResource(
        env,
        "Shop",
        "packers",
        units={
            "ana": Unit(speed=1.25),  # does 60 seconds of work in 48
            "ben": Unit(speed=0.8),
            "cy": Unit(on_duty=False),  # speed 1, and takes no work yet
        },
    )

    def pack_order(env, key):
        with packers.request() as request:
            yield request
            packer = request.unit  # a ResourceUnit, with its name and its present speed
            speed = packer.speed
            yield env.timeout(60 / speed)  # the process divides the time itself
        value = {"event_type": "order_packed", "packer": packer.name, "speed": speed}
        env.publish_event(key, value)

    def change_shift(env):
        yield env.timeout(60)
        env.registry.update("Shop.resources.packers.units.cy.on_duty", True)
        # Ana goes home once she has ended her order
        env.registry.update("Shop.resources.packers.units.ana.on_duty", False)
    ```

The first order goes to Ana, who takes 48 seconds and then serves the third. Ben needs 75 seconds for the second. After a minute Cy starts and takes the fourth at once. Ana finishes the order at 96 seconds and goes off duty.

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

    ```yaml title="docs/snippets/full/named-units/skills.yaml:skills"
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

    ```python title="docs/snippets/full/named-units/skills.py:skills"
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
        return packed
    ```

=== "Low-level"

    ```python title="docs/snippets/full/named-units/skills_low_level.py:skills"
    packers = UnitResource(
        env,
        "Shop",
        "packers",
        units={
            "ana": Unit(skills=["standard", "fragile"]),
            "ben": Unit(skills=["standard"]),
            "cy": Unit(),  # no skills written: does everything
        },
        choose="fewest_skills",
    )

    def pack_order(env, key, kind):
        with packers.request(skill=kind) as request:
            yield request
            packer = request.unit.name
            yield env.timeout(60)
        value = {"event_type": "order_packed", "kind": kind, "packer": packer}
        env.publish_event(key, value)
    ```

An order that waits for Ana does not hold up the ones behind it. In the YAML model the fourth order is fragile and the fifth is standard. Ben is free at 60 seconds and takes the fifth, while the fourth still waits.

- A unit without `skills` can do everything. A task without `skill` can go to any unit.
- `skill` is an expression. `attr.kind` reads the kind of the order. A fixed skill needs quotes within quotes: `"'fragile'"`.
- A skill that no unit has stops the run, because the order would wait for ever.

---

## Selection of a Unit

When several are free, `choose` decides:

| Value | Who |
|---|---|
| `longest_idle` | who has been free the longest. This is the default |
| `in_order` | the first in your list |
| `fastest` | who has the highest speed |
| `least_busy` | who has worked the smallest share of the time on duty |
| `fewest_skills` | who can do the least, so that the others stay free for special work |

---

## Rules and Limits

- **A new speed counts from the next order.** After an interruption, the rest of the work is done at the speed of whoever takes it over.
- **With several resources**, the slowest one sets the speed. A task with a `skill` can use only one resource: `resource: [packers, bench]` beside `skill` is refused.
- **Capacity follows from who is on duty**, so you cannot set it. The paths are `<sim_id>.resources.<name>.units.<unit>.speed` and `.on_duty`.
- **Each unit reports** its own `capacity`, `in_use` and `utilization`, such as `Shop.stats.units.packers.ana.utilization`.
- **A [breakdown](model-breakdowns.md) stops all of them**, and `keep` keeps a place for the next task, not the same person.
- `units` does not go together with `family` or `type`.
- `desflow explain` cannot estimate the waits, because its formulas need equal units. Use [`replicate`](../../run-a-study/repeat-the-run/number-of-runs-and-warm-up.md).

A whole example with named packers is [Example: Open Orders](../time-and-run-control/start-with-open-work.md#example-open-orders).

---

## Full Files

??? example "Speeds and Working Hours"

    === "YAML"

        ```yaml title="docs/snippets/full/named-units/speeds.yaml"
        # Speeds and working hours: three named packers with a speed of their own. One of them
        # starts work after a minute, and one goes home then.
        # Run it with: desflow run speeds.yaml
        egress:
          - {type: Console}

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

        ```python title="docs/snippets/full/named-units/speeds.py"
        """Speeds and working hours: three named packers with a speed of their own. One of them
        starts work after a minute, and one goes home then.

        Run it with: python speeds.py
        """

        from desflow import ConsoleEgress, SimulationContext, Unit
        from desflow.values import Template

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=7)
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
        app.add_arrival("orders", gap=20, first_at=0, max_events=6, spawn="pack_order")

        # Who served the order, and how fast
        packed = Template(
            {
                "event_type": "order_packed",
                "packer": {"gen": "expr", "expr": "unit.name"},
                "speed": {"gen": "expr", "expr": "unit.speed"},
            },
            name="tasks.pack_order",
        )


        @app.task(resource_id="packers", service_time=60)
        def pack_order(task_id):
            return packed


        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="10 min")
        ```

    === "Low-level"

        ```python title="docs/snippets/full/named-units/speeds_low_level.py"
        """Speeds and working hours: three named packers with a speed of their own. One of them
        starts work after a minute, and one goes home then.

        Run it with: python speeds_low_level.py
        """

        from desflow import ConsoleEgress, SimulationContext, Unit, UnitResource


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its processes."""

            packers = UnitResource(
                env,
                "Shop",
                "packers",
                units={
                    "ana": Unit(speed=1.25),  # does 60 seconds of work in 48
                    "ben": Unit(speed=0.8),
                    "cy": Unit(on_duty=False),  # speed 1, and takes no work yet
                },
            )

            def pack_order(env, key):
                with packers.request() as request:
                    yield request
                    packer = request.unit  # a ResourceUnit, with its name and its present speed
                    speed = packer.speed
                    yield env.timeout(60 / speed)  # the process divides the time itself
                value = {"event_type": "order_packed", "packer": packer.name, "speed": speed}
                env.publish_event(key, value)

            def change_shift(env):
                yield env.timeout(60)
                env.registry.update("Shop.resources.packers.units.cy.on_duty", True)
                # Ana goes home once she has ended her order
                env.registry.update("Shop.resources.packers.units.ana.on_duty", False)


            def orders(env):
                for number in range(1, 7):
                    env.process(pack_order(env, f"orders-{number}"))
                    yield env.timeout(20)

            return [env.process(orders(env)), env.process(change_shift(env))]


        # The desflow commands read this context
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=7)
        app.add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="10 min")
        ```

??? example "Skills"

    === "YAML"

        ```yaml title="docs/snippets/full/named-units/skills.yaml"
        # Workers with skills: an order waits for a packer who can pack it, while the ones
        # behind it in the queue go on.
        # Run it with: desflow run skills.yaml
        egress:
          - {type: Console}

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

        ```python title="docs/snippets/full/named-units/skills.py"
        """Workers with skills: an order waits for a packer who can pack it, while the ones behind
        it in the queue go on.

        Run it with: python skills.py
        """

        from desflow import ConsoleEgress, SimulationContext, Unit
        from desflow.values import Template, generator

        # Which kind the order was, and who packed it
        packed = Template(
            {
                "event_type": "order_packed",
                "kind": {"gen": "attr", "name": "kind"},
                "packer": {"gen": "expr", "expr": "unit.name"},
            },
            name="tasks.pack_order",
        )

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
            return packed


        app.add_arrival(
            "orders",
            gap=10,
            first_at=0,
            max_events=6,
            spawn="pack_order",
            attributes={
                "kind": generator({"gen": "one_of", "choices": ["standard", "fragile"]})
            },
        )

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="10 min")
        ```

    === "Low-level"

        ```python title="docs/snippets/full/named-units/skills_low_level.py"
        """Workers with skills: an order waits for a packer who can pack it, while the ones behind
        it in the queue go on.

        Run it with: python skills_low_level.py
        """

        from desflow import ConsoleEgress, SimulationContext, Unit, UnitResource

        KINDS = ["standard", "fragile"]


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""

            packers = UnitResource(
                env,
                "Shop",
                "packers",
                units={
                    "ana": Unit(skills=["standard", "fragile"]),
                    "ben": Unit(skills=["standard"]),
                    "cy": Unit(),  # no skills written: does everything
                },
                choose="fewest_skills",
            )

            def pack_order(env, key, kind):
                with packers.request(skill=kind) as request:
                    yield request
                    packer = request.unit.name
                    yield env.timeout(60)
                value = {"event_type": "order_packed", "kind": kind, "packer": packer}
                env.publish_event(key, value)


            def orders(env):
                # The random stream that the YAML and the Builder file draw the kind from
                stream = sampler.generator("arrivals.orders.attributes.kind")
                for number in range(1, 7):
                    kind = KINDS[stream.integers(len(KINDS))]
                    env.process(pack_order(env, f"orders-{number}", kind))
                    yield env.timeout(10)

            return [env.process(orders(env))]


        # The desflow commands read this context
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=4)
        app.add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="10 min")
        ```
