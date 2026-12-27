# Start Entities

By default an arrival starts one entity after another, from the beginning of the run to its end. This page describes the settings that change this: a fixed number of entities, groups, a later start, and many sources that run side by side.

[Arrivals and Services](arrivals-and-services.md) explains `dist`, the time between two orders.

---

## Ways to Start Entities

| You want | Write |
|---|---|
| a fixed time between two | `gap: 10 s` instead of `dist` |
| the first one at a certain time | `first_at: 1 min` |
| only so many | `max_events: 100` |
| several at once, such as the orders of one company | `group: 4`, or a generator for a different number each time |
| some that are there from the beginning | `initial: 2` |
| many that each go on by themselves, such as scanners | `count: 50`, or `keys: [north, south]` to name them |
| those not all starting together | `stagger: 2 s` |
| a source that is off at first | `active: false` |
| facts about each one, drawn once and kept as long as it lives | `attributes: {gift: 0}` |
| a key of your own | `key: {gen: sequence, format: "scanner-{}"}` |

All of them in one model:

=== "YAML"

    ```yaml title="docs/snippets/yaml/arrival_options.yaml:options"
    arrivals:
      # A fixed gap, a first order at 5 s, and a number of orders drawn once: 4 on average
      orders:
        gap: 10 s
        first_at: 5
        max_events: {gen: sample, dist: geometric, p: 0.25}
        # A var is drawn once for each order, and the attributes and the key read it
        vars:
          lane: {gen: integer, bounds: [1, 3]}
        attributes:
          lane: {gen: expr, expr: lane}
        spawn: pack
      # A party of orders at a time: its size is drawn at each arrival, and 0 starts nobody
      parties:
        dist: exponential
        rate: 0.05
        group: {gen: sample, dist: poisson, mean: 2}
        spawn: pack
      # Three scanners, each a loop of its own, starting 2 s apart, with their own keys
      scanners:
        dist: constant
        value: 20 s
        count: 3
        stagger: 2 s
        key: {gen: sequence, format: "scanner-{}"}
        spawn: scan
      # A source that starts off, and starts a whole new gap when it is turned on
      rush: {dist: exponential, rate: 0.5, active: false, off_mode: restart, spawn: pack}
      # One start at 60 s
      bell: {gap: 1 s, first_at: 60, max_events: 1, spawn: open_rush}
      # One start at 80 s
      lull: {gap: 1 s, first_at: 80, max_events: 1, spawn: close_rush}
      # Two orders that exist when the run starts
      regulars: {initial: 2, spawn: pack}
      # A gap of whole seconds, 4 on average
      app_orders: {dist: geometric, p: 0.25, spawn: pack}
    ```

    A service takes the same families. The count a `geometric` service draws is read as seconds:

    ```yaml title="docs/snippets/yaml/arrival_options.yaml:services"
    services:
      packing: {dist: constant, value: 1.5 s}
      # Whole seconds with a fixed chance of 0.5 of ending at each: 2 s on average
      checking: {dist: geometric, p: 0.5}
    ```

    ```yaml title="docs/snippets/yaml/arrival_options.yaml:switch"
    open_rush:
      payload: {event_type: rush_opened}
      # Turns the source of rush on as the task finishes
      activate: rush
    close_rush:
      payload: {event_type: rush_closed}
      # Turns the source of rush off again
      deactivate: rush
    ```

=== "Builder"

    ```python title="docs/snippets/full/start-entities/arrival_options.py:options"
    # A fixed gap, a first order at 5 s, and a number of orders drawn once: 4 on average
    app.add_arrival(
        "orders",
        gap="10 s",
        first_at=5,
        max_events=generator({"gen": "sample", "dist": "geometric", "p": 0.25}),
        # A var is drawn once for each order, and the attributes and the key read it
        vars={"lane": generator({"gen": "integer", "bounds": [1, 3]})},
        attributes={"lane": generator({"gen": "expr", "expr": "lane"})},
        spawn="pack",
    )
    # Several orders at a time: its size is drawn at each arrival, and 0 starts nobody
    app.add_arrival(
        "parties",
        dist="exponential",
        rate=0.05,
        group=generator({"gen": "sample", "dist": "poisson", "mean": 2}),
        spawn="pack",
    )
    # Three scanners, each an arrival of its own, starting 2 s apart, with their own keys
    for number in range(3):
        app.add_arrival(
            f"scanners_{number}",
            gap="20 s",
            first_at=20 + 2 * number,
            key=f"scanner-{number}",
            spawn="scan",
        )
    # A source that starts off, and starts a whole new gap when it is turned on
    app.add_arrival(
        "rush",
        dist="exponential",
        rate=0.5,
        active=False,
        off_mode="restart",
        spawn="pack",
    )
    # One start at 60 s
    app.add_arrival("bell", gap="1 s", first_at=60, max_events=1, spawn="open_rush")
    # One start at 80 s
    app.add_arrival("lull", gap="1 s", first_at=80, max_events=1, spawn="close_rush")
    # Two orders that exist when the run starts
    app.add_initial_arrival("regulars", 2, spawn="pack")
    # A gap of whole seconds, 4 on average
    app.add_arrival("app_orders", dist="geometric", p=0.25, spawn="pack")
    ```

    ```python title="docs/snippets/full/start-entities/arrival_options.py:switch"
    # Turns the source of rush on as the task finishes
    @app.task(activate="rush")
    def open_rush(task_id):
        return {"event_type": "rush_opened"}


    # Turns the source of rush off again
    @app.task(deactivate="rush")
    def close_rush(task_id):
        return {"event_type": "rush_closed"}
    ```

    The builder has no `count`, `keys` or `stagger`: add one arrival for each entity in a loop, as above for the scanners. For full control, write the loop yourself with `@app.arrival_loop`, which waits with `context.wait_for_arrival("orders")` and starts a task for each entity.

=== "Low-level"

    A low-level script has no arrivals. Start one SimPy process that waits for a gap and then starts the work of an entity, again and again:

    ```python title="docs/snippets/full/start-entities/arrival_options_low_level.py:options"
    def orders(self):
        """A fixed gap, a first order at 5 s, and a number of orders drawn once."""
        sequence = self.sampler.generator("arrivals.orders.max_events")
        yield self.env.timeout(5)
        for number in range(1, sequence.geometric(0.25) + 1):
            self.env.process(self.pack(f"orders-{number}"))
            yield self.env.timeout(10)

    def parties(self):
        """Several orders at a time: 0 starts nobody."""
        sizes = self.sampler.generator("arrivals.parties.group")
        numbers = itertools.count(1)
        while True:
            yield self.env.timeout(self.draw("arrival.parties"))
            for _ in range(sizes.poisson(2)):
                self.env.process(self.pack(f"parties-{next(numbers)}"))

    def scanner(self, number):
        """One of three scanners, which start 2 s apart."""
        yield self.env.timeout(2 * number)
        while True:
            yield self.env.timeout(20)
            self.env.process(self.scan(f"scanner-{number}"))

    def rush(self):
        """A source that starts off, and starts a whole new gap when it is turned on."""
        yield self.env.timeout(60)
        self.rush_on = True
        finish(self.env, "open_rush", 0, "bell-1", {"event_type": "rush_opened"})
        for number in itertools.count(1):
            yield self.env.timeout(self.draw("arrival.rush"))
            if not self.rush_on:
                return
            self.env.process(self.pack(f"rush-{number}"))

    def lull(self):
        """Turns the source of rush off again at 80 s."""
        yield self.env.timeout(80)
        self.rush_on = False
        finish(self.env, "close_rush", 0, "lull-1", {"event_type": "rush_closed"})
    ```

    ```python title="docs/snippets/full/start-entities/arrival_options_low_level.py:start"
    # Two orders that exist when the run starts
    for number in (1, 2):
        env.process(shop.pack(f"regulars-{number}"))
    sources = [shop.orders(), shop.parties(), *(shop.scanner(n) for n in range(3))]
    sources += [shop.rush(), shop.lull(), shop.app_orders()]
    return [env.process(source) for source in sources]
    ```

A `group` starts several entities, and then the source waits for the next gap. A `count` starts several sources, and each has its own gaps. So four orders of one company are a `group`, and four scanners are a `count`.

---

## Many Entities with Different Facts

Entities can share most attributes and differ in a few. Write the common ones in `attributes`, and only the others under each name in `keys`. Here three warehouses report how many parcels wait:

=== "YAML"

    ```yaml title="docs/snippets/full/start-entities/keyed_attributes.yaml" hl_lines="18-24"
    # Attributes for each key: three warehouses share one arrival, and each key gives only
    # the attributes that differ from the arrival's.
    #
    # Run it with: desflow run keyed_attributes.yaml

    simulation: {sim_id: Shop, factor: 0, random_seed: 7}

    egress:
      - {type: Console}

    arrivals:
      warehouses:
        dist: constant
        value: 1 hour
        max_events: 2
        spawn: report_parcels
        # What every warehouse starts with, unless its key gives another value
        attributes: {city: Sydney, staff: 4}
        keys:
          north: {city: Newcastle, parcels: 120}
          central: {staff: 9, parcels: 300}
          # Drawn once for the warehouse, from a sequence of its own
          harbour:
            parcels: {gen: integer, bounds: [200, 400]}

    tasks:
      report_parcels:
        payload:
          warehouse: {gen: entity}
          city: {gen: attr, name: city}
          staff: {gen: attr, name: staff}
          parcels: {gen: attr, name: parcels}

    run: {until: 3 hours}
    ```

=== "Builder"

    The builder's `add_arrival` has no `keys`, so start a process for each key:

    ```python title="docs/snippets/full/start-entities/keyed_attributes.py:warehouses"
    COMMON = {"city": "Sydney", "staff": 4}  # every warehouse, unless it says otherwise
    WAREHOUSES = {
        "north": {"city": "Newcastle", "parcels": 120},
        "central": {"staff": 9, "parcels": 300},
        "harbour": {},  # its parcels are drawn below
    }


    def warehouses(context):
        """Starts one process for each warehouse."""
        # Drawn once for the warehouse, from a random sequence of its own
        sequence = context.sampler.generator("arrivals.warehouses.keys.harbour.parcels")
        drawn = {"parcels": int(sequence.integers(200, 401))}
        task_ids = itertools.count()
        for name, own in WAREHOUSES.items():
            facts = {**COMMON, **drawn, **own}
            context.env.process(report_parcels(context.env, name, facts, task_ids))
        yield context.env.timeout(0)


    def report_parcels(env, name, facts, task_ids):
        for _ in range(2):
            yield env.timeout(3600)
            value = {"warehouse": name, **facts}
            task_id = next(task_ids)
            env.publish_event(name, value, task="report_parcels", instance=task_id)
            env.stats.task_finished("report_parcels", task_id)


    app.add_process(warehouses)
    ```

=== "Low-level"

    ```python title="docs/snippets/full/start-entities/keyed_attributes_low_level.py:warehouses"
    COMMON = {"city": "Sydney", "staff": 4}  # every warehouse, unless it says otherwise
    WAREHOUSES = {
        "north": {"city": "Newcastle", "parcels": 120},
        "central": {"staff": 9, "parcels": 300},
        "harbour": {},  # its parcels are drawn below
    }


    def report_parcels(env, name, facts, task_ids):
        for _ in range(2):
            yield env.timeout(3600)
            value = {"warehouse": name, **facts}
            task_id = next(task_ids)
            env.publish_event(name, value, task="report_parcels", instance=task_id)
            env.stats.task_finished("report_parcels", task_id)


    def model(env, sampler):
        """Starts one process for each warehouse."""
        env.registry.register_sim_parameter(SimParameter(sim_id="Shop"))
        # Drawn once for the warehouse, from a random sequence of its own
        sequence = sampler.generator("arrivals.warehouses.keys.harbour.parcels")
        drawn = {"parcels": int(sequence.integers(200, 401))}
        task_ids = itertools.count()
        return [
            env.process(report_parcels(env, name, {**COMMON, **drawn, **own}, task_ids))
            for name, own in WAREHOUSES.items()
        ]
    ```

`central` has 9 people because its own value wins. `harbour` draws its number of parcels once and keeps it:

<!-- records: keyed-attributes -->
```text
[EVT] {'sim_ts': 3600.0, 'timestamp': '...', 'key': 'north', 'task': 'report_parcels', 'instance': 0, 'value': {'warehouse': 'north', 'city': 'Newcastle', 'staff': 4, 'parcels': 120}}
[EVT] {'sim_ts': 3600.0, 'timestamp': '...', 'key': 'central', 'task': 'report_parcels', 'instance': 1, 'value': {'warehouse': 'central', 'city': 'Sydney', 'staff': 9, 'parcels': 300}}
[EVT] {'sim_ts': 3600.0, 'timestamp': '...', 'key': 'harbour', 'task': 'report_parcels', 'instance': 2, 'value': {'warehouse': 'harbour', 'city': 'Sydney', 'staff': 4, 'parcels': 310}}
[EVT] {'sim_ts': 7200.0, 'timestamp': '...', 'key': 'north', 'task': 'report_parcels', 'instance': 3, 'value': {'warehouse': 'north', 'city': 'Newcastle', 'staff': 4, 'parcels': 120}}
[EVT] {'sim_ts': 7200.0, 'timestamp': '...', 'key': 'central', 'task': 'report_parcels', 'instance': 4, 'value': {'warehouse': 'central', 'city': 'Sydney', 'staff': 9, 'parcels': 300}}
[EVT] {'sim_ts': 7200.0, 'timestamp': '...', 'key': 'harbour', 'task': 'report_parcels', 'instance': 5, 'value': {'warehouse': 'harbour', 'city': 'Sydney', 'staff': 4, 'parcels': 310}}
```

[Many Entities](../../how-to/generate-data/many-entities.md) builds two such models step by step.

---

## Turn a Source On and Off

A source with `active: false` waits until something turns it on. In the model above, `bell` does so at 60 seconds, through the `activate` of a task, and `lull` turns it off at 80 seconds. A [scenario](../live-runs-and-connectors/scenarios.md#write-a-scenario) can do the same at a set time.

`off_mode` decides what happens to the gap that was running. With `off_mode: drop`, the default, the clock of the source goes on, and what would come while it is off is lost. With `off_mode: restart`, a whole new gap starts when the source is turned on.

---

## Rules for Rare Cases

- An arrival takes one of `dist`, `gap`, `replay` and `stream`. One with only `initial` needs none of them. `count`, `keys`, `max_events` and `stagger` need `spawn`, and `stagger` needs `count` or `keys`.
- `group` does not go with `count`, `keys`, `replay` or `stream`. `count`, `keys`, `first_at` and `stagger` do not go with a `replay` or a `stream`.
- A `group` of 0 or less starts nobody, and the next gap runs as usual.
- `gap` can be an expression or a generator. It is read at the start of each gap, so it can follow the time or the stock. `first_at` in the past means at once.
- `vars` of an arrival are drawn once for each entity, before its `attributes` and its `key`, and both can read them.
- When an entity with the same key is still running, the new one is skipped with a warning. It counts towards `max_events`.
- A generator under a name in `keys` has its own random numbers, so adding a warehouse does not change the others.
- Nothing here can read an order, because there is none yet: `attr`, `payload`, `item`, `wait` and `process` are refused.
- In the builder, a second `add_arrival` with the same name replaces the first.

---

## Full Files

??? example "Ways to Start Entities"

    === "YAML"

        ```yaml title="docs/snippets/yaml/arrival_options.yaml"
        # The Arrivals and Services page: when and how many entities an arrival starts.
        # A run of orders every 10 s from 5 s, parties of a few orders, three scanners that
        # start two seconds apart, and a rush that a bell turns on at 60 s.
        # Run it with: desflow run arrival_options.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        resources:
          packers: {current_cap: 3, max_cap: 3}

        services:
          packing: {dist: constant, value: 1.5 s}
          # Whole seconds with a fixed chance of 0.5 of ending at each: 2 s on average
          checking: {dist: geometric, p: 0.5}

        arrivals:
          # A fixed gap, a first order at 5 s, and a number of orders drawn once: 4 on average
          orders:
            gap: 10 s
            first_at: 5
            max_events: {gen: sample, dist: geometric, p: 0.25}
            # A var is drawn once for each order, and the attributes and the key read it
            vars:
              lane: {gen: integer, bounds: [1, 3]}
            attributes:
              lane: {gen: expr, expr: lane}
            spawn: pack
          # A party of orders at a time: its size is drawn at each arrival, and 0 starts nobody
          parties:
            dist: exponential
            rate: 0.05
            group: {gen: sample, dist: poisson, mean: 2}
            spawn: pack
          # Three scanners, each a loop of its own, starting 2 s apart, with their own keys
          scanners:
            dist: constant
            value: 20 s
            count: 3
            stagger: 2 s
            key: {gen: sequence, format: "scanner-{}"}
            spawn: scan
          # A source that starts off, and starts a whole new gap when it is turned on
          rush: {dist: exponential, rate: 0.5, active: false, off_mode: restart, spawn: pack}
          # One start at 60 s
          bell: {gap: 1 s, first_at: 60, max_events: 1, spawn: open_rush}
          # One start at 80 s
          lull: {gap: 1 s, first_at: 80, max_events: 1, spawn: close_rush}
          # Two orders that exist when the run starts
          regulars: {initial: 2, spawn: pack}
          # A gap of whole seconds, 4 on average
          app_orders: {dist: geometric, p: 0.25, spawn: pack}

        tasks:
          pack:
            service: packing
            resource: packers
            payload: {event_type: order_packed}
          scan:
            service: checking
            payload: {event_type: scanned}
          open_rush:
            payload: {event_type: rush_opened}
            # Turns the source of rush on as the task finishes
            activate: rush
          close_rush:
            payload: {event_type: rush_closed}
            # Turns the source of rush off again
            deactivate: rush

        run: {until: 100 s}
        ```

    === "Builder"

        ```python title="docs/snippets/full/start-entities/arrival_options.py"
        """When and how many entities an arrival starts, builder API.

        A run of orders every 10 s from 5 s, parties of a few orders, three scanners that start
        two seconds apart, and a rush that a bell turns on at 60 s.
        Run it with: python arrival_options.py
        """

        from desflow import ConsoleEgress, SimulationContext
        from desflow.values import generator

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_resource("packers", current_cap=3, max_cap=3)
        app.add_service("packing", dist="constant", value=1.5)
        # Whole seconds with a fixed chance of 0.5 of ending at each: 2 s on average
        app.add_service("checking", dist="geometric", p=0.5)

        # A fixed gap, a first order at 5 s, and a number of orders drawn once: 4 on average
        app.add_arrival(
            "orders",
            gap="10 s",
            first_at=5,
            max_events=generator({"gen": "sample", "dist": "geometric", "p": 0.25}),
            # A var is drawn once for each order, and the attributes and the key read it
            vars={"lane": generator({"gen": "integer", "bounds": [1, 3]})},
            attributes={"lane": generator({"gen": "expr", "expr": "lane"})},
            spawn="pack",
        )
        # Several orders at a time: its size is drawn at each arrival, and 0 starts nobody
        app.add_arrival(
            "parties",
            dist="exponential",
            rate=0.05,
            group=generator({"gen": "sample", "dist": "poisson", "mean": 2}),
            spawn="pack",
        )
        # Three scanners, each an arrival of its own, starting 2 s apart, with their own keys
        for number in range(3):
            app.add_arrival(
                f"scanners_{number}",
                gap="20 s",
                first_at=20 + 2 * number,
                key=f"scanner-{number}",
                spawn="scan",
            )
        # A source that starts off, and starts a whole new gap when it is turned on
        app.add_arrival(
            "rush",
            dist="exponential",
            rate=0.5,
            active=False,
            off_mode="restart",
            spawn="pack",
        )
        # One start at 60 s
        app.add_arrival("bell", gap="1 s", first_at=60, max_events=1, spawn="open_rush")
        # One start at 80 s
        app.add_arrival("lull", gap="1 s", first_at=80, max_events=1, spawn="close_rush")
        # Two orders that exist when the run starts
        app.add_initial_arrival("regulars", 2, spawn="pack")
        # A gap of whole seconds, 4 on average
        app.add_arrival("app_orders", dist="geometric", p=0.25, spawn="pack")


        @app.task(service_id="packing", resource_id="packers")
        def pack(task_id):
            return {"event_type": "order_packed"}


        @app.task(service_id="checking")
        def scan(task_id):
            return {"event_type": "scanned"}


        # Turns the source of rush on as the task finishes
        @app.task(activate="rush")
        def open_rush(task_id):
            return {"event_type": "rush_opened"}


        # Turns the source of rush off again
        @app.task(deactivate="rush")
        def close_rush(task_id):
            return {"event_type": "rush_closed"}


        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until=100)
        ```

    === "Low-level"

        ```python title="docs/snippets/full/start-entities/arrival_options_low_level.py"
        """When and how many entities an arrival starts, low-level API.

        A run of orders every 10 s from 5 s, parties of a few orders, three scanners that start
        two seconds apart, and a rush that a bell turns on at 60 s.
        Run it with: python arrival_options_low_level.py
        """

        import itertools

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicResource,
            SimParameter,
            SimulationContext,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={
                "parties": DistributionConfig(dist="exponential", rate=0.05),
                "rush": DistributionConfig(dist="exponential", rate=0.5),
                # A gap of whole seconds, 4 on average
                "app_orders": DistributionConfig(dist="geometric", p=0.25),
            },
            service={
                "packing": DistributionConfig(dist="constant", value=1.5),
                # Whole seconds with a fixed chance of 0.5 of ending at each: 2 s on average
                "checking": DistributionConfig(dist="geometric", p=0.5),
            },
            resources={"packers": CapacityConfig(current_cap=3, max_cap=3)},
        )


        def report(env, task, task_id, key, status):
            """The record of a task that waits or starts, and its statistics."""
            service = {"pack": "packing", "scan": "checking"}[task]
            step = {"path_id": f"Shop.service.{service}", "sim_id": "Shop", "service": service}
            env.publish_event(key, {**step, "status": status}, task=task, instance=task_id)
            counted = {"queued": env.stats.task_queued, "started": env.stats.task_started}
            counted[status](task, task_id)


        def finish(env, task, task_id, key, value):
            """The record of a task that has finished, and its statistics."""
            env.publish_event(key, value, task=task, instance=task_id)
            env.stats.task_finished(task, task_id)


        class Shop:
            """The tasks of the shop, and the sources that start them."""

            def __init__(self, env, sampler):
                self.env = env
                self.sampler = sampler
                self.packers = DynamicResource(env, "Shop", "packers")
                self.pack_ids = itertools.count()
                self.scan_ids = itertools.count()
                self.rush_on = False

            def draw(self, path):
                return self.sampler.sample(self.env.registry.get_config(f"Shop.{path}"))

            def pack(self, key):
                env, task_id = self.env, next(self.pack_ids)
                report(env, "pack", task_id, key, "queued")
                with self.packers.request() as request:
                    yield request
                    report(env, "pack", task_id, key, "started")
                    yield env.timeout(self.draw("service.packing"))
                    finish(env, "pack", task_id, key, {"event_type": "order_packed"})

            def scan(self, key):
                env, task_id = self.env, next(self.scan_ids)
                report(env, "scan", task_id, key, "started")
                yield env.timeout(self.draw("service.checking"))
                finish(env, "scan", task_id, key, {"event_type": "scanned"})

            def orders(self):
                """A fixed gap, a first order at 5 s, and a number of orders drawn once."""
                sequence = self.sampler.generator("arrivals.orders.max_events")
                yield self.env.timeout(5)
                for number in range(1, sequence.geometric(0.25) + 1):
                    self.env.process(self.pack(f"orders-{number}"))
                    yield self.env.timeout(10)

            def parties(self):
                """Several orders at a time: 0 starts nobody."""
                sizes = self.sampler.generator("arrivals.parties.group")
                numbers = itertools.count(1)
                while True:
                    yield self.env.timeout(self.draw("arrival.parties"))
                    for _ in range(sizes.poisson(2)):
                        self.env.process(self.pack(f"parties-{next(numbers)}"))

            def scanner(self, number):
                """One of three scanners, which start 2 s apart."""
                yield self.env.timeout(2 * number)
                while True:
                    yield self.env.timeout(20)
                    self.env.process(self.scan(f"scanner-{number}"))

            def rush(self):
                """A source that starts off, and starts a whole new gap when it is turned on."""
                yield self.env.timeout(60)
                self.rush_on = True
                finish(self.env, "open_rush", 0, "bell-1", {"event_type": "rush_opened"})
                for number in itertools.count(1):
                    yield self.env.timeout(self.draw("arrival.rush"))
                    if not self.rush_on:
                        return
                    self.env.process(self.pack(f"rush-{number}"))

            def lull(self):
                """Turns the source of rush off again at 80 s."""
                yield self.env.timeout(80)
                self.rush_on = False
                finish(self.env, "close_rush", 0, "lull-1", {"event_type": "rush_closed"})


            def app_orders(self):
                for number in itertools.count(1):
                    yield self.env.timeout(self.draw("arrival.app_orders"))
                    self.env.process(self.pack(f"app_orders-{number}"))


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its sources."""
            env.registry.register_sim_parameter(PARAMS)
            shop = Shop(env, sampler)
            # Two orders that exist when the run starts
            for number in (1, 2):
                env.process(shop.pack(f"regulars-{number}"))
            sources = [shop.orders(), shop.parties(), *(shop.scanner(n) for n in range(3))]
            sources += [shop.rush(), shop.lull(), shop.app_orders()]
            return [env.process(source) for source in sources]


        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until=100)
        ```

??? example "Many Entities with Different Facts"

    === "YAML"

        ```yaml title="docs/snippets/full/start-entities/keyed_attributes.yaml"
        # Attributes for each key: three warehouses share one arrival, and each key gives only
        # the attributes that differ from the arrival's.
        #
        # Run it with: desflow run keyed_attributes.yaml

        simulation: {sim_id: Shop, factor: 0, random_seed: 7}

        egress:
          - {type: Console}

        arrivals:
          warehouses:
            dist: constant
            value: 1 hour
            max_events: 2
            spawn: report_parcels
            # What every warehouse starts with, unless its key gives another value
            attributes: {city: Sydney, staff: 4}
            keys:
              north: {city: Newcastle, parcels: 120}
              central: {staff: 9, parcels: 300}
              # Drawn once for the warehouse, from a sequence of its own
              harbour:
                parcels: {gen: integer, bounds: [200, 400]}

        tasks:
          report_parcels:
            payload:
              warehouse: {gen: entity}
              city: {gen: attr, name: city}
              staff: {gen: attr, name: staff}
              parcels: {gen: attr, name: parcels}

        run: {until: 3 hours}
        ```

    === "Builder"

        ```python title="docs/snippets/full/start-entities/keyed_attributes.py"
        """Attributes for each key, builder API: three warehouses report twice, and each names only
        the facts that differ from the common ones.

        Run it with: python keyed_attributes.py
        """

        import itertools

        from desflow import ConsoleEgress, SimulationContext

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=7)

        COMMON = {"city": "Sydney", "staff": 4}  # every warehouse, unless it says otherwise
        WAREHOUSES = {
            "north": {"city": "Newcastle", "parcels": 120},
            "central": {"staff": 9, "parcels": 300},
            "harbour": {},  # its parcels are drawn below
        }


        def warehouses(context):
            """Starts one process for each warehouse."""
            # Drawn once for the warehouse, from a random sequence of its own
            sequence = context.sampler.generator("arrivals.warehouses.keys.harbour.parcels")
            drawn = {"parcels": int(sequence.integers(200, 401))}
            task_ids = itertools.count()
            for name, own in WAREHOUSES.items():
                facts = {**COMMON, **drawn, **own}
                context.env.process(report_parcels(context.env, name, facts, task_ids))
            yield context.env.timeout(0)


        def report_parcels(env, name, facts, task_ids):
            for _ in range(2):
                yield env.timeout(3600)
                value = {"warehouse": name, **facts}
                task_id = next(task_ids)
                env.publish_event(name, value, task="report_parcels", instance=task_id)
                env.stats.task_finished("report_parcels", task_id)


        app.add_process(warehouses)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="3 hours")
        ```

    === "Low-level"

        ```python title="docs/snippets/full/start-entities/keyed_attributes_low_level.py"
        """Attributes for each key, low-level API: three warehouses report twice, and each names
        only the facts that differ from the common ones.

        Run it with: python keyed_attributes_low_level.py
        """

        import itertools

        from desflow import ConsoleEgress, SimParameter, SimulationContext

        COMMON = {"city": "Sydney", "staff": 4}  # every warehouse, unless it says otherwise
        WAREHOUSES = {
            "north": {"city": "Newcastle", "parcels": 120},
            "central": {"staff": 9, "parcels": 300},
            "harbour": {},  # its parcels are drawn below
        }


        def report_parcels(env, name, facts, task_ids):
            for _ in range(2):
                yield env.timeout(3600)
                value = {"warehouse": name, **facts}
                task_id = next(task_ids)
                env.publish_event(name, value, task="report_parcels", instance=task_id)
                env.stats.task_finished("report_parcels", task_id)


        def model(env, sampler):
            """Starts one process for each warehouse."""
            env.registry.register_sim_parameter(SimParameter(sim_id="Shop"))
            # Drawn once for the warehouse, from a random sequence of its own
            sequence = sampler.generator("arrivals.warehouses.keys.harbour.parcels")
            drawn = {"parcels": int(sequence.integers(200, 401))}
            task_ids = itertools.count()
            return [
                env.process(report_parcels(env, name, {**COMMON, **drawn, **own}, task_ids))
                for name, own in WAREHOUSES.items()
            ]


        app = SimulationContext(sim_id="Shop", factor=0, random_seed=7)
        app.add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="3 hours")
        ```
