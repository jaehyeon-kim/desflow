# Start Entities

An arrival starts one order after another, from the beginning of the run to its end. Often you need something else: exactly 100 orders, several orders at once, a rush that starts later, or 50 scanners that each send their own data. This page shows how to say that.

[Arrivals and Services](arrivals-and-services.md) explains `dist`, the time between two orders.

---

## Choose What You Need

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

    ```python title="docs/snippets/pages/arrival_options.py:options"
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

    ```python title="docs/snippets/pages/arrival_options.py:switch"
    # Turns the source of rush on as the task finishes
    @app.task(activate="rush")
    def open_rush(task_id):
        return {"event_type": "rush_opened"}


    # Turns the source of rush off again
    @app.task(deactivate="rush")
    def close_rush(task_id):
        return {"event_type": "rush_closed"}
    ```

    The builder has no `count`, `keys` or `stagger`: add one arrival for each entity in a loop, as [Many Entities](../../how-to/generate-data/many-entities.md) does. For full control, write the loop yourself with `@app.arrival_loop`, which waits with `context.wait_for_arrival("orders")` and starts a task for each entity.

=== "Low-level"

    A low-level script has no arrivals. Start one SimPy process that waits for a gap and then starts the work of an entity, again and again, as [Low-level API](../writing-a-model/low-level-api.md) shows.

A `group` starts several entities, and then the source waits for the next gap. A `count` starts several sources, and each has its own gaps. So four orders of one company are a `group`, and four scanners are a `count`.

---

## Many Entities with Different Facts

Three warehouses report how many parcels wait. Most facts are the same for all of them and a few differ. Write the common ones in `attributes`, and only the others under each name in `keys`:

=== "YAML"

    ```yaml title="docs/snippets/yaml/keyed_attributes.yaml" hl_lines="18-24"
    # Attributes for each key: three warehouses share one arrival, and each key gives only
    # the attributes that differ from the arrival's.
    #
    # Run it with: desflow run docs/snippets/yaml/keyed_attributes.yaml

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

    The builder's `add_arrival` has no `keys`, so write this arrival in a blueprint, as the YAML tab shows, or add one arrival for each key.

=== "Low-level"

    ```python title="docs/snippets/pages/shop_parts_low_level.py:warehouses"
    COMMON = {"city": "Sydney", "staff": 4}  # every warehouse, unless it says otherwise
    WAREHOUSES = {"north": {"city": "Newcastle"}, "south": {"staff": 2}}

    def report_parcels(env, warehouse):
        for _ in range(2):
            yield env.timeout(3600)
            env.publish_event(warehouse.key, dict(warehouse.attributes))

    for name, own in WAREHOUSES.items():
        env.process(report_parcels(env, Entity(name, "warehouses", {**COMMON, **own})))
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

A source with `active: false` waits until something turns it on. In the model above, `bell` does so at 60 seconds, through the `activate` of a task, and `lull` turns it off at 80 seconds. A [scenario](../live-runs-and-connectors/scenarios.md#script-an-experiment) can do the same at a set time.

What happens to the gap that was running? With `off_mode: drop`, the default, the clock of the source goes on, and what would come while it is off is lost. With `off_mode: restart`, a whole new gap starts when the source is turned on.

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
