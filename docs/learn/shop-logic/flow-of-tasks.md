# A Flow of Tasks

Until now an order was packed and that was all. A real order is picked from the shelves, packed and shipped. Sometimes the box is missing, and sometimes a parcel fails its check and is packed again. **How do you join tasks into a flow, and how much extra work do the detours make?**

This is the flow:

![Arrivals spawn pick_order. When level.stock is 0 it leads to backorder, a timed step of 1 minute that sets backordered and leads back to pick_order. Otherwise it leads to pack_order, which takes a box from stock. pack_order leads to ship_order with weight 95, and back to itself with weight 5. ship_order ends the flow](../../assets/diagrams/shop-flow.png)

The shop has two pickers and two packers, and 30 orders a minute. Each order needs a box from the shelf, which the model calls `stock`. A delivery brings 53 boxes every 100 seconds. [Stock](stock.md) shows how to write the shelf and the delivery. Here you need only two things: `get` takes a box, and waits when there is none, and `level.stock` is the number of boxes left.

---

## Send an Order to the Next Task

`next` names the task that follows. It can be a plain name, or a rule that looks at the state of the shop. Here an order goes to `backorder` when no box is left, and to `pack_order` otherwise:

=== "YAML"

    ```yaml title="docs/snippets/yaml/flow_of_tasks.yaml:chain" hl_lines="6 7 8 9"
    pick_order:
      service: picking
      resource: pickers
      payload: {event_type: order_picked}
      # The first rule that holds wins; default catches the rest
      next:
        when:
          - {condition: "level.stock == 0", task: backorder}
        default: pack_order
    ```

=== "Builder"

    Here the arrival loop passes the context to each task after its id. A task started by `next` receives the same arguments as the task before it. So every task function in the flow declares `context`.

    ```python title="docs/snippets/tutorials/flow_of_tasks.py:chain"
    # The first rule that holds wins; default catches the rest
    @app.task(
        service_id="picking",
        resource_id="pickers",
        next=Next(
            when=[Rule(condition="level.stock == 0", task="backorder")],
            default="pack_order",
        ),
    )
    def pick_order(task_id: int, context: SimulationContext):
        return {"event_type": "order_picked"}
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/flow_of_tasks_low_level.py:chain"
    # The first rule that holds wins; default catches the rest
    "pick_order": Router(
        Next(
            when=[Rule(condition="level.stock == 0", task="backorder")],
            default="pack_order",
        )
    ),
    ```

    A `Router` takes the same rules as `next` and returns the name of the task to start. When a task finishes, its process asks the router and runs the next task with `yield from`, in the same process and the same step, with the same entity:

    ```python title="docs/snippets/tutorials/flow_of_tasks_low_level.py:next"
    entity.attributes.update(SETS.get(name, {}))
    upstream = Upstream(task_id, entity.key, entity.attributes, finished)
    following = ROUTES[name].choose(upstream, env, levels={"stock": shop["stock"]})
    if following is None:
        env.stats.flow_finished(entity.arrival)  # the order leaves the shop
        return
    instance = next(counters[following])
    yield from task(env, sampler, shop, following, entity, instance, counters)
    ```

    In SimPy terms, `yield from` runs a generator inside the current process, so the next task is the next statement of one process. A process that started the next task with `env.process(...)` would begin it in a later step, and at a tie it would ask for a unit after the processes already started. [SimPy and desflow](../../simpy/index.md#processes-and-waiting-for-a-process) describes processes.

`level.stock` is the number of boxes on the shelf at the moment the picking ends. The rules are read from the top and the first true one wins. A task without `next` is the end of the flow.

---

## Wait Without a Worker

A missing box takes the supplier a minute. Nobody in the shop is busy during that time, so the task has a `service` and no `resource`:

=== "YAML"

    ```yaml title="docs/snippets/yaml/flow_of_tasks.yaml:backorder"
    backorder:
      # A timed step: a service and no resource, so it starts at once
      service: supplying
      payload: {event_type: order_backordered}
      # Applied to the order's attributes when the step finishes
      set: {backordered: 1}
      next: pick_order
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/flow_of_tasks.py:backorder"
    # A timed step: a service and no resource, so it starts at once. `set` is applied
    # to the order's attributes when the step finishes.
    @app.task(service_id="supplying", set={"backordered": 1}, next="pick_order")
    def backorder(task_id: int, context: SimulationContext):
        return {"event_type": "order_backordered"}
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/flow_of_tasks_low_level.py:backorder"
    "backorder": Router("pick_order"),
    ```

    ```python title="docs/snippets/tutorials/flow_of_tasks_low_level.py:set"
    # Applied to the order's attributes when the step finishes
    SETS = {"backorder": {"backordered": 1}}
    ```

Afterwards the order goes back to `pick_order`. A flow may go back to any earlier task.

---

## Choose at Random

One parcel in 20 fails its check and is packed again. You do not know which one, only how often, so give `weights` in place of a rule. They count relative to each other, so 19 and 1 would do the same:

=== "YAML"

    ```yaml title="docs/snippets/yaml/flow_of_tasks.yaml:rework" hl_lines="7 8"
    pack_order:
      service: packing
      resource: packers
      get: {container: stock, amount: 1}
      payload: {event_type: order_packed}
      # One parcel in 20 fails its check and is packed again
      next:
        weights: {ship_order: 95, pack_order: 5}
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/flow_of_tasks.py:rework"
    # One parcel in 20 fails its check and is packed again
    @app.task(
        service_id="packing",
        resource_id="packers",
        get=Transfer(container="stock", amount=1),
        next=Next(weights={"ship_order": 95, "pack_order": 5}),
    )
    def pack_order(task_id: int, context: SimulationContext):
        return {"event_type": "order_packed"}
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/flow_of_tasks_low_level.py:rework"
    # One parcel in 20 fails its check and is packed again; the generator is set
    # in run below
    "pack_order": Router(Next(weights={"ship_order": 95, "pack_order": 5})),
    ```

    The low-level router needs a generator to draw from: `ROUTES["pack_order"].rng = sampler.generator("route.pack_order")` in `run`, the stream the builder uses.

Sending work back like this is called **rework**. The choice follows the seed, so the same orders are packed twice on every run with that seed.

---

## Let an Order Carry Values

An order can carry values of its own from task to task, called **attributes**. Here every order knows whether it is express:

=== "YAML"

    ```yaml title="docs/snippets/yaml/flow_of_tasks.yaml:attributes"
    arrivals:
      # Each order starts with the attributes given here, read as attr.<name>
      orders:
        dist: exponential
        rate: 0.4
        spawn: pick_order
        attributes: {express: 0}
      express:
        dist: exponential
        rate: 0.1
        spawn: pick_order
        attributes: {express: 1}
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/flow_of_tasks.py:attributes"
    # Each order starts with the attributes given here, read as attr.<name>
    app.add_arrival("orders", dist="exponential", rate=0.4, attributes={"express": 0})
    app.add_arrival("express", dist="exponential", rate=0.1, attributes={"express": 1})
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/flow_of_tasks_low_level.py:attributes"
    # Each order starts with the attributes given here, read as attr.<name>
    ATTRIBUTES = {"orders": {"express": 0}, "express": {"express": 1}}
    ```

    `Entity(key, arrival, attributes)` is the order, created by the arrival process; the full file below shows it.

`set` changes an attribute on the way, as `backorder` does with `backordered: 1`. Rules can read it as `attr.express`. A payload shows it only when the task names it, as `ship_order` does in the full file with `attributes: [express, backordered]`. That task has no service and no resource, so it takes no time and only writes its record. An attribute that an order never got, such as `backordered` on most orders, is written there as `None`, or as `null` in JSON.

---

## Follow One Order

Each record of an order has the same `key`, so you can pick out its whole way through the shop. Save the files from [Full Files](#full-files) in one folder and follow order 851:

=== "YAML"

    ```bash
    desflow run flow_of_tasks.yaml 2>&1 | grep orders-851
    ```

=== "Builder"

    ```bash
    python flow_of_tasks.py 2>&1 | grep orders-851
    ```

=== "Low-level"

    ```bash
    python flow_of_tasks_low_level.py 2>&1 | grep orders-851
    ```

![The events of orders-851 in order: pick_order, backorder, pick_order again, pack_order twice, and ship_order with express 0 and backordered 1, all under the key orders-851](../../assets/diagrams/entity-key-timeline.png)

It was picked when no box was left, waited a minute, was picked again, and was packed twice. The records behind the picture:

??? example "Records of orders-851"

    <!-- records: one-order-flow -->
    ```text
    [EVT] {'sim_ts': 2092.1809997632477, 'timestamp': '...', 'key': 'orders-851', 'task': 'pick_order', 'instance': 1057, 'value': {'path_id': 'Shop.service.picking', 'sim_id': 'Shop', 'service': 'picking', 'status': 'queued'}}
    [EVT] {'sim_ts': 2092.1809997632477, 'timestamp': '...', 'key': 'orders-851', 'task': 'pick_order', 'instance': 1057, 'value': {'path_id': 'Shop.service.picking', 'sim_id': 'Shop', 'service': 'picking', 'status': 'started'}}
    [EVT] {'sim_ts': 2094.2512057061713, 'timestamp': '...', 'key': 'orders-851', 'task': 'pick_order', 'instance': 1057, 'value': {'event_type': 'order_picked'}}
    [EVT] {'sim_ts': 2094.2512057061713, 'timestamp': '...', 'key': 'orders-851', 'task': 'backorder', 'instance': 0, 'value': {'path_id': 'Shop.service.supplying', 'sim_id': 'Shop', 'service': 'supplying', 'status': 'started'}}
    [EVT] {'sim_ts': 2154.2512057061713, 'timestamp': '...', 'key': 'orders-851', 'task': 'backorder', 'instance': 0, 'value': {'event_type': 'order_backordered'}}
    [EVT] {'sim_ts': 2154.2512057061713, 'timestamp': '...', 'key': 'orders-851', 'task': 'pick_order', 'instance': 1092, 'value': {'path_id': 'Shop.service.picking', 'sim_id': 'Shop', 'service': 'picking', 'status': 'queued'}}
    [EVT] {'sim_ts': 2154.2512057061713, 'timestamp': '...', 'key': 'orders-851', 'task': 'pick_order', 'instance': 1092, 'value': {'path_id': 'Shop.service.picking', 'sim_id': 'Shop', 'service': 'picking', 'status': 'started'}}
    [EVT] {'sim_ts': 2156.282710424913, 'timestamp': '...', 'key': 'orders-851', 'task': 'pick_order', 'instance': 1092, 'value': {'event_type': 'order_picked'}}
    [EVT] {'sim_ts': 2156.282710424913, 'timestamp': '...', 'key': 'orders-851', 'task': 'pack_order', 'instance': 1139, 'value': {'path_id': 'Shop.service.packing', 'sim_id': 'Shop', 'service': 'packing', 'status': 'queued'}}
    [EVT] {'sim_ts': 2156.282710424913, 'timestamp': '...', 'key': 'orders-851', 'task': 'pack_order', 'instance': 1139, 'value': {'path_id': 'Shop.service.packing', 'sim_id': 'Shop', 'service': 'packing', 'status': 'started'}}
    [EVT] {'sim_ts': 2157.782710424913, 'timestamp': '...', 'key': 'orders-851', 'task': 'pack_order', 'instance': 1139, 'value': {'event_type': 'order_packed'}}
    [EVT] {'sim_ts': 2157.782710424913, 'timestamp': '...', 'key': 'orders-851', 'task': 'pack_order', 'instance': 1142, 'value': {'path_id': 'Shop.service.packing', 'sim_id': 'Shop', 'service': 'packing', 'status': 'queued'}}
    [EVT] {'sim_ts': 2158.3141197359328, 'timestamp': '...', 'key': 'orders-851', 'task': 'pack_order', 'instance': 1142, 'value': {'path_id': 'Shop.service.packing', 'sim_id': 'Shop', 'service': 'packing', 'status': 'started'}}
    [EVT] {'sim_ts': 2159.8141197359328, 'timestamp': '...', 'key': 'orders-851', 'task': 'pack_order', 'instance': 1142, 'value': {'event_type': 'order_packed'}}
    [EVT] {'sim_ts': 2159.8141197359328, 'timestamp': '...', 'key': 'orders-851', 'task': 'ship_order', 'instance': 1088, 'value': {'event_type': 'order_shipped', 'express': 0, 'backordered': 1}}
    ```

---

## Count the Extra Work

At the end of the hour, count how often each task was done. The full file has the line `stats: {level: basic, interval: 1 h}`, which makes the run count:

=== "YAML"

    ```bash
    desflow run flow_of_tasks.yaml --stdout | grep -E 'tasks\.(pick_order|backorder|pack_order|ship_order)\.finished"'
    ```

    ```text
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pick_order.finished","value":2011}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.finished","value":1904}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.ship_order.finished","value":1812}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.backorder.finished","value":198}
    ```

=== "Builder"

    ```bash
    python flow_of_tasks.py 2>/dev/null
    ```

    ```text
    pick_order: 2011 finished
    backorder : 198 finished
    pack_order: 1904 finished
    ship_order: 1812 finished
    ```

=== "Low-level"

    ```bash
    python flow_of_tasks_low_level.py 2>/dev/null
    ```

    ```text
    pick_order: 2011 finished
    backorder : 198 finished
    pack_order: 1904 finished
    ship_order: 1812 finished
    ```

| Task | Done in the hour | Extra |
|---|---|---|
| `pick_order` | 2,011 | 198 were picked again after a backorder |
| `backorder` | 198 | 9.8% of the picks |
| `pack_order` | 1,904 | 92 more than were shipped |
| `ship_order` | 1,812 | |

**The shop shipped 1,812 orders and did 2,011 picks and 1,904 packs for them.** That is 11% more picks and 5% more packs than orders. If you plan the staff from the number of orders alone, you plan too few.

You can work out the extra packing before a run. One parcel in 20 comes back, so an order is packed 1 ÷ 0.95 = 1.05 times on average. [Flow Balance](../concepts/queueing-basics.md#flow-balance-and-the-bottleneck) explains this sum. For a flow with several detours, `desflow explain` does this sum for every task, as [Check Against Theory](../../how-to/analysis/check-against-theory.md#read-a-network-of-tasks) shows.

---

## Key Takeaways

- `next` joins tasks into a flow. It takes a name, rules or weights.
- A task with a `service` and no `resource` is time that passes without a worker.
- Detours add work. Count them when you decide how many people you need.

[Task Flow, Routing and Rework](../../user-guide/model-parts/task-flow.md) lists everything a rule can read. The picking time here is `uniform`, from 1 to 3 seconds, to keep the example short. For your own model, [choose it from data](../inputs/choosing-inputs.md).

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/yaml/flow_of_tasks.yaml"
        # The A Flow of Tasks tutorial: orders are picked, packed and shipped.
        # Run it with: desflow run flow_of_tasks.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        resources:
          pickers: {current_cap: 2, max_cap: 4}
          packers: {current_cap: 2, max_cap: 4}

        containers:
          # Boxes on the shelf, restocked with 53 every 100 seconds
          stock: {current_cap: 200, max_cap: 200, level: 50}

        services:
          picking: {dist: uniform, low: 1 s, high: 3 s}
          packing: {dist: constant, value: 1.5 s}
          # The supplier takes a minute to send an item that is out of stock
          supplying: {dist: constant, value: 1 min}

        arrivals:
          # Each order starts with the attributes given here, read as attr.<name>
          orders:
            dist: exponential
            rate: 0.4
            spawn: pick_order
            attributes: {express: 0}
          express:
            dist: exponential
            rate: 0.1
            spawn: pick_order
            attributes: {express: 1}
          deliveries: {dist: constant, value: 100 s, spawn: restock}

        tasks:
          pick_order:
            service: picking
            resource: pickers
            payload: {event_type: order_picked}
            # The first rule that holds wins; default catches the rest
            next:
              when:
                - {condition: "level.stock == 0", task: backorder}
              default: pack_order
          backorder:
            # A timed step: a service and no resource, so it starts at once
            service: supplying
            payload: {event_type: order_backordered}
            # Applied to the order's attributes when the step finishes
            set: {backordered: 1}
            next: pick_order
          pack_order:
            service: packing
            resource: packers
            get: {container: stock, amount: 1}
            payload: {event_type: order_packed}
            # One parcel in 20 fails its check and is packed again
            next:
              weights: {ship_order: 95, pack_order: 5}
          ship_order:
            payload: {event_type: order_shipped}
            # A payload includes attributes only when it names them
            attributes: [express, backordered]
          restock:
            put: {container: stock, amount: 53}
            payload: {event_type: stock_delivered}

        # Finished counts of every task and flow, at the end
        stats: {level: basic, interval: 1 h}

        egress:
          - {type: Console}

        run: {until: 1 h}
        ```

    === "Builder"

        ```python title="docs/snippets/tutorials/flow_of_tasks.py"
        """The A Flow of Tasks tutorial: orders are picked, packed and shipped, builder.

        Two pickers, two packers and a shelf of boxes restocked every 100 seconds. An order
        picked while the shelf is empty goes to backorder for a minute and is picked again,
        and one parcel in 20 is packed again. Every record is printed to the terminal, and
        the finished count of each task is printed at the end.
        """

        import logging

        from desflow import ConsoleEgress, Next, Rule, SimulationContext, Transfer

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )

        app = (
            SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            .add_resource("pickers", current_cap=2, max_cap=4)
            .add_resource("packers", current_cap=2, max_cap=4)
            # Boxes on the shelf, restocked with 53 every 100 seconds
            .add_container("stock", current_cap=200, max_cap=200, level=50)
            .add_service("picking", dist="uniform", low=1, high=3)
            .add_service("packing", dist="constant", value=1.5)
            # The supplier takes a minute to send an item that is out of stock
            .add_service("supplying", dist="constant", value=60)
            .add_arrival("deliveries", dist="constant", value=100)
            # Finished counts of every task and flow, at the end
            .with_stats("basic", interval=3600)
            .add_egress(ConsoleEgress())
        )
        # Each order starts with the attributes given here, read as attr.<name>
        app.add_arrival("orders", dist="exponential", rate=0.4, attributes={"express": 0})
        app.add_arrival("express", dist="exponential", rate=0.1, attributes={"express": 1})


        # The first rule that holds wins; default catches the rest
        @app.task(
            service_id="picking",
            resource_id="pickers",
            next=Next(
                when=[Rule(condition="level.stock == 0", task="backorder")],
                default="pack_order",
            ),
        )
        def pick_order(task_id: int, context: SimulationContext):
            return {"event_type": "order_picked"}


        # A timed step: a service and no resource, so it starts at once. `set` is applied
        # to the order's attributes when the step finishes.
        @app.task(service_id="supplying", set={"backordered": 1}, next="pick_order")
        def backorder(task_id: int, context: SimulationContext):
            return {"event_type": "order_backordered"}


        # One parcel in 20 fails its check and is packed again
        @app.task(
            service_id="packing",
            resource_id="packers",
            get=Transfer(container="stock", amount=1),
            next=Next(weights={"ship_order": 95, "pack_order": 5}),
        )
        def pack_order(task_id: int, context: SimulationContext):
            return {"event_type": "order_packed"}


        @app.task()
        def ship_order(task_id: int, context: SimulationContext, entity):
            # A payload includes attributes only when it asks for them
            return {
                "event_type": "order_shipped",
                "express": entity.attributes.get("express"),
                "backordered": entity.attributes.get("backordered"),
            }


        @app.task(put=Transfer(container="stock", amount=53))
        def restock(task_id: int, context: SimulationContext):
            return {"event_type": "stock_delivered"}


        def spawn(arrival, task, name):
            def loop(context: SimulationContext):
                while True:
                    entity = yield context.wait_for_arrival(arrival)
                    # One counter per task, shared by both order arrivals and by next
                    context.spawn(task(context.next_instance(name), context, entity=entity))

            return loop


        app.arrival_loop("orders")(spawn("orders", pick_order, "pick_order"))
        app.arrival_loop("express")(spawn("express", pick_order, "pick_order"))
        app.arrival_loop("deliveries")(spawn("deliveries", restock, "restock"))

        if __name__ == "__main__":
            app.run(until="1 h")
            readings = app.env.stats.readings()
            for name in ("pick_order", "backorder", "pack_order", "ship_order"):
                print(f"{name:<10}: {readings[f'Shop.stats.tasks.{name}.finished']} finished")
        ```

    === "Low-level"

        ```python title="docs/snippets/tutorials/flow_of_tasks_low_level.py"
        """The A Flow of Tasks tutorial: orders are picked, packed and shipped, low-level.

        Two pickers, two packers and a shelf of boxes restocked every 100 seconds. An order
        picked while the shelf is empty goes to backorder for a minute and is picked again,
        and one parcel in 20 is packed again. Every record is printed to the terminal, and
        the finished count of each task is printed at the end.
        """

        import contextlib
        import itertools
        import logging

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            ContainerConfig,
            DistributionConfig,
            DynamicContainer,
            DynamicRealtimeEnvironment,
            DynamicResource,
            Entity,
            Next,
            Router,
            Rule,
            Sampler,
            SimParameter,
            Upstream,
        )

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={
                "orders": DistributionConfig(dist="exponential", rate=0.4),
                "express": DistributionConfig(dist="exponential", rate=0.1),
                "deliveries": DistributionConfig(dist="constant", value=100),
            },
            service={
                "picking": DistributionConfig(dist="uniform", low=1, high=3),
                "packing": DistributionConfig(dist="constant", value=1.5),
                # The supplier takes a minute to send an item that is out of stock
                "supplying": DistributionConfig(dist="constant", value=60),
            },
            resources={
                "pickers": CapacityConfig(current_cap=2, max_cap=4),
                "packers": CapacityConfig(current_cap=2, max_cap=4),
            },
            # Boxes on the shelf, restocked with 53 every 100 seconds
            containers={"stock": ContainerConfig(current_cap=200, max_cap=200, level=50)},
        )
        # Each order starts with the attributes given here, read as attr.<name>
        ATTRIBUTES = {"orders": {"express": 0}, "express": {"express": 1}}

        # Each task's service and resource; None for a timed step or a task that takes no time
        TASKS = {
            "pick_order": ("picking", "pickers"),
            "backorder": ("supplying", None),
            "pack_order": ("packing", "packers"),
            "ship_order": (None, None),
        }
        EVENTS = {
            "pick_order": "order_picked",
            "backorder": "order_backordered",
            "pack_order": "order_packed",
        }
        ROUTES = {
            # The first rule that holds wins; default catches the rest
            "pick_order": Router(
                Next(
                    when=[Rule(condition="level.stock == 0", task="backorder")],
                    default="pack_order",
                )
            ),
            "backorder": Router("pick_order"),
            # One parcel in 20 fails its check and is packed again; the generator is set
            # in run below
            "pack_order": Router(Next(weights={"ship_order": 95, "pack_order": 5})),
            "ship_order": Router(None),
        }
        # Applied to the order's attributes when the step finishes
        SETS = {"backorder": {"backordered": 1}}


        def payload(name, entity):
            if name == "ship_order":
                # A payload includes attributes only when it names them
                return {
                    "event_type": "order_shipped",
                    "express": entity.attributes.get("express"),
                    "backordered": entity.attributes.get("backordered"),
                }
            return {"event_type": EVENTS[name]}


        def task(env, sampler, shop, name, entity, task_id, counters):
            """Runs one task for an order, then the task its router chooses, in the same process."""
            service, resource = TASKS[name]
            path_id = f"Shop.service.{service}"

            def publish(value):
                env.publish_event(entity.key, value, task=name, instance=task_id)

            if resource is not None:
                publish(
                    {
                        "path_id": path_id,
                        "sim_id": "Shop",
                        "service": service,
                        "status": "queued",
                    }
                )
                env.stats.task_queued(name, task_id)
            unit = shop[resource].request() if resource else contextlib.nullcontext()
            with unit as request:
                if request is not None:
                    yield request
                if name == "pack_order":
                    yield shop["stock"].get(1)
                if service is not None:
                    publish(
                        {
                            "path_id": path_id,
                            "sim_id": "Shop",
                            "service": service,
                            "status": "started",
                        }
                    )
                    env.stats.task_started(name, task_id)
                finished = payload(name, entity)
                if service is not None:
                    yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
                publish(finished)
                env.stats.task_finished(name, task_id)

            entity.attributes.update(SETS.get(name, {}))
            upstream = Upstream(task_id, entity.key, entity.attributes, finished)
            following = ROUTES[name].choose(upstream, env, levels={"stock": shop["stock"]})
            if following is None:
                env.stats.flow_finished(entity.arrival)  # the order leaves the shop
                return
            instance = next(counters[following])
            yield from task(env, sampler, shop, following, entity, instance, counters)


        def order_generator(env, sampler, shop, arrival, counters):
            """Starts an order for every arrival, keyed orders-1, express-1 and so on."""
            gap = env.registry.get_config(f"Shop.arrival.{arrival}")
            for number in itertools.count(1):
                yield env.timeout(sampler.sample(gap))
                entity = Entity(f"{arrival}-{number}", arrival, dict(ATTRIBUTES[arrival]))
                instance = next(counters["pick_order"])
                env.process(task(env, sampler, shop, "pick_order", entity, instance, counters))


        def delivery_generator(env, sampler, shop):
            gap = env.registry.get_config("Shop.arrival.deliveries")
            for number in itertools.count(1):
                yield env.timeout(sampler.sample(gap))
                yield shop["stock"].put(53)
                value = {"event_type": "stock_delivered"}
                env.publish_event(
                    f"deliveries-{number}", value, task="restock", instance=number - 1
                )
                env.stats.task_finished("restock", number - 1)
                env.stats.flow_finished("deliveries")


        def run(until=3600, factor=0.0):
            env = DynamicRealtimeEnvironment(factor=factor)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress([ConsoleEgress()])
            # Finished counts of every task and flow, at the end
            env.setup_stats("Shop", "basic", interval=3600)
            shop = {
                "pickers": DynamicResource(env, "Shop", "pickers"),
                "packers": DynamicResource(env, "Shop", "packers"),
                "stock": DynamicContainer(env, "Shop", "stock"),
            }
            sampler = Sampler(seed=42)
            # Weights draw from the routing task's own sequence, as the builder's do
            ROUTES["pack_order"].rng = sampler.generator("route.pack_order")
            # One counter per task, shared by the arrivals and the rules
            counters = {name: itertools.count() for name in TASKS}
            for arrival in ("orders", "express"):
                env.process(order_generator(env, sampler, shop, arrival, counters))
            env.process(delivery_generator(env, sampler, shop))
            try:
                env.run(until=until)
            finally:
                env.teardown()
            return env


        if __name__ == "__main__":
            readings = run().stats.readings()
            for name in ("pick_order", "backorder", "pack_order", "ship_order"):
                print(f"{name:<10}: {readings[f'Shop.stats.tasks.{name}.finished']} finished")
        ```
