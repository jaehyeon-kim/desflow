# Stock: Stores and Containers

A packer is used and comes back. A box is used and is gone. For things that are taken away and filled up again, there are two parts:

- A **container** holds an amount: 20 boxes, 300 metres of tape. One box is like another.
- A **store** holds single things: this parcel for Anna, that parcel for Bob. Each has its own data.

Whoever wants to take something waits until there is enough. Whoever wants to add something waits until there is room. [Stock](../../learn/shop-logic/stock.md) in the tutorial builds one step by step.

---

## Declare Them

=== "YAML"

    ```yaml title="docs/snippets/yaml/stores_containers.yaml:container"
    containers:
      # An amount: room for 100 boxes, 20 when the run starts
      stock: {current_cap: 100, max_cap: 100, level: 20}
    ```

    ```yaml title="docs/snippets/yaml/stores_containers.yaml:store"
    stores:
      # Items: room for 5 parcels, empty when the run starts
      parcels: {current_cap: 5, max_cap: 10}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/stores_containers.py:builder-container"
    # An amount: room for 100 boxes, 20 when the run starts
    app.add_container("stock", current_cap=100, max_cap=100, level=20)
    ```

    ```python title="docs/snippets/pages/stores_containers.py:builder-store"
    # Items: room for 5 parcels, empty when the run starts
    app.add_store("parcels", current_cap=5, max_cap=10)
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/stores_containers.py:low-level-container"
    env = DynamicRealtimeEnvironment(factor=0.0)
    env.registry.register_sim_parameter(
        SimParameter(
            sim_id="Shop",
            # An amount: room for 100 boxes, 20 when the run starts
            containers={"stock": ContainerConfig(current_cap=100, max_cap=100, level=20)},
            # Items: room for 5 parcels, empty when the run starts
            stores={"parcels": CapacityConfig(current_cap=5, max_cap=10)},
        )
    )
    stock = DynamicContainer(env, "Shop", "stock")  # starts at the level above, 20
    parcels = DynamicStore(env, "Shop", "parcels")
    ```

    A `DynamicContainer` built with no `init` starts at the level its `ContainerConfig` gives. `init=` sets another.

`current_cap` is how much fits in, and `level` how much a container holds at the start. A store starts empty, unless you [give it items](#start-with-items-and-serve-by-priority). `max_cap` is the largest capacity that you can set during the run.

Leave out `current_cap`, and there is always room.

---

## Take and Add

A task takes with `get` and adds with `put`:

=== "YAML"

    ```yaml title="docs/snippets/yaml/stores_containers.yaml:take"
    pack_order:
      service: packing
      resource: packers
      # Takes the boxes the previous task's payload names, once it has a packer
      get: {container: stock, amount: payload.boxes}
    ```

    ```yaml title="docs/snippets/yaml/stores_containers.yaml:put"
    # Adds its finished payload to the store as an item
    put: {store: parcels}
    payload: {event_type: order_packed}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/stores_containers.py:builder-take"
    # Takes the boxes the previous task's payload names, once it has a packer.
    # The amount is a number, or a function of the task id and the previous task's
    # payload. An expression as in YAML, "payload.boxes", works too.
    @app.task(
        service_id="packing",
        resource_id="packers",
        get=Transfer(container="stock", amount=lambda task_id, payload: payload["boxes"]),
        put=Transfer(store="parcels"),  # adds the finished payload as an item
    )
    def pack_order(task_id: int):
        return {"event_type": "order_packed"}


    # Takes the oldest parcel, waiting while the store is empty; `item` is that parcel
    @app.task(service_id="collecting", get=Transfer(store="parcels"))
    def collect(task_id: int, item):
        return {"event_type": "parcel_collected", "parcel": item["event_type"]}
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/stores_containers.py:low-level-take"
    def pack(env, order_id):
        yield stock.get(2)  # takes 2 boxes, waiting while fewer are left
        yield parcels.put({"order_id": order_id})  # waits while the store is full


    def collect_parcel(env):
        parcel = yield parcels.get()  # waits while the store is empty
        print(f"collected order {parcel['order_id']}; {stock.level:g} boxes left")
    ```

    `get(amount)`, `put(amount)`, `put(item)` and `get()` are SimPy events: yielding one waits until it succeeds, and a store's `get()` succeeds with the item.

- **From a container** you take an `amount`. It is 1, unless you write a number or an expression.
- **From a store** you take the oldest item. Its fields are `item.<field>` in the task's `put` and `next`.
- **Into a store** goes the payload of the task. If you want to put in something else, write it as `item`.

**A task gets its packer first and then waits for the box.** While the boxes are missing, the packer stands there and is busy. Many real shops lose time this way, and a model shows how much. [What a Task Does, Step by Step](../tasks-and-processes/tasks.md#what-a-task-does-step-by-step) lists the order of all steps.

A task has one `get` and one `put`. If you need two, use two tasks.

---

## Start with Items and Serve by Priority

Some parcels are left from yesterday, and express parcels leave first. `items` fills the store at the start. With `priority: true`, the item with the lowest number leaves first:

=== "YAML"

    ```yaml title="docs/snippets/yaml/parcel_store.yaml:store"
    stores:
      parcels:
        current_cap: 10
        max_cap: 10
        # A courier takes the lowest priority value first; equal priorities leave in
        # SimPy's heap order
        priority: true
        # Left from yesterday: [priority, item] pairs, held before the first put
        items:
          - [2, {order: standard-0}]
          - [1, {order: express-0}]
    ```

    ```yaml title="docs/snippets/yaml/parcel_store.yaml:put"
    pack:
      # Each parcel's priority, read when it is put in the store
      put: {store: parcels, priority: attr.priority}
      payload: {order: standard}
      id_field: number
    ```

=== "Builder"

    ```python title="docs/snippets/pages/parcel_store.py:builder-store"
    app = SimulationContext(sim_id="Shop", factor=0.0)
    # A courier takes the lowest priority value first; equal priorities leave in
    # SimPy's heap order.
    # Left from yesterday: (priority, item) pairs, held before the first put.
    app.add_store(
        "parcels",
        current_cap=10,
        max_cap=10,
        priority=True,
        items=[(2, {"order": "standard-0"}), (1, {"order": "express-0"})],
    )
    ```

    A task's `put` takes the priority the same way: `put=Transfer(store="parcels", priority="attr.priority")`.

=== "Low-level"

    ```python title="docs/snippets/pages/parcel_store.py:low-level-store"
    parcels = DynamicStore(
        env,
        "Shop",
        "parcels",
        priority=True,
        # Each pair is held as a PriorityItem
        items=[(2, {"order": "standard-0"}), (1, {"order": "express-0"})],
    )


    def courier_process(env):
        first = yield parcels.get()  # a PriorityItem; .item is the parcel
        print(f"collected {first.item['order']}")
        # A put of your own wraps the item the same way
        yield parcels.put(parcels.wrap({"order": "express-1"}, 1))
    ```

    A low-level priority store holds `simpy.PriorityItem`s. `wrap(item, priority)` returns a plain `PriorityItem(priority, item)`, the same as writing it by hand, and the builder and YAML use it. Equal priorities leave in SimPy's heap order either way. Assigning a list to a store's `items` replaces them, and a waiting get is served at the next put or get, not at the assignment.

The number belongs to the item, so a `get` has no priority here. Items with equal numbers do not always leave in the order they came. All priorities in one store must be comparable: only numbers, only texts, or only lists.

In YAML and in the builder, a text as priority is an expression. `attr.grade` reads the grade of the order.

---

## Pick an Item, or Give Up Waiting

A courier for the north wants a parcel for the north. `filter` says which items will do, and the oldest of them is taken. `patience` says how long the courier waits:

=== "YAML"

    ```yaml title="examples/yaml/filtered_inventory.yaml:collect"
    tasks:
      pack:
        service: packing
        resource: packers
        # The parcel goes on the shelf as the payload, with its area.
        put: {store: parcels}
        payload: {event_type: order_packed}
        attributes: [area]
      collect:
        # The oldest parcel for the courier's own area.
        get: {store: parcels, filter: item.area == attr.area}
        # A courier leaves without a parcel after 20 seconds.
        patience: 20 s
        # The parcel the courier took, in the finished event.
        item_field: parcel
        payload: {event_type: parcel_collected}
    ```

=== "Builder"

    ```python title="examples/builder/filtered_inventory_example.py:collect"
    @app.task(
        # The oldest parcel for the courier's own area
        get=Transfer(
            store="parcels",
            filter=lambda item, entity: item["area"] == entity.attributes["area"],
        ),
        # A courier leaves without a parcel after 20 seconds
        patience=20,
    )
    def collect(task_id, context, item):
        """`item` is the parcel the courier took."""
        return {"event_type": "parcel_collected", "parcel": item}
    ```

    A filter can also be a function of the item: `"filter": lambda parcel: parcel["area"] == "north"`.

=== "Low-level"

    ```python title="examples/low-level/filtered_inventory_example.py:collect"
    def collect(env, sampler, shop, key, area, task_id):
        """Takes the oldest parcel for its own area, or leaves after 20 seconds."""

        def publish(value):
            env.publish_event(key, value, task="collect", instance=task_id)

        flow = key.rsplit("-", 1)[0]
        env.stats.flow_started(flow)  # the courier enters the shop
        publish({"status": "queued"})
        env.stats.task_queued("collect", task_id)
        get = shop["parcels"].get(filter=lambda parcel: parcel["area"] == area)
        yield get | env.timeout(20)
        if not get.triggered:
            get.cancel()  # out of the queue, so it takes no parcel later
            publish({"status": "reneged"})
            env.stats.task_reneged("collect", task_id)
            env.stats.flow_ended(flow)
            return
        publish({"status": "started"})
        env.stats.task_started("collect", task_id)
        publish({"event_type": "parcel_collected", "parcel": get.value})
        env.stats.task_finished("collect", task_id)
        env.stats.flow_finished(flow)
    ```

A courier who finds nothing does not hold up the next one. If the patience ends, the task publishes `reneged` and takes nothing later. `item_field` puts the parcel into the record of the task.

A store has either `priority` or filters, not both. [Filtered Inventory](../../learn/shop-logic/filtered-inventory.md) in the tutorial uses filters for a shelf of shirts.

---

## Change the Stock During a Run

Somebody counts the stock at 30 seconds and finds 50 boxes. Set the `level`:

=== "YAML"

    ```yaml title="docs/snippets/yaml/stores_containers.yaml:level"
    scenario:
      # A stock count at 30 seconds: the level path sets what the container holds
      - {at: 30, path: Shop.containers.stock.level, value: 50}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/stores_containers.py:builder-level"
    def stock_count(context: SimulationContext):
        """A stock count at 30 seconds: the level path sets what the container holds."""
        yield context.env.timeout(30)
        context.env.registry.update("Shop.containers.stock.level", 50)


    app.add_process(stock_count)
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/stores_containers.py:low-level-level"
    def stock_count_process(env):
        """A stock count: sets the level; waiting gets and puts are woken."""
        yield env.timeout(30)
        env.registry.update("Shop.containers.stock.level", 50)
    ```

The orders that waited for a box go on at once. You can change these:

| Path | What it is |
|---|---|
| `<sim_id>.containers.<name>.level` | the amount that is there now |
| `<sim_id>.containers.<name>.current_cap`, `.max_cap` | how much fits in |
| `<sim_id>.stores.<name>.current_cap`, `.max_cap` | how many items fit in |

A smaller capacity throws nothing away. New things wait outside until enough has been taken. A level that is too high or below 0 is set to the nearest possible one, with a warning.

---

## What You Can Measure

From the statistics level `minimal` on, each store and container reports four readings:

| Reading | What it is |
|---|---|
| `level` | how much is there |
| `capacity` | how much fits in, or `null` without a limit |
| `getters_waiting` | how many tasks wait to take |
| `putters_waiting` | how many tasks wait to add |

These are the readings of the model above, before and after the stock count:

<!-- records: holder-readings -->
```text
[TEL] {'sim_ts': 30.0, 'timestamp': '...', 'path_id': 'Shop.stats.stores.parcels.level', 'value': 3}
[TEL] {'sim_ts': 30.0, 'timestamp': '...', 'path_id': 'Shop.stats.stores.parcels.putters_waiting', 'value': 0}
[TEL] {'sim_ts': 30.0, 'timestamp': '...', 'path_id': 'Shop.stats.containers.stock.level', 'value': 0}
[TEL] {'sim_ts': 30.0, 'timestamp': '...', 'path_id': 'Shop.stats.containers.stock.getters_waiting', 'value': 2}
[TEL] {'sim_ts': 40.0, 'timestamp': '...', 'path_id': 'Shop.stats.stores.parcels.level', 'value': 5}
[TEL] {'sim_ts': 40.0, 'timestamp': '...', 'path_id': 'Shop.stats.stores.parcels.putters_waiting', 'value': 0}
[TEL] {'sim_ts': 40.0, 'timestamp': '...', 'path_id': 'Shop.stats.containers.stock.level', 'value': 40}
[TEL] {'sim_ts': 40.0, 'timestamp': '...', 'path_id': 'Shop.stats.containers.stock.getters_waiting', 'value': 0}
```

At 30 seconds there is no box, and two orders wait. At 40 seconds both have their box, and 40 are left. [Built-in Statistics](../results/statistics.md) shows the average level too.

A condition reads the same numbers: `level.stock == 0` can send an order to another task. [Advanced Stores](advanced-stores.md#ask-what-is-inside) lists what else a condition can ask.

---

## How It Is Served

Both keep two lines, one of tasks that want to take and one of tasks that want to add. A container serves the first in line, and only then the next. So a customer who wants 50 boxes can hold up one who wants a single box:

![A DynamicContainer called stock holds a level up to its current_cap. Getters wait below it until the level covers their amount, putters until there is room; a live update of the level from the registry, clamped to between 0 and current_cap, wakes both](../../assets/diagrams/container-level.png)

A store gives out the oldest item first:

![A DynamicStore called parcels holds items, each a finished payload, up to its current_cap. Putters wait until there is room; getters wait until there is an item, and take the oldest](../../assets/diagrams/store-items.png)

**SimPy and desflow.** These are SimPy's `Container` and `FilterStore`, or `PriorityStore` with `priority: true`. desflow adds that you can change the capacity and the level during the run, and that it reports both.

**Nothing fills up by itself.** If no task adds and no step sets the level, the last box is the last. All orders after it wait for ever, and each may hold a packer.

---

## Order Again When Stock Is Low

One task watches the level. When it falls to 20, the task orders, and 80 boxes come 5 hours later. Then it watches again:

=== "YAML"

    ```yaml title="docs/snippets/yaml/reorder.yaml:reorder"
    containers:
      boxes: {current_cap: 200, max_cap: 200, level: 60}

    tasks:
      pack_order:
        service_time: 5 min
        get: {container: boxes, amount: 1}
        payload: {event_type: order_packed}
      watch_stock:
        wait: {condition: level.boxes <= 20}
        payload: {event_type: boxes_ordered}
        next: delivery
      delivery:
        service_time: 5 h
        put: {container: boxes, amount: 80}
        payload: {event_type: boxes_delivered}
        next: watch_stock  # and watch again
    ```

=== "Builder"

    ```python title="docs/snippets/pages/hours_and_reorder.py:reorder"
    app.add_container("boxes", current_cap=200, max_cap=200, level=60)

    @app.task(service_time="5 min", get=Transfer(container="boxes", amount=1))
    def pack_order(task_id):
        return {"event_type": "order_packed"}

    @app.task(wait=Wait(condition="level.boxes <= 20"), next="delivery")
    def watch_stock(task_id):
        return {"event_type": "boxes_ordered"}

    @app.task(
        service_time="5 h",
        put=Transfer(container="boxes", amount=80),
        next="watch_stock",
    )
    def delivery(task_id):
        return {"event_type": "boxes_delivered"}
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/shop_parts_low_level.py:reorder"
    def pack_orders(env):
        while True:
            yield env.timeout(300)
            yield boxes.get(1)
            env.publish_event("shop", {"event_type": "order_packed"})

    def watch_stock(env):
        while True:
            if boxes.level > 20:
                yield env.timeout(60)  # looks again in a minute
                continue
            env.publish_event("shop", {"event_type": "boxes_ordered"})
            yield env.timeout(5 * 3600)
            yield boxes.put(80)
            env.publish_event("shop", {"event_type": "boxes_delivered"})
    ```

    A SimPy container does not tell a process when its level falls, so `watch_stock` looks every minute. [Control Calls the Truck](../../simpy/examples/gas-station-refuel.md#control-calls-the-truck) is written this way too.

One arrival starts the watcher when the run begins: `keeper: {initial: 1, spawn: watch_stock}` under `arrivals`, or `app.add_initial_arrival("keeper", 1, spawn="watch_stock")` in the builder.

---

## Example: Stock, Parcels and Express Orders

Packing takes a box and puts a parcel on the shelf, where two are left from yesterday. A courier collects them, express first. The boxes run out, and packing waits until 30 new ones come at 40 seconds. It needs no other service and ends on its own.

=== "YAML"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get stock --api yaml
        cd stock/yaml

        # 3. Run it
        desflow run stock.yaml
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get stock --api yaml
        cd stock/yaml

        # 3. Run it
        desflow run stock.yaml
        ```

    ```yaml title="examples/yaml/stock.yaml:pack"
    tasks:
      pack:
        service: packing
        resource: packers
        # Each order's own attribute, read when it joins the queue.
        priority: attr.priority
        # Takes one box once it has a packer, and waits while the stock is empty.
        get: {container: stock, amount: 1}
        # Puts the finished payload in the store as a parcel of the order's priority.
        put: {store: parcels, priority: attr.priority}
        payload: {event_type: order_packed}
        attributes: [priority]
    ```

    The whole file is [`examples/yaml/stock.yaml`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/yaml/stock.yaml).

=== "Builder"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get stock --api builder
        cd stock/builder

        # 3. Run it
        uv run --no-project --with desflow stock_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get stock --api builder
        cd stock/builder

        # 3. Run it
        python stock_example.py
        ```

    ```python title="examples/builder/stock_example.py:pack"
    @app.task(
        service_id="packing",
        resource_id="packers",
        # Each order's own attribute, read when it joins the queue
        priority=lambda task_id, attributes: attributes["priority"],
        # Takes one box once it has a packer, and waits while the stock is empty
        get=Transfer(container="stock", amount=1),
        # Puts the finished payload in the store as a parcel of the order's priority
        put=Transfer(store="parcels", priority="attr.priority"),
    )
    def pack(task_id, context, entity):
        """Packs one order."""
        return {"event_type": "order_packed", "priority": entity.attributes["priority"]}
    ```

    The whole file is [`examples/builder/stock_example.py`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/builder/stock_example.py).

=== "Low-level"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get stock --api low-level
        cd stock/low-level

        # 3. Run it
        uv run --no-project --with desflow stock_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get stock --api low-level
        cd stock/low-level

        # 3. Run it
        python stock_example.py
        ```

    ```python title="examples/low-level/stock_example.py:pack"
    def pack(env, sampler, shop, key, priority, task_id):
        """Queued, a packer by priority, a box from stock, packing, then a parcel."""
        path_id = "Shop.service.packing"

        def publish(value):
            env.publish_event(key, value, task="pack", instance=task_id)

        publish(
            {"path_id": path_id, "sim_id": "Shop", "service": "packing", "status": "queued"}
        )
        env.stats.task_queued("pack", task_id)  # counted as in progress
        with shop["packers"].request(priority=priority) as req:
            yield req
            # Waits while the stock is empty
            yield shop["stock"].get(1)
            publish(
                {
                    "path_id": path_id,
                    "sim_id": "Shop",
                    "service": "packing",
                    "status": "started",
                }
            )
            env.stats.task_started("pack", task_id)
            payload = {"event_type": "order_packed", "priority": priority}
            yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
            # Waits while the store is full; wrap ranks the parcel by its priority
            yield shop["parcels"].put(shop["parcels"].wrap(payload, priority))
            publish(payload)
            env.stats.task_finished("pack", task_id)
    ```

    The whole file is [`examples/low-level/stock_example.py`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/low-level/stock_example.py).

---

## Example: Filtered Inventory

Couriers for two areas pick up parcels. Each takes only its own, and leaves after 20 seconds without one. It needs no other service and ends on its own.

=== "YAML"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get filtered-inventory --api yaml
        cd filtered-inventory/yaml

        # 3. Run it
        desflow run filtered_inventory.yaml
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get filtered-inventory --api yaml
        cd filtered-inventory/yaml

        # 3. Run it
        desflow run filtered_inventory.yaml
        ```

    The whole file is [`examples/yaml/filtered_inventory.yaml`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/yaml/filtered_inventory.yaml).

=== "Builder"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get filtered-inventory --api builder
        cd filtered-inventory/builder

        # 3. Run it
        uv run --no-project --with desflow filtered_inventory_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get filtered-inventory --api builder
        cd filtered-inventory/builder

        # 3. Run it
        python filtered_inventory_example.py
        ```

    The whole file is [`examples/builder/filtered_inventory_example.py`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/builder/filtered_inventory_example.py).

=== "Low-level"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get filtered-inventory --api low-level
        cd filtered-inventory/low-level

        # 3. Run it
        uv run --no-project --with desflow filtered_inventory_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get filtered-inventory --api low-level
        cd filtered-inventory/low-level

        # 3. Run it
        python filtered_inventory_example.py
        ```

    The whole file is [`examples/low-level/filtered_inventory_example.py`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/low-level/filtered_inventory_example.py).
