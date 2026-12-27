# Stock: Stores and Containers

A resource is returned after use. Stock is used up and filled again, and desflow has two parts for it:

- A **container** holds an amount: 20 boxes, 300 metres of tape. The units are all alike.
- A **store** holds separate items, such as parcels. Each has its own data.

A task that takes waits until there is enough. A task that adds waits until there is room. [Stock](../../learn/shop-logic/stock.md) in the tutorial builds one step by step.

---

## Declare Them

=== "YAML"

    ```yaml title="docs/snippets/full/stores-and-containers/stores_containers.yaml:container"
    containers:
      # An amount: room for 100 boxes, 20 when the run starts
      stock: {current_cap: 100, max_cap: 100, level: 20}
    ```

    ```yaml title="docs/snippets/full/stores-and-containers/stores_containers.yaml:store"
    stores:
      # Items: room for 5 parcels, empty when the run starts
      parcels: {current_cap: 5, max_cap: 10}
    ```

=== "Builder"

    ```python title="docs/snippets/full/stores-and-containers/stores_containers.py:builder-container"
    # An amount: room for 100 boxes, 20 when the run starts
    app.add_container("stock", current_cap=100, max_cap=100, level=20)
    ```

    ```python title="docs/snippets/full/stores-and-containers/stores_containers.py:builder-store"
    # Items: room for 5 parcels, empty when the run starts
    app.add_store("parcels", current_cap=5, max_cap=10)
    ```

=== "Low-level"

    ```python title="docs/snippets/full/stores-and-containers/stores_containers_low_level.py:params"
    PARAMS = SimParameter(
        sim_id="Shop",
        # An order every 2 seconds on average, and a courier every 4 seconds
        arrival={
            "orders": DistributionConfig(dist="exponential", rate=0.5),
            "couriers": DistributionConfig(dist="constant", value=4),
        },
        service={
            "packing": DistributionConfig(dist="constant", value=3),
            "collecting": DistributionConfig(dist="constant", value=1),
        },
        resources={"packers": CapacityConfig(current_cap=2, max_cap=4)},
        # An amount: room for 100 boxes, 20 when the run starts
        containers={"stock": ContainerConfig(current_cap=100, max_cap=100, level=20)},
        # Items: room for 5 parcels, empty when the run starts
        stores={"parcels": CapacityConfig(current_cap=5, max_cap=10)},
    )


    def build(env):
        env.registry.register_sim_parameter(PARAMS)
        return {
            "packers": DynamicResource(env, "Shop", "packers"),
            "parcels": DynamicStore(env, "Shop", "parcels"),
            "stock": DynamicContainer(env, "Shop", "stock"),  # starts at 20, as above
        }
    ```

    A `DynamicContainer` built with no `init` starts at the level its `ContainerConfig` gives. `init=` sets another.

`current_cap` is how much fits in, and `level` how much a container holds at the start. A store starts empty, unless you [give it items](#start-with-items-and-serve-by-priority). `max_cap` is the largest capacity that you can set during the run.

Leave out `current_cap`, and there is always room.

---

## Take and Add

A task takes with `get` and adds with `put`:

=== "YAML"

    ```yaml title="docs/snippets/full/stores-and-containers/stores_containers.yaml:take"
    pack_order:
      service: packing
      resource: packers
      # Takes the boxes the previous task's payload names, once it has a packer
      get: {container: stock, amount: payload.boxes}
    ```

    ```yaml title="docs/snippets/full/stores-and-containers/stores_containers.yaml:put"
    # Adds its finished payload to the store as an item
    put: {store: parcels}
    payload: {event_type: order_packed}
    ```

=== "Builder"

    ```python title="docs/snippets/full/stores-and-containers/stores_containers.py:builder-take"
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
        return {"event_type": "parcel_collected", "parcel": item}
    ```

=== "Low-level"

    ```python title="docs/snippets/full/stores-and-containers/stores_containers_low_level.py:take"
    def pack_order(env, sampler, shop, key, task_id, boxes):
        def publish(value):
            env.publish_event(key, value, task="pack_order", instance=task_id)

        publish(step("packing", "queued"))
        env.stats.task_queued("pack_order", task_id)
        with shop["packers"].request() as request:
            yield request
            yield shop["stock"].get(boxes)  # waits while fewer boxes are left
            publish(step("packing", "started"))
            env.stats.task_started("pack_order", task_id)
            packing = env.registry.get_config("Shop.service.packing")
            yield env.timeout(sampler.sample(packing))
            parcel = {"event_type": "order_packed"}
            yield shop["parcels"].put(parcel)  # waits while the store is full
            publish(parcel)
            env.stats.task_finished("pack_order", task_id)


    def collect(env, sampler, shop, key, task_id):
        def publish(value):
            env.publish_event(key, value, task="collect", instance=task_id)

        publish(step("collecting", "queued"))
        env.stats.task_queued("collect", task_id)
        parcel = yield shop["parcels"].get()  # the oldest; waits while there is none
        publish(step("collecting", "started"))
        env.stats.task_started("collect", task_id)
        collecting = env.registry.get_config("Shop.service.collecting")
        yield env.timeout(sampler.sample(collecting))
        publish({"event_type": "parcel_collected", "parcel": parcel})
        env.stats.task_finished("collect", task_id)
    ```

    `get(amount)`, `put(amount)`, `put(item)` and `get()` are SimPy events: yielding one waits until it succeeds, and a store's `get()` succeeds with the item.

- **From a container** you take an `amount`. It is 1, unless you write a number or an expression.
- **From a store** you take the oldest item. Its fields are `item.<field>` in the task's `put` and `next`.
- **Into a store** goes the payload of the task. If you want to put in something else, write it as `item`.

**A task gets its packer first and then waits for the box.** While no box is there, the packer is held and counts as busy. [What a Task Does, Step by Step](../tasks-and-processes/tasks.md#steps-of-a-task) lists the order of all steps.

A task has one `get` and one `put`. If you need two, use two tasks.

---

## Start with Items and Serve by Priority

`items` fills the store at the start of the run. With `priority: true`, the item with the lowest number leaves first:

=== "YAML"

    ```yaml title="docs/snippets/full/stores-and-containers/parcel_store.yaml:store"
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

    ```yaml title="docs/snippets/full/stores-and-containers/parcel_store.yaml:put"
    pack:
      # Each parcel's priority, read when it is put in the store
      put: {store: parcels, priority: attr.priority}
      payload: {order: standard}
      id_field: number
    ```

=== "Builder"

    ```python title="docs/snippets/full/stores-and-containers/parcel_store.py:builder-store"
    app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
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

    ```python title="docs/snippets/full/stores-and-containers/parcel_store_low_level.py:store"
    parcels = DynamicStore(
        env,
        "Shop",
        "parcels",
        priority=True,
        # Each pair is held as a PriorityItem
        items=[(2, {"order": "standard-0"}), (1, {"order": "express-0"})],
    )
    ```

    ```python title="docs/snippets/full/stores-and-containers/parcel_store_low_level.py:tasks"
    def pack(env, parcels, key, task_id):
        parcel = {"order": "standard", "number": task_id}
        # wrap gives the parcel its priority, 2 for a standard one
        yield parcels.put(parcels.wrap(parcel, 2))
        env.publish_event(key, parcel, task="pack", instance=task_id)
        env.stats.task_finished("pack", task_id)


    def collect(env, parcels, key, task_id):
        def publish(value):
            env.publish_event(key, value, task="collect", instance=task_id)

        publish({"status": "queued"})
        env.stats.task_queued("collect", task_id)
        first = yield parcels.get()  # a PriorityItem; .item is the parcel
        publish({"status": "started"})
        env.stats.task_started("collect", task_id)
        publish({"event_type": "parcel_collected", "parcel": first.item})
        env.stats.task_finished("collect", task_id)
    ```

    A low-level priority store holds `simpy.PriorityItem`s. `wrap(item, priority)` returns a plain `PriorityItem(priority, item)`, the same as writing it by hand, and the builder and YAML use it. Equal priorities leave in SimPy's heap order either way. Assigning a list to a store's `items` replaces them, and a waiting get is served at the next put or get, not at the assignment.

The number belongs to the item, so a `get` has no priority here. Items with equal numbers do not always leave in the order they came. All priorities in one store must be comparable: only numbers, only texts, or only lists.

In YAML and in the builder, a text as priority is an expression. `attr.grade` reads the grade of the order.

---

## Pick an Item, or Give Up Waiting

`filter` says which items a task accepts, and the oldest of them is taken. `patience` says how long the task waits. Here a courier takes only parcels for the north:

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

A task that finds no item does not block the next one. If the patience ends, the task publishes `reneged` and takes nothing later. `item_field` puts the parcel into the record of the task.

A store has either `priority` or filters, not both. [Filtered Inventory](../../learn/shop-logic/filtered-inventory.md) in the tutorial uses filters for a shelf of shirts.

---

## Change the Stock During a Run

The level of a container can be set during the run, for example after a stock count. Here it becomes 50 at 30 seconds:

=== "YAML"

    ```yaml title="docs/snippets/full/stores-and-containers/stores_containers.yaml:level"
    scenario:
      # A stock count at 30 seconds: the level path sets what the container holds
      - {at: 30, path: Shop.containers.stock.level, value: 50}
    ```

=== "Builder"

    ```python title="docs/snippets/full/stores-and-containers/stores_containers.py:builder-level"
    def stock_count(context: SimulationContext):
        """A stock count at 30 seconds: the level path sets what the container holds."""
        yield context.env.timeout(30)
        context.env.registry.update("Shop.containers.stock.level", 50)


    app.add_process(stock_count)
    ```

=== "Low-level"

    ```python title="docs/snippets/full/stores-and-containers/stores_containers_low_level.py:level"
    def stock_count(env):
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

A smaller capacity discards nothing. New items wait until enough has been taken. A level that is too high or below 0 is set to the nearest possible one, with a warning.

---

## Statistics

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

A condition reads the same numbers: `level.stock == 0` can send an order to another task. [Advanced Stores](advanced-stores.md#read-the-content) lists what else a condition can ask.

---

## Order of Service

Both keep two queues, one of tasks that take and one of tasks that add. A container serves the first in line, and only then the next. So a task that waits for 50 boxes can block one that needs a single box:

![A DynamicContainer called stock holds a level up to its current_cap. Getters wait below it until the level covers their amount, putters until there is room; a live update of the level from the registry, clamped to between 0 and current_cap, wakes both](../../assets/diagrams/container-level.png)

A store gives out the oldest item first:

![A DynamicStore called parcels holds items, each a finished payload, up to its current_cap. Putters wait until there is room; getters wait until there is an item, and take the oldest](../../assets/diagrams/store-items.png)

**SimPy and desflow.** These are SimPy's `Container` and `FilterStore`, or `PriorityStore` with `priority: true`. desflow adds that you can change the capacity and the level during the run, and that it reports both.

**Nothing fills up by itself.** If no task adds and no step sets the level, all orders after the last box wait without end, and each may hold a packer.

---

## Order Again When Stock Is Low

One task watches the level. When it falls to 20, the task orders, and 80 boxes come 5 hours later. Then it watches again:

=== "YAML"

    ```yaml title="docs/snippets/full/stores-and-containers/reorder.yaml:reorder"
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

    ```python title="docs/snippets/full/stores-and-containers/reorder.py:reorder"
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

    ```python title="docs/snippets/full/stores-and-containers/reorder_low_level.py:reorder"
    def pack_order(env, shop, key, task_id):
        def publish(value):
            env.publish_event(key, value, task="pack_order", instance=task_id)

        publish({"status": "queued"})
        env.stats.task_queued("pack_order", task_id)
        yield shop["boxes"].get(1)
        if shop["boxes"].level <= 20 and not shop["low"].triggered:
            shop["low"].succeed()  # wakes watch_stock
        publish({"status": "started"})
        env.stats.task_started("pack_order", task_id)
        yield env.timeout(300)
        publish({"event_type": "order_packed"})
        env.stats.task_finished("pack_order", task_id)


    def watch_stock(env, shop):
        def report(task, task_id, value):
            env.publish_event("keeper-1", value, task=task, instance=task_id)

        for task_id in itertools.count():
            report("watch_stock", task_id, {"status": "queued"})
            env.stats.task_queued("watch_stock", task_id)
            if shop["boxes"].level > 20:
                yield shop["low"]
            report("watch_stock", task_id, {"status": "started"})
            env.stats.task_started("watch_stock", task_id)
            report("watch_stock", task_id, {"event_type": "boxes_ordered"})
            env.stats.task_finished("watch_stock", task_id)

            report("delivery", task_id, {"status": "started"})
            env.stats.task_started("delivery", task_id)
            yield env.timeout(5 * 3600)
            shop["low"] = env.event()  # for the next time
            yield shop["boxes"].put(80)
            report("delivery", task_id, {"event_type": "boxes_delivered"})
            env.stats.task_finished("delivery", task_id)
    ```

    A SimPy container does not tell a process when its level falls, so `pack_order` wakes `watch_stock` with an event. [Control Calls the Truck](../../simpy/examples/gas-station-refuel.md#control-calls-the-truck) looks at the level every 10 seconds instead.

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

    The whole file is in [Full Files](#full-files).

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

    The whole file is in [Full Files](#full-files).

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

    The whole file is in [Full Files](#full-files).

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

    The whole file is in [Full Files](#full-files).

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

    The whole file is in [Full Files](#full-files).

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

    The whole file is in [Full Files](#full-files).

---

## Full Files

??? example "Declare Them"

    === "YAML"

        ```yaml title="docs/snippets/full/stores-and-containers/stores_containers.yaml"
        # Boxes in a container and packed parcels in a store: each order takes two boxes, and
        # couriers collect the parcels.
        # Run it with: desflow run stores_containers.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        resources:
          packers: {current_cap: 2, max_cap: 4}

        containers:
          # An amount: room for 100 boxes, 20 when the run starts
          stock: {current_cap: 100, max_cap: 100, level: 20}

        stores:
          # Items: room for 5 parcels, empty when the run starts
          parcels: {current_cap: 5, max_cap: 10}

        services:
          packing: {dist: constant, value: 3 s}
          collecting: {dist: constant, value: 1 s}

        arrivals:
          # An order every 2 seconds on average, and a courier every 4 seconds
          orders: {dist: exponential, rate: 0.5, spawn: take_order}
          couriers: {dist: constant, value: 4 s, spawn: collect}

        tasks:
          take_order:
            # Takes no time; its payload says how many boxes the order needs
            payload: {boxes: 2}
            next: pack_order
          pack_order:
            service: packing
            resource: packers
            # Takes the boxes the previous task's payload names, once it has a packer
            get: {container: stock, amount: payload.boxes}
            # Adds its finished payload to the store as an item
            put: {store: parcels}
            payload: {event_type: order_packed}
          collect:
            service: collecting
            # Takes the oldest parcel, waiting while the store is empty
            get: {store: parcels}
            # The parcel the courier took, in the finished event
            item_field: parcel
            payload: {event_type: parcel_collected}

        scenario:
          # A stock count at 30 seconds: the level path sets what the container holds
          - {at: 30, path: Shop.containers.stock.level, value: 50}

        # capacity, level, getters_waiting and putters_waiting every 10 seconds
        stats: minimal

        run: {until: 1 min}
        ```

    === "Builder"

        ```python title="docs/snippets/full/stores-and-containers/stores_containers.py"
        """Boxes in a container and packed parcels in a store, builder API: each order takes two
        boxes, and couriers collect the parcels.

        Run it with: python stores_containers.py
        """

        from desflow import ConsoleEgress, SimulationContext, Transfer

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_resource("packers", current_cap=2, max_cap=4)
        app.add_service("packing", dist="constant", value=3)
        app.add_service("collecting", dist="constant", value=1)
        # An order every 2 seconds on average, and a courier every 4 seconds
        app.add_arrival("orders", dist="exponential", rate=0.5, spawn="take_order")
        app.add_arrival("couriers", dist="constant", value=4, spawn="collect")
        # capacity, level, getters_waiting and putters_waiting every 10 seconds
        app.with_stats("minimal")
        # An amount: room for 100 boxes, 20 when the run starts
        app.add_container("stock", current_cap=100, max_cap=100, level=20)
        # Items: room for 5 parcels, empty when the run starts
        app.add_store("parcels", current_cap=5, max_cap=10)


        @app.task(next="pack_order")
        def take_order(task_id: int):
            """Takes no time; its payload says how many boxes the order needs."""
            return {"boxes": 2}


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
            return {"event_type": "parcel_collected", "parcel": item}


        def stock_count(context: SimulationContext):
            """A stock count at 30 seconds: the level path sets what the container holds."""
            yield context.env.timeout(30)
            context.env.registry.update("Shop.containers.stock.level", 50)


        app.add_process(stock_count)


        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="1 min")
        ```

    === "Low-level"

        ```python title="docs/snippets/full/stores-and-containers/stores_containers_low_level.py"
        """Boxes in a container and packed parcels in a store, low-level API: each order takes two
        boxes, and couriers collect the parcels.

        Run it with: python stores_containers_low_level.py
        """

        import itertools

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            ContainerConfig,
            DistributionConfig,
            DynamicContainer,
            DynamicResource,
            DynamicStore,
            SimParameter,
            SimulationContext,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            # An order every 2 seconds on average, and a courier every 4 seconds
            arrival={
                "orders": DistributionConfig(dist="exponential", rate=0.5),
                "couriers": DistributionConfig(dist="constant", value=4),
            },
            service={
                "packing": DistributionConfig(dist="constant", value=3),
                "collecting": DistributionConfig(dist="constant", value=1),
            },
            resources={"packers": CapacityConfig(current_cap=2, max_cap=4)},
            # An amount: room for 100 boxes, 20 when the run starts
            containers={"stock": ContainerConfig(current_cap=100, max_cap=100, level=20)},
            # Items: room for 5 parcels, empty when the run starts
            stores={"parcels": CapacityConfig(current_cap=5, max_cap=10)},
        )


        def build(env):
            env.registry.register_sim_parameter(PARAMS)
            return {
                "packers": DynamicResource(env, "Shop", "packers"),
                "parcels": DynamicStore(env, "Shop", "parcels"),
                "stock": DynamicContainer(env, "Shop", "stock"),  # starts at 20, as above
            }


        def step(service, status):
            """What a task with a service reports when it waits and when it starts."""
            path = f"Shop.service.{service}"
            return {"path_id": path, "sim_id": "Shop", "service": service, "status": status}


        def pack_order(env, sampler, shop, key, task_id, boxes):
            def publish(value):
                env.publish_event(key, value, task="pack_order", instance=task_id)

            publish(step("packing", "queued"))
            env.stats.task_queued("pack_order", task_id)
            with shop["packers"].request() as request:
                yield request
                yield shop["stock"].get(boxes)  # waits while fewer boxes are left
                publish(step("packing", "started"))
                env.stats.task_started("pack_order", task_id)
                packing = env.registry.get_config("Shop.service.packing")
                yield env.timeout(sampler.sample(packing))
                parcel = {"event_type": "order_packed"}
                yield shop["parcels"].put(parcel)  # waits while the store is full
                publish(parcel)
                env.stats.task_finished("pack_order", task_id)


        def collect(env, sampler, shop, key, task_id):
            def publish(value):
                env.publish_event(key, value, task="collect", instance=task_id)

            publish(step("collecting", "queued"))
            env.stats.task_queued("collect", task_id)
            parcel = yield shop["parcels"].get()  # the oldest; waits while there is none
            publish(step("collecting", "started"))
            env.stats.task_started("collect", task_id)
            collecting = env.registry.get_config("Shop.service.collecting")
            yield env.timeout(sampler.sample(collecting))
            publish({"event_type": "parcel_collected", "parcel": parcel})
            env.stats.task_finished("collect", task_id)


        def orders(env, sampler, shop):
            """Takes each order, which takes no time, and has it packed in two boxes."""
            gap = env.registry.get_config("Shop.arrival.orders")
            for task_id in itertools.count():
                yield env.timeout(sampler.sample(gap))
                key, order = f"orders-{task_id + 1}", {"boxes": 2}
                env.publish_event(key, order, task="take_order", instance=task_id)
                env.stats.task_finished("take_order", task_id)
                env.process(pack_order(env, sampler, shop, key, task_id, order["boxes"]))


        def couriers(env, sampler, shop):
            gap = env.registry.get_config("Shop.arrival.couriers")
            for task_id in itertools.count():
                yield env.timeout(sampler.sample(gap))
                env.process(collect(env, sampler, shop, f"couriers-{task_id + 1}", task_id))


        def stock_count(env):
            """A stock count: sets the level; waiting gets and puts are woken."""
            yield env.timeout(30)
            env.registry.update("Shop.containers.stock.level", 50)


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            shop = build(env)
            env.process(stock_count(env))
            return [
                env.process(orders(env, sampler, shop)),
                env.process(couriers(env, sampler, shop)),
            ]


        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model)
        # capacity, level, getters_waiting and putters_waiting every 10 seconds
        app.with_stats("minimal")

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="1 min")
        ```

??? example "Start with Items and Serve by Priority"

    === "YAML"

        ```yaml title="docs/snippets/full/stores-and-containers/parcel_store.yaml"
        # A shelf that starts with two parcels from yesterday, and gives out express first.
        # Run it with: desflow run parcel_store.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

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

        arrivals:
          orders:
            dist: constant
            value: 1 s
            spawn: pack
            attributes: {priority: 2}
          couriers: {dist: constant, value: 2 s, spawn: collect}

        tasks:
          pack:
            # Each parcel's priority, read when it is put in the store
            put: {store: parcels, priority: attr.priority}
            payload: {order: standard}
            id_field: number
          collect:
            get: {store: parcels}
            # The parcel the courier took, in the finished event
            item_field: parcel
            payload: {event_type: parcel_collected}

        run: {until: 5 s}
        ```

    === "Builder"

        ```python title="docs/snippets/full/stores-and-containers/parcel_store.py"
        """A shelf that starts with two parcels from yesterday, and gives out express first,
        builder API.

        Run it with: python parcel_store.py
        """

        from desflow import ConsoleEgress, SimulationContext, Transfer

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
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
        app.add_arrival(
            "orders", dist="constant", value=1, spawn="pack", attributes={"priority": 2}
        )
        app.add_arrival("couriers", dist="constant", value=2, spawn="collect")


        # Each parcel's priority, read when it is put in the store
        @app.task(put=Transfer(store="parcels", priority="attr.priority"))
        def pack(task_id):
            return {"order": "standard", "number": task_id}


        @app.task(get=Transfer(store="parcels"))
        def collect(task_id, item):
            return {"event_type": "parcel_collected", "parcel": item}


        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until=5)
        ```

    === "Low-level"

        ```python title="docs/snippets/full/stores-and-containers/parcel_store_low_level.py"
        """A shelf that starts with two parcels from yesterday, and gives out express first,
        low-level API.

        Run it with: python parcel_store_low_level.py
        """

        import itertools

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicStore,
            SimParameter,
            SimulationContext,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={
                "orders": DistributionConfig(dist="constant", value=1),
                "couriers": DistributionConfig(dist="constant", value=2),
            },
            stores={"parcels": CapacityConfig(current_cap=10, max_cap=10)},
        )


        def pack(env, parcels, key, task_id):
            parcel = {"order": "standard", "number": task_id}
            # wrap gives the parcel its priority, 2 for a standard one
            yield parcels.put(parcels.wrap(parcel, 2))
            env.publish_event(key, parcel, task="pack", instance=task_id)
            env.stats.task_finished("pack", task_id)


        def collect(env, parcels, key, task_id):
            def publish(value):
                env.publish_event(key, value, task="collect", instance=task_id)

            publish({"status": "queued"})
            env.stats.task_queued("collect", task_id)
            first = yield parcels.get()  # a PriorityItem; .item is the parcel
            publish({"status": "started"})
            env.stats.task_started("collect", task_id)
            publish({"event_type": "parcel_collected", "parcel": first.item})
            env.stats.task_finished("collect", task_id)


        def arrivals(env, sampler, parcels, name, task):
            gap = env.registry.get_config(f"Shop.arrival.{name}")
            for task_id in itertools.count():
                yield env.timeout(sampler.sample(gap))
                env.process(task(env, parcels, f"{name}-{task_id + 1}", task_id))


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            parcels = DynamicStore(
                env,
                "Shop",
                "parcels",
                priority=True,
                # Each pair is held as a PriorityItem
                items=[(2, {"order": "standard-0"}), (1, {"order": "express-0"})],
            )
            return [
                env.process(arrivals(env, sampler, parcels, "orders", pack)),
                env.process(arrivals(env, sampler, parcels, "couriers", collect)),
            ]


        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until=5)
        ```

??? example "Order Again When Stock Is Low"

    === "YAML"

        ```yaml title="docs/snippets/full/stores-and-containers/reorder.yaml"
        # Stock that is ordered again when it runs low: 80 boxes come 5 hours after the level
        # falls to 20.
        #
        # Run it with: desflow run reorder.yaml

        simulation: {sim_id: Shop, factor: 0, random_seed: 1}

        egress:
          - {type: Console}

        arrivals:
          orders: {dist: exponential, mean: 10 min, spawn: pack_order}
          keeper: {initial: 1, spawn: watch_stock}  # one, which watches for the whole run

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

        run: {until: 3 days}
        ```

    === "Builder"

        ```python title="docs/snippets/full/stores-and-containers/reorder.py"
        """Stock that is ordered again when it runs low, builder API: 80 boxes come 5 hours after
        the level falls to 20.

        Run it with: python reorder.py
        """

        from desflow import ConsoleEgress, SimulationContext, Transfer, Wait

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=1)
        app.add_arrival("orders", dist="exponential", mean="10 min", spawn="pack_order")
        # One, which watches for the whole run
        app.add_initial_arrival("keeper", 1, spawn="watch_stock")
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


        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="3 days")
        ```

    === "Low-level"

        ```python title="docs/snippets/full/stores-and-containers/reorder_low_level.py"
        """Stock that is ordered again when it runs low, low-level API: 80 boxes come 5 hours after
        the level falls to 20.

        Run it with: python reorder_low_level.py
        """

        import itertools

        from desflow import (
            ConsoleEgress,
            ContainerConfig,
            DistributionConfig,
            DynamicContainer,
            SimParameter,
            SimulationContext,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", mean=600)},
            containers={"boxes": ContainerConfig(current_cap=200, max_cap=200, level=60)},
        )


        def pack_order(env, shop, key, task_id):
            def publish(value):
                env.publish_event(key, value, task="pack_order", instance=task_id)

            publish({"status": "queued"})
            env.stats.task_queued("pack_order", task_id)
            yield shop["boxes"].get(1)
            if shop["boxes"].level <= 20 and not shop["low"].triggered:
                shop["low"].succeed()  # wakes watch_stock
            publish({"status": "started"})
            env.stats.task_started("pack_order", task_id)
            yield env.timeout(300)
            publish({"event_type": "order_packed"})
            env.stats.task_finished("pack_order", task_id)


        def watch_stock(env, shop):
            def report(task, task_id, value):
                env.publish_event("keeper-1", value, task=task, instance=task_id)

            for task_id in itertools.count():
                report("watch_stock", task_id, {"status": "queued"})
                env.stats.task_queued("watch_stock", task_id)
                if shop["boxes"].level > 20:
                    yield shop["low"]
                report("watch_stock", task_id, {"status": "started"})
                env.stats.task_started("watch_stock", task_id)
                report("watch_stock", task_id, {"event_type": "boxes_ordered"})
                env.stats.task_finished("watch_stock", task_id)

                report("delivery", task_id, {"status": "started"})
                env.stats.task_started("delivery", task_id)
                yield env.timeout(5 * 3600)
                shop["low"] = env.event()  # for the next time
                yield shop["boxes"].put(80)
                report("delivery", task_id, {"event_type": "boxes_delivered"})
                env.stats.task_finished("delivery", task_id)


        def orders(env, sampler, shop):
            gap = env.registry.get_config("Shop.arrival.orders")
            for task_id in itertools.count():
                yield env.timeout(sampler.sample(gap))
                env.process(pack_order(env, shop, f"orders-{task_id + 1}", task_id))


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            # `low` is the event that the stock has fallen to 20
            shop = {"boxes": DynamicContainer(env, "Shop", "boxes"), "low": env.event()}
            env.process(watch_stock(env, shop))
            return [env.process(orders(env, sampler, shop))]


        app = SimulationContext(sim_id="Shop", factor=0, random_seed=1)
        app.add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="3 days")
        ```

??? example "Example: Stock, Parcels and Express Orders"

    === "YAML"

        ```yaml title="examples/yaml/stock.yaml"
        # Stock, parcels and express orders in YAML.
        #
        # The YAML version of stock_example.py, which --api builder downloads. Packing an order
        # takes one box from the stock container and puts the packed parcel in the parcels
        # store, where a courier collects it; two parcels packed yesterday are already there.
        # Express orders have priority 1 and standard orders 2: the packers serve the lowest
        # priority value first, and a courier takes the parcel with the lowest priority
        # value first. The stock runs out, so packing waits until a restock at 40 seconds
        # sets the level to 30.
        #
        # Needs no containers. Runs unpaced and ends after 60 simulation seconds.
        # Run it from its folder with: desflow run stock.yaml

        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        resources:
          # Waiting orders are served by priority, the oldest first among equal priorities.
          packers: {current_cap: 2, max_cap: 4, queue: priority}

        stores:
          # Packed parcels wait here for a courier. Packing waits when it is full.
          parcels:
            current_cap: 10
            max_cap: 10
            # A courier takes the lowest priority value first, the oldest first among equals
            priority: true
            # Two standard parcels packed yesterday: [priority, item] pairs
            items:
              - [2, {event_type: order_packed, order: yesterday-1}]
              - [2, {event_type: order_packed, order: yesterday-2}]

        containers:
          # Boxes on the shelf. current_cap is the most it holds; level is what it holds now.
          stock: {current_cap: 50, max_cap: 50, level: 15}

        services:
          # An expert's estimate: at least 1 second, usually 2, at most 4.
          packing: {dist: triangular, low: 1 s, mode: 2 s, high: 4 s}
          collecting: {dist: uniform, low: 1, high: 3}

        arrivals:
          orders:
            dist: exponential
            rate: 0.5
            spawn: pack
            attributes: {priority: 2}
          express:
            dist: exponential
            rate: 0.1
            spawn: pack
            attributes: {priority: 1}
          couriers: {dist: constant, value: 2, spawn: collect}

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
          collect:
            # A courier waits for a parcel, then takes 1 to 3 seconds to load it.
            service: collecting
            get: {store: parcels}
            # The parcel the courier took, in the finished event.
            item_field: parcel
            payload: {event_type: parcel_collected}

        # The packers', parcels' and stock's readings every 10 seconds, such as
        # Shop.stats.containers.stock.level.
        stats: {level: minimal, interval: 10}

        scenario:
          # A restock: the level path sets what the container holds.
          - {at: 40, path: Shop.containers.stock.level, value: 30}

        run: {until: 60}
        ```

    === "Builder"

        ```python title="examples/builder/stock_example.py"
        """Stock, parcels and express orders, builder API.

        Packing an order takes one box from the `stock` container and puts the packed parcel
        in the `parcels` store, where a courier collects it; two parcels packed yesterday are
        already there. Express orders have priority 1 and standard orders 2: the packers,
        whose queue order is `priority`, serve the lowest priority value first, and a courier
        takes the parcel with the lowest priority value from the priority store first. The
        stock runs out, so packing waits until a restock at 40 seconds sets the level to 30.

        Needs no containers. Runs unpaced and ends after 60 simulation seconds.
        """

        import logging

        from desflow import ConsoleEgress, SimulationContext, Transfer

        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
            datefmt="%H:%M:%S",
        )

        # Two standard parcels packed yesterday: (priority, item) pairs
        YESTERDAY = [
            (2, {"event_type": "order_packed", "order": "yesterday-1"}),
            (2, {"event_type": "order_packed", "order": "yesterday-2"}),
        ]

        app = (
            SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            .add_egress(ConsoleEgress())
            # Waiting orders are served by priority, the oldest first among equal priorities
            .add_resource("packers", current_cap=2, max_cap=4, queue="priority")
            # Packed parcels wait here for a courier; packing waits when it is full. A
            # courier takes the lowest priority value first, the oldest first among equals.
            .add_store("parcels", current_cap=10, max_cap=10, priority=True, items=YESTERDAY)
            # current_cap is the most it holds; level is what it holds now
            .add_container("stock", current_cap=50, max_cap=50, level=15)
            # An expert's estimate: at least 1 second, usually 2, at most 4
            .add_service("packing", dist="triangular", low=1, mode=2, high=4)
            .add_service("collecting", dist="uniform", low=1, high=3)
            .add_arrival("orders", dist="exponential", rate=0.5, attributes={"priority": 2})
            .add_arrival("express", dist="exponential", rate=0.1, attributes={"priority": 1})
            .add_arrival("couriers", dist="constant", value=2)
            # The packers', parcels' and stock's readings every 10 seconds
            .with_stats("minimal", interval=10.0)
        )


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


        @app.task(service_id="collecting", get=Transfer(store="parcels"))
        def collect(task_id, context, item):
            """A courier waits for a parcel, then takes 1 to 3 seconds to load it."""
            # `item` is the parcel the courier took
            return {"event_type": "parcel_collected", "parcel": item}


        def order_loop(arrival):
            """Spawns a pack task for every arrival of `arrival`."""

            def loop(context):
                while True:
                    entity = yield context.wait_for_arrival(arrival)
                    # One counter per task, shared by both order arrivals
                    context.spawn(pack(context.next_instance("pack"), context, entity=entity))

            return loop


        app.arrival_loop("orders")(order_loop("orders"))
        app.arrival_loop("express")(order_loop("express"))


        @app.arrival_loop("couriers")
        def courier_loop(context):
            """Spawns a collect task for every courier."""
            while True:
                entity = yield context.wait_for_arrival("couriers")
                context.spawn(collect(context.next_instance("collect"), context, entity=entity))


        def restock(context):
            """A restock at 40 seconds: the level path sets what the container holds."""
            yield context.env.timeout(40)
            context.env.registry.update("Shop.containers.stock.level", 30)


        app.add_process(restock)


        def run():
            """Runs 60 simulation seconds."""
            app.run(until=60)


        if __name__ == "__main__":
            run()
        ```

    === "Low-level"

        ```python title="examples/low-level/stock_example.py"
        """Stock, parcels and express orders, low-level API.

        The low-level version of `builder/stock_example.py`. Packing an order takes one box from
        the `stock` container and puts the packed parcel in the `parcels` store, where a
        courier collects it; two parcels packed yesterday are already there. The packers'
        queue order is `priority`, so express orders (priority 1) are served before standard
        ones (priority 2), and the parcels store is a priority store, so a courier takes an
        express parcel first. The stock runs out, so packing waits until a restock at 40 seconds
        sets the level to 30.

        Needs no containers. Runs unpaced and ends after 60 simulation seconds.
        """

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
            DynamicStore,
            Sampler,
            SimParameter,
        )

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={
                "orders": DistributionConfig(dist="exponential", rate=0.5),
                "express": DistributionConfig(dist="exponential", rate=0.1),
                "couriers": DistributionConfig(dist="constant", value=2),
            },
            service={
                "packing": DistributionConfig(dist="triangular", low=1, mode=2, high=4),
                "collecting": DistributionConfig(dist="uniform", low=1, high=3),
            },
            resources={"packers": CapacityConfig(current_cap=2, max_cap=4)},
            stores={"parcels": CapacityConfig(current_cap=10, max_cap=10)},
            # current_cap is the most it holds; level is what it holds at the start
            containers={"stock": ContainerConfig(current_cap=50, max_cap=50, level=15)},
        )
        PRIORITIES = {"orders": 2, "express": 1}
        # Two standard parcels packed yesterday: (priority, item) pairs
        YESTERDAY = [
            (2, {"event_type": "order_packed", "order": "yesterday-1"}),
            (2, {"event_type": "order_packed", "order": "yesterday-2"}),
        ]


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


        def collect(env, sampler, shop, key, task_id):
            """A courier waits for a parcel, then takes 1 to 3 seconds to load it."""
            path_id = "Shop.service.collecting"

            def publish(value):
                env.publish_event(key, value, task="collect", instance=task_id)

            publish(
                {
                    "path_id": path_id,
                    "sim_id": "Shop",
                    "service": "collecting",
                    "status": "queued",
                }
            )
            env.stats.task_queued("collect", task_id)
            # A PriorityItem; .item is the parcel
            parcel = yield shop["parcels"].get()
            publish(
                {
                    "path_id": path_id,
                    "sim_id": "Shop",
                    "service": "collecting",
                    "status": "started",
                }
            )
            env.stats.task_started("collect", task_id)
            yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
            publish({"event_type": "parcel_collected", "parcel": parcel.item})
            env.stats.task_finished("collect", task_id)


        def order_generator(env, sampler, shop, arrival, pack_ids):
            """Spawns a pack task for every arrival, keyed orders-1, express-1 and so on."""
            gap = env.registry.get_config(f"Shop.arrival.{arrival}")
            for number in itertools.count(1):
                yield env.timeout(sampler.sample(gap))
                key = f"{arrival}-{number}"
                env.process(pack(env, sampler, shop, key, PRIORITIES[arrival], next(pack_ids)))


        def courier_generator(env, sampler, shop):
            """Spawns a collect task for every courier."""
            gap = env.registry.get_config("Shop.arrival.couriers")
            for number in itertools.count(1):
                yield env.timeout(sampler.sample(gap))
                env.process(collect(env, sampler, shop, f"couriers-{number}", number - 1))


        def restock(env):
            """A restock at 40 seconds: the level path sets what the container holds."""
            yield env.timeout(40)
            env.registry.update("Shop.containers.stock.level", 30)


        def build(env):
            """Builds the packers, the store and the container, in the builder's order."""
            return {
                "packers": DynamicResource(env, "Shop", "packers", queue="priority"),
                # A courier takes the lowest priority value first, the oldest first among equals
                "parcels": DynamicStore(env, "Shop", "parcels", priority=True, items=YESTERDAY),
                "stock": DynamicContainer(env, "Shop", "stock"),
            }


        def processes(env, sampler, shop):
            """The arrivals and the restock, in the builder's order."""
            pack_ids = itertools.count()
            return [
                order_generator(env, sampler, shop, "orders", pack_ids),
                order_generator(env, sampler, shop, "express", pack_ids),
                courier_generator(env, sampler, shop),
                restock(env),
            ]


        def run():
            env = DynamicRealtimeEnvironment(factor=0)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress([ConsoleEgress()])
            # The packers', parcels' and stock's readings every 10 seconds
            env.setup_stats("Shop", "minimal", interval=10.0)
            sampler = Sampler(seed=42)
            shop = build(env)
            for process in processes(env, sampler, shop):
                env.process(process)
            try:
                env.run(until=60)
            finally:
                env.teardown()


        if __name__ == "__main__":
            run()
        ```

??? example "Example: Filtered Inventory"

    === "YAML"

        ```yaml title="examples/yaml/filtered_inventory.yaml"
        # Filtered inventory: couriers take only parcels for their own area, in YAML.
        #
        # The YAML version of filtered_inventory_example.py, which --api builder downloads.
        # Packed orders go on one shelf as parcels, each with the area it is going to. A courier
        # for the north or the south takes the oldest parcel for its own area, with a filter,
        # and leaves without one if none comes within 20 seconds.
        #
        # Needs no containers. Runs unpaced and ends after 120 simulation seconds.
        # Run it from its folder with: desflow run filtered_inventory.yaml

        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        resources:
          packers: {current_cap: 2, max_cap: 4}

        stores:
          # Parcels for every area on one shelf, each a mapping with its area.
          parcels: {current_cap: 20, max_cap: 20}

        services:
          packing: {dist: triangular, low: 1 s, mode: 2 s, high: 4 s}

        arrivals:
          north_orders:
            dist: exponential
            rate: 0.3
            spawn: pack
            attributes: {area: north}
          south_orders:
            dist: exponential
            rate: 0.1
            spawn: pack
            attributes: {area: south}
          north_couriers:
            dist: constant
            value: 4
            spawn: collect
            attributes: {area: north}
          south_couriers:
            dist: constant
            value: 6
            spawn: collect
            attributes: {area: south}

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

        # Every 30 seconds, the shelf's readings and how many couriers left empty-handed.
        stats: {level: basic, interval: 30}

        run: {until: 120}
        ```

    === "Builder"

        ```python title="examples/builder/filtered_inventory_example.py"
        """Filtered inventory: couriers take only parcels for their own area, builder API.

        Packed orders go on one shelf as parcels, each with the area it is going to. A
        courier for the north or the south takes the oldest parcel for its own area, with a
        filter, and leaves without one if none comes within 20 seconds.

        Needs no containers. Runs unpaced and ends after 120 simulation seconds.
        """

        import logging

        from desflow import ConsoleEgress, SimulationContext, Transfer

        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
            datefmt="%H:%M:%S",
        )

        app = (
            SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            .add_egress(ConsoleEgress())
            .add_resource("packers", current_cap=2, max_cap=4)
            # Parcels for every area on one shelf, each a mapping with its area
            .add_store("parcels", current_cap=20, max_cap=20)
            .add_service("packing", dist="triangular", low=1, mode=2, high=4)
            .add_arrival(
                "north_orders", dist="exponential", rate=0.3, attributes={"area": "north"}
            )
            .add_arrival(
                "south_orders", dist="exponential", rate=0.1, attributes={"area": "south"}
            )
            .add_arrival(
                "north_couriers", dist="constant", value=4, attributes={"area": "north"}
            )
            .add_arrival(
                "south_couriers", dist="constant", value=6, attributes={"area": "south"}
            )
            # Every 30 seconds, the shelf's readings and how many couriers left empty-handed
            .with_stats("basic", interval=30.0)
        )


        @app.task(service_id="packing", resource_id="packers", put=Transfer(store="parcels"))
        def pack(task_id, context, entity):
            """The parcel goes on the shelf as the payload, with its area."""
            return {"event_type": "order_packed", "area": entity.attributes["area"]}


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


        def spawn_loop(arrival, task, name):
            """Spawns `task` for every arrival of `arrival`."""

            def loop(context):
                while True:
                    entity = yield context.wait_for_arrival(arrival)
                    context.spawn(task(context.next_instance(name), context, entity=entity))

            return loop


        for _arrival in ("north_orders", "south_orders"):
            app.arrival_loop(_arrival)(spawn_loop(_arrival, pack, "pack"))
        for _arrival in ("north_couriers", "south_couriers"):
            app.arrival_loop(_arrival)(spawn_loop(_arrival, collect, "collect"))


        def run():
            """Runs 120 simulation seconds."""
            app.run(until=120)


        if __name__ == "__main__":
            run()
        ```

    === "Low-level"

        ```python title="examples/low-level/filtered_inventory_example.py"
        """Filtered inventory: couriers take only parcels for their own area, low-level API.

        The low-level version of `builder/filtered_inventory_example.py`. Packed orders go on
        one shelf as parcels, each with the area it is going to. A courier for the north or
        the south takes the oldest parcel for its own area, with a filter, and leaves
        without one if none comes within 20 seconds.

        Needs no containers. Runs unpaced and ends after 120 simulation seconds.
        """

        import itertools
        import logging

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            DynamicStore,
            Sampler,
            SimParameter,
        )

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={
                "north_orders": DistributionConfig(dist="exponential", rate=0.3),
                "south_orders": DistributionConfig(dist="exponential", rate=0.1),
                "north_couriers": DistributionConfig(dist="constant", value=4),
                "south_couriers": DistributionConfig(dist="constant", value=6),
            },
            service={
                "packing": DistributionConfig(dist="triangular", low=1, mode=2, high=4),
            },
            resources={"packers": CapacityConfig(current_cap=2, max_cap=4)},
            # Parcels for every area on one shelf, each a mapping with its area
            stores={"parcels": CapacityConfig(current_cap=20, max_cap=20)},
        )
        AREAS = {
            "north_orders": "north",
            "south_orders": "south",
            "north_couriers": "north",
            "south_couriers": "south",
        }


        def pack(env, sampler, shop, key, area, task_id):
            """Packs one order and puts the parcel on the shelf with its area."""
            path_id = "Shop.service.packing"

            def publish(value):
                env.publish_event(key, value, task="pack", instance=task_id)

            env.stats.flow_started(key.rsplit("-", 1)[0])  # the order enters the shop
            publish(
                {"path_id": path_id, "sim_id": "Shop", "service": "packing", "status": "queued"}
            )
            env.stats.task_queued("pack", task_id)
            with shop["packers"].request() as req:
                yield req
                publish(
                    {
                        "path_id": path_id,
                        "sim_id": "Shop",
                        "service": "packing",
                        "status": "started",
                    }
                )
                env.stats.task_started("pack", task_id)
                payload = {"event_type": "order_packed", "area": area}
                yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
                yield shop["parcels"].put(payload)
                publish(payload)
            env.stats.task_finished("pack", task_id)
            env.stats.flow_finished(key.rsplit("-", 1)[0])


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


        def generator(env, sampler, shop, arrival, task, ids):
            """Spawns `task` for every arrival, keyed north_orders-1 and so on."""
            gap = env.registry.get_config(f"Shop.arrival.{arrival}")
            for number in itertools.count(1):
                yield env.timeout(sampler.sample(gap))
                key = f"{arrival}-{number}"
                env.process(task(env, sampler, shop, key, AREAS[arrival], next(ids)))


        def build(env):
            """Builds the packers and the shelf, in the builder's order."""
            return {
                "packers": DynamicResource(env, "Shop", "packers"),
                "parcels": DynamicStore(env, "Shop", "parcels"),
            }


        def processes(env, sampler, shop):
            """The four arrivals, in the builder's order."""
            packs, collects = itertools.count(), itertools.count()
            return [
                generator(env, sampler, shop, "north_orders", pack, packs),
                generator(env, sampler, shop, "south_orders", pack, packs),
                generator(env, sampler, shop, "north_couriers", collect, collects),
                generator(env, sampler, shop, "south_couriers", collect, collects),
            ]


        def run():
            env = DynamicRealtimeEnvironment(factor=0)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress([ConsoleEgress()])
            # Every 30 seconds, the shelf's readings and how many couriers left empty-handed
            env.setup_stats("Shop", "basic", interval=30.0)
            sampler = Sampler(seed=42)
            shop = build(env)
            for process in processes(env, sampler, shop):
                env.process(process)
            try:
                env.run(until=120)
            finally:
                env.teardown()


        if __name__ == "__main__":
            run()
        ```
