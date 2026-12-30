# Advanced Stores

[Stock: Stores and Containers](stores-and-containers.md) covers declaring stock, taking and adding. This page describes four further settings: adding without waiting, the order of service, reading the content, and custom store types.

---

## Overflow

A task can add to a container without waiting for room, such as a supplier who refills a bin and leaves. Write `put: {container: filler, amount: 40, wait: false}`, as the `refill` task of the [Loading Lane](#example-loading-lane) does.

The task goes on at once, and the amount is added as soon as there is room. This has two effects:

- **Such a put cannot be cancelled**, neither by an interrupt nor by `patience`. If tasks add faster than others take, the queue of waiting puts grows without limit.
- **A `get` with `wait: false` discards what it takes**, because the task is gone when the item comes.

---

## Order of Service

By default the task that has waited longest is served next. `get_queue` and `put_queue` change that, as [`queue`](../resources-and-queues/priority-and-urgent-orders.md#rank-the-queue-by-an-expression) does for a resource. The lowest `rank` is first, and `ties` decides between equals:

=== "YAML"

    ```yaml title="docs/snippets/yaml/store_items.yaml:declare"
    stores:
      # A shelf of two, served by priority. The puts that wait for room go in rank order,
      # and the latest of equal ranks goes first. The gets go in rank order too.
      returns:
        current_cap: 2
        max_cap: 2
        priority: true
        put_queue: {rank: attr.rank, ties: lifo}
        get_queue: {rank: attr.rank}
      archive: {}

    containers:
      # The gets and the puts that wait go in rank order, the oldest of equal ranks first
      stock:
        current_cap: 10
        max_cap: 10
        get_queue: {rank: attr.rank}
        put_queue: {rank: attr.rank}
      # A family of two containers, crates[0] and crates[1], made when the run starts
      crates: {current_cap: 5, max_cap: 5, family: true, members: 2}
    ```

    ```yaml title="docs/snippets/yaml/store_items.yaml:items"
    return_parcel:
      # The item put on the shelf is written here, and not the payload: a mapping, with
      # a generator inside it. The priority is read as the put is made.
      put:
        store: returns
        priority: attr.rank
        item:
          parcel: {gen: sequence}
          rank: {gen: attr, name: rank}
      # putting() lists the puts that wait for room at a store or container
      payload:
        event_type: parcel_returned
        waiting: {gen: expr, expr: "len(putting(returns))"}
    file_return:
      get: {store: returns}
      # item is the whole item the get took, and it goes into the archive as it is
      put:
        store: archive
        item: {gen: expr, expr: item}
      # item_priority is the priority of the item a priority store gave
      payload:
        event_type: parcel_filed
        priority: {gen: expr, expr: item_priority}
    ```

=== "Builder"

    ```python title="docs/snippets/full/advanced-stores/store_items.py:declare"
    # A shelf of two, served by priority. The puts that wait for room go in rank order,
    # and the latest of equal ranks goes first. The gets go in rank order too.
    app.add_store(
        "returns",
        current_cap=2,
        max_cap=2,
        priority=True,
        put_queue=QueueOrder(rank="attr.rank", ties="lifo"),
        get_queue=QueueOrder(rank="attr.rank"),
    )
    app.add_store("archive")
    # The gets and the puts that wait go in rank order, the oldest of equal ranks first
    app.add_container(
        "stock",
        current_cap=10,
        max_cap=10,
        get_queue=QueueOrder(rank="attr.rank"),
        put_queue=QueueOrder(rank="attr.rank"),
    )
    # A family of two containers, crates[0] and crates[1], made when the run starts
    app.add_container("crates", current_cap=5, max_cap=5, family=True, members=2)
    ```

    ```python title="docs/snippets/full/advanced-stores/store_items.py:items"
    returned = Template(
        {
            "event_type": "parcel_returned",
            # putting() lists the puts that wait for room at a store or container
            "waiting": {"gen": "expr", "expr": "len(putting(returns))"},
        },
        name="tasks.return_parcel",
    )


    @app.task(
        # The item put on the shelf is written here, and not the payload: a mapping, with
        # a generator inside it. The priority is read as the put is made.
        put=Transfer(
            store="returns",
            priority="attr.rank",
            item={
                "parcel": {"gen": "sequence"},
                "rank": {"gen": "attr", "name": "rank"},
            },
        )
    )
    def return_parcel(task_id):
        return returned


    filed = Template(
        {
            "event_type": "parcel_filed",
            # item_priority is the priority of the item a priority store gave
            "priority": {"gen": "expr", "expr": "item_priority"},
        },
        name="tasks.file_return",
    )


    # item is the whole item the get took, and it goes into the archive as it is
    @app.task(
        get=Transfer(store="returns"),
        put=Transfer(store="archive", item={"gen": "expr", "expr": "item"}),
    )
    def file_return(task_id):
        return filed
    ```

=== "Low-level"

    ```python title="docs/snippets/full/advanced-stores/store_items_low_level.py:declare"
    def build(env):
        return {
            # A shelf of two, served by priority. The puts that wait for room go in rank
            # order, and the latest of equal ranks goes first. So do the gets, the oldest
            # of equal ranks first.
            "returns": DynamicStore(
                env, "Shop", "returns", priority=True, put_ties="lifo", get_ties="fifo"
            ),
            "archive": DynamicStore(env, "Shop", "archive"),
            # The gets and the puts that wait go in rank order, the oldest of equal first
            "stock": DynamicContainer(
                env, "Shop", "stock", get_ties="fifo", put_ties="fifo"
            ),
            # A family of two containers is a list of two
            "crates": [DynamicContainer(env, "Shop", f"crates[{n}]") for n in range(2)],
        }
    ```

    ```python title="docs/snippets/full/advanced-stores/store_items_low_level.py:items"
    def return_parcel(env, shop, key, task_id, rank):
        shelf = shop["returns"]
        # wrap gives the item its priority on the shelf. `rank` is its place in the line.
        item = shelf.wrap({"parcel": task_id, "rank": rank}, rank)
        # put_queue holds the puts that wait for room
        value = {"event_type": "parcel_returned", "waiting": len(shelf.put_queue)}
        yield shelf.put(item, rank=rank)
        env.publish_event(key, value, task="return_parcel", instance=task_id)
        env.stats.task_finished("return_parcel", task_id)


    def file_return(env, shop, key, task_id, rank):
        def publish(value):
            env.publish_event(key, value, task="file_return", instance=task_id)

        publish({"status": "queued"})
        env.stats.task_queued("file_return", task_id)
        taken = yield shop["returns"].get(rank=rank)
        publish({"status": "started"})
        env.stats.task_started("file_return", task_id)
        # .item is the whole item, and it goes into the archive as it is
        yield shop["archive"].put(taken.item)
        publish({"event_type": "parcel_filed", "priority": taken.priority})
        env.stats.task_finished("file_return", task_id)
    ```

    `DynamicStore` and `DynamicContainer` take `get_ties` and `put_ties`, and a `get` or `put` takes the `rank` keyword. A get or put with no `rank` has rank 0.

This ranks the waiting tasks. `priority: true` ranks the items in the store. The two are independent, and the example uses both.

---

## Read the Content

Conditions and payloads can read the items and the queues of a store:

| Write | You get |
|---|---|
| `level.<name>` | how much is there |
| `count(shelf)` | how many items the store holds |
| `count(shelf, item.size == 'M')` | how many of them meet a condition |
| `items(shelf)`, `items(shelf, item.sku)` | the items, or one field of each |
| `putters.<name>`, `getters.<name>` | how many wait to add or to take |
| `putting(shelf)`, `getting(shelf)` | the same as a list, with the `entity` and the `item` or `amount` of each |
| `item`, `item_priority` | what this task has just taken, and its priority |

For example, `payload.sku in items(shelf, item.sku)` is true while the shelf has the article of the order. A waiting task's condition is evaluated again whenever something changes. [Expressions](../ways-to-write-it/expressions.md) lists everything a condition can use.

---

## Custom Store Types

A store in which the last item in leaves first, such as carts in a narrow lane, has no setting. It needs a class. Take `StoreBase` or `ContainerBase`, which are SimPy's `Store` and `Container`, and change `_do_put` or `_do_get`:

=== "YAML"

    ```yaml title="examples/yaml/advanced/loading_lane.yaml:lane"
    stores:
      # A lane of your own type; it holds two carts
      lane: {current_cap: 2, max_cap: 2, type: !python loading_lane_types.Lane}

    containers:
      # A bin of 100: two refills fill 80 of it, so the third put waits for room
      filler: {current_cap: 100, max_cap: 100}

    arrivals:
      express_carts:
        dist: constant
        value: 3
        spawn: park
        attributes: {kind: express}
      standard_carts:
        dist: constant
        value: 5
        spawn: park
        attributes: {kind: standard}
      crew: {dist: constant, value: 7, spawn: load}
      suppliers: {dist: constant, value: 4, spawn: refill}
      helpers: {dist: constant, value: 15, spawn: call_help}

    tasks:
      park:
        # The cart waits outside while the lane is full
        put: {store: lane}
        payload: {event_type: cart_parked}
        attributes: [kind]
      load:
        # The newest cart in the lane, because of the lane's type
        get: {store: lane}
        item_field: cart
        payload: {event_type: cart_loaded}
      refill:
        # The supplier starts to pour and leaves, without waiting for the put
        put: {container: filler, amount: 40, wait: false}
        payload: {event_type: refill_started}
      call_help:
        # Waits until a cart is held outside the full lane
        wait: {condition: putters.lane >= 1}
        payload: {event_type: second_lane_opened}
    ```

    The class is in `loading_lane_types.py`, next to the blueprint, where `!python` looks first. Both are in [Full Files](#full-files).

=== "Builder"

    ```python title="examples/builder/loading_lane_example.py:lane"
    class Lane(StoreBase):
        """A store that gives back the newest item, like carts standing nose to tail."""

        def _do_get(self, event):
            if self.items:
                event.succeed(self.items.pop())


    app = (
        SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        .add_egress(ConsoleEgress())
        # A lane of your own type; it holds two carts
        .add_store("lane", current_cap=2, max_cap=2, type=Lane)
        # A bin of 100: two refills fill 80 of it, so the third put waits for room
        .add_container("filler", current_cap=100, max_cap=100)
        .add_arrival(
            "express_carts", dist="constant", value=3, attributes={"kind": "express"}
        )
        .add_arrival(
            "standard_carts", dist="constant", value=5, attributes={"kind": "standard"}
        )
        .add_arrival("crew", dist="constant", value=7)
        .add_arrival("suppliers", dist="constant", value=4)
        .add_arrival("helpers", dist="constant", value=15)
    )


    # The cart waits outside while the lane is full
    @app.task(put=Transfer(store="lane"))
    def park(task_id, context, entity):
        return {"event_type": "cart_parked", "kind": entity.attributes["kind"]}


    # The newest cart in the lane, because of the lane's type
    @app.task(get=Transfer(store="lane"))
    def load(task_id, context, item):
        return {"event_type": "cart_loaded", "cart": item}


    # The supplier starts to pour and leaves, without waiting for the put
    @app.task(put=Transfer(container="filler", amount=40, wait=False))
    def refill(task_id, context, entity):
        return {"event_type": "refill_started"}


    # Waits until a cart is held outside the full lane
    @app.task(wait=Wait(condition="putters.lane >= 1"))
    def call_help(task_id, context, entity):
        return {"event_type": "second_lane_opened"}
    ```

=== "Low-level"

    ```python title="examples/low-level/loading_lane_example.py:lane"
    class Lane(StoreBase):
        """A store that gives back the newest item, like carts standing nose to tail."""

        def _do_get(self, event):
            if self.items:
                event.succeed(self.items.pop())


    def build(env):
        """Builds the lane and the filler, in the builder's order."""
        return {
            # A lane of your own type; it holds two carts
            "lane": DynamicStore(env, "Shop", "lane", type=Lane),
            # The filler holds 100, the capacity in the parameters
            "filler": DynamicContainer(env, "Shop", "filler"),
        }
    ```

This container counts how often it is filled, and publishes the count as `Shop.restocks`:

=== "YAML"

    `type` names the class in a module beside the file, here the bin in `shop_logic.py`:

    ```yaml title="docs/snippets/full/advanced-stores/counted_bin.yaml:container-type"
    # A container of your own class, from shop_logic.py beside the blueprint
    labels: {current_cap: 10, max_cap: 10, level: 10, type: !python shop_logic.CountedBin}
    ```

=== "Builder"

    ```python title="docs/snippets/full/advanced-stores/counted_bin.py:builder-types"
    class CountedBin(ContainerBase):
        """A container that counts the puts it grants."""

        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.restocks = 0

        def _do_put(self, event):
            granted = super()._do_put(event)
            if event.triggered:
                self.restocks += 1
                event.env.publish_telemetry("Shop.restocks", self.restocks)
            return granted


    app.add_container("labels", current_cap=10, max_cap=10, level=10, type=CountedBin)

    # A task's get or put can also be a Transfer, built once and given to several tasks
    one_label = Transfer(container="labels", amount=1)


    @app.task(get=one_label)
    def print_label(task_id: int):
        return {"event_type": "label_printed"}
    ```

=== "Low-level"

    The class is the one of the Builder tab. The model gives it to the container it builds:

    ```python title="docs/snippets/full/advanced-stores/counted_bin_low_level.py:build"
    labels = DynamicContainer(env, "Shop", "labels", type=CountedBin)
    ```

- Readings and conditions work with the class unchanged.
- `type` does not go together with `priority`, `get_queue` or `put_queue`, because your class sets the order.
- A `filter` needs a class made from `simpy.FilterStore`.

---

## Example: Loading Lane

Carts wait in the lane from above, and a crew loads one into the van every 7 seconds, the newest first. Suppliers fill a bin of 100 units without waiting. When a cart stands outside the full lane, a helper opens a second lane. It needs no other service and ends after 40 seconds of simulation.

=== "YAML"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get loading-lane --api yaml
        cd loading-lane/yaml

        # 3. Run it
        desflow run loading_lane.yaml
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get loading-lane --api yaml
        cd loading-lane/yaml

        # 3. Run it
        desflow run loading_lane.yaml
        ```

    The whole files are in [Full Files](#full-files).

=== "Builder"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get loading-lane --api builder
        cd loading-lane/builder

        # 3. Run it
        uv run --no-project --with desflow loading_lane_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get loading-lane --api builder
        cd loading-lane/builder

        # 3. Run it
        python loading_lane_example.py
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
        desflow examples get loading-lane --api low-level
        cd loading-lane/low-level

        # 3. Run it
        uv run --no-project --with desflow loading_lane_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get loading-lane --api low-level
        cd loading-lane/low-level

        # 3. Run it
        python loading_lane_example.py
        ```

    The whole file is in [Full Files](#full-files).

---

## Full Files

??? example "Order of Service"

    === "YAML"

        ```yaml title="docs/snippets/yaml/store_items.yaml"
        # The Stores and Containers page: ranked queues, an item put by hand and the priority
        # of an item taken. Returned parcels wait for room on a shelf of two, the lowest rank
        # first, and a packer files each into an archive. Buyers wait for boxes, the lowest
        # rank first.
        # Run it with: desflow run store_items.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        stores:
          # A shelf of two, served by priority. The puts that wait for room go in rank order,
          # and the latest of equal ranks goes first. The gets go in rank order too.
          returns:
            current_cap: 2
            max_cap: 2
            priority: true
            put_queue: {rank: attr.rank, ties: lifo}
            get_queue: {rank: attr.rank}
          archive: {}

        containers:
          # The gets and the puts that wait go in rank order, the oldest of equal ranks first
          stock:
            current_cap: 10
            max_cap: 10
            get_queue: {rank: attr.rank}
            put_queue: {rank: attr.rank}
          # A family of two containers, crates[0] and crates[1], made when the run starts
          crates: {current_cap: 5, max_cap: 5, family: true, members: 2}

        arrivals:
          # A returned parcel every second on average, and a buyer every 2 s on average
          returned:
            dist: exponential
            rate: 1
            spawn: return_parcel
            attributes:
              rank: {gen: integer, bounds: [1, 3]}
          buyers:
            dist: exponential
            rate: 0.5
            spawn: buy
            attributes:
              rank: {gen: integer, bounds: [1, 3]}
          # A packer every 4 s, and a delivery of 3 boxes every 5 s
          packer:
            dist: constant
            value: 4 s
            spawn: file_return
            attributes:
              rank: {gen: integer, bounds: [1, 3]}
          deliveries:
            dist: constant
            value: 5 s
            spawn: deliver
            attributes:
              rank: {gen: integer, bounds: [1, 3]}

        tasks:
          return_parcel:
            # The item put on the shelf is written here, and not the payload: a mapping, with
            # a generator inside it. The priority is read as the put is made.
            put:
              store: returns
              priority: attr.rank
              item:
                parcel: {gen: sequence}
                rank: {gen: attr, name: rank}
            # putting() lists the puts that wait for room at a store or container
            payload:
              event_type: parcel_returned
              waiting: {gen: expr, expr: "len(putting(returns))"}
          file_return:
            get: {store: returns}
            # item is the whole item the get took, and it goes into the archive as it is
            put:
              store: archive
              item: {gen: expr, expr: item}
            # item_priority is the priority of the item a priority store gave
            payload:
              event_type: parcel_filed
              priority: {gen: expr, expr: item_priority}
          buy:
            get: {container: stock, amount: 2}
            payload:
              event_type: boxes_sold
              waiting: {gen: expr, expr: "len(getting(stock))"}
          deliver:
            put: {container: stock, amount: 3}
            payload: {event_type: boxes_delivered}

        run: {until: 100 s}
        ```

    === "Builder"

        ```python title="docs/snippets/full/advanced-stores/store_items.py"
        """Ranked queues, an item put by hand and the priority of an item taken, builder API.

        Returned parcels wait for room on a shelf of two, the lowest rank first, and a packer
        files each into an archive. Buyers wait for boxes, the lowest rank first.
        Run it with: python store_items.py
        """

        from desflow import ConsoleEgress, QueueOrder, SimulationContext, Transfer
        from desflow.values import Template, generator

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)

        # A shelf of two, served by priority. The puts that wait for room go in rank order,
        # and the latest of equal ranks goes first. The gets go in rank order too.
        app.add_store(
            "returns",
            current_cap=2,
            max_cap=2,
            priority=True,
            put_queue=QueueOrder(rank="attr.rank", ties="lifo"),
            get_queue=QueueOrder(rank="attr.rank"),
        )
        app.add_store("archive")
        # The gets and the puts that wait go in rank order, the oldest of equal ranks first
        app.add_container(
            "stock",
            current_cap=10,
            max_cap=10,
            get_queue=QueueOrder(rank="attr.rank"),
            put_queue=QueueOrder(rank="attr.rank"),
        )
        # A family of two containers, crates[0] and crates[1], made when the run starts
        app.add_container("crates", current_cap=5, max_cap=5, family=True, members=2)


        def rank():
            # A new generator for each arrival, so each has a random sequence of its own
            return {"rank": generator({"gen": "integer", "bounds": [1, 3]})}


        # A returned parcel every second on average, and a buyer every 2 s on average
        app.add_arrival(
            "returned", dist="exponential", rate=1, spawn="return_parcel", attributes=rank()
        )
        app.add_arrival("buyers", dist="exponential", rate=0.5, spawn="buy", attributes=rank())
        # A packer every 4 s, and a delivery of 3 boxes every 5 s
        app.add_arrival(
            "packer", dist="constant", value=4, spawn="file_return", attributes=rank()
        )
        app.add_arrival(
            "deliveries", dist="constant", value=5, spawn="deliver", attributes=rank()
        )

        returned = Template(
            {
                "event_type": "parcel_returned",
                # putting() lists the puts that wait for room at a store or container
                "waiting": {"gen": "expr", "expr": "len(putting(returns))"},
            },
            name="tasks.return_parcel",
        )


        @app.task(
            # The item put on the shelf is written here, and not the payload: a mapping, with
            # a generator inside it. The priority is read as the put is made.
            put=Transfer(
                store="returns",
                priority="attr.rank",
                item={
                    "parcel": {"gen": "sequence"},
                    "rank": {"gen": "attr", "name": "rank"},
                },
            )
        )
        def return_parcel(task_id):
            return returned


        filed = Template(
            {
                "event_type": "parcel_filed",
                # item_priority is the priority of the item a priority store gave
                "priority": {"gen": "expr", "expr": "item_priority"},
            },
            name="tasks.file_return",
        )


        # item is the whole item the get took, and it goes into the archive as it is
        @app.task(
            get=Transfer(store="returns"),
            put=Transfer(store="archive", item={"gen": "expr", "expr": "item"}),
        )
        def file_return(task_id):
            return filed


        sold = Template(
            {
                "event_type": "boxes_sold",
                "waiting": {"gen": "expr", "expr": "len(getting(stock))"},
            },
            name="tasks.buy",
        )


        @app.task(get=Transfer(container="stock", amount=2))
        def buy(task_id):
            return sold


        @app.task(put=Transfer(container="stock", amount=3))
        def deliver(task_id):
            return {"event_type": "boxes_delivered"}


        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until=100)
        ```

    === "Low-level"

        ```python title="docs/snippets/full/advanced-stores/store_items_low_level.py"
        """Ranked queues, an item put by hand and the priority of an item taken, low-level API.

        Returned parcels wait for room on a shelf of two, the lowest rank first, and a packer
        files each into an archive. Buyers wait for boxes, the lowest rank first.
        Run it with: python store_items_low_level.py
        """

        import itertools

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            ContainerConfig,
            DistributionConfig,
            DynamicContainer,
            DynamicStore,
            SimParameter,
            SimulationContext,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={
                # A returned parcel every second on average, and a buyer every 2 s on average
                "returned": DistributionConfig(dist="exponential", rate=1),
                "buyers": DistributionConfig(dist="exponential", rate=0.5),
                # A packer every 4 s, and a delivery of 3 boxes every 5 s
                "packer": DistributionConfig(dist="constant", value=4),
                "deliveries": DistributionConfig(dist="constant", value=5),
            },
            stores={
                "returns": CapacityConfig(current_cap=2, max_cap=2),
                "archive": CapacityConfig(),
            },
            containers={
                "stock": ContainerConfig(current_cap=10, max_cap=10),
                "crates[0]": ContainerConfig(current_cap=5, max_cap=5),
                "crates[1]": ContainerConfig(current_cap=5, max_cap=5),
            },
        )


        def build(env):
            return {
                # A shelf of two, served by priority. The puts that wait for room go in rank
                # order, and the latest of equal ranks goes first. So do the gets, the oldest
                # of equal ranks first.
                "returns": DynamicStore(
                    env, "Shop", "returns", priority=True, put_ties="lifo", get_ties="fifo"
                ),
                "archive": DynamicStore(env, "Shop", "archive"),
                # The gets and the puts that wait go in rank order, the oldest of equal first
                "stock": DynamicContainer(
                    env, "Shop", "stock", get_ties="fifo", put_ties="fifo"
                ),
                # A family of two containers is a list of two
                "crates": [DynamicContainer(env, "Shop", f"crates[{n}]") for n in range(2)],
            }


        def return_parcel(env, shop, key, task_id, rank):
            shelf = shop["returns"]
            # wrap gives the item its priority on the shelf. `rank` is its place in the line.
            item = shelf.wrap({"parcel": task_id, "rank": rank}, rank)
            # put_queue holds the puts that wait for room
            value = {"event_type": "parcel_returned", "waiting": len(shelf.put_queue)}
            yield shelf.put(item, rank=rank)
            env.publish_event(key, value, task="return_parcel", instance=task_id)
            env.stats.task_finished("return_parcel", task_id)


        def file_return(env, shop, key, task_id, rank):
            def publish(value):
                env.publish_event(key, value, task="file_return", instance=task_id)

            publish({"status": "queued"})
            env.stats.task_queued("file_return", task_id)
            taken = yield shop["returns"].get(rank=rank)
            publish({"status": "started"})
            env.stats.task_started("file_return", task_id)
            # .item is the whole item, and it goes into the archive as it is
            yield shop["archive"].put(taken.item)
            publish({"event_type": "parcel_filed", "priority": taken.priority})
            env.stats.task_finished("file_return", task_id)


        def buy(env, shop, key, task_id, rank):
            def publish(value):
                env.publish_event(key, value, task="buy", instance=task_id)

            publish({"status": "queued"})
            env.stats.task_queued("buy", task_id)
            yield shop["stock"].get(2, rank=rank)
            publish({"status": "started"})
            env.stats.task_started("buy", task_id)
            waiting = len(shop["stock"].get_queue)
            publish({"event_type": "boxes_sold", "waiting": waiting})
            env.stats.task_finished("buy", task_id)


        def deliver(env, shop, key, task_id, rank):
            yield shop["stock"].put(3, rank=rank)
            value = {"event_type": "boxes_delivered"}
            env.publish_event(key, value, task="deliver", instance=task_id)
            env.stats.task_finished("deliver", task_id)


        def arrivals(env, sampler, shop, name, task):
            """Starts `task` at each arrival of `name`, with a rank from 1 to 3."""
            gap = env.registry.get_config(f"Shop.arrival.{name}")
            # The random sequence that the blueprint draws from
            ranks = sampler.generator(f"arrivals.{name}.attributes.rank")
            for task_id in itertools.count():
                yield env.timeout(sampler.sample(gap))
                rank = int(ranks.integers(1, 4))
                env.process(task(env, shop, f"{name}-{task_id + 1}", task_id, rank))


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            shop = build(env)
            return [
                env.process(arrivals(env, sampler, shop, "returned", return_parcel)),
                env.process(arrivals(env, sampler, shop, "buyers", buy)),
                env.process(arrivals(env, sampler, shop, "packer", file_return)),
                env.process(arrivals(env, sampler, shop, "deliveries", deliver)),
            ]


        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until=100)
        ```

??? example "Example: Loading Lane"

    === "YAML"

        ```yaml title="examples/yaml/advanced/loading_lane.yaml"
        # Loading lane: a lane of your own type, a bin that fills up and a put that is not
        # waited for, in YAML.
        #
        # The YAML version of loading_lane_example.py, which --api builder downloads. Carts of
        # parcels wait in a narrow lane, which holds two. The lane is a store of your own type
        # (loading_lane_types.Lane) that gives back the newest cart first. A crew loads one cart
        # into the van every 7 seconds. A supplier pours filler into a bin and leaves without
        # waiting; the bin holds 100, so the third refill waits for room that never comes. A
        # helper waits until a cart is held outside the full lane (putters.lane >= 1) and then
        # opens a second lane.
        #
        # Needs no Docker service. Runs unpaced and ends after 40 simulation seconds.
        # Run it from its folder with: desflow run loading_lane.yaml

        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        stores:
          # A lane of your own type; it holds two carts
          lane: {current_cap: 2, max_cap: 2, type: !python loading_lane_types.Lane}

        containers:
          # A bin of 100: two refills fill 80 of it, so the third put waits for room
          filler: {current_cap: 100, max_cap: 100}

        arrivals:
          express_carts:
            dist: constant
            value: 3
            spawn: park
            attributes: {kind: express}
          standard_carts:
            dist: constant
            value: 5
            spawn: park
            attributes: {kind: standard}
          crew: {dist: constant, value: 7, spawn: load}
          suppliers: {dist: constant, value: 4, spawn: refill}
          helpers: {dist: constant, value: 15, spawn: call_help}

        tasks:
          park:
            # The cart waits outside while the lane is full
            put: {store: lane}
            payload: {event_type: cart_parked}
            attributes: [kind]
          load:
            # The newest cart in the lane, because of the lane's type
            get: {store: lane}
            item_field: cart
            payload: {event_type: cart_loaded}
          refill:
            # The supplier starts to pour and leaves, without waiting for the put
            put: {container: filler, amount: 40, wait: false}
            payload: {event_type: refill_started}
          call_help:
            # Waits until a cart is held outside the full lane
            wait: {condition: putters.lane >= 1}
            payload: {event_type: second_lane_opened}

        run: {until: 40}
        ```

        ```python title="examples/yaml/advanced/loading_lane_types.py"
        """The store type the loading lane example uses: a lane where the newest cart goes first."""

        from desflow import StoreBase


        class Lane(StoreBase):
            """A store that gives back the newest item, like carts standing nose to tail."""

            def _do_get(self, event):
                if self.items:
                    event.succeed(self.items.pop())
        ```

    === "Builder"

        ```python title="examples/builder/loading_lane_example.py"
        """Loading lane: a lane of your own type, a bin that fills up and a put that is not waited for, builder API.

        Carts of parcels wait in a narrow lane, which holds two. The lane is a store of your own
        type (`Lane`) that gives back the newest cart first. A crew loads one cart into the van
        every 7 seconds. A supplier pours filler into a bin and leaves without waiting; the bin
        holds 100, so the third refill waits for room that never comes. A helper waits until a
        cart is held outside the full lane (`putters.lane >= 1`) and then opens a second lane.

        Needs no Docker service. Runs unpaced and ends after 40 simulation seconds.
        """

        import logging

        from desflow import ConsoleEgress, SimulationContext, StoreBase, Transfer, Wait

        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
            datefmt="%H:%M:%S",
        )


        class Lane(StoreBase):
            """A store that gives back the newest item, like carts standing nose to tail."""

            def _do_get(self, event):
                if self.items:
                    event.succeed(self.items.pop())


        app = (
            SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            .add_egress(ConsoleEgress())
            # A lane of your own type; it holds two carts
            .add_store("lane", current_cap=2, max_cap=2, type=Lane)
            # A bin of 100: two refills fill 80 of it, so the third put waits for room
            .add_container("filler", current_cap=100, max_cap=100)
            .add_arrival(
                "express_carts", dist="constant", value=3, attributes={"kind": "express"}
            )
            .add_arrival(
                "standard_carts", dist="constant", value=5, attributes={"kind": "standard"}
            )
            .add_arrival("crew", dist="constant", value=7)
            .add_arrival("suppliers", dist="constant", value=4)
            .add_arrival("helpers", dist="constant", value=15)
        )


        # The cart waits outside while the lane is full
        @app.task(put=Transfer(store="lane"))
        def park(task_id, context, entity):
            return {"event_type": "cart_parked", "kind": entity.attributes["kind"]}


        # The newest cart in the lane, because of the lane's type
        @app.task(get=Transfer(store="lane"))
        def load(task_id, context, item):
            return {"event_type": "cart_loaded", "cart": item}


        # The supplier starts to pour and leaves, without waiting for the put
        @app.task(put=Transfer(container="filler", amount=40, wait=False))
        def refill(task_id, context, entity):
            return {"event_type": "refill_started"}


        # Waits until a cart is held outside the full lane
        @app.task(wait=Wait(condition="putters.lane >= 1"))
        def call_help(task_id, context, entity):
            return {"event_type": "second_lane_opened"}


        def spawn_loop(arrival, task, name):
            """Spawns `task` for every arrival of `arrival`."""

            def loop(context):
                while True:
                    entity = yield context.wait_for_arrival(arrival)
                    context.spawn(task(context.next_instance(name), context, entity=entity))

            return loop


        for _arrival in ("express_carts", "standard_carts"):
            app.arrival_loop(_arrival)(spawn_loop(_arrival, park, "park"))
        app.arrival_loop("crew")(spawn_loop("crew", load, "load"))
        app.arrival_loop("suppliers")(spawn_loop("suppliers", refill, "refill"))
        app.arrival_loop("helpers")(spawn_loop("helpers", call_help, "call_help"))


        def run():
            """Runs 40 simulation seconds."""
            app.run(until=40)


        if __name__ == "__main__":
            run()
        ```

    === "Low-level"

        ```python title="examples/low-level/loading_lane_example.py"
        """Loading lane: a lane of your own type, a bin that fills up and a put that is not waited for, low-level API.

        The low-level version of `builder/loading_lane_example.py`. Carts of parcels wait in a
        narrow lane, which holds two. The lane is a store of your own type (`Lane`) that gives
        back the newest cart first. A crew loads one cart into the van every 7 seconds. A
        supplier pours filler into a bin and leaves without waiting; the bin holds 100, so the
        third refill waits for room that never comes. A helper waits until a cart is held outside
        the full lane (`putters_waiting` is above 0) and then opens a second lane.

        Needs no Docker service. Runs unpaced and ends after 40 simulation seconds.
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
            DynamicStore,
            Sampler,
            SimParameter,
            StoreBase,
        )

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={
                "express_carts": DistributionConfig(dist="constant", value=3),
                "standard_carts": DistributionConfig(dist="constant", value=5),
                "crew": DistributionConfig(dist="constant", value=7),
                "suppliers": DistributionConfig(dist="constant", value=4),
                "helpers": DistributionConfig(dist="constant", value=15),
            },
            stores={"lane": CapacityConfig(current_cap=2, max_cap=2)},
            # A bin of 100: two refills fill 80 of it, so the third put waits for room
            containers={"filler": ContainerConfig(current_cap=100, max_cap=100)},
        )
        KIND = {"express_carts": "express", "standard_carts": "standard"}


        class Lane(StoreBase):
            """A store that gives back the newest item, like carts standing nose to tail."""

            def _do_get(self, event):
                if self.items:
                    event.succeed(self.items.pop())


        def build(env):
            """Builds the lane and the filler, in the builder's order."""
            return {
                # A lane of your own type; it holds two carts
                "lane": DynamicStore(env, "Shop", "lane", type=Lane),
                # The filler holds 100, the capacity in the parameters
                "filler": DynamicContainer(env, "Shop", "filler"),
            }


        def park(env, dock, key, kind, task_id):
            """The cart waits outside while the lane is full, then publishes."""
            payload = {"event_type": "cart_parked", "kind": kind}
            yield dock["lane"].put(payload)
            env.publish_event(key, payload, task="park", instance=task_id)


        def load(env, dock, key, task_id):
            """Takes the newest cart in the lane, because of the lane's type."""

            def publish(value):
                env.publish_event(key, value, task="load", instance=task_id)

            publish({"status": "queued"})
            cart = yield dock["lane"].get()
            publish({"status": "started"})
            publish({"event_type": "cart_loaded", "cart": cart})


        def refill(env, dock, key, task_id):
            """Starts the refill and leaves; the put is not yielded, so nothing waits for it."""
            dock["filler"].put(40)
            env.publish_event(
                key, {"event_type": "refill_started"}, task="refill", instance=task_id
            )
            yield env.timeout(0)


        def call_help(env, dock, key, task_id):
            """Waits until a cart is held outside the full lane, then opens a second lane."""

            def publish(value):
                env.publish_event(key, value, task="call_help", instance=task_id)

            publish({"status": "queued"})
            held = env.event()

            def check():
                if dock["lane"].putters_waiting >= 1 and not held.triggered:
                    held.succeed()

            check()
            if not held.triggered:
                # queues=True: the length of the put queue is what the check reads
                env.watch_changes(check, queues=True)
                yield held
                env.unwatch_changes(check)
            publish({"status": "started"})
            publish({"event_type": "second_lane_opened"})


        def generator(env, sampler, dock, arrival, task, ids):
            """Spawns `task` for every arrival, keyed express_carts-1 and so on."""
            gap = env.registry.get_config(f"Shop.arrival.{arrival}")
            for number in itertools.count(1):
                yield env.timeout(sampler.sample(gap))
                key = f"{arrival}-{number}"
                extra = (KIND[arrival],) if arrival in KIND else ()
                env.process(task(env, dock, key, *extra, next(ids)))


        def processes(env, sampler, dock):
            """The five arrivals, in the builder's order."""
            parks = itertools.count()
            return [
                generator(env, sampler, dock, "express_carts", park, parks),
                generator(env, sampler, dock, "standard_carts", park, parks),
                generator(env, sampler, dock, "crew", load, itertools.count()),
                generator(env, sampler, dock, "suppliers", refill, itertools.count()),
                generator(env, sampler, dock, "helpers", call_help, itertools.count()),
            ]


        def run():
            env = DynamicRealtimeEnvironment(factor=0)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress([ConsoleEgress()])
            sampler = Sampler(seed=42)
            dock = build(env)
            for process in processes(env, sampler, dock):
                env.process(process)
            try:
                env.run(until=40)
            finally:
                env.teardown()


        if __name__ == "__main__":
            run()
        ```

??? example "Custom Store Types"

    === "YAML"

        ```yaml title="docs/snippets/full/advanced-stores/counted_bin.yaml"
        # A bin of parcel labels that counts how often it is filled: a container of your own
        # class. Each order takes a label, and 4 labels are added every 20 seconds.
        # The class is in shop_logic.py, beside this file.
        # Run it with: desflow run counted_bin.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        containers:
          # A container of your own class, from shop_logic.py beside the blueprint
          labels: {current_cap: 10, max_cap: 10, level: 10, type: !python shop_logic.CountedBin}

        arrivals:
          # An order every 5 seconds on average
          orders: {dist: exponential, rate: 0.2, spawn: print_label}
          refills: {dist: constant, value: 20 s, spawn: add_labels}

        tasks:
          print_label:
            get: {container: labels, amount: 1}
            payload: {event_type: label_printed}
          add_labels:
            # Waits until there is room for 4 labels
            put: {container: labels, amount: 4}
            payload: {event_type: labels_added}

        run: {until: 2 min}
        ```

        ```python title="docs/snippets/full/advanced-stores/shop_logic.py"
        """The container type of counted_bin.yaml."""

        from desflow import ContainerBase


        class CountedBin(ContainerBase):
            """A container that counts the puts it grants."""

            def __init__(self, *args, **kwargs):
                super().__init__(*args, **kwargs)
                self.restocks = 0

            def _do_put(self, event):
                granted = super()._do_put(event)
                if event.triggered:
                    self.restocks += 1
                    event.env.publish_telemetry("Shop.restocks", self.restocks)
                return granted


        ```

    === "Builder"

        ```python title="docs/snippets/full/advanced-stores/counted_bin.py"
        """A bin of parcel labels that counts how often it is filled, builder API.

        Each order takes a label, and 4 labels are added every 20 seconds.
        Run it with: python counted_bin.py
        """

        from desflow import ConsoleEgress, ContainerBase, SimulationContext, Transfer

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        # An order every 5 seconds on average
        app.add_arrival("orders", dist="exponential", rate=0.2, spawn="print_label")
        app.add_arrival("refills", dist="constant", value=20, spawn="add_labels")


        class CountedBin(ContainerBase):
            """A container that counts the puts it grants."""

            def __init__(self, *args, **kwargs):
                super().__init__(*args, **kwargs)
                self.restocks = 0

            def _do_put(self, event):
                granted = super()._do_put(event)
                if event.triggered:
                    self.restocks += 1
                    event.env.publish_telemetry("Shop.restocks", self.restocks)
                return granted


        app.add_container("labels", current_cap=10, max_cap=10, level=10, type=CountedBin)

        # A task's get or put can also be a Transfer, built once and given to several tasks
        one_label = Transfer(container="labels", amount=1)


        @app.task(get=one_label)
        def print_label(task_id: int):
            return {"event_type": "label_printed"}


        # Waits until there is room for 4 labels
        @app.task(put=Transfer(container="labels", amount=4))
        def add_labels(task_id):
            return {"event_type": "labels_added"}


        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="2 min")
        ```

    === "Low-level"

        ```python title="docs/snippets/full/advanced-stores/counted_bin_low_level.py"
        """A bin of parcel labels that counts how often it is filled, low-level API.

        Each order takes a label, and 4 labels are added every 20 seconds.
        Run it with: python counted_bin_low_level.py
        """

        import itertools

        from desflow import (
            ConsoleEgress,
            ContainerBase,
            ContainerConfig,
            DistributionConfig,
            DynamicContainer,
            SimParameter,
            SimulationContext,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={
                # An order every 5 seconds on average
                "orders": DistributionConfig(dist="exponential", rate=0.2),
                "refills": DistributionConfig(dist="constant", value=20),
            },
            containers={"labels": ContainerConfig(current_cap=10, max_cap=10, level=10)},
        )


        class CountedBin(ContainerBase):
            """A container that counts the puts it grants."""

            def __init__(self, *args, **kwargs):
                super().__init__(*args, **kwargs)
                self.restocks = 0

            def _do_put(self, event):
                granted = super()._do_put(event)
                if event.triggered:
                    self.restocks += 1
                    event.env.publish_telemetry("Shop.restocks", self.restocks)
                return granted


        def print_label(env, labels, key, task_id):
            def publish(value):
                env.publish_event(key, value, task="print_label", instance=task_id)

            publish({"status": "queued"})
            env.stats.task_queued("print_label", task_id)
            yield labels.get(1)
            publish({"status": "started"})
            env.stats.task_started("print_label", task_id)
            publish({"event_type": "label_printed"})
            env.stats.task_finished("print_label", task_id)


        def add_labels(env, labels, key, task_id):
            yield labels.put(4)  # waits until there is room for 4 labels
            value = {"event_type": "labels_added"}
            env.publish_event(key, value, task="add_labels", instance=task_id)
            env.stats.task_finished("add_labels", task_id)


        def arrivals(env, sampler, labels, name, task):
            gap = env.registry.get_config(f"Shop.arrival.{name}")
            for task_id in itertools.count():
                yield env.timeout(sampler.sample(gap))
                env.process(task(env, labels, f"{name}-{task_id + 1}", task_id))


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            labels = DynamicContainer(env, "Shop", "labels", type=CountedBin)
            return [
                env.process(arrivals(env, sampler, labels, "orders", print_label)),
                env.process(arrivals(env, sampler, labels, "refills", add_labels)),
            ]


        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="2 min")
        ```
