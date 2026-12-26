# Advanced Stores

[Stock: Stores and Containers](stores-and-containers.md) covers what most models need. This page is for the rest: add without waiting, decide who is served first, ask what is inside, and write a store of your own.

---

## Add Without Waiting

A supplier pours packing filler into a bin and leaves. They do not wait until all of it is in. For this, write `put: {container: filler, amount: 40, wait: false}`, as the `refill` task of the [Loading Lane](#example-loading-lane) does.

The task goes on at once, and the filler goes in as soon as there is room. Two things to know:

- **Nobody can stop it any more**, neither an interrupt nor `patience`. If you add faster than others take, the line grows without end.
- **A `get` with `wait: false` throws away what it takes**, because the task is gone when the item comes.

---

## Who Is Served First

Normally whoever waits longest is next. `get_queue` and `put_queue` change that, as [`queue`](../resources/priority-and-preemption.md#rank-the-line-by-an-expression) does for a resource. The lowest `rank` is first, and `ties` decides between equals:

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

    ```python title="docs/snippets/pages/store_items.py:declare"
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

    ```python title="docs/snippets/pages/store_items.py:items"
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

    ```python title="docs/snippets/pages/store_items.py:low-level-queue"
    env = DynamicRealtimeEnvironment(factor=0.0)
    env.registry.register_sim_parameter(
        SimParameter(
            sim_id="Shop", stores={"returns": CapacityConfig(current_cap=1, max_cap=1)}
        )
    )
    # The waiting puts go in rank order, and the latest of equal ranks goes first
    shelf = DynamicStore(env, "Shop", "returns", put_ties="lifo")
    taken = []


    def filing(env):
        yield shelf.put("a")  # fills the shelf of one
        for parcel, rank in (("b", 2), ("c", 1), ("d", 1)):
            shelf.put(parcel, rank=rank)  # each waits for room, with its rank
        for _ in range(4):
            taken.append((yield shelf.get()))
    ```

    `DynamicStore` and `DynamicContainer` take `get_ties` and `put_ties`, and a `get` or `put` takes the `rank` keyword. A get or put with no `rank` has rank 0.

This ranks the tasks that wait. `priority: true` ranks the items on the shelf. The two are independent, and the example uses both.

---

## Ask What Is Inside

Conditions and payloads can ask a store about its items and its lines:

| Write | You get |
|---|---|
| `level.<name>` | how much is there |
| `count(shelf)` | how many items the store holds |
| `count(shelf, item.size == 'M')` | how many of them meet a condition |
| `items(shelf)`, `items(shelf, item.sku)` | the items, or one field of each |
| `putters.<name>`, `getters.<name>` | how many wait to add or to take |
| `putting(shelf)`, `getting(shelf)` | the same as a list, with the `entity` and the `item` or `amount` of each |
| `item`, `item_priority` | what this task has just taken, and its priority |

For example, `payload.sku in items(shelf, item.sku)` is true while the shelf has the article of the order. A task that waits for such a condition is asked again whenever something changes. [Expressions](../../reference/expressions.md) lists everything a condition can use.

---

## Write Your Own Type

Carts of parcels stand nose to tail in a narrow lane, and the last one in must leave first. No setting does that, so write a class. Take `StoreBase` or `ContainerBase`, which are SimPy's `Store` and `Container`, and change `_do_put` or `_do_get`:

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

    The class is in [`examples/yaml/advanced/loading_lane_types.py`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/yaml/advanced/loading_lane_types.py), next to the blueprint, which `!python` finds first.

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

This container counts how often it is filled:

=== "YAML"

    `type` names the class in a module beside the file, here a copy of the bin in `shop_logic.py`:

    ```yaml title="docs/snippets/yaml/stores_containers.yaml:container-type"
    # A container of your own class, from shop_logic.py beside the blueprint
    labels: {current_cap: 10, max_cap: 10, level: 10, type: !python shop_logic.CountedBin}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/stores_containers.py:builder-types"
    class CountedBin(ContainerBase):
        """A container that counts the puts it grants."""

        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.restocks = 0

        def _do_put(self, event):
            granted = super()._do_put(event)
            if event.triggered:
                self.restocks += 1
            return granted


    app.add_container("labels", current_cap=10, level=10, type=CountedBin)

    # A task's get or put can also be a Transfer, built once and given to several tasks
    one_label = Transfer(container="labels", amount=1)


    @app.task(get=one_label)
    def print_label(task_id: int):
        return {"event_type": "label_printed"}
    ```

=== "Low-level"

    A low-level model builds an instance of the class itself, as the Low-level tab above builds the lane and the bin.

- Readings and conditions follow your class without further work.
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

    The whole files are [`examples/yaml/advanced/loading_lane.yaml`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/yaml/advanced/loading_lane.yaml) and [`examples/yaml/advanced/loading_lane_types.py`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/yaml/advanced/loading_lane_types.py).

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

    The whole file is [`examples/builder/loading_lane_example.py`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/builder/loading_lane_example.py).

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

    The whole file is [`examples/low-level/loading_lane_example.py`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/low-level/loading_lane_example.py).
