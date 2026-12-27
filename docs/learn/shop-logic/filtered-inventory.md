# Filtered Inventory

The shop now sells shirts in three sizes. In all, a shirt arrives every 10 seconds, and an order arrives every 10 seconds, so there are enough shirts. But half the orders ask for medium, and only four shirts in ten are medium. This page counts the customers who go without a shirt although the shelf is full.

---

## Create the Store

The boxes of [Stock](stock.md) were all alike, so a number was enough. Shirts differ. A **store** holds single items, each with its own values, such as `{size: M}`:

=== "YAML"

    ```yaml title="docs/snippets/yaml/filtered_inventory.yaml:shelf"
    stores:
      # Shirts of every size on one shelf, each item a mapping such as {size: M}
      shelf: {current_cap: 1000, max_cap: 1000}
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/filtered_inventory.py:shelf"
    # Shirts of every size on one shelf, each item a mapping such as {"size": "M"}
    app.add_store("shelf", current_cap=1000, max_cap=1000)
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/filtered_inventory_low_level.py:shelf"
    # Shirts of every size on one shelf, each item a mapping such as {"size": "M"}
    stores={"shelf": CapacityConfig(current_cap=1000, max_cap=1000)},
    ```

Each size has its own arrival of shirts and its own arrival of orders. An attribute says which size it is:

=== "YAML"

    ```yaml title="docs/snippets/yaml/filtered_inventory.yaml:arrivals"
    # A shirt every 10 seconds on average: 3 in 10 small, 4 medium, 3 large
    shirts_s:
      dist: exponential
      rate: 0.03
      spawn: restock
      attributes: {size: S}
    shirts_m:
      dist: exponential
      rate: 0.04
      spawn: restock
      attributes: {size: M}
    shirts_l:
      dist: exponential
      rate: 0.03
      spawn: restock
      attributes: {size: L}
    # An order every 10 seconds on average: a quarter small, half medium, a quarter large
    orders_s:
      dist: exponential
      rate: 0.025
      spawn: take_shirt
      attributes: {size: S}
    orders_m:
      dist: exponential
      rate: 0.05
      spawn: take_shirt
      attributes: {size: M}
    orders_l:
      dist: exponential
      rate: 0.025
      spawn: take_shirt
      attributes: {size: L}
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/filtered_inventory.py:arrivals"
    for size, rate in SHIRTS.items():
        name = f"shirts_{size.lower()}"
        app.add_arrival(name, dist="exponential", rate=rate, attributes={"size": size})
    for size, rate in ORDERS.items():
        name = f"orders_{size.lower()}"
        app.add_arrival(name, dist="exponential", rate=rate, attributes={"size": size})
    ```

    `SHIRTS` and `ORDERS` map each size to its rate, as the full file shows.

=== "Low-level"

    ```python title="docs/snippets/tutorials/filtered_inventory_low_level.py:arrivals"
    arrival={
        **{
            f"shirts_{s.lower()}": DistributionConfig(dist="exponential", rate=r)
            for s, r in SHIRTS.items()
        },
        **{
            f"orders_{s.lower()}": DistributionConfig(dist="exponential", rate=r)
            for s, r in ORDERS.items()
        },
    },
    ```

    `SHIRTS` and `ORDERS` map each size to its rate. Each arrival process passes its size to the task, as the full file shows.

A shirt that arrives goes on the shelf together with its size:

=== "YAML"

    ```yaml title="docs/snippets/yaml/filtered_inventory.yaml:restock"
    restock:
      # The shirt goes on the shelf, as a mapping with its size
      put: {store: shelf}
      payload: {}
      attributes: [size]
    ```

    A `put` adds the task's finished payload as the item. The payload is empty, and `attributes: [size]` adds the arrival's `size` to it, so the item is `{size: M}`.

=== "Builder"

    ```python title="docs/snippets/tutorials/filtered_inventory.py:restock"
    # The shirt goes on the shelf, as a mapping with its size
    @app.task(put=Transfer(store="shelf"))
    def restock(task_id: int, entity):
        return {"size": entity.attributes["size"]}
    ```

    The item put on the shelf is the dict the function returns.

=== "Low-level"

    ```python title="docs/snippets/tutorials/filtered_inventory_low_level.py:restock"
    def restock(env, shelf, key, size, task_id):
        """The shirt goes on the shelf, as a mapping with its size."""
        yield shelf.put({"size": size})
        env.publish_event(key, {"size": size}, task="restock", instance=task_id)
    ```

    The item is the argument of `shelf.put`.

---

## Take an Item by a Filter

An order must not take the first shirt it finds. A `filter` says which one fits: `item` is the shirt on the shelf, and `attr` is the order. The order waits while no shirt fits, and gives up after 10 minutes:

=== "YAML"

    ```yaml title="docs/snippets/yaml/filtered_inventory.yaml:take"
    take_shirt:
      # Takes the oldest shirt of the order's own size; waits while there is none
      get: {store: shelf, filter: item.size == attr.size}
      # A customer cancels an order not filled within 10 minutes
      patience: 10 min
      # Adds the shirt the get took to the finished event
      item_field: shirt
      payload: {event_type: order_filled}
    ```

    `item_field: shirt` adds the shirt the get took to the finished event's payload under the key `shirt`, as `id_field` adds the task id under the key it names ([YAML Keys](../../reference/yaml-keys.md#tasks) lists both).

=== "Builder"

    ```python title="docs/snippets/tutorials/filtered_inventory.py:take"
    @app.task(
        # Takes the oldest shirt of the order's own size; waits while there is none
        get=Transfer(
            store="shelf",
            filter=lambda item, entity: item["size"] == entity.attributes["size"],
        ),
        # A customer cancels an order not filled within 10 minutes
        patience="10 min",
    )
    def take_shirt(task_id: int, item):
        # `item` is the shirt the get took
        return {"event_type": "order_filled", "shirt": item}
    ```

    The builder also takes a function of the item, such as `"filter": lambda shirt: shirt["size"] == "M"`.

=== "Low-level"

    ```python title="docs/snippets/tutorials/filtered_inventory_low_level.py:take"
    def take_shirt(env, shelf, key, size, task_id):
        arrival = key.rsplit("-", 1)[0]

        def publish(value):
            env.publish_event(key, value, task="take_shirt", instance=task_id)

        publish({"status": "queued"})
        env.stats.flow_started(arrival)
        env.stats.task_queued("take_shirt", task_id)
        # Takes the oldest shirt of the order's own size; waits while there is none
        get = shelf.get(filter=lambda shirt: shirt["size"] == size)
        # A customer cancels an order not filled within 10 minutes
        result = yield get | env.timeout(PATIENCE)
        if get not in result:
            get.cancel()  # out of the queue, so it never takes a shirt later
            publish({"status": "reneged"})
            env.stats.task_reneged("take_shirt", task_id)
            env.stats.flow_ended(arrival)
            return
        publish({"status": "started"})
        env.stats.task_started("take_shirt", task_id)
        publish({"event_type": "order_filled", "shirt": get.value})
        env.stats.task_finished("take_shirt", task_id)
        env.stats.flow_finished(arrival)
    ```

    `shelf.get(filter=...)` is SimPy's `FilterStore.get`. Cancelling a get that has not succeeded takes it out of the queue, so it never takes a shirt later.

An order that waits for medium does not hold up one that waits for small. Each new shirt goes to the oldest order that it fits.

---

## Count the Unserved Orders

Save the files from [Full Files](#full-files) in one folder and run a day of 8 hours:

=== "YAML"

    The blueprint publishes its statistics once, at the end of the 8 hours:

    ```yaml title="docs/snippets/yaml/filtered_inventory.yaml:stats"
    # The counts of each arrival's orders, published once, at the end of the 8 hours
    stats: {level: basic, interval: 8 h}
    ```

    ```bash
    # Orders finished for each size, and the orders that gave up waiting
    desflow run filtered_inventory.yaml --stdout | grep -E 'orders_[sml]\.finished"|take_shirt\.reneged"' | tail -4
    ```

    <!-- records: filtered-yaml -->
    ```text
    {"stream_type":"telemetry","sim_ts":28800.0,"timestamp":"...","path_id":"Shop.stats.tasks.take_shirt.reneged","value":199}
    {"stream_type":"telemetry","sim_ts":28800.0,"timestamp":"...","path_id":"Shop.stats.flows.orders_s.finished","value":711}
    {"stream_type":"telemetry","sim_ts":28800.0,"timestamp":"...","path_id":"Shop.stats.flows.orders_m.finished","value":1181}
    {"stream_type":"telemetry","sim_ts":28800.0,"timestamp":"...","path_id":"Shop.stats.flows.orders_l.finished","value":779}
    ```

    Each `flows.orders_<size>.finished` is the number of filled orders of that size. `tasks.take_shirt.reneged` counts the cancelled orders of every size together. A cancelled order leaves its flow without finishing it, so a size's cancelled orders are its flow's `started` minus `finished` minus `in_system`, the orders still waiting at the end. For medium orders that is 1,383 − 1,181 − 35 = 167, most of the 199 cancelled orders.

    The started and waiting counts of the medium orders, and the shirts left on the shelf, come from the same run:

    ```bash
    desflow run filtered_inventory.yaml --stdout | grep -E 'orders_m\.(started|in_system)"|shelf\.level"'
    ```

    ```text
    {"stream_type":"telemetry","sim_ts":28800.0,"timestamp":"...","path_id":"Shop.stats.stores.shelf.level","value":197}
    {"stream_type":"telemetry","sim_ts":28800.0,"timestamp":"...","path_id":"Shop.stats.flows.orders_m.started","value":1383}
    {"stream_type":"telemetry","sim_ts":28800.0,"timestamp":"...","path_id":"Shop.stats.flows.orders_m.in_system","value":35}
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/filtered_inventory.py:stats"
    # The counts of each arrival's orders, published once, at the end of the 8 hours
    app.with_stats("basic", interval=8 * 3600)
    ```

    The script reads the same statistics with `app.env.stats.readings()`. A cancelled order is the flow's `started` minus `finished` minus `in_system`:

    ```bash
    python filtered_inventory.py 2>/dev/null
    ```

    ```text
    size S:  719 started,  711 filled,  0 waiting,   8 cancelled
    size M: 1383 started, 1181 filled, 35 waiting, 167 cancelled
    size L:  803 started,  779 filled,  0 waiting,  24 cancelled
    shirts left on the shelf: 197
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/filtered_inventory_low_level.py:stats"
    # The counts of each arrival's orders, published once, at the end of the 8 hours
    env.setup_stats("Shop", "basic", interval=8 * 3600)
    ```

    A low-level model reports its own events to the statistics, as `take_shirt` does with `env.stats.flow_started`, `task_reneged`, `flow_ended` and `flow_finished`. The script then reads `run().stats.readings()`:

    ```bash
    python filtered_inventory_low_level.py 2>/dev/null
    ```

    ```text
    size S:  719 started,  711 filled,  0 waiting,   8 cancelled
    size M: 1383 started, 1181 filled, 35 waiting, 167 cancelled
    size L:  803 started,  779 filled,  0 waiting,  24 cancelled
    shirts left on the shelf: 197
    ```

![Over 8 hours: size S 711 filled and 8 cancelled; size M 1181 filled and 167 cancelled; size L 779 filled and 24 cancelled](../../assets/charts/filtered-outcomes.png)

| Size | Filled | Cancelled |
|---|---|---|
| Small | 711 | 8 |
| Medium | 1,181 | **167** |
| Large | 779 | 24 |

**167 of the 199 cancelled orders are for medium, and at the end of the day 197 shirts are left on the shelf.** They are small and large ones. The shop has enough shirts, and not the right ones.

Look at each size as a queue of its own, and the reason is plain. In a minute, three orders for medium arrive and 2.4 medium shirts. [Such a queue can only grow](../concepts/queueing-basics.md#utilisation), and only the customers who give up keep it short. For small and large, more shirts arrive than orders, so almost every order is filled.

The answer is to order more medium shirts and fewer of the others, in the same shares as customers ask for them. Ordering more of everything would fill the shelf further and help much less.

---

## Key Takeaways

- Use a container for things that are all alike, and a store for things that differ.
- A `filter` takes the oldest item that fits, and waits when there is none.
- A total can hide a shortage. Compare what arrives and what is asked for, for each kind.

[Stock: Stores and Containers](../../user-guide/model-parts/stores-and-containers.md#take-and-add) covers filters in full.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/yaml/filtered_inventory.yaml"
        # The Filtered Inventory tutorial: each order waits for a shirt of its own size.
        # Run it with: desflow run filtered_inventory.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        stores:
          # Shirts of every size on one shelf, each item a mapping such as {size: M}
          shelf: {current_cap: 1000, max_cap: 1000}

        arrivals:
          # A shirt every 10 seconds on average: 3 in 10 small, 4 medium, 3 large
          shirts_s:
            dist: exponential
            rate: 0.03
            spawn: restock
            attributes: {size: S}
          shirts_m:
            dist: exponential
            rate: 0.04
            spawn: restock
            attributes: {size: M}
          shirts_l:
            dist: exponential
            rate: 0.03
            spawn: restock
            attributes: {size: L}
          # An order every 10 seconds on average: a quarter small, half medium, a quarter large
          orders_s:
            dist: exponential
            rate: 0.025
            spawn: take_shirt
            attributes: {size: S}
          orders_m:
            dist: exponential
            rate: 0.05
            spawn: take_shirt
            attributes: {size: M}
          orders_l:
            dist: exponential
            rate: 0.025
            spawn: take_shirt
            attributes: {size: L}

        tasks:
          restock:
            # The shirt goes on the shelf, as a mapping with its size
            put: {store: shelf}
            payload: {}
            attributes: [size]
          take_shirt:
            # Takes the oldest shirt of the order's own size; waits while there is none
            get: {store: shelf, filter: item.size == attr.size}
            # A customer cancels an order not filled within 10 minutes
            patience: 10 min
            # Adds the shirt the get took to the finished event
            item_field: shirt
            payload: {event_type: order_filled}

        # The counts of each arrival's orders, published once, at the end of the 8 hours
        stats: {level: basic, interval: 8 h}

        egress:
          - {type: Console}

        run: {until: 8 h}
        ```

    === "Builder"

        ```python title="docs/snippets/tutorials/filtered_inventory.py"
        """The Filtered Inventory tutorial: each order waits for a shirt of its own size.

        Shirts of three sizes arrive on one shelf, and orders of three sizes take them.
        Every record is printed to the terminal. The script then prints, for each size, how
        many orders started, were filled, were still waiting and were cancelled, and the shirts left
        on the shelf. To see only those lines, run:
        python filtered_inventory.py 2>/dev/null
        """

        import logging

        from desflow import ConsoleEgress, SimulationContext, Transfer

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )

        # A shirt every 10 seconds on average: 3 in 10 small, 4 medium, 3 large
        SHIRTS = {"S": 0.03, "M": 0.04, "L": 0.03}
        # An order every 10 seconds on average: a quarter small, half medium, a quarter large
        ORDERS = {"S": 0.025, "M": 0.05, "L": 0.025}


        def shop() -> SimulationContext:
            """The shop with one shelf of shirts and orders of three sizes."""
            app = SimulationContext(sim_id="Shop", factor=0, random_seed=42).add_egress(
                ConsoleEgress()
            )
            # The counts of each arrival's orders, published once, at the end of the 8 hours
            app.with_stats("basic", interval=8 * 3600)
            # Shirts of every size on one shelf, each item a mapping such as {"size": "M"}
            app.add_store("shelf", current_cap=1000, max_cap=1000)
            for size, rate in SHIRTS.items():
                name = f"shirts_{size.lower()}"
                app.add_arrival(name, dist="exponential", rate=rate, attributes={"size": size})
            for size, rate in ORDERS.items():
                name = f"orders_{size.lower()}"
                app.add_arrival(name, dist="exponential", rate=rate, attributes={"size": size})

            # The shirt goes on the shelf, as a mapping with its size
            @app.task(put=Transfer(store="shelf"))
            def restock(task_id: int, entity):
                return {"size": entity.attributes["size"]}


            @app.task(
                # Takes the oldest shirt of the order's own size; waits while there is none
                get=Transfer(
                    store="shelf",
                    filter=lambda item, entity: item["size"] == entity.attributes["size"],
                ),
                # A customer cancels an order not filled within 10 minutes
                patience="10 min",
            )
            def take_shirt(task_id: int, item):
                # `item` is the shirt the get took
                return {"event_type": "order_filled", "shirt": item}


            def spawn(arrival: str, task, name: str):
                def loop(context: SimulationContext):
                    while True:
                        entity = yield context.wait_for_arrival(arrival)
                        context.spawn(task(context.next_instance(name), entity=entity))

                app.arrival_loop(arrival)(loop)

            for size in SHIRTS:
                spawn(f"shirts_{size.lower()}", restock, "restock")
            for size in ORDERS:
                spawn(f"orders_{size.lower()}", take_shirt, "take_shirt")
            return app


        def outcomes() -> dict:
            """Runs eight hours; returns each size's order counts and the shirts left."""
            app = shop()
            app.run(until="8 h")
            readings = app.env.stats.readings()
            result: dict = {}
            for size in ORDERS:
                flow = f"Shop.stats.flows.orders_{size.lower()}"
                started = readings[f"{flow}.started"]
                filled = readings[f"{flow}.finished"]
                waiting = readings[f"{flow}.in_system"]
                # A cancelled order leaves its flow without finishing it
                result[size] = (started, filled, waiting, started - filled - waiting)
            result["left"] = readings["Shop.stats.stores.shelf.level"]
            return result


        if __name__ == "__main__":
            result = outcomes()
            for size in ORDERS:
                started, filled, waiting, cancelled = result[size]
                print(
                    f"size {size}: {started:4} started, {filled:4} filled, "
                    f"{waiting:2} waiting, {cancelled:3} cancelled"
                )
            print(f"shirts left on the shelf: {result['left']}")
        ```

    === "Low-level"

        ```python title="docs/snippets/tutorials/filtered_inventory_low_level.py"
        """The Filtered Inventory tutorial: each order waits for a shirt of its own size.

        Shirts of three sizes arrive on one shelf, and orders of three sizes take them.
        Every record is printed to the terminal. The script then prints, for each size, how
        many orders started, were filled, were still waiting and were cancelled, and the shirts left
        on the shelf. To see only those lines, run:
        python filtered_inventory_low_level.py 2>/dev/null
        """

        import itertools
        import logging

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicStore,
            Sampler,
            SimParameter,
        )

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )

        # A shirt every 10 seconds on average: 3 in 10 small, 4 medium, 3 large
        SHIRTS = {"S": 0.03, "M": 0.04, "L": 0.03}
        # An order every 10 seconds on average: a quarter small, half medium, a quarter large
        ORDERS = {"S": 0.025, "M": 0.05, "L": 0.025}
        PATIENCE = 600  # a customer cancels an order not filled within 10 minutes

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={
                **{
                    f"shirts_{s.lower()}": DistributionConfig(dist="exponential", rate=r)
                    for s, r in SHIRTS.items()
                },
                **{
                    f"orders_{s.lower()}": DistributionConfig(dist="exponential", rate=r)
                    for s, r in ORDERS.items()
                },
            },
            # Shirts of every size on one shelf, each item a mapping such as {"size": "M"}
            stores={"shelf": CapacityConfig(current_cap=1000, max_cap=1000)},
        )


        def restock(env, shelf, key, size, task_id):
            """The shirt goes on the shelf, as a mapping with its size."""
            yield shelf.put({"size": size})
            env.publish_event(key, {"size": size}, task="restock", instance=task_id)


        def take_shirt(env, shelf, key, size, task_id):
            arrival = key.rsplit("-", 1)[0]

            def publish(value):
                env.publish_event(key, value, task="take_shirt", instance=task_id)

            publish({"status": "queued"})
            env.stats.flow_started(arrival)
            env.stats.task_queued("take_shirt", task_id)
            # Takes the oldest shirt of the order's own size; waits while there is none
            get = shelf.get(filter=lambda shirt: shirt["size"] == size)
            # A customer cancels an order not filled within 10 minutes
            result = yield get | env.timeout(PATIENCE)
            if get not in result:
                get.cancel()  # out of the queue, so it never takes a shirt later
                publish({"status": "reneged"})
                env.stats.task_reneged("take_shirt", task_id)
                env.stats.flow_ended(arrival)
                return
            publish({"status": "started"})
            env.stats.task_started("take_shirt", task_id)
            publish({"event_type": "order_filled", "shirt": get.value})
            env.stats.task_finished("take_shirt", task_id)
            env.stats.flow_finished(arrival)


        def generator(env, sampler, shelf, arrival, size, task, ids):
            gap = env.registry.get_config(f"Shop.arrival.{arrival}")
            for number in itertools.count(1):
                yield env.timeout(sampler.sample(gap))
                env.process(task(env, shelf, f"{arrival}-{number}", size, next(ids)))


        def run(until=8 * 3600, factor=0.0):
            env = DynamicRealtimeEnvironment(factor=factor)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress([ConsoleEgress()])
            # The counts of each arrival's orders, published once, at the end of the 8 hours
            env.setup_stats("Shop", "basic", interval=8 * 3600)
            shelf = DynamicStore(env, "Shop", "shelf")
            sampler = Sampler(seed=42)
            restocks, takes = itertools.count(), itertools.count()
            for size in SHIRTS:
                arrival = f"shirts_{size.lower()}"
                env.process(generator(env, sampler, shelf, arrival, size, restock, restocks))
            for size in ORDERS:
                arrival = f"orders_{size.lower()}"
                env.process(generator(env, sampler, shelf, arrival, size, take_shirt, takes))
            try:
                env.run(until=until)
            finally:
                env.teardown()
            return env


        def outcomes() -> dict:
            """Runs eight hours; returns each size's order counts and the shirts left."""
            readings = run().stats.readings()
            result: dict = {}
            for size in ORDERS:
                flow = f"Shop.stats.flows.orders_{size.lower()}"
                started = readings[f"{flow}.started"]
                filled = readings[f"{flow}.finished"]
                waiting = readings[f"{flow}.in_system"]
                # A cancelled order leaves its flow without finishing it
                result[size] = (started, filled, waiting, started - filled - waiting)
            result["left"] = readings["Shop.stats.stores.shelf.level"]
            return result


        if __name__ == "__main__":
            result = outcomes()
            for size in ORDERS:
                started, filled, waiting, cancelled = result[size]
                print(
                    f"size {size}: {started:4} started, {filled:4} filled, "
                    f"{waiting:2} waiting, {cancelled:3} cancelled"
                )
            print(f"shirts left on the shelf: {result['left']}")
        ```
