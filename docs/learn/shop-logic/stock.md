# Stock

Every order needs a box. Boxes stand on a shelf, and a delivery fills it every 100 seconds. In that time about 50 orders come in. This page shows what happens to the waits when the deliveries are too small. It compares deliveries of 60 boxes with deliveries of 40.

The shop has one packer, an order every 2 seconds on average, and 1.5 seconds of packing.

---

## Create the Container

A packer is held and given back. A box is different: it is used up, and somebody has to bring new ones. desflow calls a stock like this a **container**. It holds an amount, which some tasks take from and others add to:

=== "YAML"

    ```yaml title="docs/snippets/yaml/stock.yaml:container"
    containers:
      # Boxes on the shelf: room for 200, and 50 when the run starts
      stock: {current_cap: 200, max_cap: 200, level: 50}
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/stock.py:container"
    # Boxes on the shelf: room for 200, and 50 when the run starts
    app.add_container("stock", current_cap=200, max_cap=200, level=50)
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/stock_low_level.py:container"
    # Boxes on the shelf: room for 200, and 50 when the run starts
    containers={"stock": ContainerConfig(current_cap=200, max_cap=200, level=50)},
    ```

    A `ContainerConfig` holds the level a container starts at. The `DynamicContainer` built in `run` reads it, as the full file below shows.

---

## Take a Box for Each Order

One line in the packing task takes a box. If the shelf is empty, the order waits until a box arrives:

=== "YAML"

    ```yaml title="docs/snippets/yaml/stock.yaml:take" hl_lines="5"
    pack_order:
      service: packing
      resource: packers
      # One box per order, taken once the order has a packer; waits while stock is 0
      get: {container: stock, amount: 1}
      payload: {event_type: order_packed}
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/stock.py:take" hl_lines="5"
    # One box per order, taken once the order has a packer; waits while stock is 0
    @app.task(
        service_id="packing",
        resource_id="packers",
        get=Transfer(container="stock", amount=1),
    )
    def pack_order(task_id: int):
        return {"event_type": "order_packed"}
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/stock_low_level.py:take" hl_lines="4"
    with shop["packers"].request() as request:
        yield request
        # One box per order, taken once the order has a packer; waits while stock is 0
        yield shop["stock"].get(1)
    ```

    The stock is a SimPy container: `get(1)` is an event that happens when the level covers the amount, and the process waits at the `yield` until then. [SimPy Compatibility](../../reference/simpy/simpy-compatibility.md#containers) describes containers and stores.

---

## Refill the Container

A delivery is an arrival like any other. Its task puts boxes on the shelf in place of packing something. The size of the delivery is a setting, so that you can compare two sizes:

=== "YAML"

    ```yaml title="docs/snippets/yaml/stock.yaml:restock"
    # A delivery every 100 seconds
    deliveries: {dist: constant, value: 100 s, spawn: restock}
    ```

    ```yaml title="docs/snippets/yaml/stock.yaml:delivery"
    restock:
      # Adds the delivery to the shelf; waits while there is no room for it all
      put:
        container: stock
        amount: ${DELIVERY:-60}
      payload: {event_type: stock_delivered}
    ```

    `${DELIVERY:-60}` reads the environment variable `DELIVERY`, 60 when it is not set, so `desflow run stock.yaml --var DELIVERY=40` runs the smaller deliveries.

=== "Builder"

    ```python title="docs/snippets/tutorials/stock.py:restock"
    # A delivery every 100 seconds
    app.add_arrival("deliveries", dist="constant", value=100)

    # Adds the delivery to the shelf; waits while there is no room for it all
    @app.task(put=Transfer(container="stock", amount=delivery))
    def restock(task_id: int):
        return {"event_type": "stock_delivered"}

    @app.arrival_loop("deliveries")
    def delivery_generator(context: SimulationContext):
        task_id = 0
        while True:
            arrival = yield context.wait_for_arrival("deliveries")
            context.spawn(restock(task_id, entity=arrival))
            task_id += 1
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/stock_low_level.py:restock"
    def restock(env, shop, delivery, key, task_id):
        """Adds the delivery to the shelf; waits while there is no room for it all."""
        yield shop["stock"].put(delivery)
        value = {"event_type": "stock_delivered"}
        env.publish_event(key, value, task="restock", instance=task_id)


    def delivery_generator(env, sampler, shop, delivery):
        arrival = env.registry.get_config("Shop.arrival.deliveries")
        task_id = 0
        while True:
            yield env.timeout(sampler.sample(arrival))
            key = f"deliveries-{task_id + 1}"
            env.process(restock(env, shop, delivery, key, task_id))
            task_id += 1
    ```

---

## Compare Two Delivery Sizes

Save the files from [Full Files](#full-files) in one folder, and run the hour with 60 boxes a delivery, then with 40:

=== "YAML"

    ```bash
    desflow run stock.yaml --stdout | grep -E 'pack_order\.wait_mean"' | tail -1
    DELIVERY=40 desflow run stock.yaml --stdout | grep -E 'pack_order\.wait_mean"' | tail -1
    ```

    <!-- records: stock-yaml -->
    ```text
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.wait_mean","value":2.5353067783084926}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.wait_mean","value":330.02115687302364}
    ```

=== "Builder"

    ```bash
    python stock.py 2>/dev/null
    ```

    <!-- records: stock-table -->
    ```text
    deliveries of 60: mean wait   2.54 s
    deliveries of 40: mean wait 330.02 s
    ```

=== "Low-level"

    ```bash
    python stock_low_level.py 2>/dev/null
    ```

    <!-- records: stock-table -->
    ```text
    deliveries of 60: mean wait   2.54 s
    deliveries of 40: mean wait 330.02 s
    ```

With 60 boxes an order waits 2.5 seconds on average. With 40 it waits **330 seconds**, more than five minutes. The picture shows the shelf during the first half hour:

![With deliveries of 60 every 100 seconds, the level climbs in a saw-tooth from 50 to about 200 over 30 minutes; with deliveries of 40, it falls to 0 before each delivery from the third on, for about 15 seconds the first time and about 40 seconds each time after, while orders wait](../../assets/charts/stock-level.png)

With deliveries of 40 the shelf is empty for about 40 of every 100 seconds. The reason is simple arithmetic: 50 orders want a box in the time that 40 boxes arrive. The packer is fast enough, and the orders still pile up. So before you look at the packers, compare what is used with what is delivered.

---

## Read the Stock Level

The statistics follow the shelf during the run. Switch them on as usual:

=== "YAML"

    ```yaml title="docs/snippets/yaml/stock.yaml:watch"
    # The stock's level and waiting tasks every 10 seconds, and the mean wait at the end
    stats: typical
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/stock.py:watch"
    # The stock's level and waiting tasks every 10 seconds, and the mean wait
    .with_stats("typical")
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/stock_low_level.py:watch"
    # The stock's level and waiting tasks every 10 seconds, and the mean wait
    env.setup_stats("Shop", "typical", interval=10)
    ```

This is the first time that the shelf runs out, with deliveries of 40. Only three of the statistics are shown:

<!-- records: stock-out -->
```text
[TEL] {'sim_ts': 270.0, 'timestamp': '...', 'path_id': 'Shop.stats.resources.packers.queue_length', 'value': 2}
[TEL] {'sim_ts': 270.0, 'timestamp': '...', 'path_id': 'Shop.stats.containers.stock.level', 'value': 7}
[TEL] {'sim_ts': 270.0, 'timestamp': '...', 'path_id': 'Shop.stats.containers.stock.getters_waiting', 'value': 0}
[TEL] {'sim_ts': 280.0, 'timestamp': '...', 'path_id': 'Shop.stats.resources.packers.queue_length', 'value': 1}
[TEL] {'sim_ts': 280.0, 'timestamp': '...', 'path_id': 'Shop.stats.containers.stock.level', 'value': 3}
[TEL] {'sim_ts': 280.0, 'timestamp': '...', 'path_id': 'Shop.stats.containers.stock.getters_waiting', 'value': 0}
[TEL] {'sim_ts': 290.0, 'timestamp': '...', 'path_id': 'Shop.stats.resources.packers.queue_length', 'value': 3}
[TEL] {'sim_ts': 290.0, 'timestamp': '...', 'path_id': 'Shop.stats.containers.stock.level', 'value': 0}
[TEL] {'sim_ts': 290.0, 'timestamp': '...', 'path_id': 'Shop.stats.containers.stock.getters_waiting', 'value': 1}
[TEL] {'sim_ts': 300.0, 'timestamp': '...', 'path_id': 'Shop.stats.resources.packers.queue_length', 'value': 6}
[TEL] {'sim_ts': 300.0, 'timestamp': '...', 'path_id': 'Shop.stats.containers.stock.level', 'value': 40}
[TEL] {'sim_ts': 300.0, 'timestamp': '...', 'path_id': 'Shop.stats.containers.stock.getters_waiting', 'value': 1}
```

At 290 seconds the shelf is empty (`level` 0) and one order waits for a box (`getters_waiting` 1). Three more wait for the packer (`queue_length` 3), because the packer stands at the shelf and waits too. At 300 seconds the delivery comes.

This shows a second effect. An order takes the packer first and the box second, so **an empty shelf also stops the packer**. If the packer had other work to do, that time would be lost. You can let the order take its box first, in a task of its own:

??? example "Take the box before the packer"

    === "YAML"

        ```yaml title="docs/snippets/yaml/stock_box_first.yaml:box-first"
        take_box:
          # One box per order, taken before the packer; waits while stock is 0
          get: {container: stock, amount: 1}
          payload: {event_type: box_taken}
          next: pack_order
        pack_order:
          service: packing
          resource: packers
          payload: {event_type: order_packed}
        ```

    === "Builder"

        ```python title="docs/snippets/pages/stock_box_first.py:box-first"
        # One box per order, taken before the packer; waits while stock is 0
        @app.task(get=Transfer(container="stock", amount=1), next="pack_order")
        def take_box(task_id):
            return {"event_type": "box_taken"}


        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id):
            return {"event_type": "order_packed"}
        ```

    === "Low-level"

        ```python title="docs/snippets/full/stock/stock_box_first_low_level.py:box-first"
        def order(env, key, stock, packers):
            # One box per order, taken before the packer; waits while stock is 0
            yield stock.get(1)
            env.publish_event(key, {"event_type": "box_taken"})
            with packers.request() as request:
                yield request
                yield env.timeout(1.5)
            env.publish_event(key, {"event_type": "order_packed"})
        ```

---

## Key Takeaways

- A resource is held and given back. A container holds an amount that is used up and filled again.
- When less is delivered than used, the queue grows all day, however fast the packers are.
- A task that holds a packer while it waits for stock blocks the packer as well.

[Stock: Stores and Containers](../../build-a-model/stock/stores-and-containers.md) covers every setting, and stock whose items differ from each other. [Queueing Basics](../concepts/queueing-basics.md#utilisation) explains why a queue grows when supply is below demand.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/yaml/stock.yaml"
        # The Stock tutorial: packing takes a box from stock, and deliveries restock it.
        # Run it with: desflow run stock.yaml
        # With smaller deliveries: DELIVERY=40 desflow run stock.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        resources:
          packers: {current_cap: 1, max_cap: 4}

        services:
          packing: {dist: constant, value: 1.5 s}

        containers:
          # Boxes on the shelf: room for 200, and 50 when the run starts
          stock: {current_cap: 200, max_cap: 200, level: 50}

        arrivals:
          # One order every 2 seconds on average: 50 boxes every 100 seconds
          orders: {dist: exponential, rate: 0.5, spawn: pack_order}
          # A delivery every 100 seconds
          deliveries: {dist: constant, value: 100 s, spawn: restock}

        tasks:
          pack_order:
            service: packing
            resource: packers
            # One box per order, taken once the order has a packer; waits while stock is 0
            get: {container: stock, amount: 1}
            payload: {event_type: order_packed}
          restock:
            # Adds the delivery to the shelf; waits while there is no room for it all
            put:
              container: stock
              amount: ${DELIVERY:-60}
            payload: {event_type: stock_delivered}

        # The stock's level and waiting tasks every 10 seconds, and the mean wait at the end
        stats: typical

        egress:
          - {type: Console}

        run: {until: 1 h}
        ```

    === "Builder"

        ```python title="docs/snippets/tutorials/stock.py"
        """The Stock tutorial: packing takes a box from stock, and deliveries restock it.

        One packer, an order every 2 seconds on average, and a delivery of boxes every 100
        seconds. Every record is printed to the terminal, and the script prints the mean wait
        for 60-box and 40-box deliveries at the end. To see only those lines, run:
        python stock.py 2>/dev/null
        """

        import logging

        from desflow import ConsoleEgress, SimulationContext, Transfer

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )


        def shop(delivery: float = 60) -> SimulationContext:
            """The shop with deliveries of `delivery` boxes every 100 seconds."""
            app = (
                SimulationContext(sim_id="Shop", factor=0, random_seed=42)
                .add_resource("packers", current_cap=1, max_cap=4)
                .add_service("packing", dist="constant", value=1.5)
                # One order every 2 seconds on average: 50 boxes every 100 seconds
                .add_arrival("orders", dist="exponential", rate=0.5)
                # The stock's level and waiting tasks every 10 seconds, and the mean wait
                .with_stats("typical")
                .add_egress(ConsoleEgress())
            )
            # Boxes on the shelf: room for 200, and 50 when the run starts
            app.add_container("stock", current_cap=200, max_cap=200, level=50)

            # One box per order, taken once the order has a packer; waits while stock is 0
            @app.task(
                service_id="packing",
                resource_id="packers",
                get=Transfer(container="stock", amount=1),
            )
            def pack_order(task_id: int):
                return {"event_type": "order_packed"}


            @app.arrival_loop("orders")
            def order_generator(context: SimulationContext):
                task_id = 0
                while True:
                    order = yield context.wait_for_arrival("orders")
                    context.spawn(pack_order(task_id, entity=order))
                    task_id += 1

            # A delivery every 100 seconds
            app.add_arrival("deliveries", dist="constant", value=100)

            # Adds the delivery to the shelf; waits while there is no room for it all
            @app.task(put=Transfer(container="stock", amount=delivery))
            def restock(task_id: int):
                return {"event_type": "stock_delivered"}

            @app.arrival_loop("deliveries")
            def delivery_generator(context: SimulationContext):
                task_id = 0
                while True:
                    arrival = yield context.wait_for_arrival("deliveries")
                    context.spawn(restock(task_id, entity=arrival))
                    task_id += 1

            return app


        def mean_wait(delivery: float) -> float:
            """Runs one hour and returns the mean wait for packing."""
            app = shop(delivery)
            app.run(until="1 h")
            return app.env.stats.readings()["Shop.stats.tasks.pack_order.wait_mean"]


        if __name__ == "__main__":
            for delivery in (60, 40):
                print(f"deliveries of {delivery}: mean wait {mean_wait(delivery):6.2f} s")
        ```

    === "Low-level"

        ```python title="docs/snippets/tutorials/stock_low_level.py"
        """The Stock tutorial: packing takes a box from stock, and deliveries restock it.

        One packer, an order every 2 seconds on average, and a delivery of boxes every 100
        seconds. Every record is printed to the terminal, and the script prints the mean wait
        for 60-box and 40-box deliveries at the end. To see only those lines, run:
        python stock_low_level.py 2>/dev/null
        """

        import logging

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            ContainerConfig,
            DistributionConfig,
            DynamicContainer,
            DynamicRealtimeEnvironment,
            DynamicResource,
            Sampler,
            SimParameter,
        )

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={
                # One order every 2 seconds on average: 50 boxes every 100 seconds
                "orders": DistributionConfig(dist="exponential", rate=0.5),
                # A delivery every 100 seconds
                "deliveries": DistributionConfig(dist="constant", value=100),
            },
            service={"packing": DistributionConfig(dist="constant", value=1.5)},
            resources={"packers": CapacityConfig(current_cap=1, max_cap=4)},
            # Boxes on the shelf: room for 200, and 50 when the run starts
            containers={"stock": ContainerConfig(current_cap=200, max_cap=200, level=50)},
        )


        def pack_order(env, sampler, shop, key, task_id):
            path_id = "Shop.service.packing"

            def publish(value):
                env.publish_event(key, value, task="pack_order", instance=task_id)

            publish(
                {"path_id": path_id, "sim_id": "Shop", "service": "packing", "status": "queued"}
            )
            env.stats.task_queued("pack_order", task_id)
            with shop["packers"].request() as request:
                yield request
                # One box per order, taken once the order has a packer; waits while stock is 0
                yield shop["stock"].get(1)
                publish(
                    {
                        "path_id": path_id,
                        "sim_id": "Shop",
                        "service": "packing",
                        "status": "started",
                    }
                )
                env.stats.task_started("pack_order", task_id)
                yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
                publish({"event_type": "order_packed"})
            env.stats.task_finished("pack_order", task_id)


        def order_generator(env, sampler, shop):
            arrival = env.registry.get_config("Shop.arrival.orders")
            task_id = 0
            while True:
                yield env.timeout(sampler.sample(arrival))
                env.process(pack_order(env, sampler, shop, f"orders-{task_id + 1}", task_id))
                task_id += 1


        def restock(env, shop, delivery, key, task_id):
            """Adds the delivery to the shelf; waits while there is no room for it all."""
            yield shop["stock"].put(delivery)
            value = {"event_type": "stock_delivered"}
            env.publish_event(key, value, task="restock", instance=task_id)


        def delivery_generator(env, sampler, shop, delivery):
            arrival = env.registry.get_config("Shop.arrival.deliveries")
            task_id = 0
            while True:
                yield env.timeout(sampler.sample(arrival))
                key = f"deliveries-{task_id + 1}"
                env.process(restock(env, shop, delivery, key, task_id))
                task_id += 1


        def run(delivery=60, until=3600, factor=0.0):
            env = DynamicRealtimeEnvironment(factor=factor)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress([ConsoleEgress()])
            # The stock's level and waiting tasks every 10 seconds, and the mean wait
            env.setup_stats("Shop", "typical", interval=10)
            shop = {
                "packers": DynamicResource(env, "Shop", "packers"),
                # Starts at the level its ContainerConfig gives, 50
                "stock": DynamicContainer(env, "Shop", "stock"),
            }
            sampler = Sampler(seed=42)
            env.process(order_generator(env, sampler, shop))
            env.process(delivery_generator(env, sampler, shop, delivery))
            try:
                env.run(until=until)
            finally:
                env.teardown()
            return env


        def mean_wait(delivery: float) -> float:
            """Runs one hour and returns the mean wait for packing."""
            return run(delivery).stats.readings()["Shop.stats.tasks.pack_order.wait_mean"]


        if __name__ == "__main__":
            for delivery in (60, 40):
                print(f"deliveries of {delivery}: mean wait {mean_wait(delivery):6.2f} s")
        ```

??? example "Read the Stock Level"

    === "YAML"

        ```yaml title="docs/snippets/yaml/stock_box_first.yaml"
        # The Stock tutorial: the same shop, with each order taking its box before its packer.
        # Run it with: desflow run stock_box_first.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        resources:
          packers: {current_cap: 1, max_cap: 4}

        services:
          packing: {dist: constant, value: 1.5 s}

        containers:
          # Boxes on the shelf: room for 200, and 50 when the run starts
          stock: {current_cap: 200, max_cap: 200, level: 50}

        arrivals:
          # One order every 2 seconds on average: 50 boxes every 100 seconds
          orders: {dist: exponential, rate: 0.5, spawn: take_box}
          # A delivery every 100 seconds
          deliveries: {dist: constant, value: 100 s, spawn: restock}

        tasks:
          take_box:
            # One box per order, taken before the packer; waits while stock is 0
            get: {container: stock, amount: 1}
            payload: {event_type: box_taken}
            next: pack_order
          pack_order:
            service: packing
            resource: packers
            payload: {event_type: order_packed}
          restock:
            # Adds the delivery to the shelf; waits while there is no room for it all
            put: {container: stock, amount: 60}
            payload: {event_type: stock_delivered}

        # The stock's level and waiting tasks every 10 seconds, and the mean wait at the end
        stats: typical

        egress:
          - {type: Console}

        run: {until: 1 h}
        ```

    === "Builder"

        ```python title="docs/snippets/pages/stock_box_first.py"
        """stock_box_first.yaml in the builder: an order takes its box before its packer.

        tests/docs checks that it publishes the same records as the blueprint.
        """

        from desflow import ConsoleEgress, SimulationContext, Transfer

        app = (
            SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            .add_egress(ConsoleEgress())
            .with_stats("typical")
            .add_resource("packers", current_cap=1, max_cap=4)
            .add_service("packing", dist="constant", value=1.5)
            .add_container("stock", current_cap=200, max_cap=200, level=50)
            .add_arrival("orders", dist="exponential", rate=0.5, spawn="take_box")
            .add_arrival("deliveries", dist="constant", value=100, spawn="restock")
        )


        # One box per order, taken before the packer; waits while stock is 0
        @app.task(get=Transfer(container="stock", amount=1), next="pack_order")
        def take_box(task_id):
            return {"event_type": "box_taken"}


        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id):
            return {"event_type": "order_packed"}


        @app.task(put=Transfer(container="stock", amount=60))
        def restock(task_id):
            return {"event_type": "stock_delivered"}


        if __name__ == "__main__":
            app.run(until=3600)
        ```

    === "Low-level"

        ```python title="docs/snippets/full/stock/stock_box_first_low_level.py"
        """Each order takes its box before its packer. The low-level form of stock_box_first.yaml.

        Run it with: python stock_box_first_low_level.py
        """

        import itertools

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            ContainerConfig,
            DistributionConfig,
            DynamicContainer,
            DynamicRealtimeEnvironment,
            DynamicResource,
            Sampler,
            SimParameter,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
            resources={"packers": CapacityConfig(current_cap=1, max_cap=4)},
            # Boxes on the shelf: room for 200, and 50 when the run starts
            containers={"stock": ContainerConfig(current_cap=200, max_cap=200, level=50)},
        )


        def order(env, key, stock, packers):
            # One box per order, taken before the packer; waits while stock is 0
            yield stock.get(1)
            env.publish_event(key, {"event_type": "box_taken"})
            with packers.request() as request:
                yield request
                yield env.timeout(1.5)
            env.publish_event(key, {"event_type": "order_packed"})


        def orders(env, sampler, stock, packers):
            gap = env.registry.get_config("Shop.arrival.orders")
            for number in itertools.count(1):
                yield env.timeout(sampler.sample(gap))
                env.process(order(env, f"orders-{number}", stock, packers))


        def deliveries(env, stock):
            """Sixty boxes every 100 seconds."""
            for number in itertools.count(1):
                yield env.timeout(100)
                yield stock.put(60)
                env.publish_event(f"deliveries-{number}", {"event_type": "stock_delivered"})


        if __name__ == "__main__":
            env = DynamicRealtimeEnvironment(factor=0)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress([ConsoleEgress(format="json")])
            env.setup_stats("Shop", "typical")
            stock = DynamicContainer(env, "Shop", "stock")
            packers = DynamicResource(env, "Shop", "packers")
            env.process(orders(env, Sampler(seed=42), stock, packers))
            env.process(deliveries(env, stock))
            env.run(until=3600)
            env.teardown()
        ```
