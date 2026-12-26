# Orders with Their Items

An order in a real database is several rows: one in `orders` and one in `order_items` for each product. Here every order has 1 to 5 items with random products, prices and quantities, and its total is the sum of its items. The tabs hold the same model in three forms, and [Ways to write a simulation](../../user-guide/writing-a-model/index.md) compares them.

Look for the items of each order in `order_items`, with the same `order_id` as its row in `orders`, and for a `total_amount` that is the sum of its items.

**What It Does**

The run creates its tables if they do not exist, and writes orders and items until you stop it. The key `__table__` in each record names the table it goes to.

This example makes its orders in a Python function on purpose, to show how a blueprint calls one. A blueprint can also make related records with no Python: see [Wait for a Computed Number of Branches](../../user-guide/tasks-and-processes/advanced-waiting.md#wait-for-a-computed-number-of-branches).

---

## Before You Start

The example needs Docker and the odctl profile `postgres`, which the Quick Start starts. [Services on Your Machine](../../get-started/local-services.md) shows how to install odctl.

---

## Steps

### Run It

=== "YAML"

    The blueprint lists the function under `processes`, and desflow calls it as `order_generator(context, arrival="orders", max_items=5)`. The function takes its random numbers from `context.sampler.rng`, so a run with the same seed gives the same orders. [Call Python from YAML](../../how-to/tools/yaml-advanced.md) explains `!python`.

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install "desflow[postgres]" --with-executables-from "odctl>=1.0,<2"

        # 2. Download the example
        desflow examples get related-records --api yaml
        cd related-records/yaml

        # 3. Start its service
        odctl up postgres

        # 4. Run it (Ctrl + C to stop)
        desflow run postgres_orders.yaml
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install "desflow[postgres]" "odctl>=1.0,<2"

        # 2. Download the example
        desflow examples get related-records --api yaml
        cd related-records/yaml

        # 3. Start its service
        odctl up postgres

        # 4. Run it (Ctrl + C to stop)
        desflow run postgres_orders.yaml
        ```

=== "Builder"

    `add_process` adds the function, and desflow calls it as `order_generator(context, arrival="orders", max_items=5)`. The function takes its random numbers from `context.sampler.rng`, so a run with the same seed gives the same orders.

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install "desflow[postgres]" --with-executables-from "odctl>=1.0,<2"

        # 2. Download the example
        desflow examples get related-records --api builder
        cd related-records/builder

        # 3. Start its service
        odctl up postgres

        # 4. Run it (Ctrl + C to stop)
        uv run --no-project --with "desflow[postgres]" postgres_orders_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install "desflow[postgres]" "odctl>=1.0,<2"

        # 2. Download the example
        desflow examples get related-records --api builder
        cd related-records/builder

        # 3. Start its service
        odctl up postgres

        # 4. Run it (Ctrl + C to stop)
        python postgres_orders_example.py
        ```

=== "Low-level"

    The function is a SimPy process started with `env.process`. It takes all its random numbers from one `Sampler` with the seed 42, so it gives the same orders as the other two forms.

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install "desflow[postgres]" --with-executables-from "odctl>=1.0,<2"

        # 2. Download the example
        desflow examples get related-records --api low-level
        cd related-records/low-level

        # 3. Start its service
        odctl up postgres

        # 4. Run it (Ctrl + C to stop)
        uv run --no-project --with "desflow[postgres]" postgres_orders_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install "desflow[postgres]" "odctl>=1.0,<2"

        # 2. Download the example
        desflow examples get related-records --api low-level
        cd related-records/low-level

        # 3. Start its service
        odctl up postgres

        # 4. Run it (Ctrl + C to stop)
        python postgres_orders_example.py
        ```

### Change a Parameter Live

While the run goes, raise the arrival rate from a second terminal. The command is the same for every form:

```bash
# Change the order arrival rate of the running simulation
docker exec -it postgres psql -U user -d odctl -c "INSERT INTO simulation_params (path, value) VALUES ('Shop.arrival.orders.rate', '5.0');"
```

---

## Check the Result

The three forms write the same records. Stop the run with Ctrl + C, leave the service up, and compare each order's total with the sum of its items, for the first three orders:

```bash
docker exec postgres psql -U user -d odctl -c "SELECT o.order_id, o.total_amount, count(i.order_item_id) AS items, round(sum(i.quantity * i.unit_price)::numeric, 2) AS items_total FROM orders o JOIN order_items i USING (order_id) GROUP BY o.order_id, o.total_amount ORDER BY o.order_id LIMIT 3;"
```

In every row `items_total` equals `total_amount`. The first row is order 1 with 1 item and a total of 82.68. `total_amount` is a `REAL` column, which `psql` prints without trailing zeros, so the third row shows `332.3` and `332.30`.

When you have checked the result, stop the service:

```bash
odctl down postgres --volumes
```

In `related-records/yaml`, which `desflow examples get related-records --api yaml` creates, `desflow run postgres_orders.yaml --sample 2 --stdout` needs no database. It prints the first two records as JSON lines instead. They are the one line item of `orders-1`, then the order itself:

<!-- records: related-records-sample -->
```text
{"stream_type":"event","sim_ts":0.3141556656469718,"timestamp":"...","key":"orders-1","task":null,"instance":null,"value":{"order_item_id":1,"order_id":1,"product_id":22,"quantity":3,"unit_price":27.56}}
{"stream_type":"event","sim_ts":0.3141556656469718,"timestamp":"...","key":"orders-1","task":null,"instance":null,"value":{"order_id":1,"customer_id":86,"total_amount":82.68,"status":"pending"}}
```

The records do not show the `__table__` key, because only a PostgreSQL sink uses it. The command logs a warning that says so. The order's `total_amount` is its item's `quantity` times its `unit_price`.

---

## Full Files

??? example "Full files"

    === "YAML"

        Files live in the [`examples/yaml/` folder](https://github.com/jaehyeon-kim/desflow/tree/main/examples/yaml) of the repository, and the label on each block below is its path there.

        ```yaml title="examples/yaml/advanced/postgres_orders.yaml"
        # Orders with random line items, in YAML with one Python function.
        #
        # Each order arrival builds an order with 1 to 5 items, random prices and
        # quantities, and a total computed from them. The orders are made by a Python function
        # in postgres_orders_logic.py beside this file, to show how a blueprint calls Python
        # with !python. Everything else is plain YAML.
        #
        # Two PostgresEgress instances are attached, one per table, and each keeps only the
        # records whose __table__ key names its table. Each creates its table at start.
        #
        # Needs a database: odctl up postgres. Runs until interrupted with Ctrl + C.
        # Run it from its folder with: desflow run postgres_orders.yaml

        simulation: {sim_id: Shop, factor: 1.0, random_seed: 42}

        ingress:
          - type: Postgres
            config:
              connection_dsn: postgresql://user:password@127.0.0.1:5432/odctl
              table_name: simulation_params

        egress:
          - type: Postgres
            config:
              connection_dsn: postgresql://user:password@127.0.0.1:5432/odctl
              tables:
                orders:
                  columns:
                    order_id: INT
                    customer_id: INT
                    total_amount: REAL
                    status: TEXT
                    timestamp: TIMESTAMP
                  primary_key: order_id
          - type: Postgres
            config:
              connection_dsn: postgresql://user:password@127.0.0.1:5432/odctl
              tables:
                order_items:
                  columns:
                    order_item_id: INT
                    order_id: INT
                    product_id: INT
                    quantity: INT
                    unit_price: REAL
                  primary_key: order_item_id

        arrivals:
          # No spawn: the process below waits on this arrival itself.
          orders: {dist: exponential, rate: 1.0}

        processes:
          # Called as order_generator(context, arrival="orders", max_items=5).
          - function: !python postgres_orders_logic.order_generator
            kwargs: {arrival: orders, max_items: 5}
        ```

        ```python title="examples/yaml/advanced/postgres_orders_logic.py"
        """Python for postgres_orders.yaml: an order generator with random line items."""


        def order_generator(context, arrival: str, max_items: int):
            """Publishes an order and its items on every arrival.

            Draws from `context.sampler.rng`, the random number generator seeded by
            `random_seed`, so a seeded run repeats the same orders. The `__table__` key
            names the table each record is written to.
            """
            rng = context.sampler.rng
            order_id = 1
            item_id = 1
            while True:
                # The order's key, such as orders-1, is the record key of all its records
                entity = yield context.wait_for_arrival(arrival)

                total = 0.0
                for _ in range(int(rng.integers(1, max_items + 1))):
                    price = round(float(rng.uniform(10.0, 50.0)), 2)
                    quantity = int(rng.integers(1, 4))
                    total += price * quantity
                    context.env.publish_event(
                        entity.key,
                        {
                            "__table__": "order_items",
                            "order_item_id": item_id,
                            "order_id": order_id,
                            "product_id": int(rng.integers(1, 51)),
                            "quantity": quantity,
                            "unit_price": price,
                        },
                    )
                    item_id += 1

                context.env.publish_event(
                    entity.key,
                    {
                        "__table__": "orders",
                        "order_id": order_id,
                        "customer_id": int(rng.integers(1, 101)),
                        "total_amount": round(total, 2),
                        "status": "pending",
                    },
                )
                order_id += 1
        ```

    === "Builder"

        ```python title="examples/builder/postgres_orders_example.py"
        """
        Orders with line items, builder API.

        The builder version of `yaml/advanced/postgres_orders.yaml`. Each order arrival
        builds an order with 1 to 5 items, random prices and quantities, and a total computed
        from them. Two PostgresEgress instances are attached, one per table, and each keeps
        only the records whose `__table__` key names its table. Each creates its table at
        start.

        Needs a database: odctl up postgres. Runs until interrupted with Ctrl + C.
        Set EXAMPLE_UNTIL to a number of simulation seconds to end the run at that time instead.
        """

        import logging
        import os

        from desflow import PostgresEgress, PostgresIngress, SimulationContext

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )

        DSN = "postgresql://user:password@127.0.0.1:5432/odctl"

        ORDERS = {
            "columns": {
                "order_id": "INT",
                "customer_id": "INT",
                "total_amount": "REAL",
                "status": "TEXT",
                "timestamp": "TIMESTAMP",
            },
            "primary_key": "order_id",
        }
        ORDER_ITEMS = {
            "columns": {
                "order_item_id": "INT",
                "order_id": "INT",
                "product_id": "INT",
                "quantity": "INT",
                "unit_price": "REAL",
            },
            "primary_key": "order_item_id",
        }


        def order_generator(context: SimulationContext, arrival: str, max_items: int):
            """Publishes an order and its items on every arrival.

            Draws from `context.sampler.rng`, the random number generator seeded by
            `random_seed`, so a seeded run repeats the same orders. The `__table__` key
            names the table each record is written to.
            """
            rng = context.sampler.rng
            order_id = 1
            item_id = 1
            while True:
                # The order's key, such as orders-1, is the record key of all its records
                entity = yield context.wait_for_arrival(arrival)

                total = 0.0
                for _ in range(int(rng.integers(1, max_items + 1))):
                    price = round(float(rng.uniform(10.0, 50.0)), 2)
                    quantity = int(rng.integers(1, 4))
                    total += price * quantity
                    context.env.publish_event(
                        entity.key,
                        {
                            "__table__": "order_items",
                            "order_item_id": item_id,
                            "order_id": order_id,
                            "product_id": int(rng.integers(1, 51)),
                            "quantity": quantity,
                            "unit_price": price,
                        },
                    )
                    item_id += 1

                context.env.publish_event(
                    entity.key,
                    {
                        "__table__": "orders",
                        "order_id": order_id,
                        "customer_id": int(rng.integers(1, 101)),
                        "total_amount": round(total, 2),
                        "status": "pending",
                    },
                )
                order_id += 1


        app = (
            SimulationContext(sim_id="Shop", factor=1.0, random_seed=42)
            .add_ingress(PostgresIngress(DSN, table_name="simulation_params"))
            .add_egress(PostgresEgress(DSN, tables={"orders": ORDERS}))
            .add_egress(PostgresEgress(DSN, tables={"order_items": ORDER_ITEMS}))
            .add_arrival("orders", dist="exponential", rate=1.0)
            .add_process(order_generator, arrival="orders", max_items=5)
        )

        # The simulation time, in seconds, at which the run ends.
        # When EXAMPLE_UNTIL is not set, the run goes on until Ctrl + C.
        EXAMPLE_UNTIL = float(os.getenv("EXAMPLE_UNTIL") or 0) or None

        if __name__ == "__main__":
            app.run(until=EXAMPLE_UNTIL)
        ```

    === "Low-level"

        ```python title="examples/low-level/postgres_orders_example.py"
        """
        Orders with line items, low-level API.

        The low-level version of `builder/postgres_orders_example.py` and
        `yaml/advanced/postgres_orders.yaml`. It wires `DynamicRealtimeEnvironment`, the
        registry and the connectors by hand. With the same seed it publishes the same orders
        as the other two.

        Needs a database: odctl up postgres. Runs until interrupted with Ctrl + C.
        Set EXAMPLE_UNTIL to a number of simulation seconds to end the run at that time instead.
        """

        import logging
        import os

        import numpy as np

        from desflow import (
            DistributionConfig,
            DynamicRealtimeEnvironment,
            PostgresEgress,
            PostgresIngress,
            Sampler,
            SimParameter,
        )

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )

        DSN = "postgresql://user:password@127.0.0.1:5432/odctl"

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=1.0)},
        )

        ORDERS = {
            "columns": {
                "order_id": "INT",
                "customer_id": "INT",
                "total_amount": "REAL",
                "status": "TEXT",
                "timestamp": "TIMESTAMP",
            },
            "primary_key": "order_id",
        }
        ORDER_ITEMS = {
            "columns": {
                "order_item_id": "INT",
                "order_id": "INT",
                "product_id": "INT",
                "quantity": "INT",
                "unit_price": "REAL",
            },
            "primary_key": "order_item_id",
        }


        def order_generator(env, sampler: Sampler, max_items: int):
            """Publishes an order and its items on every arrival.

            The gaps come from the arrival's own random sequence and the order contents from
            `sampler.rng`, as in the builder version, so the two publish the same records.
            """
            rng = sampler.rng
            arrival = env.registry.get_config("Shop.arrival.orders")
            order_id = 1
            item_id = 1
            while True:
                yield env.timeout(sampler.sample(arrival))

                total = 0.0
                for _ in range(int(rng.integers(1, max_items + 1))):
                    price = round(float(rng.uniform(10.0, 50.0)), 2)
                    quantity = int(rng.integers(1, 4))
                    total += price * quantity
                    env.publish_event(
                        f"orders-{order_id}",
                        {
                            "__table__": "order_items",
                            "order_item_id": item_id,
                            "order_id": order_id,
                            "product_id": int(rng.integers(1, 51)),
                            "quantity": quantity,
                            "unit_price": price,
                        },
                    )
                    item_id += 1

                env.publish_event(
                    f"orders-{order_id}",
                    {
                        "__table__": "orders",
                        "order_id": order_id,
                        "customer_id": int(rng.integers(1, 101)),
                        "total_amount": round(total, 2),
                        "status": "pending",
                    },
                )
                order_id += 1


        # The simulation time, in seconds, at which the run ends.
        # When EXAMPLE_UNTIL is not set, the run goes on until Ctrl + C.
        EXAMPLE_UNTIL = float(os.getenv("EXAMPLE_UNTIL") or 0) or None


        def run(until=None, factor=1.0):
            env = DynamicRealtimeEnvironment(factor=factor, strict=False)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_ingress([PostgresIngress(DSN, table_name="simulation_params")])
            env.setup_egress(
                [
                    PostgresEgress(DSN, tables={"orders": ORDERS}),
                    PostgresEgress(DSN, tables={"order_items": ORDER_ITEMS}),
                ]
            )
            sampler = Sampler(rng=np.random.default_rng(42))
            env.process(order_generator(env, sampler, max_items=5))
            try:
                env.run(until=until)
            finally:
                env.teardown()


        if __name__ == "__main__":
            run(until=EXAMPLE_UNTIL)
        ```
