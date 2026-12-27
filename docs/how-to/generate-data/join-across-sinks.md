# Join Across Sinks

In a real system, customers and orders are in different places, and you join them by `customer_id`. This page writes two files that fit together.

---

## Before You Start

- Copy the YAML or Python file from [Full Files](#full-files), at the end of the page, into a folder of your own, and run the commands there.
- New to desflow? [First Simulation](../../learn/first-model/first-simulation.md) explains arrivals, tasks and records.
- Install what writes the files: `pip install "desflow[parquet]"`.
- [Link Orders to Customers](look-up-other-records.md) explains `lookup`, and [Choose a Sink (Egress)](../../user-guide/live-runs-and-connectors/egress.md#example-one-shop-four-sinks) shows the other sinks.

---

## Steps

### Write Customers and Orders

There are five customers at the start, and a new one about every 10 seconds. Each order takes the `customer_id` of a customer who exists:

=== "YAML"

    ```yaml title="docs/snippets/generate-data/join_across_sinks.yaml:arrivals" hl_lines="2"
    arrivals:
      customers: {initial: 5, dist: exponential, rate: 0.1, spawn: customer}
      orders: {dist: exponential, rate: 1, spawn: order}
    ```

    ```yaml title="docs/snippets/generate-data/join_across_sinks.yaml:tasks" hl_lines="9"
    tasks:
      customer:
        payload:
          customer_id: {gen: sequence, start: 1}
          country: {gen: one_of, choices: [AU, NZ, SG]}
      order:
        payload:
          order_id: {gen: sequence, start: 1}
          customer_id: {gen: lookup, task: customer, path: customer_id}
          total: {gen: uniform, low: 5, high: 200, decimals: 2}
    ```

=== "Builder"

    ```python title="docs/snippets/generate-data/join_across_sinks_builder.py:arrival"
    app.add_arrival("customers", "exponential", rate=0.1, spawn="customer", initial=5)
    app.add_arrival("orders", "exponential", rate=1, spawn="order")
    ```

    ```python title="docs/snippets/generate-data/join_across_sinks_builder.py:payload"
    customer_payload = Template(
        {
            "customer_id": {"gen": "sequence", "start": 1},
            "country": {"gen": "one_of", "choices": ["AU", "NZ", "SG"]},
        },
        name="tasks.customer",
    )
    order_payload = Template(
        {
            "order_id": {"gen": "sequence", "start": 1},
            "customer_id": {"gen": "lookup", "task": "customer", "path": "customer_id"},
            "total": {"gen": "uniform", "low": 5, "high": 200, "decimals": 2},
        },
        name="tasks.order",
    )

    # A task that something looks up keeps its rows. `history` is the blueprint's
    # default, and a builder task needs it because a `Template` payload is not searched
    # for lookups.
    @app.task(name="customer", history=1_000_000)
    def customer(task_id):
        """Gives one customer record."""
        return customer_payload

    @app.task(name="order")
    def order(task_id):
        """Gives one order record."""
        return order_payload
    ```

    `history=` says how many customers the task keeps for the lookup. The Builder needs it, and a blueprint does not.

=== "Low-level"

    ```python title="docs/snippets/generate-data/join_across_sinks_low_level.py:arrival"
    sampler = Sampler(seed=42)
    country = sampler.generator("tasks.customer.payload.country")
    pick = sampler.generator("tasks.order.payload.customer_id")
    total = sampler.generator("tasks.order.payload.total")
    customer_gap = DistributionConfig(dist="exponential", rate=0.1)
    # The random sequence the blueprint's draw uses
    customer_gap.stream = "arrival.customers"
    order_gap = DistributionConfig(dist="exponential", rate=1)
    order_gap.stream = "arrival.orders"
    customer_rows: list = []  # the customers written so far, for a lookup
    sent = {"customer": 0, "order": 0}
    ```

    The names in `sampler.generator` and `stream` are there only to draw the same numbers as the YAML file. In a script of your own, any names will do.

    ```python title="docs/snippets/generate-data/join_across_sinks_low_level.py:payload"
    def write_customer(key):
        """Publishes the next customer and keeps its row."""
        row = {
            "customer_id": len(customer_rows) + 1,
            "country": COUNTRIES[int(country.integers(len(COUNTRIES)))],
        }
        customer_rows.append(row)
        env.publish_event(key, row, task="customer", instance=sent["customer"])
        sent["customer"] += 1

    def customers():
        for number in itertools.count(6):  # 1 to 5 exist at the start
            yield env.timeout(sampler.sample(customer_gap))
            write_customer(f"customers-{number}")

    def orders():
        for number in itertools.count(1):
            yield env.timeout(sampler.sample(order_gap))
            # The lookup: one row of the customers written so far, chosen at random
            customer = customer_rows[int(pick.integers(len(customer_rows)))]
            payload = {
                "order_id": number,
                "customer_id": customer["customer_id"],
                "total": round(float(total.uniform(5, 200)), 2),
            }
            env.publish_event(
                f"orders-{number}", payload, task="order", instance=sent["order"]
            )
            sent["order"] += 1

    def first(number):
        yield env.timeout(0)
        write_customer(f"customers-{number}")

    env.process(customers())
    env.process(orders())
    for number in range(1, 6):
        env.process(first(number))
    ```

    A Low-level script keeps the customers in a list.

### Send Each Kind to Its File

Each sink has a `when`, which lets only the records of one task through. It starts a new file after every 500 records. For one large file, set [`batch_size`](../../user-guide/live-runs-and-connectors/egress.md#batch-size-and-flush-interval) beside its `type`, not in its `config`. These tasks have no service and no resource, so each writes one record. A task that waits or works also writes `queued` and `started` records. For such a task, add `envelope: false` to the sink: it then writes only the finished record, [without the fields around it](../../user-guide/live-runs-and-connectors/egress.md#write-the-value-alone):

=== "YAML"

    ```yaml title="docs/snippets/generate-data/join_across_sinks.yaml:egress" hl_lines="3 7"
    egress:
      - type: Jsonl
        when: {expr: "record.task == 'customer'"}
        config:
          default_path: ${DEST_PATH:-data}/customers.jsonl
      - type: Jsonl
        when: {expr: "record.task == 'order'"}
        config:
          default_path: ${DEST_PATH:-data}/orders.jsonl
    ```

=== "Builder"

    ```python title="docs/snippets/generate-data/join_across_sinks_builder.py:egress"
    app.add_egress(
        JsonlStorageEgress(default_path=f"{folder}/customers.jsonl"),
        when=lambda record: record.get("task") == "customer",
    )
    app.add_egress(
        JsonlStorageEgress(default_path=f"{folder}/orders.jsonl"),
        when=lambda record: record.get("task") == "order",
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/generate-data/join_across_sinks_low_level.py:egress"
    env.setup_egress(
        [
            JsonlStorageEgress(default_path=f"{folder}/customers.jsonl"),
            JsonlStorageEgress(default_path=f"{folder}/orders.jsonl"),
        ],
        predicates=[
            lambda record: record.get("task") == "customer",
            lambda record: record.get("task") == "order",
        ],
    )
    ```

    `env.setup_egress` takes one function for each sink, in the same order.

---

## Check the Result

Run it, and list the files:

=== "YAML"

    ```bash
    DEST_PATH=out desflow run join_across_sinks.yaml
    ls out
    ```

=== "Builder"

    ```bash
    DEST_PATH=out python join_across_sinks_builder.py
    ls out
    ```

=== "Low-level"

    ```bash
    DEST_PATH=out python join_across_sinks_low_level.py
    ls out
    ```

You get `customers_<8 hex digits>.jsonl` and `orders_<8 hex digits>.jsonl`, with one record on each line. In a file, the fields of the payload stand beside the others, not under `value`. This is the first order:

```text
{"stream_type":"event","sim_ts":0.3141556656469718,"timestamp":"2026-01-01T00:00:00.314+00:00","key":"orders-1","task":"order","instance":0,"order_id":1,"customer_id":5,"total":161.55}
```

A longer run gives several files of each kind.

To see a few records in the terminal:

=== "YAML"

    ```bash
    desflow run join_across_sinks.yaml --sample 8
    ```

=== "Builder"

    Build the shop, print to the console as well, and stop early:

    ```bash
    python -c "from join_across_sinks_builder import build; from desflow import ConsoleEgress; build().add_egress(ConsoleEgress(format='json')).run(until=3)"
    ```

    This also writes the two files.

=== "Low-level"

    The files are the only sinks of the script. Read their first lines:

    ```bash
    head -3 out/customers_*.jsonl out/orders_*.jsonl
    ```

Here are the first customer and the first two orders:

<!-- records: gd-join-across-sinks -->
```text
{"stream_type":"event","sim_ts":0.0,"timestamp":"...","key":"customers-1","task":"customer","instance":0,"value":{"customer_id":1,"country":"NZ"}}
{"stream_type":"event","sim_ts":0.3141556656469718,"timestamp":"...","key":"orders-1","task":"order","instance":0,"value":{"order_id":1,"customer_id":5,"total":161.55}}
{"stream_type":"event","sim_ts":2.4671694506095694,"timestamp":"...","key":"orders-2","task":"order","instance":1,"value":{"order_id":2,"customer_id":4,"total":177.63}}
```

Every `customer_id` in the orders file is also in the customers file.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/generate-data/join_across_sinks.yaml"
        # Join across sinks: customers go to one file, and the orders that name them to another.
        #
        # Customers are written to customers.jsonl. Each order takes its customer id from a
        # customer already written, with `lookup`, and goes to orders.jsonl. A `when` on each
        # sink sends it the records of one task, so the two files join on customer_id.
        #
        # Needs: the parquet extra, which holds the file writers. DEST_PATH sets the folder
        # (data by default).
        # Run it with: desflow run docs/snippets/generate-data/join_across_sinks.yaml

        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        egress:
          - type: Jsonl
            when: {expr: "record.task == 'customer'"}
            config:
              default_path: ${DEST_PATH:-data}/customers.jsonl
          - type: Jsonl
            when: {expr: "record.task == 'order'"}
            config:
              default_path: ${DEST_PATH:-data}/orders.jsonl

        arrivals:
          customers: {initial: 5, dist: exponential, rate: 0.1, spawn: customer}
          orders: {dist: exponential, rate: 1, spawn: order}

        tasks:
          customer:
            payload:
              customer_id: {gen: sequence, start: 1}
              country: {gen: one_of, choices: [AU, NZ, SG]}
          order:
            payload:
              order_id: {gen: sequence, start: 1}
              customer_id: {gen: lookup, task: customer, path: customer_id}
              total: {gen: uniform, low: 5, high: 200, decimals: 2}

        run: {until: 60}
        ```

    === "Builder"

        ```python title="docs/snippets/generate-data/join_across_sinks_builder.py"
        """Join across sinks: customers to one file, and the orders that name them to another.

        The builder version of `join_across_sinks.yaml`: 5 customers at the start and one more
        about every 10 seconds, and an order about every second whose `lookup` takes the
        customer id from a customer already written. Each sink takes the records of one task,
        with `when`.

        Needs: the parquet extra, which holds the file writers. DEST_PATH sets the folder (data
        by default).
        Run it with: python docs/snippets/generate-data/join_across_sinks_builder.py
        """

        import logging
        import os
        from datetime import datetime, timezone

        from desflow import JsonlStorageEgress, SimulationContext
        from desflow.values import Template

        UNTIL = 60


        def build() -> SimulationContext:
            """Builds the shop, with a file for each kind of record."""
            folder = os.environ.get("DEST_PATH", "data")
            app = SimulationContext(
                sim_id="Shop",
                factor=0,
                random_seed=42,
                logical_start_time=datetime(2026, 1, 1, tzinfo=timezone.utc),
            )
            app.add_egress(
                JsonlStorageEgress(default_path=f"{folder}/customers.jsonl"),
                when=lambda record: record.get("task") == "customer",
            )
            app.add_egress(
                JsonlStorageEgress(default_path=f"{folder}/orders.jsonl"),
                when=lambda record: record.get("task") == "order",
            )
            app.add_arrival("customers", "exponential", rate=0.1, spawn="customer", initial=5)
            app.add_arrival("orders", "exponential", rate=1, spawn="order")
            customer_payload = Template(
                {
                    "customer_id": {"gen": "sequence", "start": 1},
                    "country": {"gen": "one_of", "choices": ["AU", "NZ", "SG"]},
                },
                name="tasks.customer",
            )
            order_payload = Template(
                {
                    "order_id": {"gen": "sequence", "start": 1},
                    "customer_id": {"gen": "lookup", "task": "customer", "path": "customer_id"},
                    "total": {"gen": "uniform", "low": 5, "high": 200, "decimals": 2},
                },
                name="tasks.order",
            )

            # A task that something looks up keeps its rows. `history` is the blueprint's
            # default, and a builder task needs it because a `Template` payload is not searched
            # for lookups.
            @app.task(name="customer", history=1_000_000)
            def customer(task_id):
                """Gives one customer record."""
                return customer_payload

            @app.task(name="order")
            def order(task_id):
                """Gives one order record."""
                return order_payload


            return app


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            build().run(until=UNTIL)
        ```

    === "Low-level"

        ```python title="docs/snippets/generate-data/join_across_sinks_low_level.py"
        """Join across sinks: customers to one file, and the orders that name them to another.

        The low-level version of `join_across_sinks.yaml`: plain SimPy on a
        `DynamicRealtimeEnvironment`, which publishes each record with `publish_event`. Each
        draw is made with `Sampler`, from the random sequence the blueprint's generator at that
        place uses, so the draws are the blueprint's. The script keeps each customer row in a
        list, so that an order's lookup is one draw of a row of that list, and each sink takes
        the records of one task through a predicate.

        Needs: the parquet extra, which holds the file writers. DEST_PATH sets the folder (data
        by default).
        Run it with: python docs/snippets/generate-data/join_across_sinks_low_level.py
        """

        import itertools
        import logging
        import os
        from datetime import datetime, timezone

        from desflow import (
            DistributionConfig,
            DynamicRealtimeEnvironment,
            JsonlStorageEgress,
            Sampler,
        )

        UNTIL = 60
        START = datetime(2026, 1, 1, tzinfo=timezone.utc)
        ENVIRONMENT: dict = {"logical_start_time": START, "timezone": "UTC"}
        COUNTRIES = ["AU", "NZ", "SG"]


        def build(env: DynamicRealtimeEnvironment) -> None:
            """Starts the customers and the orders on `env`."""
            sampler = Sampler(seed=42)
            country = sampler.generator("tasks.customer.payload.country")
            pick = sampler.generator("tasks.order.payload.customer_id")
            total = sampler.generator("tasks.order.payload.total")
            customer_gap = DistributionConfig(dist="exponential", rate=0.1)
            # The random sequence the blueprint's draw uses
            customer_gap.stream = "arrival.customers"
            order_gap = DistributionConfig(dist="exponential", rate=1)
            order_gap.stream = "arrival.orders"
            customer_rows: list = []  # the customers written so far, for a lookup
            sent = {"customer": 0, "order": 0}

            def write_customer(key):
                """Publishes the next customer and keeps its row."""
                row = {
                    "customer_id": len(customer_rows) + 1,
                    "country": COUNTRIES[int(country.integers(len(COUNTRIES)))],
                }
                customer_rows.append(row)
                env.publish_event(key, row, task="customer", instance=sent["customer"])
                sent["customer"] += 1

            def customers():
                for number in itertools.count(6):  # 1 to 5 exist at the start
                    yield env.timeout(sampler.sample(customer_gap))
                    write_customer(f"customers-{number}")

            def orders():
                for number in itertools.count(1):
                    yield env.timeout(sampler.sample(order_gap))
                    # The lookup: one row of the customers written so far, chosen at random
                    customer = customer_rows[int(pick.integers(len(customer_rows)))]
                    payload = {
                        "order_id": number,
                        "customer_id": customer["customer_id"],
                        "total": round(float(total.uniform(5, 200)), 2),
                    }
                    env.publish_event(
                        f"orders-{number}", payload, task="order", instance=sent["order"]
                    )
                    sent["order"] += 1

            def first(number):
                yield env.timeout(0)
                write_customer(f"customers-{number}")

            env.process(customers())
            env.process(orders())
            for number in range(1, 6):
                env.process(first(number))


        def run() -> None:
            """Runs the model unpaced, with a file for each kind of record."""
            env = DynamicRealtimeEnvironment(factor=0, **ENVIRONMENT)
            folder = os.environ.get("DEST_PATH", "data")
            env.setup_egress(
                [
                    JsonlStorageEgress(default_path=f"{folder}/customers.jsonl"),
                    JsonlStorageEgress(default_path=f"{folder}/orders.jsonl"),
                ],
                predicates=[
                    lambda record: record.get("task") == "customer",
                    lambda record: record.get("task") == "order",
                ],
            )
            build(env)
            try:
                env.run(until=UNTIL)
            finally:
                env.teardown()


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            run()
        ```
