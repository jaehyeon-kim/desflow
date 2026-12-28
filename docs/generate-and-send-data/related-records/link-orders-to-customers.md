# Link Orders to Customers

Records can refer to each other, such as an order to a customer and a payment to an order. This page makes such records and a report about the last 10 orders. It also shows [orders with several items](#give-an-order-several-items) and how to [keep the same customers in every run](#keep-the-same-customers-in-every-run).

---

## Before You Start

- Copy the YAML or Python file from [Full Files](#full-files), at the end of the page, into a folder of your own, and run the commands there.
- [First Simulation](../../learn/first-model/first-simulation.md) explains arrivals, tasks and records.
- [Task Flow, Routing, Rework](../../build-a-model/tasks-and-routes/task-flow-routing-rework.md) shows how `next` sends an order from one task to another.

---

## Steps

### Describe the Arrivals

`initial: 5` writes five customers at the start, so that the first order finds one. Then a new customer comes about every 10 seconds, an order about every second, and a report every 10 seconds.

=== "YAML"

    ```yaml title="docs/snippets/generate-data/look_up_other_records.yaml:arrivals" hl_lines="2"
    arrivals:
      customers: {initial: 5, dist: exponential, rate: 0.1, spawn: customer}
      orders: {dist: exponential, rate: 1, spawn: order}
      reports: {dist: constant, value: 10, spawn: report}
    ```

=== "Builder"

    ```python title="docs/snippets/generate-data/look_up_other_records_builder.py:arrival"
    app.add_arrival("customers", "exponential", rate=0.1, spawn="customer", initial=5)
    app.add_arrival("orders", "exponential", rate=1, spawn="order")
    app.add_arrival("reports", "constant", value=10, spawn="report")
    ```

=== "Low-level"

    ```python title="docs/snippets/generate-data/look_up_other_records_low_level.py:arrival"
    sampler = Sampler(seed=42)
    country = sampler.generator("tasks.customer.payload.country")
    pick = sampler.generator("tasks.order.payload.customer_id")
    total = sampler.generator("tasks.order.payload.total")
    customer_gap = DistributionConfig(dist="exponential", rate=0.1)
    # The random sequence the blueprint's draw uses
    customer_gap.stream = "arrival.customers"
    order_gap = DistributionConfig(dist="exponential", rate=1)
    order_gap.stream = "arrival.orders"
    report_gap = DistributionConfig(dist="constant", value=10)
    report_gap.stream = "arrival.reports"
    customer_rows: list = []  # the customers written so far, for the lookup
    order_rows: list = []  # the orders written so far, for the aggregate
    sent = {"customer": 0, "report": 0}
    ```

### Read Other Records

Three generators read other records:

- [`lookup`](../../generators/related-records/lookup.md) takes the `customer_id` of any customer written so far. If there is none yet, the order is dropped.
- [`upstream`](../../generators/related-records/upstream.md) reads the task before. The payment follows its order through `next`, and copies its id and total.
- [`aggregate`](../../generators/related-records/aggregate.md) sums up several records, here the mean and the largest total of the last 10 orders.

=== "YAML"

    ```yaml title="docs/snippets/generate-data/look_up_other_records.yaml:tasks" hl_lines="9 14 18"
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
        next: payment
      payment:
        payload:
          order_id: {gen: upstream, path: order_id}
          amount: {gen: upstream, path: total}
      report:
        payload:
          mean_total: {gen: aggregate, task: order, path: total, last: 10, function: mean}
          largest_total: {gen: aggregate, task: order, path: total, last: 10, function: max}
    ```

=== "Builder"

    ```python title="docs/snippets/generate-data/look_up_other_records_builder.py:payload"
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
    payment_payload = Template(
        {
            "order_id": {"gen": "upstream", "path": "order_id"},
            "amount": {"gen": "upstream", "path": "total"},
        },
        name="tasks.payment",
    )
    report_payload = Template(
        {
            "mean_total": {
                "gen": "aggregate",
                "task": "order",
                "path": "total",
                "last": 10,
                "function": "mean",
            },
            "largest_total": {
                "gen": "aggregate",
                "task": "order",
                "path": "total",
                "last": 10,
                "function": "max",
            },
        },
        name="tasks.report",
    )

    # A task that something looks up or aggregates keeps its rows: `history` is how
    # many. A builder task needs it because a `Template` payload is not searched for
    # them.
    @app.task(name="customer", history=1_000_000)
    def customer(task_id):
        """Gives one customer record."""
        return customer_payload

    @app.task(name="order", next="payment", history=10)
    def order(task_id):
        """Gives one order record."""
        return order_payload

    @app.task(name="payment")
    def payment(task_id):
        """Gives one payment record."""
        return payment_payload

    @app.task(name="report")
    def report(task_id):
        """Gives one report record."""
        return report_payload
    ```

    `history=` says how many records a task keeps for others to look up. The Builder does not know that `lookup` needs them, so you must write it. A blueprint keeps 1,000,000 by itself.

=== "Low-level"

    ```python title="docs/snippets/generate-data/look_up_other_records_low_level.py:payload"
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
            key, instance = f"orders-{number}", number - 1
            # The lookup: one row of the customers written so far, chosen at random
            customer = customer_rows[int(pick.integers(len(customer_rows)))]
            order = {
                "order_id": number,
                "customer_id": customer["customer_id"],
                "total": round(float(total.uniform(5, 200)), 2),
            }
            order_rows.append(order)
            env.publish_event(key, order, task="order", instance=instance)
            # The upstream: the payment reads the order it follows
            payment = {"order_id": order["order_id"], "amount": order["total"]}
            env.publish_event(key, payment, task="payment", instance=instance)

    def reports():
        while True:
            yield env.timeout(sampler.sample(report_gap))
            # The aggregate: the last 10 orders, newest first, as the blueprint does
            recent = [row["total"] for row in reversed(order_rows[-10:])]
            report = {
                "mean_total": sum(recent) / len(recent),
                "largest_total": max(recent),
            }
            env.publish_event(
                f"reports-{sent['report'] + 1}",
                report,
                task="report",
                instance=sent["report"],
            )
            sent["report"] += 1

    def first(number):
        yield env.timeout(0)
        write_customer(f"customers-{number}")

    env.process(customers())
    env.process(orders())
    env.process(reports())
    for number in range(1, 6):
        env.process(first(number))
    ```

    A Low-level script keeps the customers and orders in lists.

### Give an Order Several Items

The items of an order are records of their own. This is a second model, beside the one above. `lines` draws how many items an order has. The order starts the task `order_item` once for each, waits until all are written, and adds them up. For customers as well, copy the arrival and the task of the customers from the model above, and the line `customer_id` of its order:

=== "YAML"

    ```yaml title="docs/snippets/yaml/orders_with_items.yaml:items" hl_lines="7 15-23 26-30"
    arrivals:
      orders:
        dist: exponential
        rate: 1
        max_events: 100
        attributes:
          lines: {gen: integer, bounds: [1, 5]}  # how many items this order has
        spawn: order

    tasks:
      order:
        vars_once:
          order_id: {gen: sequence, start: 1}
        # Starts order_item once for each item, and goes on when all are written
        wait:
          all:
            items:
              each: attr.lines
              branch:
                task: order_item
                args:
                  order_id: {gen: var, name: order_id}
                  line: {gen: expr, expr: each.index + 1}
        payload:
          order_id: {gen: var, name: order_id}
          total:
            gen: call
            function: !python order_total.add_up
            kwargs:
              items: {gen: expr, expr: wait.items.values}
      order_item:
        payload:
          order_id: {gen: expr, expr: arg.order_id}
          line: {gen: expr, expr: arg.line}
          amount: {gen: uniform, low: 5, high: 200, decimals: 2}
    ```

    - **`each: attr.lines`** repeats the `branch`. `each.index` counts from 0. It reads an attribute, which every new order draws, and not one of the task's `vars_once`.
    - **`args`** hands the order's id to its items.
    - **`wait.items.values`** is the list of the item records, so the total always fits them.

    The total comes from a Python function in a file beside the blueprint:

    ```python title="docs/snippets/yaml/order_total.py"
    """The total of an order, which orders_with_items.yaml calls."""


    def add_up(context, items):
        return round(sum(item["amount"] for item in items), 2)
    ```

    Two sinks put the orders and the items into files of their own. The JSONL sink needs `pip install "desflow[parquet]"`:

    ```yaml title="docs/snippets/yaml/orders_with_items.yaml:sinks"
    egress:
      - type: Jsonl
        config: {default_path: data/orders.jsonl}
        # The row alone, without sim_ts, key and task
        envelope: false
        when: {expr: "record.task == 'order'"}
      - type: Jsonl
        config: {default_path: data/items.jsonl}
        envelope: false
        when: {expr: "record.task == 'order_item'"}
    ```

=== "Builder"

    ```python title="docs/snippets/full/look-up-other-records/orders_with_items.py:items"
    app.add_arrival(
        "orders",
        dist="exponential",
        rate=1,
        max_events=100,
        spawn="order",
        # How many items this order has
        attributes={"lines": generator({"gen": "integer", "bounds": [1, 5]})},
    )
    item = Template(
        {
            "order_id": {"gen": "expr", "expr": "arg.order_id"},
            "line": {"gen": "expr", "expr": "arg.line"},
            "amount": {"gen": "uniform", "low": 5, "high": 200, "decimals": 2},
        },
        name="tasks.order_item",
    )


    def add_up(context, items):
        return round(sum(item["amount"] for item in items), 2)


    whole = Template(
        {
            "order_id": {"gen": "var", "name": "order_id"},
            "total": {
                "gen": "call",
                "function": add_up,
                "kwargs": {"items": {"gen": "expr", "expr": "wait.items.values"}},
            },
        },
        name="tasks.order",
    )


    @app.task(
        vars_once={"order_id": {"gen": "sequence", "start": 1}},
        # Starts order_item once for each item, and goes on when all are written
        wait=Wait(
            all={
                "items": Wait(
                    each="attr.lines",
                    branch=Wait(
                        task="order_item",
                        args={
                            "order_id": {"gen": "var", "name": "order_id"},
                            "line": {"gen": "expr", "expr": "each.index + 1"},
                        },
                    ),
                )
            }
        ),
    )
    def order(task_id):
        return whole


    @app.task()
    def order_item(task_id):
        return item
    ```

=== "Low-level"

    ```python title="docs/snippets/full/look-up-other-records/orders_with_items_low_level.py:items"
    def order(env, order_id, stream):
        total = 0.0
        # One to five items; each is a record of its own
        for line in range(1, stream.integers(1, 5, endpoint=True) + 1):
            amount = round(stream.uniform(5, 200), 2)
            total += amount
            item = {"order_id": order_id, "line": line, "amount": amount}
            env.publish_event(f"orders-{order_id}", item, task="order_item")
        whole = {"order_id": order_id, "total": round(total, 2)}
        env.publish_event(f"orders-{order_id}", whole, task="order")


    def orders(env, sampler):
        gap = DistributionConfig(dist="exponential", rate=1)
        stream = sampler.generator("orders")
        for order_id in range(1, 101):
            yield env.timeout(sampler.sample(gap))
            order(env, order_id, stream)
    ```

The run writes 100 orders and 283 items. The first two orders:

```text
{"order_id":1,"total":199.55}
{"order_id":2,"total":606.99}
```

And the item of the first, and two of the second:

```text
{"order_id":1,"line":1,"amount":199.55}
{"order_id":2,"line":1,"amount":190.15}
{"order_id":2,"line":2,"amount":184.26}
```

### Keep the Same Customers in Every Run

The models above make new customers in each run. To use the same customers every time, for example in a run every night, keep them in a file, and let it start the task that the orders look up. Each row has the time 0, so all customers are there before the first order:

=== "YAML"

    ```yaml title="docs/snippets/orchestrators/same_customers.yaml"
    # The same customers every night: the file customers.csv holds them, and each order
    # belongs to one of them.
    simulation: {sim_id: Shop, factor: 0, random_seed: 42}

    arrivals:
      # All rows of the file have the time 0, so every customer is there at the start
      customers:
        replay: {path: customers.csv, time: time, unit: s, fields: [customer_id, country]}
        spawn: customer
      orders: {dist: exponential, rate: 1, spawn: order}

    tasks:
      customer:
        attributes: [customer_id, country]
        payload:
          customer_id: {gen: attr, name: customer_id}
          country: {gen: attr, name: country}
      order:
        payload:
          order_id: {gen: uuid}
          customer_id: {gen: lookup, task: customer, path: customer_id}

    egress:
      - {type: Console}

    run: {until: 10}
    ```

=== "Builder"

    ```python title="docs/snippets/orchestrators/same_customers.py"
    """The same customers every night, builder API: the file customers.csv holds them, and
    each order belongs to one of them. Run it with: python same_customers.py"""

    from pathlib import Path

    from desflow import SimulationContext
    from desflow.values import Template

    CUSTOMERS = Path(__file__).parent / "customers.csv"


    def shop() -> SimulationContext:
        """The shop, with no sink."""
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        # All rows of the file have the time 0, so every customer is there at the start
        app.add_arrival_replay(
            "customers",
            CUSTOMERS,
            time="time",
            unit="s",
            fields=["customer_id", "country"],
            spawn="customer",
        )
        app.add_arrival("orders", dist="exponential", rate=1, spawn="order")
        order_payload = Template(
            {
                "order_id": {"gen": "uuid"},
                "customer_id": {"gen": "lookup", "task": "customer", "path": "customer_id"},
            },
            name="tasks.order",
        )

        # history keeps the finished records, which the orders look up
        @app.task(history=1000)
        def customer(task_id, entity):
            return dict(entity.attributes)

        @app.task()
        def order(task_id):
            return order_payload

        return app


    if __name__ == "__main__":
        from desflow import ConsoleEgress

        shop().add_egress(ConsoleEgress(format="json")).run(until=10)
    ```

=== "Low-level"

    ```python title="docs/snippets/orchestrators/same_customers_low_level.py"
    """The same customers every night, low-level API: the file customers.csv holds them, and
    each order belongs to one of them. Run it with: python same_customers_low_level.py"""

    import csv
    import itertools
    import uuid
    from pathlib import Path

    from desflow import (
        ConsoleEgress,
        DistributionConfig,
        DynamicRealtimeEnvironment,
        Sampler,
        SimParameter,
    )

    CUSTOMERS = Path(__file__).parent / "customers.csv"
    PARAMS = SimParameter(
        sim_id="Shop",
        arrival={"orders": DistributionConfig(dist="exponential", rate=1)},
    )


    def shop(env, sampler):
        """Publishes every customer of the file, then the orders."""
        with CUSTOMERS.open(newline="") as file:
            customers = list(csv.DictReader(file))
        for number, row in enumerate(customers):
            value = {"customer_id": row["customer_id"], "country": row["country"]}
            env.publish_event(f"customers-{number + 1}", value, task="customer")
        gap = env.registry.get_config("Shop.arrival.orders")
        ids = sampler.generator("tasks.order.payload.order_id")
        draw = sampler.generator("tasks.order.payload.customer_id")
        for number in itertools.count(1):
            yield env.timeout(sampler.sample(gap))
            customer = customers[int(draw.integers(len(customers)))]
            value = {
                "order_id": str(uuid.UUID(bytes=ids.bytes(16), version=4)),
                "customer_id": customer["customer_id"],
            }
            env.publish_event(f"orders-{number}", value, task="order")


    def run(sinks):
        """Runs ten seconds of the shop into `sinks`."""
        env = DynamicRealtimeEnvironment(factor=0)
        env.setup_egress(sinks)
        env.registry.register_sim_parameter(PARAMS)
        env.process(shop(env, Sampler(seed=42)))
        try:
            env.run(until=10)
        finally:
            env.teardown()


    if __name__ == "__main__":
        run([ConsoleEgress(format="json")])
    ```

```text title="docs/snippets/orchestrators/customers.csv"
time,customer_id,country
0,c-1,AU
0,c-2,NZ
0,c-3,SG
```

[Replay Recorded Arrivals](../../build-a-model/inputs-from-your-data/replay-recorded-arrivals.md) explains `replay`.

---

## Check the Result

Print the first 40 records of the model with the customers. Below are three of them: an order, its payment and the first report.

=== "YAML"

    ```bash
    desflow run look_up_other_records.yaml --sample 40
    ```

=== "Builder"

    ```bash
    python look_up_other_records_builder.py
    ```

    This prints all records of the run, as `[EVT]` lines with the same values.

=== "Low-level"

    ```bash
    python look_up_other_records_low_level.py
    ```

    This prints all records of the run, as `[EVT]` lines with the same values.

<!-- records: gd-look-up-other-records -->
```text
{"stream_type":"event","sim_ts":0.3141556656469718,"timestamp":"...","key":"orders-1","task":"order","instance":0,"value":{"order_id":1,"customer_id":5,"total":161.55}}
{"stream_type":"event","sim_ts":0.3141556656469718,"timestamp":"...","key":"orders-1","task":"payment","instance":0,"value":{"order_id":1,"amount":161.55}}
{"stream_type":"event","sim_ts":10.0,"timestamp":"...","key":"reports-1","task":"report","instance":0,"value":{"mean_total":105.08285714285715,"largest_total":177.63}}
```

The payment has the id of the order, and its total as `amount`. The report comes at 10 seconds, when there were only 7 orders, so it covers these.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/generate-data/look_up_other_records.yaml"
        # Look up other records: an order names a customer, a payment reads its order, and a
        # report summarises the recent orders.
        #
        # Customers are written at the start and about every 10 seconds. `lookup` gives each
        # order the id of a customer already written. `next` routes each order to a payment, and
        # `upstream` gives the payment the order's id and total. A report every 10 seconds uses
        # `aggregate` to give the mean and the largest total of the last 10 orders.
        #
        # Needs: nothing.
        # Run it with: desflow run look_up_other_records.yaml

        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        egress:
          - {type: Console}

        arrivals:
          customers: {initial: 5, dist: exponential, rate: 0.1, spawn: customer}
          orders: {dist: exponential, rate: 1, spawn: order}
          reports: {dist: constant, value: 10, spawn: report}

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
            next: payment
          payment:
            payload:
              order_id: {gen: upstream, path: order_id}
              amount: {gen: upstream, path: total}
          report:
            payload:
              mean_total: {gen: aggregate, task: order, path: total, last: 10, function: mean}
              largest_total: {gen: aggregate, task: order, path: total, last: 10, function: max}

        run: {until: 60}
        ```

    === "Builder"

        ```python title="docs/snippets/generate-data/look_up_other_records_builder.py"
        """Look up other records: an order names a customer, a payment reads its order, and a
        report summarises the recent orders, builder API.

        The builder version of `look_up_other_records.yaml`: customers are written at the start
        and about every 10 seconds. `lookup` gives each order the id of a customer already
        written. `next` routes each order to a payment, and `upstream` gives the payment the
        order's id and total. A report every 10 seconds uses `aggregate` to give the mean and
        the largest total of the last 10 orders.

        Needs: nothing.
        Run it with: python look_up_other_records_builder.py
        """

        import logging
        from datetime import datetime, timezone

        from desflow import ConsoleEgress, SimulationContext
        from desflow.values import Template

        UNTIL = 60


        def build() -> SimulationContext:
            """Builds the shop."""
            app = SimulationContext(
                sim_id="Shop",
                factor=0,
                random_seed=42,
                logical_start_time=datetime(2026, 1, 1, tzinfo=timezone.utc),
            )
            app.add_egress(ConsoleEgress())
            app.add_arrival("customers", "exponential", rate=0.1, spawn="customer", initial=5)
            app.add_arrival("orders", "exponential", rate=1, spawn="order")
            app.add_arrival("reports", "constant", value=10, spawn="report")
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
            payment_payload = Template(
                {
                    "order_id": {"gen": "upstream", "path": "order_id"},
                    "amount": {"gen": "upstream", "path": "total"},
                },
                name="tasks.payment",
            )
            report_payload = Template(
                {
                    "mean_total": {
                        "gen": "aggregate",
                        "task": "order",
                        "path": "total",
                        "last": 10,
                        "function": "mean",
                    },
                    "largest_total": {
                        "gen": "aggregate",
                        "task": "order",
                        "path": "total",
                        "last": 10,
                        "function": "max",
                    },
                },
                name="tasks.report",
            )

            # A task that something looks up or aggregates keeps its rows: `history` is how
            # many. A builder task needs it because a `Template` payload is not searched for
            # them.
            @app.task(name="customer", history=1_000_000)
            def customer(task_id):
                """Gives one customer record."""
                return customer_payload

            @app.task(name="order", next="payment", history=10)
            def order(task_id):
                """Gives one order record."""
                return order_payload

            @app.task(name="payment")
            def payment(task_id):
                """Gives one payment record."""
                return payment_payload

            @app.task(name="report")
            def report(task_id):
                """Gives one report record."""
                return report_payload


            return app


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            build().run(until=UNTIL)
        ```

    === "Low-level"

        ```python title="docs/snippets/generate-data/look_up_other_records_low_level.py"
        """Look up other records: an order names a customer, a payment reads its order, and a
        report summarises the recent orders, low-level API.

        The low-level version of `look_up_other_records.yaml`: plain SimPy on a
        `DynamicRealtimeEnvironment`, which publishes each record with `publish_event`. Each
        draw is made with `Sampler`, from the random sequence the blueprint's generator at that
        place uses, so the draws are the blueprint's. The script keeps the customers and the
        orders in lists. The lookup is one draw of a row of the customers, the upstream is the
        order the payment follows, and the aggregate is the mean and the largest total of the
        last 10 orders.

        Needs: nothing.
        Run it with: python look_up_other_records_low_level.py
        """

        import itertools
        import logging
        from datetime import datetime, timezone

        from desflow import (
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            Sampler,
        )

        UNTIL = 60
        START = datetime(2026, 1, 1, tzinfo=timezone.utc)
        ENVIRONMENT: dict = {"logical_start_time": START, "timezone": "UTC"}
        COUNTRIES = ["AU", "NZ", "SG"]


        def build(env: DynamicRealtimeEnvironment) -> None:
            """Starts the customers, the orders and the reports on `env`."""
            sampler = Sampler(seed=42)
            country = sampler.generator("tasks.customer.payload.country")
            pick = sampler.generator("tasks.order.payload.customer_id")
            total = sampler.generator("tasks.order.payload.total")
            customer_gap = DistributionConfig(dist="exponential", rate=0.1)
            # The random sequence the blueprint's draw uses
            customer_gap.stream = "arrival.customers"
            order_gap = DistributionConfig(dist="exponential", rate=1)
            order_gap.stream = "arrival.orders"
            report_gap = DistributionConfig(dist="constant", value=10)
            report_gap.stream = "arrival.reports"
            customer_rows: list = []  # the customers written so far, for the lookup
            order_rows: list = []  # the orders written so far, for the aggregate
            sent = {"customer": 0, "report": 0}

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
                    key, instance = f"orders-{number}", number - 1
                    # The lookup: one row of the customers written so far, chosen at random
                    customer = customer_rows[int(pick.integers(len(customer_rows)))]
                    order = {
                        "order_id": number,
                        "customer_id": customer["customer_id"],
                        "total": round(float(total.uniform(5, 200)), 2),
                    }
                    order_rows.append(order)
                    env.publish_event(key, order, task="order", instance=instance)
                    # The upstream: the payment reads the order it follows
                    payment = {"order_id": order["order_id"], "amount": order["total"]}
                    env.publish_event(key, payment, task="payment", instance=instance)

            def reports():
                while True:
                    yield env.timeout(sampler.sample(report_gap))
                    # The aggregate: the last 10 orders, newest first, as the blueprint does
                    recent = [row["total"] for row in reversed(order_rows[-10:])]
                    report = {
                        "mean_total": sum(recent) / len(recent),
                        "largest_total": max(recent),
                    }
                    env.publish_event(
                        f"reports-{sent['report'] + 1}",
                        report,
                        task="report",
                        instance=sent["report"],
                    )
                    sent["report"] += 1

            def first(number):
                yield env.timeout(0)
                write_customer(f"customers-{number}")

            env.process(customers())
            env.process(orders())
            env.process(reports())
            for number in range(1, 6):
                env.process(first(number))


        def run() -> None:
            """Runs the model unpaced into the console."""
            env = DynamicRealtimeEnvironment(factor=0, **ENVIRONMENT)
            env.setup_egress([ConsoleEgress()])
            build(env)
            try:
                env.run(until=UNTIL)
            finally:
                env.teardown()


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            run()
        ```

??? example "Give an Order Several Items"

    === "YAML"

        ```yaml title="docs/snippets/yaml/orders_with_items.yaml"
        # The Link Orders to Customers guide: orders with one to five items each. The items are
        # records of their own, and the total of an order is the sum of its items.
        # Run it with: desflow run orders_with_items.yaml, with order_total.py beside it
        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        arrivals:
          orders:
            dist: exponential
            rate: 1
            max_events: 100
            attributes:
              lines: {gen: integer, bounds: [1, 5]}  # how many items this order has
            spawn: order

        tasks:
          order:
            vars_once:
              order_id: {gen: sequence, start: 1}
            # Starts order_item once for each item, and goes on when all are written
            wait:
              all:
                items:
                  each: attr.lines
                  branch:
                    task: order_item
                    args:
                      order_id: {gen: var, name: order_id}
                      line: {gen: expr, expr: each.index + 1}
            payload:
              order_id: {gen: var, name: order_id}
              total:
                gen: call
                function: !python order_total.add_up
                kwargs:
                  items: {gen: expr, expr: wait.items.values}
          order_item:
            payload:
              order_id: {gen: expr, expr: arg.order_id}
              line: {gen: expr, expr: arg.line}
              amount: {gen: uniform, low: 5, high: 200, decimals: 2}

        egress:
          - type: Jsonl
            config: {default_path: data/orders.jsonl}
            # The row alone, without sim_ts, key and task
            envelope: false
            when: {expr: "record.task == 'order'"}
          - type: Jsonl
            config: {default_path: data/items.jsonl}
            envelope: false
            when: {expr: "record.task == 'order_item'"}
        ```

        ```python title="docs/snippets/yaml/order_total.py"
        """The total of an order, which orders_with_items.yaml calls."""


        def add_up(context, items):
            return round(sum(item["amount"] for item in items), 2)
        ```

    === "Builder"

        ```python title="docs/snippets/full/look-up-other-records/orders_with_items.py"
        """Orders with one to five items each: the items are records of their own, and the total
        of an order is the sum of its items. The builder form of orders_with_items.yaml. Run it
        with: python orders_with_items.py
        """

        from datetime import datetime

        from desflow import JsonlStorageEgress, SimulationContext, Wait
        from desflow.values import Template, generator

        app = SimulationContext(
            sim_id="Shop",
            factor=0,
            random_seed=42,
            logical_start_time=datetime(2026, 1, 1),
        )
        app.add_arrival(
            "orders",
            dist="exponential",
            rate=1,
            max_events=100,
            spawn="order",
            # How many items this order has
            attributes={"lines": generator({"gen": "integer", "bounds": [1, 5]})},
        )
        item = Template(
            {
                "order_id": {"gen": "expr", "expr": "arg.order_id"},
                "line": {"gen": "expr", "expr": "arg.line"},
                "amount": {"gen": "uniform", "low": 5, "high": 200, "decimals": 2},
            },
            name="tasks.order_item",
        )


        def add_up(context, items):
            return round(sum(item["amount"] for item in items), 2)


        whole = Template(
            {
                "order_id": {"gen": "var", "name": "order_id"},
                "total": {
                    "gen": "call",
                    "function": add_up,
                    "kwargs": {"items": {"gen": "expr", "expr": "wait.items.values"}},
                },
            },
            name="tasks.order",
        )


        @app.task(
            vars_once={"order_id": {"gen": "sequence", "start": 1}},
            # Starts order_item once for each item, and goes on when all are written
            wait=Wait(
                all={
                    "items": Wait(
                        each="attr.lines",
                        branch=Wait(
                            task="order_item",
                            args={
                                "order_id": {"gen": "var", "name": "order_id"},
                                "line": {"gen": "expr", "expr": "each.index + 1"},
                            },
                        ),
                    )
                }
            ),
        )
        def order(task_id):
            return whole


        @app.task()
        def order_item(task_id):
            return item


        if __name__ == "__main__":
            for task, path in (("order", "orders"), ("order_item", "items")):
                app.add_egress(
                    JsonlStorageEgress(default_path=f"data/{path}.jsonl"),
                    envelope=False,  # the row alone, without sim_ts, key and task
                    when=lambda record, task=task: record.get("task") == task,
                )
            app.run()
        ```

    === "Low-level"

        ```python title="docs/snippets/full/look-up-other-records/orders_with_items_low_level.py"
        """Orders with one to five items each: the items are records of their own, and the total
        of an order is the sum of its items. The low-level form of orders_with_items.yaml, with
        random numbers of its own. Run it with: python orders_with_items_low_level.py
        """

        from desflow import (
            DistributionConfig,
            DynamicRealtimeEnvironment,
            JsonlStorageEgress,
            Sampler,
        )


        def order(env, order_id, stream):
            total = 0.0
            # One to five items; each is a record of its own
            for line in range(1, stream.integers(1, 5, endpoint=True) + 1):
                amount = round(stream.uniform(5, 200), 2)
                total += amount
                item = {"order_id": order_id, "line": line, "amount": amount}
                env.publish_event(f"orders-{order_id}", item, task="order_item")
            whole = {"order_id": order_id, "total": round(total, 2)}
            env.publish_event(f"orders-{order_id}", whole, task="order")


        def orders(env, sampler):
            gap = DistributionConfig(dist="exponential", rate=1)
            stream = sampler.generator("orders")
            for order_id in range(1, 101):
                yield env.timeout(sampler.sample(gap))
                order(env, order_id, stream)


        def of_task(task):
            return lambda record: record.get("task") == task


        if __name__ == "__main__":
            env = DynamicRealtimeEnvironment(factor=0)
            env.setup_egress(
                [
                    JsonlStorageEgress(default_path="data/orders.jsonl"),
                    JsonlStorageEgress(default_path="data/items.jsonl"),
                ],
                predicates=[of_task("order"), of_task("order_item")],
                envelopes=[False, False],  # the rows alone, without sim_ts, key and task
            )
            env.process(orders(env, Sampler(seed=42)))
            env.run()
            env.teardown()
        ```

??? example "Keep the Same Customers in Every Run"

    === "YAML"

        ```yaml title="docs/snippets/orchestrators/same_customers.yaml"
        # The same customers every night: the file customers.csv holds them, and each order
        # belongs to one of them.
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        arrivals:
          # All rows of the file have the time 0, so every customer is there at the start
          customers:
            replay: {path: customers.csv, time: time, unit: s, fields: [customer_id, country]}
            spawn: customer
          orders: {dist: exponential, rate: 1, spawn: order}

        tasks:
          customer:
            attributes: [customer_id, country]
            payload:
              customer_id: {gen: attr, name: customer_id}
              country: {gen: attr, name: country}
          order:
            payload:
              order_id: {gen: uuid}
              customer_id: {gen: lookup, task: customer, path: customer_id}

        egress:
          - {type: Console}

        run: {until: 10}
        ```

        ```text title="docs/snippets/orchestrators/customers.csv"
        time,customer_id,country
        0,c-1,AU
        0,c-2,NZ
        0,c-3,SG
        ```

    === "Builder"

        ```python title="docs/snippets/orchestrators/same_customers.py"
        """The same customers every night, builder API: the file customers.csv holds them, and
        each order belongs to one of them. Run it with: python same_customers.py"""

        from pathlib import Path

        from desflow import SimulationContext
        from desflow.values import Template

        CUSTOMERS = Path(__file__).parent / "customers.csv"


        def shop() -> SimulationContext:
            """The shop, with no sink."""
            app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            # All rows of the file have the time 0, so every customer is there at the start
            app.add_arrival_replay(
                "customers",
                CUSTOMERS,
                time="time",
                unit="s",
                fields=["customer_id", "country"],
                spawn="customer",
            )
            app.add_arrival("orders", dist="exponential", rate=1, spawn="order")
            order_payload = Template(
                {
                    "order_id": {"gen": "uuid"},
                    "customer_id": {"gen": "lookup", "task": "customer", "path": "customer_id"},
                },
                name="tasks.order",
            )

            # history keeps the finished records, which the orders look up
            @app.task(history=1000)
            def customer(task_id, entity):
                return dict(entity.attributes)

            @app.task()
            def order(task_id):
                return order_payload

            return app


        if __name__ == "__main__":
            from desflow import ConsoleEgress

            shop().add_egress(ConsoleEgress(format="json")).run(until=10)
        ```

        ```text title="docs/snippets/orchestrators/customers.csv"
        time,customer_id,country
        0,c-1,AU
        0,c-2,NZ
        0,c-3,SG
        ```

    === "Low-level"

        ```python title="docs/snippets/orchestrators/same_customers_low_level.py"
        """The same customers every night, low-level API: the file customers.csv holds them, and
        each order belongs to one of them. Run it with: python same_customers_low_level.py"""

        import csv
        import itertools
        import uuid
        from pathlib import Path

        from desflow import (
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            Sampler,
            SimParameter,
        )

        CUSTOMERS = Path(__file__).parent / "customers.csv"
        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=1)},
        )


        def shop(env, sampler):
            """Publishes every customer of the file, then the orders."""
            with CUSTOMERS.open(newline="") as file:
                customers = list(csv.DictReader(file))
            for number, row in enumerate(customers):
                value = {"customer_id": row["customer_id"], "country": row["country"]}
                env.publish_event(f"customers-{number + 1}", value, task="customer")
            gap = env.registry.get_config("Shop.arrival.orders")
            ids = sampler.generator("tasks.order.payload.order_id")
            draw = sampler.generator("tasks.order.payload.customer_id")
            for number in itertools.count(1):
                yield env.timeout(sampler.sample(gap))
                customer = customers[int(draw.integers(len(customers)))]
                value = {
                    "order_id": str(uuid.UUID(bytes=ids.bytes(16), version=4)),
                    "customer_id": customer["customer_id"],
                }
                env.publish_event(f"orders-{number}", value, task="order")


        def run(sinks):
            """Runs ten seconds of the shop into `sinks`."""
            env = DynamicRealtimeEnvironment(factor=0)
            env.setup_egress(sinks)
            env.registry.register_sim_parameter(PARAMS)
            env.process(shop(env, Sampler(seed=42)))
            try:
                env.run(until=10)
            finally:
                env.teardown()


        if __name__ == "__main__":
            run([ConsoleEgress(format="json")])
        ```

        ```text title="docs/snippets/orchestrators/customers.csv"
        time,customer_id,country
        0,c-1,AU
        0,c-2,NZ
        0,c-3,SG
        ```
