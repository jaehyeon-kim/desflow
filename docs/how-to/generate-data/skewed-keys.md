# Busy Customers (Skewed Keys)

In most shops a few customers place most of the orders. This matters for Kafka: records with the same key go to the same partition, so a few partitions get most of the work. This page makes such data. 5 of 25 customers place 75 orders in 100.

---

## Before You Start

- Copy the YAML or Python file from [Full Files](#full-files), at the end of the page, into a folder of your own, and run the commands there.
- New to desflow? [First Simulation](../../learn/first-model/first-simulation.md) explains arrivals, tasks and records.
- [Choices, Numbers and Nulls](choices-and-numbers.md) shows the simple draws.

---

## Steps

### Describe the Arrival

An order comes every second.

=== "YAML"

    ```yaml title="docs/snippets/generate-data/skewed_keys.yaml:arrivals"
    arrivals:
      orders: {dist: constant, value: 1, spawn: order}
    ```

=== "Builder"

    ```python title="docs/snippets/generate-data/skewed_keys_builder.py:arrival"
    app.add_arrival("orders", "constant", value=1, spawn="order")
    ```

=== "Low-level"

    ```python title="docs/snippets/generate-data/skewed_keys_low_level.py:arrival"
    sampler = Sampler(seed=42)
    busy = sampler.generator("tasks.order.vars.busy")
    busy_customer = sampler.generator("tasks.order.payload.customer_id.then")
    quiet_customer = sampler.generator("tasks.order.payload.customer_id.else")
    orders_gap = DistributionConfig(dist="constant", value=1)
    # The random sequence the blueprint's draw uses
    orders_gap.stream = "arrival.orders"
    ```

    The names in `sampler.generator` and `stream` are there only to draw the same numbers as the YAML file. In a script of your own, any names will do.

### Skew the Customers

First decide whether the order comes from a busy customer, then draw the customer. `vars` holds such steps between. `busy` is true 75 times in 100. [`when`](../../generators/conditions/when.md) then draws from customers 1 to 5, or else from 6 to 25. `key_field` makes the customer the key of the record.

=== "YAML"

    ```yaml title="docs/snippets/generate-data/skewed_keys.yaml:tasks" hl_lines="4 5 10"
    tasks:
      order:
        vars:
          busy: {gen: boolean, p: 0.75}
        key_field: customer_id
        payload:
          order_id: {gen: sequence, start: 1}
          customer_id:
            gen: when
            condition: busy
            then: {gen: integer, bounds: [1, 5]}
            else: {gen: integer, bounds: [6, 25]}
    ```

=== "Builder"

    ```python title="docs/snippets/generate-data/skewed_keys_builder.py:payload"
    order_payload = Template(
        {
            "order_id": {"gen": "sequence", "start": 1},
            "customer_id": {
                "gen": "when",
                "condition": "busy",
                "then": {"gen": "integer", "bounds": [1, 5]},
                "else": {"gen": "integer", "bounds": [6, 25]},
            },
        },
        name="tasks.order",
        vars={"busy": {"gen": "boolean", "p": 0.75}},
    )

    @app.task(name="order", key_field="customer_id")
    def order(task_id):
        """Gives one order record."""
        return order_payload
    ```

=== "Low-level"

    ```python title="docs/snippets/generate-data/skewed_keys_low_level.py:payload"
    def orders_source():
        number = 0
        while True:
            yield env.timeout(sampler.sample(orders_gap))
            number += 1
            if busy.random() < 0.75:
                customer_id = int(busy_customer.integers(1, 5 + 1))
            else:
                customer_id = int(quiet_customer.integers(6, 25 + 1))
            env.publish_event(
                str(customer_id),  # the record key, as the task's key_field gives it
                {"order_id": number, "customer_id": customer_id},
                task="order",
                instance=number - 1,
            )

    env.process(orders_source())
    ```

---

## Check the Result

Print the first 6 records:

=== "YAML"

    ```bash
    desflow run skewed_keys.yaml --sample 6
    ```

=== "Builder"

    ```bash
    python skewed_keys_builder.py
    ```

    This prints all records of the run, as `[EVT]` lines with the same values.

=== "Low-level"

    ```bash
    python skewed_keys_low_level.py
    ```

    This prints all records of the run, as `[EVT]` lines with the same values.

<!-- records: gd-skewed-keys -->
```text
{"stream_type":"event","sim_ts":1.0,"timestamp":"...","key":"1","task":"order","instance":0,"value":{"order_id":1,"customer_id":1}}
{"stream_type":"event","sim_ts":2.0,"timestamp":"...","key":"3","task":"order","instance":1,"value":{"order_id":2,"customer_id":3}}
{"stream_type":"event","sim_ts":3.0,"timestamp":"...","key":"5","task":"order","instance":2,"value":{"order_id":3,"customer_id":5}}
{"stream_type":"event","sim_ts":4.0,"timestamp":"...","key":"20","task":"order","instance":3,"value":{"order_id":4,"customer_id":20}}
{"stream_type":"event","sim_ts":5.0,"timestamp":"...","key":"2","task":"order","instance":4,"value":{"order_id":5,"customer_id":2}}
{"stream_type":"event","sim_ts":6.0,"timestamp":"...","key":"1","task":"order","instance":5,"value":{"order_id":6,"customer_id":1}}
```

The `key` is the customer as text. Over 10,000 orders, customers 1 to 5 place about 75 in 100, and each of them about 15.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/generate-data/skewed_keys.yaml"
        # Skewed keys: 5 of 25 customers place 75 percent of the orders.
        #
        # An order arrives every second. A draw that is true 75 percent of the time makes the
        # order come from one of 5 busy customers out of 25, and the rest come from the other
        # 20. `key_field` makes the customer the record key, so a Kafka topic puts the busy
        # customers' records in a few partitions.
        #
        # Needs: nothing.
        # Run it with: desflow run docs/snippets/generate-data/skewed_keys.yaml

        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        egress:
          - {type: Console}

        arrivals:
          orders: {dist: constant, value: 1, spawn: order}

        tasks:
          order:
            vars:
              busy: {gen: boolean, p: 0.75}
            key_field: customer_id
            payload:
              order_id: {gen: sequence, start: 1}
              customer_id:
                gen: when
                condition: busy
                then: {gen: integer, bounds: [1, 5]}
                else: {gen: integer, bounds: [6, 25]}

        run: {until: 1000}
        ```

    === "Builder"

        ```python title="docs/snippets/generate-data/skewed_keys_builder.py"
        """Skewed keys: 5 of 25 customers place 75 percent of the orders, builder API.

        The builder version of `skewed_keys.yaml`: an order every second, 75 percent from the
        5 busy customers of 25, with the customer as the key.

        Needs: nothing.
        Run it with: python docs/snippets/generate-data/skewed_keys_builder.py
        """

        import logging
        from datetime import datetime, timezone

        from desflow import ConsoleEgress, SimulationContext
        from desflow.values import Template

        UNTIL = 1000


        def build() -> SimulationContext:
            """Builds the model."""
            app = SimulationContext(
                sim_id="Shop",
                factor=0,
                random_seed=42,
                logical_start_time=datetime(2026, 1, 1, tzinfo=timezone.utc),
            )
            app.add_egress(ConsoleEgress())
            app.add_arrival("orders", "constant", value=1, spawn="order")
            order_payload = Template(
                {
                    "order_id": {"gen": "sequence", "start": 1},
                    "customer_id": {
                        "gen": "when",
                        "condition": "busy",
                        "then": {"gen": "integer", "bounds": [1, 5]},
                        "else": {"gen": "integer", "bounds": [6, 25]},
                    },
                },
                name="tasks.order",
                vars={"busy": {"gen": "boolean", "p": 0.75}},
            )

            @app.task(name="order", key_field="customer_id")
            def order(task_id):
                """Gives one order record."""
                return order_payload


            return app


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            build().run(until=UNTIL)
        ```

    === "Low-level"

        ```python title="docs/snippets/generate-data/skewed_keys_low_level.py"
        """Skewed keys: 5 of 25 customers place 75 percent of the orders, low-level API.

        The low-level version of `skewed_keys.yaml`: plain SimPy on a
        `DynamicRealtimeEnvironment`, which publishes each record with `publish_event`. Each
        draw is made with `Sampler`, from the random sequence the blueprint's generator at that
        place uses, so the draws are the blueprint's. A draw that is true 75 percent of the time
        picks the busy customers, and the customer is the record key.

        Needs: nothing.
        Run it with: python docs/snippets/generate-data/skewed_keys_low_level.py
        """

        import logging
        from datetime import datetime, timezone

        from desflow import (
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            Sampler,
        )

        UNTIL = 1000
        START = datetime(2026, 1, 1, tzinfo=timezone.utc)
        ENVIRONMENT: dict = {"logical_start_time": START, "timezone": "UTC"}


        def build(env: DynamicRealtimeEnvironment) -> None:
            """Starts the arrival on `env`."""
            sampler = Sampler(seed=42)
            busy = sampler.generator("tasks.order.vars.busy")
            busy_customer = sampler.generator("tasks.order.payload.customer_id.then")
            quiet_customer = sampler.generator("tasks.order.payload.customer_id.else")
            orders_gap = DistributionConfig(dist="constant", value=1)
            # The random sequence the blueprint's draw uses
            orders_gap.stream = "arrival.orders"

            def orders_source():
                number = 0
                while True:
                    yield env.timeout(sampler.sample(orders_gap))
                    number += 1
                    if busy.random() < 0.75:
                        customer_id = int(busy_customer.integers(1, 5 + 1))
                    else:
                        customer_id = int(quiet_customer.integers(6, 25 + 1))
                    env.publish_event(
                        str(customer_id),  # the record key, as the task's key_field gives it
                        {"order_id": number, "customer_id": customer_id},
                        task="order",
                        instance=number - 1,
                    )

            env.process(orders_source())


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
