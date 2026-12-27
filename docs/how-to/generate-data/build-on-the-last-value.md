# Build on the Last Value

A price does not jump from 5 to 90. It moves a little from its last value. This page makes five products with such prices, and a stock level that never goes below 0.

---

## Before You Start

- Copy the YAML or Python file from [Full Files](#full-files), at the end of the page, into a folder of your own, and run the commands there.
- New to desflow? [First Simulation](../../learn/first-model/first-simulation.md) explains arrivals, tasks and records.
- [Choices, Numbers and Nulls](choices-and-numbers.md) shows how to draw a value that does not depend on the last one.

---

## Steps

### Start Five Products

`count: 5` starts five products, and each is priced every second. Each product remembers its own last record.

=== "YAML"

    ```yaml title="docs/snippets/generate-data/build_on_the_last_value.yaml:arrivals" hl_lines="6"
    arrivals:
      prices:
        dist: constant
        value: 1
        spawn: price
        count: 5
        key: {gen: sequence, format: "product-{}"}
    ```

=== "Builder"

    ```python title="docs/snippets/generate-data/build_on_the_last_value_builder.py:arrival"
    # A blueprint's `count: 5` is five arrivals here, each with the key of its product
    for number in range(5):
        app.add_arrival(
            f"prices{number}",
            "constant",
            value=1,
            spawn="price",
            key=lambda n, number=number: f"product-{number}",
        )
    ```

    A Builder arrival has no `count`, so the file adds one arrival for each product.

=== "Low-level"

    ```python title="docs/snippets/generate-data/build_on_the_last_value_low_level.py:arrival"
    sampler = Sampler(seed=42)
    # The places of the two draws in the blueprint name their random sequences
    step = sampler.generator("tasks.price.payload.price.args.1")
    drift = sampler.generator("tasks.price.payload.stock.args.1.args.1.args.1")
    last: dict = {}  # product key -> its last price and stock, 20 and 250 at first
    counts = {"price": 0}
    ```

    The names in `sampler.generator` and `stream` are there only to draw the same numbers as the YAML file. In a script of your own, any names will do.

### Read the Last Value

[`previous`](../../generators/related-records/previous.md) reads the last price of the same product, and `default: 20` is used the first time. [`add`](../../generators/calculations/add.md) adds a random step between -1 and 1. The stock works the same way, and [`min`](../../generators/calculations/min.md) and [`max`](../../generators/calculations/max.md) keep it between 0 and 500.

=== "YAML"

    ```yaml title="docs/snippets/generate-data/build_on_the_last_value.yaml:tasks" hl_lines="8 15 12"
    tasks:
      price:
        payload:
          product: {gen: entity}
          price:
            gen: add
            args:
              - {gen: previous, path: price, default: 20}
              - {gen: uniform, low: -1, high: 1}
            decimals: 2
          stock:
            gen: max
            args:
              - 0
              - gen: min
                args:
                  - 500
                  - gen: add
                    args:
                      - {gen: previous, path: stock, default: 250}
                      - {gen: normal, mean: 0, std: 40}
            decimals: 0
    ```

=== "Builder"

    ```python title="docs/snippets/generate-data/build_on_the_last_value_builder.py:payload"
    price_payload = Template(
        {
            "product": {"gen": "entity"},
            "price": {
                "gen": "add",
                "args": [
                    {"gen": "previous", "path": "price", "default": 20},
                    {"gen": "uniform", "low": -1, "high": 1},
                ],
                "decimals": 2,
            },
            "stock": {
                "gen": "max",
                "args": [
                    0,
                    {
                        "gen": "min",
                        "args": [
                            500,
                            {
                                "gen": "add",
                                "args": [
                                    {
                                        "gen": "previous",
                                        "path": "stock",
                                        "default": 250,
                                    },
                                    {"gen": "normal", "mean": 0, "std": 40},
                                ],
                            },
                        ],
                    },
                ],
                "decimals": 0,
            },
        },
        name="tasks.price",
    )

    @app.task(name="price")
    def price(task_id):
        """Gives one price record."""
        return price_payload
    ```

=== "Low-level"

    ```python title="docs/snippets/generate-data/build_on_the_last_value_low_level.py:payload"
    def product(number):
        key = f"product-{number}"
        while True:
            yield env.timeout(1)
            price, stock = last.get(key, (20, 250))
            price = round(price + step.uniform(-1, 1), 2)
            stock = int(round(max(0, min(500, stock + float(drift.normal(0, 40))))))
            last[key] = (price, stock)
            env.publish_event(
                key,
                {"product": key, "price": price, "stock": stock},
                task="price",
                instance=counts["price"],
            )
            counts["price"] += 1

    for number in range(5):
        env.process(product(number))
    ```

    A Low-level script keeps the last values itself, in the dictionary `last`.

---

## Check the Result

Print the first 6 records:

=== "YAML"

    ```bash
    desflow run build_on_the_last_value.yaml --sample 6
    ```

=== "Builder"

    ```bash
    python build_on_the_last_value_builder.py
    ```

    This prints all records of the run, as `[EVT]` lines with the same values.

=== "Low-level"

    ```bash
    python build_on_the_last_value_low_level.py
    ```

    This prints all records of the run, as `[EVT]` lines with the same values.

<!-- records: gd-build-on-the-last-value -->
```text
{"stream_type":"event","sim_ts":1.0,"timestamp":"...","key":"product-0","task":"price","instance":0,"value":{"product":"product-0","price":20.07,"stock":260}}
{"stream_type":"event","sim_ts":1.0,"timestamp":"...","key":"product-1","task":"price","instance":1,"value":{"product":"product-1","price":19.78,"stock":218}}
{"stream_type":"event","sim_ts":1.0,"timestamp":"...","key":"product-2","task":"price","instance":2,"value":{"product":"product-2","price":20.29,"stock":323}}
{"stream_type":"event","sim_ts":1.0,"timestamp":"...","key":"product-3","task":"price","instance":3,"value":{"product":"product-3","price":20.99,"stock":219}}
{"stream_type":"event","sim_ts":1.0,"timestamp":"...","key":"product-4","task":"price","instance":4,"value":{"product":"product-4","price":19.28,"stock":271}}
{"stream_type":"event","sim_ts":2.0,"timestamp":"...","key":"product-0","task":"price","instance":5,"value":{"product":"product-0","price":20.15,"stock":243}}
```

The first five are the five products, each near 20. The sixth is `product-0` again, less than 1 away from its first price.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/generate-data/build_on_the_last_value.yaml"
        # Build on the last value: prices that drift from the previous price.
        #
        # Five products are priced once a second. Each price is the product's last price plus a
        # draw between -1 and 1, starting from 20. Each stock level adds a normal step to the
        # last one and stays between 0 and 500 units. `previous` reads the last value of the
        # same field of the same product, because with `count` each product keeps its own last
        # payload.
        #
        # Needs: nothing.
        # Run it with: desflow run docs/snippets/generate-data/build_on_the_last_value.yaml

        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        egress:
          - {type: Console}

        arrivals:
          prices:
            dist: constant
            value: 1
            spawn: price
            count: 5
            key: {gen: sequence, format: "product-{}"}

        tasks:
          price:
            payload:
              product: {gen: entity}
              price:
                gen: add
                args:
                  - {gen: previous, path: price, default: 20}
                  - {gen: uniform, low: -1, high: 1}
                decimals: 2
              stock:
                gen: max
                args:
                  - 0
                  - gen: min
                    args:
                      - 500
                      - gen: add
                        args:
                          - {gen: previous, path: stock, default: 250}
                          - {gen: normal, mean: 0, std: 40}
                decimals: 0

        run: {until: 30}
        ```

    === "Builder"

        ```python title="docs/snippets/generate-data/build_on_the_last_value_builder.py"
        """Build on the last value: prices that drift from the previous price, builder API.

        The builder version of `build_on_the_last_value.yaml`: five products, each with the key
        of its product, are priced once a second for 30 seconds. `previous` reads the last value
        of the field that the same product published.

        Needs: nothing.
        Run it with: python docs/snippets/generate-data/build_on_the_last_value_builder.py
        """

        import logging
        from datetime import datetime, timezone

        from desflow import ConsoleEgress, SimulationContext
        from desflow.values import Template

        UNTIL = 30


        def build() -> SimulationContext:
            """Builds the products."""
            app = SimulationContext(
                sim_id="Shop",
                factor=0,
                random_seed=42,
                logical_start_time=datetime(2026, 1, 1, tzinfo=timezone.utc),
            )
            app.add_egress(ConsoleEgress())
            # A blueprint's `count: 5` is five arrivals here, each with the key of its product
            for number in range(5):
                app.add_arrival(
                    f"prices{number}",
                    "constant",
                    value=1,
                    spawn="price",
                    key=lambda n, number=number: f"product-{number}",
                )
            price_payload = Template(
                {
                    "product": {"gen": "entity"},
                    "price": {
                        "gen": "add",
                        "args": [
                            {"gen": "previous", "path": "price", "default": 20},
                            {"gen": "uniform", "low": -1, "high": 1},
                        ],
                        "decimals": 2,
                    },
                    "stock": {
                        "gen": "max",
                        "args": [
                            0,
                            {
                                "gen": "min",
                                "args": [
                                    500,
                                    {
                                        "gen": "add",
                                        "args": [
                                            {
                                                "gen": "previous",
                                                "path": "stock",
                                                "default": 250,
                                            },
                                            {"gen": "normal", "mean": 0, "std": 40},
                                        ],
                                    },
                                ],
                            },
                        ],
                        "decimals": 0,
                    },
                },
                name="tasks.price",
            )

            @app.task(name="price")
            def price(task_id):
                """Gives one price record."""
                return price_payload


            return app


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            build().run(until=UNTIL)
        ```

    === "Low-level"

        ```python title="docs/snippets/generate-data/build_on_the_last_value_low_level.py"
        """Build on the last value: prices that drift from the previous price, low-level API.

        The low-level version of `build_on_the_last_value.yaml`: plain SimPy on a
        `DynamicRealtimeEnvironment`, which publishes each record with `publish_event`. A
        low-level model keeps each product's last price and stock itself, and draws each step
        from the random sequence the blueprint's generator uses, with `Sampler`.

        Needs: nothing.
        Run it with: python docs/snippets/generate-data/build_on_the_last_value_low_level.py
        """

        import logging
        from datetime import datetime, timezone

        from desflow import ConsoleEgress, DynamicRealtimeEnvironment, Sampler

        UNTIL = 30
        START = datetime(2026, 1, 1, tzinfo=timezone.utc)
        ENVIRONMENT: dict = {"logical_start_time": START, "timezone": "UTC"}


        def build(env: DynamicRealtimeEnvironment) -> None:
            """Starts the five products on `env`."""
            sampler = Sampler(seed=42)
            # The places of the two draws in the blueprint name their random sequences
            step = sampler.generator("tasks.price.payload.price.args.1")
            drift = sampler.generator("tasks.price.payload.stock.args.1.args.1.args.1")
            last: dict = {}  # product key -> its last price and stock, 20 and 250 at first
            counts = {"price": 0}

            def product(number):
                key = f"product-{number}"
                while True:
                    yield env.timeout(1)
                    price, stock = last.get(key, (20, 250))
                    price = round(price + step.uniform(-1, 1), 2)
                    stock = int(round(max(0, min(500, stock + float(drift.normal(0, 40))))))
                    last[key] = (price, stock)
                    env.publish_event(
                        key,
                        {"product": key, "price": price, "stock": stock},
                        task="price",
                        instance=counts["price"],
                    )
                    counts["price"] += 1

            for number in range(5):
                env.process(product(number))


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
