# Choices, Numbers and Nulls

This page draws the values of a field from set choices and ranges: a payment that is by card 60 times in 100, and an order with a price, a number of items, a delivery time, a channel and a gift flag.

---

## Before You Start

- Copy the YAML or Python file from [Full Files](#full-files), at the end of the page, into a folder of your own, and run the commands there.
- [First Simulation](../../learn/first-model/first-simulation.md) explains arrivals, tasks and records.
- [Generators](../../generators/index.md) lists all kinds of values that you can draw.

---

## Steps

### Describe the Arrivals

A payment comes every second, and an order about once a second, at random. `spawn` names the task that writes the record.

=== "YAML"

    ```yaml title="docs/snippets/generate-data/choices_and_numbers.yaml:arrivals" hl_lines="2 3"
    arrivals:
      payments: {dist: constant, value: 1, spawn: payment}
      orders: {dist: exponential, rate: 1, spawn: order}
    ```

=== "Builder"

    ```python title="docs/snippets/generate-data/choices_and_numbers_builder.py:arrival"
    app.add_arrival("payments", "constant", value=1, spawn="payment")
    app.add_arrival("orders", "exponential", rate=1, spawn="order")
    ```

=== "Low-level"

    ```python title="docs/snippets/generate-data/choices_and_numbers_low_level.py:arrival"
    sampler = Sampler(seed=42)
    method = sampler.generator("tasks.payment.payload.method")
    price = sampler.generator("tasks.order.payload.price")
    items = sampler.generator("tasks.order.payload.items")
    delivery = sampler.generator("tasks.order.payload.delivery_minutes")
    channel = sampler.generator("tasks.order.payload.channel")
    gift = sampler.generator("tasks.order.payload.gift")
    payments_gap = DistributionConfig(dist="constant", value=1)
    # The random sequence the blueprint's draw uses
    payments_gap.stream = "arrival.payments"
    orders_gap = DistributionConfig(dist="exponential", rate=1)
    orders_gap.stream = "arrival.orders"
    sent = {"payment": 0, "order": 0}
    ```

    The names in `sampler.generator` and `stream` are there only to draw the same numbers as the YAML file. In a script of your own, any names will do.

### Choose and Draw

`gen` sets how a field is drawn:

- [`weighted`](../../generators/choices/weighted.md) chooses by weight. With 60 and 40, card comes 60 times in 100.
- [`uniform`](../../generators/random-numbers/uniform.md) draws any price between 1 and 250 with equal chance. `decimals: 2` rounds to cents.
- [`integer`](../../generators/random-numbers/integer.md) draws a whole number from 1 to 5.
- [`normal`](../../generators/random-numbers/normal.md) draws around a middle value: most deliveries take 105 to 135 minutes, and few take much longer.
- [`one_of`](../../generators/choices/one-of.md) chooses from a list, each with equal chance.
- [`boolean`](../../generators/random-numbers/boolean.md) is true or false. With `p: 0.1` it is true for 1 order in 10.

=== "YAML"

    ```yaml title="docs/snippets/generate-data/choices_and_numbers.yaml:tasks" hl_lines="5 9 10 11 12 13"
    tasks:
      payment:
        payload:
          method:
            gen: weighted
            options: {card: 60, wallet: 40}
      order:
        payload:
          price: {gen: uniform, low: 1, high: 250, decimals: 2}
          items: {gen: integer, bounds: [1, 5]}
          delivery_minutes: {gen: normal, mean: 120, std: 15, decimals: 1}
          channel: {gen: one_of, choices: [web, app, phone]}
          gift: {gen: boolean, p: 0.1}
    ```

=== "Builder"

    ```python title="docs/snippets/generate-data/choices_and_numbers_builder.py:payload"
    payment_payload = Template(
        {"method": {"gen": "weighted", "options": {"card": 60, "wallet": 40}}},
        name="tasks.payment",
    )

    @app.task(name="payment")
    def payment(task_id):
        """Gives one payment record."""
        return payment_payload

    order_payload = Template(
        {
            "price": {"gen": "uniform", "low": 1, "high": 250, "decimals": 2},
            "items": {"gen": "integer", "bounds": [1, 5]},
            "delivery_minutes": {
                "gen": "normal",
                "mean": 120,
                "std": 15,
                "decimals": 1,
            },
            "channel": {"gen": "one_of", "choices": ["web", "app", "phone"]},
            "gift": {"gen": "boolean", "p": 0.1},
        },
        name="tasks.order",
    )

    @app.task(name="order")
    def order(task_id):
        """Gives one order record."""
        return order_payload
    ```

=== "Low-level"

    ```python title="docs/snippets/generate-data/choices_and_numbers_low_level.py:payload"
    def publish(task, payload):
        """Publishes a finished payload."""
        env.publish_event(
            f"{task}s-{sent[task] + 1}", payload, task=task, instance=sent[task]
        )
        sent[task] += 1

    def payments_source():
        while True:
            yield env.timeout(sampler.sample(payments_gap))
            # Weights 60 and 40: card takes the draws below 60 of 100
            card = method.random() * (60 + 40) < 60
            publish("payment", {"method": "card" if card else "wallet"})

    def orders_source():
        while True:
            yield env.timeout(sampler.sample(orders_gap))
            publish(
                "order",
                {
                    "price": round(float(price.uniform(1, 250)), 2),
                    "items": int(items.integers(1, 5 + 1)),
                    "delivery_minutes": round(float(delivery.normal(120, 15)), 1),
                    "channel": CHANNELS[int(channel.integers(len(CHANNELS)))],
                    "gift": bool(gift.random() < 0.1),
                },
            )

    env.process(payments_source())
    env.process(orders_source())
    ```

    The weighted choice is written out: a random point between 0 and 100 means card when it is below 60.

### Follow the Time of Day, or Set Limits

- [`wave`](../../generators/time/wave.md) goes up and down with the time. This demand is 120 orders an hour after 6 hours, and 80 after 18.
- [`sample`](../../generators/random-numbers/sample.md) draws from any [distribution](../../reference/distributions.md). `clip` keeps the value between two limits.

=== "YAML"

    ```yaml title="docs/snippets/yaml/named_generators.yaml:tasks"
    tasks:
      read_shop:
        payload:
          # Orders an hour: 100 on average, most after 6 hours and fewest after 18
          demand: {gen: wave, base: 100, amplitude: 20, period: 1 day, decimals: 1}
          # The distance of a delivery, never below 1 km or above 30 km
          distance_km:
            gen: sample
            dist: lognormal
            mean: 2.5
            std: 0.9
            clip: [1, 30]
            decimals: 1
    ```

=== "Builder"

    ```python title="docs/snippets/full/choices-and-numbers/named_generators.py:tasks"
    reading = Template(
        {
            # Orders an hour: 100 on average, most after 6 hours and fewest after 18
            "demand": {
                "gen": "wave",
                "base": 100,
                "amplitude": 20,
                "period": "1 day",
                "decimals": 1,
            },
            # The distance of a delivery, never below 1 km or above 30 km
            "distance_km": {
                "gen": "sample",
                "dist": "lognormal",
                "mean": 2.5,
                "std": 0.9,
                "clip": [1, 30],
                "decimals": 1,
            },
        },
        name="tasks.read_shop",
    )


    @app.task()
    def read_shop(task_id):
        return reading
    ```

=== "Low-level"

    ```python title="docs/snippets/full/choices-and-numbers/named_generators_low_level.py:tasks"
    distance = DistributionConfig("lognormal", mean=2.5, std=0.9)
    distance.stream = "tasks.read_shop.payload.distance_km"


    def readings(env, sampler):
        for number in range(4):
            yield env.timeout(6 * HOUR)
            demand = 100 + 20 * math.sin(2 * math.pi * env.now / DAY)
            km = min(max(sampler.sample(distance), 1), 30)
            value = {"demand": round(demand, 1), "distance_km": round(km, 1)}
            env.publish_event(f"readings-{number + 1}", value, task="read_shop")
    ```

<!-- records: named-generators -->
```text
[EVT] {'sim_ts': 21600.0, 'timestamp': '...', 'key': 'readings-1', 'task': 'read_shop', 'instance': 0, 'value': {'demand': 120.0, 'distance_km': 1.6}}
[EVT] {'sim_ts': 43200.0, 'timestamp': '...', 'key': 'readings-2', 'task': 'read_shop', 'instance': 1, 'value': {'demand': 100.0, 'distance_km': 3.6}}
[EVT] {'sim_ts': 64800.0, 'timestamp': '...', 'key': 'readings-3', 'task': 'read_shop', 'instance': 2, 'value': {'demand': 80.0, 'distance_km': 2.5}}
[EVT] {'sim_ts': 86400.0, 'timestamp': '...', 'key': 'readings-4', 'task': 'read_shop', 'instance': 3, 'value': {'demand': 100.0, 'distance_km': 1.6}}
```

### Leave Some Values Out

Two keys leave values out, and work on every kind of generator:

- `null_rate: 0.05` makes the value `null` in 5 of 100 records: `price: {gen: uniform, low: 1, high: 250, null_rate: 0.05}`.
- `omit_rate: 0.05` leaves the whole field out of 5 of 100 records.

The Builder takes the same keys in the same mapping. [Keys Every Kind Accepts](../../generators/index.md#keys-every-kind-accepts) also has `unique` and `omit_when`.

---

## Check the Result

Print the first 5 records:

=== "YAML"

    ```bash
    desflow run choices_and_numbers.yaml --sample 5
    ```

=== "Builder"

    ```bash
    python choices_and_numbers_builder.py
    ```

    This prints all records of the run, as `[EVT]` lines with the same values.

=== "Low-level"

    ```bash
    python choices_and_numbers_low_level.py
    ```

    This prints all records of the run, as `[EVT]` lines with the same values.

<!-- records: gd-choices-and-numbers -->
```text
{"stream_type":"event","sim_ts":0.3141556656469718,"timestamp":"...","key":"orders-1","task":"order","instance":0,"value":{"price":202.18,"items":3,"delivery_minutes":128.6,"channel":"phone","gift":false}}
{"stream_type":"event","sim_ts":1.0,"timestamp":"...","key":"payments-1","task":"payment","instance":0,"value":{"method":"wallet"}}
{"stream_type":"event","sim_ts":2.0,"timestamp":"...","key":"payments-2","task":"payment","instance":1,"value":{"method":"card"}}
{"stream_type":"event","sim_ts":2.4671694506095694,"timestamp":"...","key":"orders-2","task":"order","instance":1,"value":{"price":60.56,"items":2,"delivery_minutes":100.7,"channel":"web","gift":false}}
{"stream_type":"event","sim_ts":2.5122243094067938,"timestamp":"...","key":"orders-3","task":"order","instance":2,"value":{"price":127.42,"items":4,"delivery_minutes":93.2,"channel":"phone","gift":false}}
```

Five records are too few to check the shares. Over 10,000 simulated seconds, about 60 payments in 100 are by card, the delivery times average 120 minutes, and about 1 order in 10 is a gift.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/generate-data/choices_and_numbers.yaml"
        # Choices and numbers: weighted choices and drawn numbers.
        #
        # A payment arrives every second. 60 percent are paid by card and the rest by wallet. An
        # order arrives about once a second. An order has a price between 1 and 250, a
        # whole number of items from 1 to 5, a delivery time that is normal around 120 minutes,
        # a channel chosen with equal chance, and a `gift` flag that is true for 1 in 10.
        #
        # Needs: nothing.
        # Run it with: desflow run docs/snippets/generate-data/choices_and_numbers.yaml

        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        egress:
          - {type: Console}

        arrivals:
          payments: {dist: constant, value: 1, spawn: payment}
          orders: {dist: exponential, rate: 1, spawn: order}

        tasks:
          payment:
            payload:
              method:
                gen: weighted
                options: {card: 60, wallet: 40}
          order:
            payload:
              price: {gen: uniform, low: 1, high: 250, decimals: 2}
              items: {gen: integer, bounds: [1, 5]}
              delivery_minutes: {gen: normal, mean: 120, std: 15, decimals: 1}
              channel: {gen: one_of, choices: [web, app, phone]}
              gift: {gen: boolean, p: 0.1}

        run: {until: 30}
        ```

    === "Builder"

        ```python title="docs/snippets/generate-data/choices_and_numbers_builder.py"
        """Choices and numbers: weighted choices and drawn numbers, builder API.

        The builder version of `choices_and_numbers.yaml`: a payment every second, 60 percent by
        card, and orders with drawn numbers.

        Needs: nothing.
        Run it with: python docs/snippets/generate-data/choices_and_numbers_builder.py
        """

        import logging
        from datetime import datetime, timezone

        from desflow import ConsoleEgress, SimulationContext
        from desflow.values import Template

        UNTIL = 30


        def build() -> SimulationContext:
            """Builds the model."""
            app = SimulationContext(
                sim_id="Shop",
                factor=0,
                random_seed=42,
                logical_start_time=datetime(2026, 1, 1, tzinfo=timezone.utc),
            )
            app.add_egress(ConsoleEgress())
            app.add_arrival("payments", "constant", value=1, spawn="payment")
            app.add_arrival("orders", "exponential", rate=1, spawn="order")
            payment_payload = Template(
                {"method": {"gen": "weighted", "options": {"card": 60, "wallet": 40}}},
                name="tasks.payment",
            )

            @app.task(name="payment")
            def payment(task_id):
                """Gives one payment record."""
                return payment_payload

            order_payload = Template(
                {
                    "price": {"gen": "uniform", "low": 1, "high": 250, "decimals": 2},
                    "items": {"gen": "integer", "bounds": [1, 5]},
                    "delivery_minutes": {
                        "gen": "normal",
                        "mean": 120,
                        "std": 15,
                        "decimals": 1,
                    },
                    "channel": {"gen": "one_of", "choices": ["web", "app", "phone"]},
                    "gift": {"gen": "boolean", "p": 0.1},
                },
                name="tasks.order",
            )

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

        ```python title="docs/snippets/generate-data/choices_and_numbers_low_level.py"
        """Choices and numbers: weighted choices and drawn numbers, low-level API.

        The low-level version of `choices_and_numbers.yaml`: plain SimPy on a
        `DynamicRealtimeEnvironment`, which publishes each record with `publish_event`. Each
        draw is made with `Sampler`, from the random sequence the blueprint's generator at that
        place uses, so the draws are the blueprint's. The weighted choice is written out as
        its generator makes it: a point drawn in the total weight of 100 is card when it is
        below 60.

        Needs: nothing.
        Run it with: python docs/snippets/generate-data/choices_and_numbers_low_level.py
        """

        import logging
        from datetime import datetime, timezone

        from desflow import (
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            Sampler,
        )

        UNTIL = 30
        START = datetime(2026, 1, 1, tzinfo=timezone.utc)
        ENVIRONMENT: dict = {"logical_start_time": START, "timezone": "UTC"}
        CHANNELS = ["web", "app", "phone"]


        def build(env: DynamicRealtimeEnvironment) -> None:
            """Starts the arrivals on `env`."""
            sampler = Sampler(seed=42)
            method = sampler.generator("tasks.payment.payload.method")
            price = sampler.generator("tasks.order.payload.price")
            items = sampler.generator("tasks.order.payload.items")
            delivery = sampler.generator("tasks.order.payload.delivery_minutes")
            channel = sampler.generator("tasks.order.payload.channel")
            gift = sampler.generator("tasks.order.payload.gift")
            payments_gap = DistributionConfig(dist="constant", value=1)
            # The random sequence the blueprint's draw uses
            payments_gap.stream = "arrival.payments"
            orders_gap = DistributionConfig(dist="exponential", rate=1)
            orders_gap.stream = "arrival.orders"
            sent = {"payment": 0, "order": 0}

            def publish(task, payload):
                """Publishes a finished payload."""
                env.publish_event(
                    f"{task}s-{sent[task] + 1}", payload, task=task, instance=sent[task]
                )
                sent[task] += 1

            def payments_source():
                while True:
                    yield env.timeout(sampler.sample(payments_gap))
                    # Weights 60 and 40: card takes the draws below 60 of 100
                    card = method.random() * (60 + 40) < 60
                    publish("payment", {"method": "card" if card else "wallet"})

            def orders_source():
                while True:
                    yield env.timeout(sampler.sample(orders_gap))
                    publish(
                        "order",
                        {
                            "price": round(float(price.uniform(1, 250)), 2),
                            "items": int(items.integers(1, 5 + 1)),
                            "delivery_minutes": round(float(delivery.normal(120, 15)), 1),
                            "channel": CHANNELS[int(channel.integers(len(CHANNELS)))],
                            "gift": bool(gift.random() < 0.1),
                        },
                    )

            env.process(payments_source())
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

??? example "Follow the Time of Day, or Set Limits"

    === "YAML"

        ```yaml title="docs/snippets/yaml/named_generators.yaml"
        # Choices, Numbers and Nulls: a demand that follows the time of day, and a distance
        # with limits.
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        arrivals:
          readings: {gap: 6 hours, max_events: 4, spawn: read_shop}

        tasks:
          read_shop:
            payload:
              # Orders an hour: 100 on average, most after 6 hours and fewest after 18
              demand: {gen: wave, base: 100, amplitude: 20, period: 1 day, decimals: 1}
              # The distance of a delivery, never below 1 km or above 30 km
              distance_km:
                gen: sample
                dist: lognormal
                mean: 2.5
                std: 0.9
                clip: [1, 30]
                decimals: 1

        egress:
          - {type: Console}
        ```

    === "Builder"

        ```python title="docs/snippets/full/choices-and-numbers/named_generators.py"
        """A demand that follows the time of day, and a distance with limits.

        The builder form of named_generators.yaml. Run it with: python named_generators.py
        """

        from desflow import ConsoleEgress, SimulationContext
        from desflow.values import Template

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_arrival("readings", gap="6 hours", max_events=4, spawn="read_shop")

        reading = Template(
            {
                # Orders an hour: 100 on average, most after 6 hours and fewest after 18
                "demand": {
                    "gen": "wave",
                    "base": 100,
                    "amplitude": 20,
                    "period": "1 day",
                    "decimals": 1,
                },
                # The distance of a delivery, never below 1 km or above 30 km
                "distance_km": {
                    "gen": "sample",
                    "dist": "lognormal",
                    "mean": 2.5,
                    "std": 0.9,
                    "clip": [1, 30],
                    "decimals": 1,
                },
            },
            name="tasks.read_shop",
        )


        @app.task()
        def read_shop(task_id):
            return reading


        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run()
        ```

    === "Low-level"

        ```python title="docs/snippets/full/choices-and-numbers/named_generators_low_level.py"
        """A demand that follows the time of day, and a distance with limits.

        The low-level form of named_generators.yaml. Run it with:
        python named_generators_low_level.py
        """

        import math

        from desflow import (
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            Sampler,
        )

        HOUR = 3600
        DAY = 24 * HOUR

        distance = DistributionConfig("lognormal", mean=2.5, std=0.9)
        distance.stream = "tasks.read_shop.payload.distance_km"


        def readings(env, sampler):
            for number in range(4):
                yield env.timeout(6 * HOUR)
                demand = 100 + 20 * math.sin(2 * math.pi * env.now / DAY)
                km = min(max(sampler.sample(distance), 1), 30)
                value = {"demand": round(demand, 1), "distance_km": round(km, 1)}
                env.publish_event(f"readings-{number + 1}", value, task="read_shop")


        if __name__ == "__main__":
            env = DynamicRealtimeEnvironment(factor=0)
            env.setup_egress([ConsoleEgress(format="json")])
            env.process(readings(env, Sampler(seed=42)))
            env.run()
            env.teardown()
        ```
