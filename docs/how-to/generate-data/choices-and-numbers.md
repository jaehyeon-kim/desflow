# Choices, Numbers and Nulls

Not every payment is by card, and not every purchase costs the same. This page draws such values: a payment that is by card 60 times in 100, and a purchase with a price, a number of items, a delivery time, a channel and a gift flag.

---

## Before You Start

- Copy the YAML or Python file from [Full Files](#full-files), at the end of the page, into a folder of your own, and run the commands there.
- New to desflow? [First Simulation](../../learn/first-model/first-simulation.md) explains arrivals, tasks and records.
- [Generators](../../generators/index.md) lists all kinds of values that you can draw.

---

## Steps

### Describe the Arrivals

A payment comes every second, and a purchase about once a second, at random. `spawn` names the task that writes the record.

=== "YAML"

    ```yaml title="docs/snippets/generate-data/choices_and_numbers.yaml:arrivals" hl_lines="2 3"
    arrivals:
      payments: {dist: constant, value: 1, spawn: payment}
      purchases: {dist: exponential, rate: 1, spawn: purchase}
    ```

=== "Builder"

    ```python title="docs/snippets/generate-data/choices_and_numbers_builder.py:arrival"
    app.add_arrival("payments", "constant", value=1, spawn="payment")
    app.add_arrival("purchases", "exponential", rate=1, spawn="purchase")
    ```

=== "Low-level"

    ```python title="docs/snippets/generate-data/choices_and_numbers_low_level.py:arrival"
    sampler = Sampler(seed=42)
    method = sampler.generator("tasks.payment.payload.method")
    price = sampler.generator("tasks.purchase.payload.price")
    items = sampler.generator("tasks.purchase.payload.items")
    delivery = sampler.generator("tasks.purchase.payload.delivery_minutes")
    channel = sampler.generator("tasks.purchase.payload.channel")
    gift = sampler.generator("tasks.purchase.payload.gift")
    payments_gap = DistributionConfig(dist="constant", value=1)
    # The random sequence the blueprint's draw uses
    payments_gap.stream = "arrival.payments"
    purchases_gap = DistributionConfig(dist="exponential", rate=1)
    purchases_gap.stream = "arrival.purchases"
    sent = {"payment": 0, "purchase": 0}
    ```

    The names in `sampler.generator` and `stream` are there only to draw the same numbers as the YAML file. In a script of your own, any names will do.

### Choose and Draw

`gen` says how to draw a field:

- [`weighted`](../../generators/choices/weighted.md) chooses by weight. With 60 and 40, card comes 60 times in 100.
- [`uniform`](../../generators/random-numbers/uniform.md) draws any price between 1 and 250 with equal chance. `decimals: 2` rounds to cents.
- [`integer`](../../generators/random-numbers/integer.md) draws a whole number from 1 to 5.
- [`normal`](../../generators/random-numbers/normal.md) draws around a middle value: most deliveries take 105 to 135 minutes, and few take much longer.
- [`one_of`](../../generators/choices/one-of.md) chooses from a list, each with equal chance.
- [`boolean`](../../generators/random-numbers/boolean.md) is true or false. With `p: 0.1` it is true for 1 purchase in 10.

=== "YAML"

    ```yaml title="docs/snippets/generate-data/choices_and_numbers.yaml:tasks" hl_lines="5 9 10 11 12 13"
    tasks:
      payment:
        payload:
          method:
            gen: weighted
            options: {card: 60, cash: 40}
      purchase:
        payload:
          price: {gen: uniform, low: 1, high: 250, decimals: 2}
          items: {gen: integer, bounds: [1, 5]}
          delivery_minutes: {gen: normal, mean: 120, std: 15, decimals: 1}
          channel: {gen: one_of, choices: [web, app, store]}
          gift: {gen: boolean, p: 0.1}
    ```

=== "Builder"

    ```python title="docs/snippets/generate-data/choices_and_numbers_builder.py:payload"
    payment_payload = Template(
        {"method": {"gen": "weighted", "options": {"card": 60, "cash": 40}}},
        name="tasks.payment",
    )

    @app.task(name="payment")
    def payment(task_id):
        """Gives one payment record."""
        return payment_payload

    purchase_payload = Template(
        {
            "price": {"gen": "uniform", "low": 1, "high": 250, "decimals": 2},
            "items": {"gen": "integer", "bounds": [1, 5]},
            "delivery_minutes": {
                "gen": "normal",
                "mean": 120,
                "std": 15,
                "decimals": 1,
            },
            "channel": {"gen": "one_of", "choices": ["web", "app", "store"]},
            "gift": {"gen": "boolean", "p": 0.1},
        },
        name="tasks.purchase",
    )

    @app.task(name="purchase")
    def purchase(task_id):
        """Gives one purchase record."""
        return purchase_payload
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
            publish("payment", {"method": "card" if card else "cash"})

    def purchases_source():
        while True:
            yield env.timeout(sampler.sample(purchases_gap))
            publish(
                "purchase",
                {
                    "price": round(float(price.uniform(1, 250)), 2),
                    "items": int(items.integers(1, 5 + 1)),
                    "delivery_minutes": round(float(delivery.normal(120, 15)), 1),
                    "channel": CHANNELS[int(channel.integers(len(CHANNELS)))],
                    "gift": bool(gift.random() < 0.1),
                },
            )

    env.process(payments_source())
    env.process(purchases_source())
    ```

    The weighted choice is written out: a random point between 0 and 100 means card when it is below 60.

### Leave Some Values Out

Real records have gaps. Two keys work on every kind of generator:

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
{"stream_type":"event","sim_ts":0.0481932736040453,"timestamp":"...","key":"purchases-1","task":"purchase","instance":0,"value":{"price":207.6,"items":3,"delivery_minutes":129.4,"channel":"app","gift":false}}
{"stream_type":"event","sim_ts":0.28749618102439023,"timestamp":"...","key":"purchases-2","task":"purchase","instance":1,"value":{"price":7.37,"items":4,"delivery_minutes":116.1,"channel":"app","gift":false}}
{"stream_type":"event","sim_ts":0.3531899394224852,"timestamp":"...","key":"purchases-3","task":"purchase","instance":2,"value":{"price":85.27,"items":5,"delivery_minutes":135.1,"channel":"web","gift":false}}
{"stream_type":"event","sim_ts":1.0,"timestamp":"...","key":"payments-1","task":"payment","instance":0,"value":{"method":"cash"}}
{"stream_type":"event","sim_ts":1.3952758689946312,"timestamp":"...","key":"purchases-4","task":"purchase","instance":3,"value":{"price":95.97,"items":4,"delivery_minutes":100.3,"channel":"web","gift":false}}
```

Five records say little about the shares. Over 10,000 simulated seconds, about 60 payments in 100 are by card, the delivery times average 120 minutes, and about 1 purchase in 10 is a gift.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/generate-data/choices_and_numbers.yaml"
        # Choices and numbers: weighted choices and drawn numbers.
        #
        # A payment arrives every second. 60 percent are paid by card and the rest in cash. A
        # purchase arrives about once a second. A purchase has a price between 1 and 250, a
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
          purchases: {dist: exponential, rate: 1, spawn: purchase}

        tasks:
          payment:
            payload:
              method:
                gen: weighted
                options: {card: 60, cash: 40}
          purchase:
            payload:
              price: {gen: uniform, low: 1, high: 250, decimals: 2}
              items: {gen: integer, bounds: [1, 5]}
              delivery_minutes: {gen: normal, mean: 120, std: 15, decimals: 1}
              channel: {gen: one_of, choices: [web, app, store]}
              gift: {gen: boolean, p: 0.1}

        run: {until: 30}
        ```

    === "Builder"

        ```python title="docs/snippets/generate-data/choices_and_numbers_builder.py"
        """Choices and numbers: weighted choices and drawn numbers, builder API.

        The builder version of `choices_and_numbers.yaml`: a payment every second, 60 percent by
        card, and purchases with drawn numbers.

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
            app.add_arrival("purchases", "exponential", rate=1, spawn="purchase")
            payment_payload = Template(
                {"method": {"gen": "weighted", "options": {"card": 60, "cash": 40}}},
                name="tasks.payment",
            )

            @app.task(name="payment")
            def payment(task_id):
                """Gives one payment record."""
                return payment_payload

            purchase_payload = Template(
                {
                    "price": {"gen": "uniform", "low": 1, "high": 250, "decimals": 2},
                    "items": {"gen": "integer", "bounds": [1, 5]},
                    "delivery_minutes": {
                        "gen": "normal",
                        "mean": 120,
                        "std": 15,
                        "decimals": 1,
                    },
                    "channel": {"gen": "one_of", "choices": ["web", "app", "store"]},
                    "gift": {"gen": "boolean", "p": 0.1},
                },
                name="tasks.purchase",
            )

            @app.task(name="purchase")
            def purchase(task_id):
                """Gives one purchase record."""
                return purchase_payload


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
        CHANNELS = ["web", "app", "store"]


        def build(env: DynamicRealtimeEnvironment) -> None:
            """Starts the arrivals on `env`."""
            sampler = Sampler(seed=42)
            method = sampler.generator("tasks.payment.payload.method")
            price = sampler.generator("tasks.purchase.payload.price")
            items = sampler.generator("tasks.purchase.payload.items")
            delivery = sampler.generator("tasks.purchase.payload.delivery_minutes")
            channel = sampler.generator("tasks.purchase.payload.channel")
            gift = sampler.generator("tasks.purchase.payload.gift")
            payments_gap = DistributionConfig(dist="constant", value=1)
            # The random sequence the blueprint's draw uses
            payments_gap.stream = "arrival.payments"
            purchases_gap = DistributionConfig(dist="exponential", rate=1)
            purchases_gap.stream = "arrival.purchases"
            sent = {"payment": 0, "purchase": 0}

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
                    publish("payment", {"method": "card" if card else "cash"})

            def purchases_source():
                while True:
                    yield env.timeout(sampler.sample(purchases_gap))
                    publish(
                        "purchase",
                        {
                            "price": round(float(price.uniform(1, 250)), 2),
                            "items": int(items.integers(1, 5 + 1)),
                            "delivery_minutes": round(float(delivery.normal(120, 15)), 1),
                            "channel": CHANNELS[int(channel.integers(len(CHANNELS)))],
                            "gift": bool(gift.random() < 0.1),
                        },
                    )

            env.process(payments_source())
            env.process(purchases_source())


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
