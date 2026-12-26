# Stop After a Count

You want exactly 12 records, not 12 minutes of them. Tell the arrival to stop after 12, and the run ends by itself.

---

## Before You Start

- Copy the YAML or Python file from [Full Files](#full-files), at the end of the page, into a folder of your own, and run the commands there.
- New to desflow? [First Simulation](../../learn/first-model/first-simulation.md) explains arrivals, tasks and records.
- [Run Length, Drain and Warm-up](../../user-guide/time-and-pacing/run-length.md) shows the other ways to end a run.

---

## Steps

### Limit the Arrival

An order comes every 2 seconds. `max_events: 12` stops after the 12th, at 24 seconds. To spread a number of orders over a period, divide: 20,000 orders in 30 days is one every 2,592,000 ÷ 20,000 = 129.6 seconds. For random gaps, write `{dist: exponential, mean: 129.6}`. The last order then comes a little before or after the 30 days.

=== "YAML"

    ```yaml title="docs/snippets/generate-data/stop_after_a_count.yaml:arrivals" hl_lines="2"
    arrivals:
      orders: {dist: constant, value: 2, spawn: order, max_events: 12}
    ```

=== "Builder"

    ```python title="docs/snippets/generate-data/stop_after_a_count_builder.py:arrival"
    app.add_arrival("orders", "constant", value=2, spawn="order", max_events=12)
    ```

=== "Low-level"

    ```python title="docs/snippets/generate-data/stop_after_a_count_low_level.py:arrival"
    sampler = Sampler(seed=42)
    orders_gap = DistributionConfig(dist="constant", value=2)
    # The random sequence the blueprint's draw uses
    orders_gap.stream = "arrival.orders"
    ```

    A Low-level script loops from 1 to 12.

### Leave Out the End Time

Give no `until`. Then the run ends when nothing is left to do. Every arrival of the model needs a `max_events` for that: one arrival without it goes on for ever, and so does the run. `sequence` numbers the orders, so you can see the count:

=== "YAML"

    ```yaml title="docs/snippets/generate-data/stop_after_a_count.yaml:tasks" hl_lines="4"
    tasks:
      order:
        payload:
          order_id: {gen: sequence, start: 1}
    ```

=== "Builder"

    ```python title="docs/snippets/generate-data/stop_after_a_count_builder.py:payload"
    order_payload = Template(
        {"order_id": {"gen": "sequence", "start": 1}}, name="tasks.order"
    )

    @app.task(name="order")
    def order(task_id):
        """Gives one order record."""
        return order_payload
    ```

=== "Low-level"

    ```python title="docs/snippets/generate-data/stop_after_a_count_low_level.py:payload"
    def orders_source():
        for number in range(1, 13):
            yield env.timeout(sampler.sample(orders_gap))
            env.publish_event(
                f"orders-{number}",
                {"order_id": number},
                task="order",
                instance=number - 1,
            )

    env.process(orders_source())
    ```

---

## Check the Result

Print the first 5 records:

=== "YAML"

    ```bash
    desflow run stop_after_a_count.yaml --sample 5
    ```

=== "Builder"

    ```bash
    python stop_after_a_count_builder.py
    ```

    This prints all records of the run, as `[EVT]` lines with the same values.

=== "Low-level"

    ```bash
    python stop_after_a_count_low_level.py
    ```

    This prints all records of the run, as `[EVT]` lines with the same values.

<!-- records: gd-stop-after-a-count -->
```text
{"stream_type":"event","sim_ts":2.0,"timestamp":"...","key":"orders-1","task":"order","instance":0,"value":{"order_id":1}}
{"stream_type":"event","sim_ts":4.0,"timestamp":"...","key":"orders-2","task":"order","instance":1,"value":{"order_id":2}}
{"stream_type":"event","sim_ts":6.0,"timestamp":"...","key":"orders-3","task":"order","instance":2,"value":{"order_id":3}}
{"stream_type":"event","sim_ts":8.0,"timestamp":"...","key":"orders-4","task":"order","instance":3,"value":{"order_id":4}}
{"stream_type":"event","sim_ts":10.0,"timestamp":"...","key":"orders-5","task":"order","instance":4,"value":{"order_id":5}}
```

The last one is order 12, at 24 seconds.

**Do you count records per hour?** The first order comes after the first gap, here at 2 seconds and not at 0. With an `until`, an order that is due at exactly that time is left out. So an order every 15 seconds gives 239 in the first hour and 240 in the next.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/generate-data/stop_after_a_count.yaml"
        # Stop after a count: an arrival that ends after exactly 12 records.
        #
        # An order arrives every 2 seconds, and `max_events` ends the arrival after 12. The run
        # has no `until`, so it ends when the last record is written.
        #
        # Needs: nothing.
        # Run it with: desflow run docs/snippets/generate-data/stop_after_a_count.yaml

        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        egress:
          - {type: Console}

        arrivals:
          orders: {dist: constant, value: 2, spawn: order, max_events: 12}

        tasks:
          order:
            payload:
              order_id: {gen: sequence, start: 1}
        ```

    === "Builder"

        ```python title="docs/snippets/generate-data/stop_after_a_count_builder.py"
        """Stop after a count: an arrival that ends after exactly 12 records, builder API.

        The builder version of `stop_after_a_count.yaml`: an order every 2 seconds, ended by
        `max_events` after 12.

        Needs: nothing.
        Run it with: python docs/snippets/generate-data/stop_after_a_count_builder.py
        """

        import logging
        from datetime import datetime, timezone

        from desflow import ConsoleEgress, SimulationContext
        from desflow.values import Template

        UNTIL = None


        def build() -> SimulationContext:
            """Builds the model."""
            app = SimulationContext(
                sim_id="Shop",
                factor=0,
                random_seed=42,
                logical_start_time=datetime(2026, 1, 1, tzinfo=timezone.utc),
            )
            app.add_egress(ConsoleEgress())
            app.add_arrival("orders", "constant", value=2, spawn="order", max_events=12)
            order_payload = Template(
                {"order_id": {"gen": "sequence", "start": 1}}, name="tasks.order"
            )

            @app.task(name="order")
            def order(task_id):
                """Gives one order record."""
                return order_payload


            return app


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            build().run()
        ```

    === "Low-level"

        ```python title="docs/snippets/generate-data/stop_after_a_count_low_level.py"
        """Stop after a count: an arrival that ends after exactly 12 records, low-level API.

        The low-level version of `stop_after_a_count.yaml`: plain SimPy on a
        `DynamicRealtimeEnvironment`, which publishes each record with `publish_event`. The
        arrival loop runs 12 times and then ends, so the run ends when the last record is
        written.

        Needs: nothing.
        Run it with: python docs/snippets/generate-data/stop_after_a_count_low_level.py
        """

        import logging
        from datetime import datetime, timezone

        from desflow import (
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            Sampler,
        )

        UNTIL = None
        START = datetime(2026, 1, 1, tzinfo=timezone.utc)
        ENVIRONMENT: dict = {"logical_start_time": START, "timezone": "UTC"}


        def build(env: DynamicRealtimeEnvironment) -> None:
            """Starts the arrival on `env`."""
            sampler = Sampler(seed=42)
            orders_gap = DistributionConfig(dist="constant", value=2)
            # The random sequence the blueprint's draw uses
            orders_gap.stream = "arrival.orders"

            def orders_source():
                for number in range(1, 13):
                    yield env.timeout(sampler.sample(orders_gap))
                    env.publish_event(
                        f"orders-{number}",
                        {"order_id": number},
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
