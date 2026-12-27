# Timestamps and Gaps

A record often needs times: when the order was placed, and by when it must be delivered. This page writes both, in two formats, and lets the orders come at slightly uneven gaps.

---

## Before You Start

- Copy the YAML or Python file from [Full Files](#full-files), at the end of the page, into a folder of your own, and run the commands there.
- New to desflow? [First Simulation](../../learn/first-model/first-simulation.md) explains arrivals, tasks and records.
- [Arrivals and Services](../../user-guide/model-parts/arrivals-and-services.md) shows other ways to describe how often something comes.

---

## Steps

### Draw the Gaps

`gap` is the time from one order to the next. Here it is drawn anew for each order, around 0.4 seconds and a few hundredths more or less.

=== "YAML"

    ```yaml title="docs/snippets/generate-data/timestamps_and_gaps.yaml:arrivals" hl_lines="3"
    arrivals:
      orders:
        gap: {gen: normal, mean: 0.4, std: 0.03}
        spawn: order
    ```

=== "Builder"

    ```python title="docs/snippets/generate-data/timestamps_and_gaps_builder.py:arrival"
    app.add_arrival(
        "orders",
        gap=generator({"gen": "normal", "mean": 0.4, "std": 0.03}),
        spawn="order",
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/generate-data/timestamps_and_gaps_low_level.py:arrival"
    sampler = Sampler(seed=42)
    gap = sampler.generator("arrivals.orders.gap")
    offset = sampler.generator("tasks.order.payload.deliver_by.offset")
    ```

### Write the Times

[`now`](../../generators/time/now.md) is the time of the record in the simulation. `offset` adds seconds. A draw between 0 and 172,800 seconds, which is 2 days, gives the delivery date. A negative offset gives a time before. [`format_time`](../../generators/time/format-time.md) writes a time in another format, here the milliseconds since 1970 that many programs use.

=== "YAML"

    ```yaml title="docs/snippets/generate-data/timestamps_and_gaps.yaml:tasks" hl_lines="4 7 8"
    tasks:
      order:
        payload:
          placed_at: {gen: now}
          deliver_by:
            gen: now
            offset: {gen: uniform, low: 0, high: 172800}
          epoch_ms: {gen: format_time, format: epoch_ms}
    ```

=== "Builder"

    ```python title="docs/snippets/generate-data/timestamps_and_gaps_builder.py:payload"
    order_payload = Template(
        {
            "placed_at": {"gen": "now"},
            "deliver_by": {
                "gen": "now",
                "offset": {"gen": "uniform", "low": 0, "high": 172800},
            },
            "epoch_ms": {"gen": "format_time", "format": "epoch_ms"},
        },
        name="tasks.order",
    )

    @app.task(name="order")
    def order(task_id):
        """Gives one order record."""
        return order_payload
    ```

=== "Low-level"

    ```python title="docs/snippets/generate-data/timestamps_and_gaps_low_level.py:payload"
    def order_time(seconds=0.0):
        """The logical time now plus `seconds`, as the environment counts it."""
        return env.start_datetime + timedelta(seconds=env.now + seconds)

    def orders_source():
        for number in itertools.count(1):
            yield env.timeout(float(gap.normal(0.4, 0.03)))
            now = order_time()
            deliver_by = order_time(float(offset.uniform(0, 172800)))
            payload = {
                "placed_at": now.isoformat(timespec="milliseconds"),
                "deliver_by": deliver_by.isoformat(timespec="milliseconds"),
                "epoch_ms": int((now - EPOCH) // timedelta(milliseconds=1)),
            }
            env.publish_event(
                f"orders-{number}", payload, task="order", instance=number - 1
            )

    env.process(orders_source())
    ```

    The Low-level file computes each time itself, from `env.start_datetime` and `env.now`.

---

## Check the Result

Print the first 3 records:

=== "YAML"

    ```bash
    desflow run timestamps_and_gaps.yaml --sample 3
    ```

=== "Builder"

    ```bash
    python timestamps_and_gaps_builder.py
    ```

    This prints all records of the run, as `[EVT]` lines with the same values.

=== "Low-level"

    ```bash
    python timestamps_and_gaps_low_level.py
    ```

    This prints all records of the run, as `[EVT]` lines with the same values.

<!-- records: gd-timestamps-and-gaps -->
```text
{"stream_type":"event","sim_ts":0.4011254569293608,"timestamp":"...","key":"orders-1","task":"order","instance":0,"value":{"placed_at":"2026-01-01T00:00:00.401+00:00","deliver_by":"2026-01-02T16:48:58.408+00:00","epoch_ms":1767225600401}}
{"stream_type":"event","sim_ts":0.8052480450909607,"timestamp":"...","key":"orders-2","task":"order","instance":1,"value":{"placed_at":"2026-01-01T00:00:00.805+00:00","deliver_by":"2026-01-01T18:49:05.992+00:00","epoch_ms":1767225600805}}
{"stream_type":"event","sim_ts":1.2311827841058256,"timestamp":"...","key":"orders-3","task":"order","instance":2,"value":{"placed_at":"2026-01-01T00:00:01.231+00:00","deliver_by":"2026-01-01T10:51:01.624+00:00","epoch_ms":1767225601231}}
```

The times are the same in every run, because `now` counts from `logical_start_time` and not from your clock.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/generate-data/timestamps_and_gaps.yaml"
        # Timestamps and gaps: generated times and random gaps between records.
        #
        # An order event arrives on average every 0.4 s, with a gap drawn from a normal
        # distribution with a standard deviation of 30 ms, so the gaps vary around 0.4 s. Each
        # order holds the time it was placed, a delivery date up to 2 days later, and the same
        # time as a number of milliseconds since 1970. An offset below 0 gives an earlier time.
        #
        # Needs: nothing.
        # Run it with: desflow run docs/snippets/generate-data/timestamps_and_gaps.yaml

        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        egress:
          - {type: Console}

        arrivals:
          orders:
            gap: {gen: normal, mean: 0.4, std: 0.03}
            spawn: order

        tasks:
          order:
            payload:
              placed_at: {gen: now}
              deliver_by:
                gen: now
                offset: {gen: uniform, low: 0, high: 172800}
              epoch_ms: {gen: format_time, format: epoch_ms}

        run: {until: 10}
        ```

    === "Builder"

        ```python title="docs/snippets/generate-data/timestamps_and_gaps_builder.py"
        """Timestamps and gaps: generated times and random gaps between records, builder API.

        The builder version of `timestamps_and_gaps.yaml`: an order on average every 0.4 s with
        a random gap, each with generated times.

        Needs: nothing.
        Run it with: python docs/snippets/generate-data/timestamps_and_gaps_builder.py
        """

        import logging
        from datetime import datetime, timezone

        from desflow import ConsoleEgress, SimulationContext
        from desflow.values import Template, generator

        UNTIL = 10


        def build() -> SimulationContext:
            """Builds the model."""
            app = SimulationContext(
                sim_id="Shop",
                factor=0,
                random_seed=42,
                logical_start_time=datetime(2026, 1, 1, tzinfo=timezone.utc),
            )
            app.add_egress(ConsoleEgress())
            app.add_arrival(
                "orders",
                gap=generator({"gen": "normal", "mean": 0.4, "std": 0.03}),
                spawn="order",
            )
            order_payload = Template(
                {
                    "placed_at": {"gen": "now"},
                    "deliver_by": {
                        "gen": "now",
                        "offset": {"gen": "uniform", "low": 0, "high": 172800},
                    },
                    "epoch_ms": {"gen": "format_time", "format": "epoch_ms"},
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

        ```python title="docs/snippets/generate-data/timestamps_and_gaps_low_level.py"
        """Timestamps and gaps: generated times and random gaps between records, low-level API.

        The low-level version of `timestamps_and_gaps.yaml`: plain SimPy on a
        `DynamicRealtimeEnvironment`, which publishes each record with `publish_event`. The gap
        and the delivery date are drawn with `Sampler`, from the random sequence the blueprint's
        generator at that place uses, so the draws are the blueprint's. The times come from the
        environment: the start time plus the simulation time, written as the blueprint's `now`
        and `format_time` write them.

        Needs: nothing.
        Run it with: python docs/snippets/generate-data/timestamps_and_gaps_low_level.py
        """

        import itertools
        import logging
        from datetime import datetime, timedelta, timezone

        from desflow import ConsoleEgress, DynamicRealtimeEnvironment, Sampler

        UNTIL = 10
        START = datetime(2026, 1, 1, tzinfo=timezone.utc)
        ENVIRONMENT: dict = {"logical_start_time": START, "timezone": "UTC"}
        EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


        def build(env: DynamicRealtimeEnvironment) -> None:
            """Starts the arrival on `env`."""
            sampler = Sampler(seed=42)
            gap = sampler.generator("arrivals.orders.gap")
            offset = sampler.generator("tasks.order.payload.deliver_by.offset")

            def order_time(seconds=0.0):
                """The logical time now plus `seconds`, as the environment counts it."""
                return env.start_datetime + timedelta(seconds=env.now + seconds)

            def orders_source():
                for number in itertools.count(1):
                    yield env.timeout(float(gap.normal(0.4, 0.03)))
                    now = order_time()
                    deliver_by = order_time(float(offset.uniform(0, 172800)))
                    payload = {
                        "placed_at": now.isoformat(timespec="milliseconds"),
                        "deliver_by": deliver_by.isoformat(timespec="milliseconds"),
                        "epoch_ms": int((now - EPOCH) // timedelta(milliseconds=1)),
                    }
                    env.publish_event(
                        f"orders-{number}", payload, task="order", instance=number - 1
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
