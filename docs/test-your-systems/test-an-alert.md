# Test an Alert

To measure whether and how soon an alert fires, desflow plants a problem at a known time and records that time as a label. Run the alert on the records, and compare the time at which it fired with the label.

---

## Before You Start

- Install the file sink: `pip install "desflow[parquet]"`.
- Have your alert ready. In this page it should fire when far more orders are packed than usual.

---

## Steps

### Plant a Rush of Orders

An order comes every 2 seconds on average. From 300 to 360 seconds, three times as many come. The `record` of each step writes a **label**, which holds the true time. The labels have a sink of their own, so the alert cannot read them:

=== "YAML"

    ```yaml title="docs/snippets/yaml/test_a_pipeline.yaml:scenario"
    scenario:
      # The rush: three times as many orders from 300 seconds, and a label says so
      - at: 300
        path: Shop.arrival.orders.rate
        value: 1.5
        record: {fault: order_surge, phase: start}
      # The end of the rush, with a label too
      - at: 360
        path: Shop.arrival.orders.rate
        value: 0.5
        record: {fault: order_surge, phase: end}
    ```

    ```yaml title="docs/snippets/yaml/test_a_pipeline.yaml:sinks"
    egress:
      # What your alert reads: the events, with no label
      - type: Jsonl
        config: {default_path: data/events.jsonl}
        when: events
      # The truth: when the rush began and ended
      - type: Jsonl
        config: {default_path: labels/labels.jsonl}
        when: labels
    ```

    The whole file is in [Full Files](#full-files). Run it:

    ```bash
    desflow run test_a_pipeline.yaml
    ```

=== "Builder"

    ```python title="docs/snippets/guides/rush_builder.py:rush"
    # The rush: three times as many orders from 300 seconds, and a label says so
    app.add_step(
        at=300,
        path="Shop.arrival.orders.rate",
        value=1.5,
        record={"fault": "order_surge", "phase": "start"},
    )
    # The end of the rush, with a label too
    app.add_step(
        at=360,
        path="Shop.arrival.orders.rate",
        value=0.5,
        record={"fault": "order_surge", "phase": "end"},
    )

    # What your alert reads: the events, with no label
    app.add_egress(JsonlStorageEgress(default_path="data/events.jsonl"), when="events")
    # The truth: when the rush began and ended
    app.add_egress(JsonlStorageEgress(default_path="labels/labels.jsonl"), when="labels")
    ```

    The whole file is in [Full Files](#full-files). Run it:

    ```bash
    python rush_builder.py
    ```

=== "Low-level"

    ```python title="docs/snippets/guides/rush_low_level.py:rush"
    STEPS = [
        # The rush: three times as many orders from 300 seconds, and a label says so
        Step(
            at=300,
            path="Shop.arrival.orders.rate",
            value=1.5,
            record={"fault": "order_surge", "phase": "start"},
        ),
        # The end of the rush, with a label too
        Step(
            at=360,
            path="Shop.arrival.orders.rate",
            value=0.5,
            record={"fault": "order_surge", "phase": "end"},
        ),
    ]


    def add_sinks(env):
        env.setup_egress(
            [
                # What your alert reads: the events, with no label
                JsonlStorageEgress(default_path="data/events.jsonl"),
                # The truth: when the rush began and ended
                JsonlStorageEgress(default_path="labels/labels.jsonl"),
            ],
            predicates=[lambda record: record["stream_type"] == "event", None],
            labels=[False, True],
        )


    def start_rush(env):
        env.process(run_scenario(env, STEPS, until=600))
    ```

    The whole file is in [Full Files](#full-files). Run it:

    ```bash
    python rush_low_level.py
    ```

### Run Your Alert

Let your alert read `data/events_*.jsonl`, and note when it fires. Each record has its time in `sim_ts`, in seconds from the start. An order writes one when it is queued, one when packing starts and one with `event_type: order_packed` when it is packed, so read only one of the three to count orders. The low-level script writes only the last one. To send the records to Kafka or another system, change the type of the first [sink](../generate-and-send-data/write-records-out/choose-a-sink.md).

---

## Check the Result

Write the times of your alerts into `score_the_alert.py` from [Full Files](#full-files), and run `python score_the_alert.py`. It reads the true times from `labels/` and compares. Each run adds files, so delete `data/` and `labels/` before you run the shop again:

```python title="docs/snippets/guides/score_the_alert.py:alerts"
# When your alert fired, in seconds from the start of the simulation
alerts = [330, 340, 350]
```

```text
rushes found: 1 of 1
false alerts: 0
recall: 1.00
precision: 1.00
seconds to the first alert: 30.0
```

This alert found the rush after 30 seconds, and it never fired without a reason. **Recall** is the share of the rushes it found, and **precision** the share of its alerts that were right. A rush that it missed is not in the seconds, so read them together with the recall. An alert still counts up to 30 seconds after the end, because the last orders of a rush are packed a little later.

### Test with Many Rushes

One rush is a small test, because an alert can find it by chance. A random incident plants many, at random times. In place of the `scenario`, this shop has a rush about every hour for a whole day:

=== "YAML"

    ```yaml title="docs/snippets/yaml/test_a_pipeline_day.yaml:incident"
    incidents:
      order_surge:
        targets: [Shop.arrival.orders]
        factor: 0.333  # a third of the time between two orders, so three times as many
        every: {dist: exponential, mean: 1 h}
        lasts: {dist: constant, value: 1 min}
        record: {fault: order_surge}
    ```

=== "Builder"

    ```python title="docs/snippets/guides/rush_day_builder.py:incident"
    app.add_incident(
        "order_surge",
        targets=["Shop.arrival.orders"],
        factor=0.333,  # a third of the time between two orders, so three times as many
        every=DistributionConfig(dist="exponential", mean="1 h"),
        lasts=DistributionConfig(dist="constant", value="1 min"),
        record={"fault": "order_surge"},
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/guides/rush_day_low_level.py:incident"
    SURGE = IncidentConfig(
        targets=["Shop.arrival.orders"],
        factor=0.333,  # a third of the time between two orders, so three times as many
        every=DistributionConfig(dist="exponential", rate=1 / 3600),
        lasts=DistributionConfig(dist="constant", value=60),
        record={"fault": "order_surge"},
    )


    def start_rushes(env, sampler):
        # Its timer alone does not keep a run going
        env.start_internal(run_incident(env, "Shop", "order_surge", SURGE, sampler))
    ```

Delete `data` and `labels`, run the day from [Full Files](#full-files), and use the same script. It has 24 rushes to find. The script takes each start with the next end. With two kinds of incident that can overlap, first sort the labels by their `fault`.

---

## Full Files

??? example "Plant a Rush of Orders"

    === "YAML"

        ```yaml title="docs/snippets/yaml/test_a_pipeline.yaml"
        # The Test an Alert page: ten minutes of a shop, with a rush of orders from 300 to 360
        # seconds. The time of the rush goes only to the labels.
        # Run it with: desflow run test_a_pipeline.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 7}

        resources:
          packers: {current_cap: 3, max_cap: 5}

        services:
          packing: {dist: constant, value: 1.5}

        arrivals:
          orders: {dist: exponential, rate: 0.5, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload: {event_type: order_packed}

        egress:
          # What your alert reads: the events, with no label
          - type: Jsonl
            config: {default_path: data/events.jsonl}
            when: events
          # The truth: when the rush began and ended
          - type: Jsonl
            config: {default_path: labels/labels.jsonl}
            when: labels

        scenario:
          # The rush: three times as many orders from 300 seconds, and a label says so
          - at: 300
            path: Shop.arrival.orders.rate
            value: 1.5
            record: {fault: order_surge, phase: start}
          # The end of the rush, with a label too
          - at: 360
            path: Shop.arrival.orders.rate
            value: 0.5
            record: {fault: order_surge, phase: end}

        run: {until: 10 min}
        ```

    === "Builder"

        ```python title="docs/snippets/guides/rush_builder.py"
        """The Test an Alert page, builder form: ten minutes of a shop, with a rush of
        orders from 300 to 360 seconds.

        Run it with: python rush_builder.py
        """

        from desflow import JsonlStorageEgress, SimulationContext

        app = (
            SimulationContext(sim_id="Shop", factor=0, random_seed=7)
            .add_resource("packers", current_cap=3, max_cap=5)
            .add_service("packing", dist="constant", value=1.5)
            .add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")
        )

        # The rush: three times as many orders from 300 seconds, and a label says so
        app.add_step(
            at=300,
            path="Shop.arrival.orders.rate",
            value=1.5,
            record={"fault": "order_surge", "phase": "start"},
        )
        # The end of the rush, with a label too
        app.add_step(
            at=360,
            path="Shop.arrival.orders.rate",
            value=0.5,
            record={"fault": "order_surge", "phase": "end"},
        )

        # What your alert reads: the events, with no label
        app.add_egress(JsonlStorageEgress(default_path="data/events.jsonl"), when="events")
        # The truth: when the rush began and ended
        app.add_egress(JsonlStorageEgress(default_path="labels/labels.jsonl"), when="labels")


        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id):
            """Packs one order."""
            return {"event_type": "order_packed"}


        if __name__ == "__main__":
            app.run(until="10 min")
        ```

    === "Low-level"

        ```python title="docs/snippets/guides/rush_low_level.py"
        """The Test an Alert page, low-level form: ten minutes of a shop, with a rush of
        orders from 300 to 360 seconds.

        Run it with: python rush_low_level.py
        """

        import itertools

        from desflow import (
            CapacityConfig,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            JsonlStorageEgress,
            Sampler,
            SimParameter,
            Step,
            run_scenario,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
            service={"packing": DistributionConfig(dist="constant", value=1.5)},
            resources={"packers": CapacityConfig(current_cap=3, max_cap=5)},
        )

        STEPS = [
            # The rush: three times as many orders from 300 seconds, and a label says so
            Step(
                at=300,
                path="Shop.arrival.orders.rate",
                value=1.5,
                record={"fault": "order_surge", "phase": "start"},
            ),
            # The end of the rush, with a label too
            Step(
                at=360,
                path="Shop.arrival.orders.rate",
                value=0.5,
                record={"fault": "order_surge", "phase": "end"},
            ),
        ]


        def add_sinks(env):
            env.setup_egress(
                [
                    # What your alert reads: the events, with no label
                    JsonlStorageEgress(default_path="data/events.jsonl"),
                    # The truth: when the rush began and ended
                    JsonlStorageEgress(default_path="labels/labels.jsonl"),
                ],
                predicates=[lambda record: record["stream_type"] == "event", None],
                labels=[False, True],
            )


        def start_rush(env):
            env.process(run_scenario(env, STEPS, until=600))


        def pack_order(env, packers, sampler, key, task_id):
            """Packs one order."""
            with packers.request() as unit:
                yield unit
                yield env.timeout(
                    sampler.sample(env.registry.get_config("Shop.service.packing"))
                )
                env.publish_event(key, {"event_type": "order_packed"}, "pack_order", task_id)


        def orders(env, packers, sampler):
            gap = env.registry.get_config("Shop.arrival.orders")
            for number in itertools.count(1):
                yield env.timeout(sampler.sample(gap))
                env.process(pack_order(env, packers, sampler, f"orders-{number}", number - 1))


        if __name__ == "__main__":
            env = DynamicRealtimeEnvironment(factor=0)
            env.registry.register_sim_parameter(PARAMS)
            sampler = Sampler(seed=7)
            add_sinks(env)
            start_rush(env)
            env.process(orders(env, DynamicResource(env, "Shop", "packers"), sampler))
            try:
                env.run(until=600)
            finally:
                env.teardown()
        ```

??? example "Check the Result"

    ```python title="docs/snippets/guides/score_the_alert.py"
    """The Test an Alert page: compares the times of your alerts with the planted rushes.

    Run it in the folder where you ran the shop: python score_the_alert.py
    """

    import json
    from pathlib import Path

    # When your alert fired, in seconds from the start of the simulation
    alerts = [330, 340, 350]
    GRACE = 30  # an alert up to 30 seconds after the end of a rush still counts

    lines = [
        line
        for file in Path("labels").glob("*.jsonl")
        for line in file.read_text("utf-8").splitlines()
    ]
    times = sorted(json.loads(line)["sim_ts"] for line in lines)
    rushes = list(zip(times[::2], times[1::2]))  # a start, then its end

    hits = [[a for a in alerts if start <= a <= end + GRACE] for start, end in rushes]
    first = [found[0] - start for found, (start, _) in zip(hits, rushes) if found]
    right = sum(any(a in found for found in hits) for a in alerts)
    print("rushes found:", len(first), "of", len(rushes))
    print("false alerts:", len(alerts) - right)
    print(f"recall: {len(first) / len(rushes):.2f}")
    print(f"precision: {right / len(alerts):.2f}" if alerts else "precision: none")
    print("seconds to the first alert:", sum(first) / len(first) if first else "none")
    ```

??? example "Test with Many Rushes"

    === "YAML"

        ```yaml title="docs/snippets/yaml/test_a_pipeline_day.yaml"
        # The Test an Alert page: a day of the shop with many rushes of orders, at random
        # times, each with a label at its start and at its end.
        # Run it with: desflow run test_a_pipeline_day.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 7}

        resources:
          packers: {current_cap: 3, max_cap: 5}

        services:
          packing: {dist: constant, value: 1.5}

        arrivals:
          orders: {dist: exponential, rate: 0.5, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload: {event_type: order_packed}

        incidents:
          order_surge:
            targets: [Shop.arrival.orders]
            factor: 0.333  # a third of the time between two orders, so three times as many
            every: {dist: exponential, mean: 1 h}
            lasts: {dist: constant, value: 1 min}
            record: {fault: order_surge}

        egress:
          - type: Jsonl
            config: {default_path: data/events.jsonl}
            when: events
          - type: Jsonl
            config: {default_path: labels/labels.jsonl}
            when: labels

        run: {until: 24 h}
        ```

    === "Builder"

        ```python title="docs/snippets/guides/rush_day_builder.py"
        """The Test an Alert page, builder form: a day of the shop with many rushes of
        orders, at random times.

        Run it with: python rush_day_builder.py
        """

        from desflow import DistributionConfig, JsonlStorageEgress, SimulationContext

        app = (
            SimulationContext(sim_id="Shop", factor=0, random_seed=7)
            .add_resource("packers", current_cap=3, max_cap=5)
            .add_service("packing", dist="constant", value=1.5)
            .add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")
        )

        app.add_incident(
            "order_surge",
            targets=["Shop.arrival.orders"],
            factor=0.333,  # a third of the time between two orders, so three times as many
            every=DistributionConfig(dist="exponential", mean="1 h"),
            lasts=DistributionConfig(dist="constant", value="1 min"),
            record={"fault": "order_surge"},
        )

        # What your alert reads: the events, with no label
        app.add_egress(JsonlStorageEgress(default_path="data/events.jsonl"), when="events")
        # The truth: when each rush began and ended
        app.add_egress(JsonlStorageEgress(default_path="labels/labels.jsonl"), when="labels")


        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id):
            """Packs one order."""
            return {"event_type": "order_packed"}


        if __name__ == "__main__":
            app.run(until="24 h")
        ```

    === "Low-level"

        ```python title="docs/snippets/guides/rush_day_low_level.py"
        """The Test an Alert page, low-level form: a day of the shop with many rushes of
        orders, at random times.

        Run it with: python rush_day_low_level.py
        """

        import itertools

        from desflow import (
            CapacityConfig,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            IncidentConfig,
            JsonlStorageEgress,
            Sampler,
            SimParameter,
            run_incident,
        )

        SURGE = IncidentConfig(
            targets=["Shop.arrival.orders"],
            factor=0.333,  # a third of the time between two orders, so three times as many
            every=DistributionConfig(dist="exponential", rate=1 / 3600),
            lasts=DistributionConfig(dist="constant", value=60),
            record={"fault": "order_surge"},
        )


        def start_rushes(env, sampler):
            # Its timer alone does not keep a run going
            env.start_internal(run_incident(env, "Shop", "order_surge", SURGE, sampler))


        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
            service={"packing": DistributionConfig(dist="constant", value=1.5)},
            resources={"packers": CapacityConfig(current_cap=3, max_cap=5)},
            incidents={"order_surge": SURGE},
        )


        def add_sinks(env):
            env.setup_egress(
                [
                    # What your alert reads: the events, with no label
                    JsonlStorageEgress(default_path="data/events.jsonl"),
                    # The truth: when each rush began and ended
                    JsonlStorageEgress(default_path="labels/labels.jsonl"),
                ],
                predicates=[lambda record: record["stream_type"] == "event", None],
                labels=[False, True],
            )


        def pack_order(env, packers, sampler, key, task_id):
            """Packs one order."""
            with packers.request() as unit:
                yield unit
                yield env.timeout(
                    sampler.sample(env.registry.get_config("Shop.service.packing"))
                )
                env.publish_event(key, {"event_type": "order_packed"}, "pack_order", task_id)


        def orders(env, packers, sampler):
            gap = env.registry.get_config("Shop.arrival.orders")
            for number in itertools.count(1):
                yield env.timeout(sampler.sample(gap))
                env.process(pack_order(env, packers, sampler, f"orders-{number}", number - 1))


        if __name__ == "__main__":
            env = DynamicRealtimeEnvironment(factor=0)
            env.registry.register_sim_parameter(PARAMS)
            sampler = Sampler(seed=7)
            add_sinks(env)
            start_rushes(env, sampler)
            env.process(orders(env, DynamicResource(env, "Shop", "packers"), sampler))
            try:
                env.run(until=86400)
            finally:
                env.teardown()
        ```
