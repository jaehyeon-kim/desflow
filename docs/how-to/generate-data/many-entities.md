# Many Entities

A shop has ten tills, and each reports its takings every minute. You do not want to write ten arrivals. This page starts them all from one, first by number and then from a list of names.

---

## Before You Start

- Copy the YAML or Python file from [Full Files](#full-files), at the end of the page, into a folder of your own, and run the commands there.
- New to desflow? [First Simulation](../../learn/first-model/first-simulation.md) explains arrivals, tasks and records.
- [Start Entities](../../user-guide/model-parts/start-entities.md) shows other ways to start and describe entities.

---

## Steps

### Start Entities with a Count

`count: 10` starts ten tills. `key` gives each a name, from `till-1` to `till-10`.

=== "YAML"

    ```yaml title="docs/snippets/generate-data/many_entities.yaml:arrivals" hl_lines="6 7"
    arrivals:
      tills:
        dist: constant
        value: 60
        spawn: report
        count: 10
        key: {gen: sequence, start: 1, format: "till-{}"}
    ```

=== "Builder"

    ```python title="docs/snippets/generate-data/many_entities_builder.py:arrival"
    # A blueprint's `count: 10` is ten arrivals here, each with the key of its till
    for number in range(1, 11):
        app.add_arrival(
            f"tills{number}",
            "constant",
            value=60,
            spawn="report",
            key=lambda n, number=number: f"till-{number}",
        )
    ```

    A Builder arrival has no `count`, so a loop adds one arrival for each till.

=== "Low-level"

    ```python title="docs/snippets/generate-data/many_entities_low_level.py:arrival"
    sampler = Sampler(seed=42)
    takings = sampler.generator("tasks.report.payload.takings")
    tills_gap = DistributionConfig(dist="constant", value=60)
    # The random sequence the blueprint's draw uses
    tills_gap.stream = "arrival.tills"
    sent = {"report": 0}
    ```

    A Low-level script starts one process for each till.

### Read the Entity's Key

[`entity`](../../generators/model-state/entity.md) writes the name of the till into the record. It is also the key of the record, so Kafka keeps the records of one till in order.

=== "YAML"

    ```yaml title="docs/snippets/generate-data/many_entities.yaml:tasks" hl_lines="4"
    tasks:
      report:
        payload:
          till: {gen: entity}
          takings: {gen: normal, mean: 400, std: 60, decimals: 2}
    ```

=== "Builder"

    ```python title="docs/snippets/generate-data/many_entities_builder.py:payload"
    report_payload = Template(
        {
            "till": {"gen": "entity"},
            "takings": {"gen": "normal", "mean": 400, "std": 60, "decimals": 2},
        },
        name="tasks.report",
    )

    @app.task(name="report")
    def report(task_id):
        """Gives one report record."""
        return report_payload
    ```

=== "Low-level"

    ```python title="docs/snippets/generate-data/many_entities_low_level.py:payload"
    def till(key):
        while True:
            yield env.timeout(sampler.sample(tills_gap))
            payload = {
                "till": key,
                "takings": round(float(takings.normal(400, 60)), 2),
            }
            env.publish_event(key, payload, task="report", instance=sent["report"])
            sent["report"] += 1

    for number in range(1, 11):
        env.process(till(f"till-{number}"))
    ```

### Start Entities from a List of Keys

When the names mean something, list them under `keys`. Here three warehouses report every 2 seconds how many orders wait:

=== "YAML"

    ```yaml title="docs/snippets/generate-data/many_entities_named.yaml:arrivals" hl_lines="2"
    arrivals:
      warehouses: {dist: constant, value: 2, spawn: report, keys: [north, south, east]}
    ```

    ```yaml title="docs/snippets/generate-data/many_entities_named.yaml:tasks" hl_lines="4"
    tasks:
      report:
        payload:
          warehouse: {gen: entity}
          orders_waiting: {gen: integer, bounds: [0, 40]}
    ```

=== "Builder"

    ```python title="docs/snippets/generate-data/many_entities_named_builder.py:arrival"
    # A blueprint's `keys` is one arrival for each name here, each with its own key
    for name in ["north", "south", "east"]:
        app.add_arrival(
            f"warehouses-{name}",
            "constant",
            value=2,
            spawn="report",
            key=lambda n, name=name: name,
        )
    ```

    A loop again adds one arrival for each name.

    ```python title="docs/snippets/generate-data/many_entities_named_builder.py:payload"
    report_payload = Template(
        {
            "warehouse": {"gen": "entity"},
            "orders_waiting": {"gen": "integer", "bounds": [0, 40]},
        },
        name="tasks.report",
    )

    @app.task(name="report")
    def report(task_id):
        """Gives one report record."""
        return report_payload
    ```

=== "Low-level"

    ```python title="docs/snippets/generate-data/many_entities_named_low_level.py:arrival"
    sampler = Sampler(seed=42)
    waiting = sampler.generator("tasks.report.payload.orders_waiting")
    warehouses_gap = DistributionConfig(dist="constant", value=2)
    # The random sequence the blueprint's draw uses
    warehouses_gap.stream = "arrival.warehouses"
    sent = {"report": 0}
    ```

    ```python title="docs/snippets/generate-data/many_entities_named_low_level.py:payload"
    def warehouse(key):
        while True:
            yield env.timeout(sampler.sample(warehouses_gap))
            payload = {
                "warehouse": key,
                "orders_waiting": int(waiting.integers(0, 40 + 1)),
            }
            env.publish_event(key, payload, task="report", instance=sent["report"])
            sent["report"] += 1

    for key in ["north", "south", "east"]:
        env.process(warehouse(key))
    ```

---

## Check the Result

Print the first 3 records of the tills:

=== "YAML"

    ```bash
    desflow run many_entities.yaml --sample 3
    ```

=== "Builder"

    ```bash
    python many_entities_builder.py
    ```

    This prints all records of the run, as `[EVT]` lines with the same values.

=== "Low-level"

    ```bash
    python many_entities_low_level.py
    ```

    This prints all records of the run, as `[EVT]` lines with the same values.

<!-- records: gd-many-entities -->
```text
{"stream_type":"event","sim_ts":60.0,"timestamp":"...","key":"till-1","task":"report","instance":0,"value":{"till":"till-1","takings":446.41}}
{"stream_type":"event","sim_ts":60.0,"timestamp":"...","key":"till-2","task":"report","instance":1,"value":{"till":"till-2","takings":297.08}}
{"stream_type":"event","sim_ts":60.0,"timestamp":"...","key":"till-3","task":"report","instance":2,"value":{"till":"till-3","takings":434.26}}
```

All ten report at 60 seconds, and again each minute. Now the warehouses, which report in the order of the list:

=== "YAML"

    ```bash
    desflow run many_entities_named.yaml --sample 4
    ```

=== "Builder"

    ```bash
    python many_entities_named_builder.py
    ```

=== "Low-level"

    ```bash
    python many_entities_named_low_level.py
    ```

<!-- records: gd-many-entities-named -->
```text
{"stream_type":"event","sim_ts":2.0,"timestamp":"...","key":"north","task":"report","instance":0,"value":{"warehouse":"north","orders_waiting":22}}
{"stream_type":"event","sim_ts":2.0,"timestamp":"...","key":"south","task":"report","instance":1,"value":{"warehouse":"south","orders_waiting":20}}
{"stream_type":"event","sim_ts":2.0,"timestamp":"...","key":"east","task":"report","instance":2,"value":{"warehouse":"east","orders_waiting":2}}
{"stream_type":"event","sim_ts":4.0,"timestamp":"...","key":"north","task":"report","instance":3,"value":{"warehouse":"north","orders_waiting":4}}
```

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/generate-data/many_entities.yaml"
        # Many entities: ten tills, each with its own key, report their takings every minute.
        #
        # `count: 10` starts ten entities from the one arrival, and `key` gives each its own
        # key, till-1 to till-10, which the task reads with `entity`. The key is the record key
        # too, so a Kafka topic puts each till's records in one partition, in order.
        #
        # Needs: nothing.
        # Run it with: desflow run docs/snippets/generate-data/many_entities.yaml

        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        egress:
          - {type: Console}

        arrivals:
          tills:
            dist: constant
            value: 60
            spawn: report
            count: 10
            key: {gen: sequence, start: 1, format: "till-{}"}

        tasks:
          report:
            payload:
              till: {gen: entity}
              takings: {gen: normal, mean: 400, std: 60, decimals: 2}

        run: {until: 300}
        ```

        ```yaml title="docs/snippets/generate-data/many_entities_named.yaml"
        # Many entities, by name: one entity for each key in a list.
        #
        # `keys` starts one entity for each name, here three warehouses, and each reports the
        # orders waiting every 2 seconds under its own name.
        #
        # Needs: nothing.
        # Run it with: desflow run docs/snippets/generate-data/many_entities_named.yaml

        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        egress:
          - {type: Console}

        arrivals:
          warehouses: {dist: constant, value: 2, spawn: report, keys: [north, south, east]}

        tasks:
          report:
            payload:
              warehouse: {gen: entity}
              orders_waiting: {gen: integer, bounds: [0, 40]}

        run: {until: 10}
        ```

    === "Builder"

        ```python title="docs/snippets/generate-data/many_entities_builder.py"
        """Many entities: ten tills, each with its own key, builder API.

        The builder version of `many_entities.yaml`: ten tills, each with its own key, report
        their takings every minute. Each till is its own arrival, because `add_arrival` has no
        `count`.

        Needs: nothing.
        Run it with: python docs/snippets/generate-data/many_entities_builder.py
        """

        import logging
        from datetime import datetime, timezone

        from desflow import ConsoleEgress, SimulationContext
        from desflow.values import Template

        UNTIL = 300


        def build() -> SimulationContext:
            """Builds the model."""
            app = SimulationContext(
                sim_id="Shop",
                factor=0,
                random_seed=42,
                logical_start_time=datetime(2026, 1, 1, tzinfo=timezone.utc),
            )
            app.add_egress(ConsoleEgress())
            # A blueprint's `count: 10` is ten arrivals here, each with the key of its till
            for number in range(1, 11):
                app.add_arrival(
                    f"tills{number}",
                    "constant",
                    value=60,
                    spawn="report",
                    key=lambda n, number=number: f"till-{number}",
                )
            report_payload = Template(
                {
                    "till": {"gen": "entity"},
                    "takings": {"gen": "normal", "mean": 400, "std": 60, "decimals": 2},
                },
                name="tasks.report",
            )

            @app.task(name="report")
            def report(task_id):
                """Gives one report record."""
                return report_payload


            return app


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            build().run(until=UNTIL)
        ```

        ```python title="docs/snippets/generate-data/many_entities_named_builder.py"
        """Many entities, by name: one entity for each key in a list, builder API.

        The builder version of `many_entities_named.yaml`: three warehouses, each with its own
        name, report the orders waiting every 2 seconds. Each warehouse is its own arrival,
        because `add_arrival` has no `keys`.

        Needs: nothing.
        Run it with: python docs/snippets/generate-data/many_entities_named_builder.py
        """

        import logging
        from datetime import datetime, timezone

        from desflow import ConsoleEgress, SimulationContext
        from desflow.values import Template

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
            # A blueprint's `keys` is one arrival for each name here, each with its own key
            for name in ["north", "south", "east"]:
                app.add_arrival(
                    f"warehouses-{name}",
                    "constant",
                    value=2,
                    spawn="report",
                    key=lambda n, name=name: name,
                )
            report_payload = Template(
                {
                    "warehouse": {"gen": "entity"},
                    "orders_waiting": {"gen": "integer", "bounds": [0, 40]},
                },
                name="tasks.report",
            )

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

        ```python title="docs/snippets/generate-data/many_entities_low_level.py"
        """Many entities: ten tills, each with its own key, low-level API.

        The low-level version of `many_entities.yaml`: plain SimPy on a
        `DynamicRealtimeEnvironment`, which publishes each record with `publish_event`. Each
        till is one process with its own key. Each draw is made with `Sampler`, from the
        random sequence the blueprint's generator at that place uses, so the draws are the
        blueprint's, and the ten tills share that one sequence.

        Needs: nothing.
        Run it with: python docs/snippets/generate-data/many_entities_low_level.py
        """

        import logging
        from datetime import datetime, timezone

        from desflow import (
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            Sampler,
        )

        UNTIL = 300
        START = datetime(2026, 1, 1, tzinfo=timezone.utc)
        ENVIRONMENT: dict = {"logical_start_time": START, "timezone": "UTC"}


        def build(env: DynamicRealtimeEnvironment) -> None:
            """Starts the ten tills on `env`."""
            sampler = Sampler(seed=42)
            takings = sampler.generator("tasks.report.payload.takings")
            tills_gap = DistributionConfig(dist="constant", value=60)
            # The random sequence the blueprint's draw uses
            tills_gap.stream = "arrival.tills"
            sent = {"report": 0}

            def till(key):
                while True:
                    yield env.timeout(sampler.sample(tills_gap))
                    payload = {
                        "till": key,
                        "takings": round(float(takings.normal(400, 60)), 2),
                    }
                    env.publish_event(key, payload, task="report", instance=sent["report"])
                    sent["report"] += 1

            for number in range(1, 11):
                env.process(till(f"till-{number}"))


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

        ```python title="docs/snippets/generate-data/many_entities_named_low_level.py"
        """Many entities, by name: one entity for each key in a list, low-level API.

        The low-level version of `many_entities_named.yaml`: plain SimPy on a
        `DynamicRealtimeEnvironment`, which publishes each record with `publish_event`. Each
        warehouse is one process with its own name. Each draw is made with `Sampler`, from the
        random sequence the blueprint's generator at that place uses, so the draws are the
        blueprint's, and the three warehouses share that one sequence.

        Needs: nothing.
        Run it with: python docs/snippets/generate-data/many_entities_named_low_level.py
        """

        import logging
        from datetime import datetime, timezone

        from desflow import (
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            Sampler,
        )

        UNTIL = 10
        START = datetime(2026, 1, 1, tzinfo=timezone.utc)
        ENVIRONMENT: dict = {"logical_start_time": START, "timezone": "UTC"}


        def build(env: DynamicRealtimeEnvironment) -> None:
            """Starts the three warehouses on `env`."""
            sampler = Sampler(seed=42)
            waiting = sampler.generator("tasks.report.payload.orders_waiting")
            warehouses_gap = DistributionConfig(dist="constant", value=2)
            # The random sequence the blueprint's draw uses
            warehouses_gap.stream = "arrival.warehouses"
            sent = {"report": 0}

            def warehouse(key):
                while True:
                    yield env.timeout(sampler.sample(warehouses_gap))
                    payload = {
                        "warehouse": key,
                        "orders_waiting": int(waiting.integers(0, 40 + 1)),
                    }
                    env.publish_event(key, payload, task="report", instance=sent["report"])
                    sent["report"] += 1

            for key in ["north", "south", "east"]:
                env.process(warehouse(key))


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
