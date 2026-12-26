# Change the Schema During a Run

One day somebody renames a field, and your pipeline breaks. This page makes that day: orders get a new field after 60 seconds, another is renamed at 120, and at 180 a number becomes text. A label tells you when each change really came, so that you can check whether your pipeline noticed.

---

## Before You Start

- Copy the YAML or Python file from [Full Files](#full-files), at the end of the page, into a folder of your own, and run the commands there.
- New to desflow? [First Simulation](../../learn/first-model/first-simulation.md) explains arrivals, tasks and records.
- [Scenarios and Random Incidents](../../user-guide/live-runs-and-connectors/scenarios.md) explains the steps of a scenario and the labels.

---

## Steps

### Describe the Arrival

An order comes every 10 seconds.

=== "YAML"

    ```yaml title="docs/snippets/generate-data/change_the_schema_during_a_run.yaml:arrivals"
    arrivals:
      orders: {dist: constant, value: 10, spawn: order}
    ```

=== "Builder"

    ```python title="docs/snippets/generate-data/change_the_schema_during_a_run_builder.py:arrival"
    app.add_arrival("orders", "constant", value=10, spawn="order")
    ```

=== "Low-level"

    ```python title="docs/snippets/generate-data/change_the_schema_during_a_run_low_level.py:arrival"
    sampler = Sampler(seed=42)
    value = sampler.generator("tasks.order.vars.value")
    gap = DistributionConfig(dist="constant", value=10)
    # The random sequence the blueprint's draw uses
    gap.stream = "arrival.orders"
    ```

    The names in `sampler.generator` and `stream` are there only to draw the same numbers as the YAML file. In a script of your own, any names will do.

### Change the Fields at Set Times

`omit_when` leaves a field out while its condition is true. `t` is the time in seconds.

- `currency` is left out before 60 seconds.
- `total` is left out from 120 seconds on, and `amount` before. Both read one draw from `vars`, so they hold the same number.
- From 180 seconds, [`when`](../../generators/conditions/when.md) and [`format`](../../generators/text-and-ids/format.md) write the amount as text.

=== "YAML"

    ```yaml title="docs/snippets/generate-data/change_the_schema_during_a_run.yaml:tasks" hl_lines="7 8 11"
    tasks:
      order:
        vars:
          value: {gen: uniform, low: 5, high: 200, decimals: 2}
        payload:
          order_id: {gen: sequence, start: 1}
          currency: {gen: literal, value: EUR, omit_when: "t < 60"}
          total: {gen: var, name: value, omit_when: "t >= 120"}
          amount:
            gen: when
            condition: "t >= 180"
            then: {gen: format, template: "{value}"}
            else: {gen: var, name: value}
            omit_when: "t < 120"
    ```

=== "Builder"

    ```python title="docs/snippets/generate-data/change_the_schema_during_a_run_builder.py:payload"
    order_payload = Template(
        {
            "order_id": {"gen": "sequence", "start": 1},
            "currency": {"gen": "literal", "value": "EUR", "omit_when": "t < 60"},
            "total": {"gen": "var", "name": "value", "omit_when": "t >= 120"},
            "amount": {
                "gen": "when",
                "condition": "t >= 180",
                "then": {"gen": "format", "template": "{value}"},
                "else": {"gen": "var", "name": "value"},
                "omit_when": "t < 120",
            },
        },
        name="tasks.order",
        vars={"value": {"gen": "uniform", "low": 5, "high": 200, "decimals": 2}},
    )

    @app.task(name="order")
    def order(task_id):
        """Gives one order record."""
        return order_payload
    ```

=== "Low-level"

    ```python title="docs/snippets/generate-data/change_the_schema_during_a_run_low_level.py:payload"
    def order(number):
        """The payload of one order, as it is at the time `t` it is written."""
        t = env.now
        total = round(float(value.uniform(5, 200)), 2)
        payload = {"order_id": number}
        if t >= 60:
            payload["currency"] = "EUR"
        if t < 120:
            payload["total"] = total
        else:
            payload["amount"] = f"{total}" if t >= 180 else total
        return payload

    def source():
        for number in itertools.count(1):
            yield env.timeout(sampler.sample(gap))
            env.publish_event(
                f"orders-{number}",
                order(number),
                task="order",
                instance=number - 1,
            )

    def changes():
        for at, record in CHANGES:
            yield env.timeout(at - env.now)
            env.publish_label(record)

    env.process(source())
    env.process(changes())
    ```

### Label Each Change

A step of the `scenario` writes a label at its time. The second sink has `when: labels`, so it gets the labels and the first gets only orders. The data does not give the change away.

=== "YAML"

    ```yaml title="docs/snippets/generate-data/change_the_schema_during_a_run.yaml:scenario" hl_lines="3"
    scenario:
      - at: 60
        record: {change: field_added, field: currency}
      - at: 120
        record: {change: field_renamed, field: total, to: amount}
      - at: 180
        record: {change: field_retyped, field: amount, to: text}
    ```

    ```yaml title="docs/snippets/generate-data/change_the_schema_during_a_run.yaml:egress" hl_lines="3"
    egress:
      - {type: Console}
      - {type: Console, when: labels}
    ```

=== "Builder"

    ```python title="docs/snippets/generate-data/change_the_schema_during_a_run_builder.py:scenario"
    app.add_scenario(
        [
            {"at": 60, "record": {"change": "field_added", "field": "currency"}},
            {
                "at": 120,
                "record": {
                    "change": "field_renamed",
                    "field": "total",
                    "to": "amount",
                },
            },
            {
                "at": 180,
                "record": {
                    "change": "field_retyped",
                    "field": "amount",
                    "to": "text",
                },
            },
        ]
    )
    ```

    ```python title="docs/snippets/generate-data/change_the_schema_during_a_run_builder.py:egress"
    app.add_egress(ConsoleEgress())
    app.add_egress(ConsoleEgress(), when="labels")
    ```

=== "Low-level"

    ```python title="docs/snippets/generate-data/change_the_schema_during_a_run_low_level.py:changes"
    CHANGES = [  # (time in seconds, the label record)
        (60, {"change": "field_added", "field": "currency"}),
        (120, {"change": "field_renamed", "field": "total", "to": "amount"}),
        (180, {"change": "field_retyped", "field": "amount", "to": "text"}),
    ]
    ```

    ```python title="docs/snippets/generate-data/change_the_schema_during_a_run_low_level.py:egress"
    env.setup_egress([ConsoleEgress(), ConsoleEgress()], labels=[False, True])
    ```

    A process publishes the labels with `env.publish_label`, and `labels=[False, True]` sends them to the second sink.

---

## Check the Result

Print the first 19 orders. Below are the orders before and after each change, and the three labels:

=== "YAML"

    ```bash
    desflow run change_the_schema_during_a_run.yaml --sample 19
    ```

=== "Builder"

    ```bash
    python change_the_schema_during_a_run_builder.py
    ```

    This prints all records of the run, as `[EVT]` lines with the same values.

=== "Low-level"

    ```bash
    python change_the_schema_during_a_run_low_level.py
    ```

    This prints all records of the run, as `[EVT]` lines with the same values.

<!-- records: gd-change-the-schema -->
```text
{"stream_type":"event","sim_ts":50.0,"timestamp":"...","key":"orders-5","task":"order","instance":4,"value":{"order_id":5,"total":11.08}}
{"stream_type":"event","sim_ts":60.0,"timestamp":"...","key":"orders-6","task":"order","instance":5,"value":{"order_id":6,"currency":"EUR","total":48.48}}
{"stream_type":"event","sim_ts":110.0,"timestamp":"...","key":"orders-11","task":"order","instance":10,"value":{"order_id":11,"currency":"EUR","total":26.51}}
{"stream_type":"event","sim_ts":120.0,"timestamp":"...","key":"orders-12","task":"order","instance":11,"value":{"order_id":12,"currency":"EUR","amount":92.49}}
{"stream_type":"event","sim_ts":170.0,"timestamp":"...","key":"orders-17","task":"order","instance":16,"value":{"order_id":17,"currency":"EUR","amount":197.02}}
{"stream_type":"event","sim_ts":180.0,"timestamp":"...","key":"orders-18","task":"order","instance":17,"value":{"order_id":18,"currency":"EUR","amount":"68.52"}}
{"stream_type":"label","sim_ts":60.0,"timestamp":"...","path":null,"old":null,"new":null,"label":{"change":"field_added","field":"currency"}}
{"stream_type":"label","sim_ts":120.0,"timestamp":"...","path":null,"old":null,"new":null,"label":{"change":"field_renamed","field":"total","to":"amount"}}
{"stream_type":"label","sim_ts":180.0,"timestamp":"...","path":null,"old":null,"new":null,"label":{"change":"field_retyped","field":"amount","to":"text"}}
```

Order 6 is the first with `currency`. Order 12 has `amount` in place of `total`. In order 18, the amount is text.

**Do you send Avro?** Avro leaves out a field that its schema does not have, without an error, so `amount` would be lost. Put both names into the [schema](../records-and-kafka/avro-and-pydantic.md), each optional, with null as its default. A record then has a value in one and null in the other.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/generate-data/change_the_schema_during_a_run.yaml"
        # Change the schema during a run: a field is added, renamed and retyped at known times.
        #
        # An order arrives every 10 seconds. From 60 s the record has a `currency` field. From
        # 120 s `total` is written as `amount`, and from 180 s the amount is text, not a number.
        # A step of the scenario at each change writes a label record, which only the second
        # egress receives, so the labels say what changed and when without mixing into the data.
        #
        # Needs: nothing.
        # Run it with: desflow run
        # docs/snippets/generate-data/change_the_schema_during_a_run.yaml

        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        egress:
          - {type: Console}
          - {type: Console, when: labels}

        arrivals:
          orders: {dist: constant, value: 10, spawn: order}

        tasks:
          order:
            vars:
              value: {gen: uniform, low: 5, high: 200, decimals: 2}
            payload:
              order_id: {gen: sequence, start: 1}
              currency: {gen: literal, value: EUR, omit_when: "t < 60"}
              total: {gen: var, name: value, omit_when: "t >= 120"}
              amount:
                gen: when
                condition: "t >= 180"
                then: {gen: format, template: "{value}"}
                else: {gen: var, name: value}
                omit_when: "t < 120"

        scenario:
          - at: 60
            record: {change: field_added, field: currency}
          - at: 120
            record: {change: field_renamed, field: total, to: amount}
          - at: 180
            record: {change: field_retyped, field: amount, to: text}

        run: {until: 240}
        ```

    === "Builder"

        ```python title="docs/snippets/generate-data/change_the_schema_during_a_run_builder.py"
        """Change the schema during a run, builder API.

        The builder version of `change_the_schema_during_a_run.yaml`: an order every 10 seconds
        for 4 minutes. A field is added at 60 s, renamed at 120 s and retyped at 180 s, and a
        scenario step at each change writes a label record to the labels sink.

        Needs: nothing.
        Run it with: python docs/snippets/generate-data/change_the_schema_during_a_run_builder.py
        """

        import logging
        from datetime import datetime, timezone

        from desflow import ConsoleEgress, SimulationContext
        from desflow.values import Template

        UNTIL = 240


        def build() -> SimulationContext:
            """Builds the shop."""
            app = SimulationContext(
                sim_id="Shop",
                factor=0,
                random_seed=42,
                logical_start_time=datetime(2026, 1, 1, tzinfo=timezone.utc),
            )
            app.add_egress(ConsoleEgress())
            app.add_egress(ConsoleEgress(), when="labels")
            app.add_arrival("orders", "constant", value=10, spawn="order")
            app.add_scenario(
                [
                    {"at": 60, "record": {"change": "field_added", "field": "currency"}},
                    {
                        "at": 120,
                        "record": {
                            "change": "field_renamed",
                            "field": "total",
                            "to": "amount",
                        },
                    },
                    {
                        "at": 180,
                        "record": {
                            "change": "field_retyped",
                            "field": "amount",
                            "to": "text",
                        },
                    },
                ]
            )
            order_payload = Template(
                {
                    "order_id": {"gen": "sequence", "start": 1},
                    "currency": {"gen": "literal", "value": "EUR", "omit_when": "t < 60"},
                    "total": {"gen": "var", "name": "value", "omit_when": "t >= 120"},
                    "amount": {
                        "gen": "when",
                        "condition": "t >= 180",
                        "then": {"gen": "format", "template": "{value}"},
                        "else": {"gen": "var", "name": "value"},
                        "omit_when": "t < 120",
                    },
                },
                name="tasks.order",
                vars={"value": {"gen": "uniform", "low": 5, "high": 200, "decimals": 2}},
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

        ```python title="docs/snippets/generate-data/change_the_schema_during_a_run_low_level.py"
        """Change the schema during a run, low-level API.

        The low-level version of `change_the_schema_during_a_run.yaml`: plain SimPy on a
        `DynamicRealtimeEnvironment`. A process publishes each label record with
        `publish_label` at the time of its change. The order is a dictionary. It gains
        `currency` from 60 s and writes `total` as `amount` from 120 s, and from 180 s the
        amount is text, as the blueprint's `omit_when` and `when` on `t` do. The value is drawn with
        `Sampler`, from the random sequence the blueprint's generator at that place uses.

        Needs: nothing.
        Run it with: python docs/snippets/generate-data/change_the_schema_during_a_run_low_level.py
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

        UNTIL = 240
        START = datetime(2026, 1, 1, tzinfo=timezone.utc)
        ENVIRONMENT: dict = {"logical_start_time": START, "timezone": "UTC"}

        CHANGES = [  # (time in seconds, the label record)
            (60, {"change": "field_added", "field": "currency"}),
            (120, {"change": "field_renamed", "field": "total", "to": "amount"}),
            (180, {"change": "field_retyped", "field": "amount", "to": "text"}),
        ]


        def build(env: DynamicRealtimeEnvironment) -> None:
            """Starts the orders and the changes on `env`."""
            sampler = Sampler(seed=42)
            value = sampler.generator("tasks.order.vars.value")
            gap = DistributionConfig(dist="constant", value=10)
            # The random sequence the blueprint's draw uses
            gap.stream = "arrival.orders"

            def order(number):
                """The payload of one order, as it is at the time `t` it is written."""
                t = env.now
                total = round(float(value.uniform(5, 200)), 2)
                payload = {"order_id": number}
                if t >= 60:
                    payload["currency"] = "EUR"
                if t < 120:
                    payload["total"] = total
                else:
                    payload["amount"] = f"{total}" if t >= 180 else total
                return payload

            def source():
                for number in itertools.count(1):
                    yield env.timeout(sampler.sample(gap))
                    env.publish_event(
                        f"orders-{number}",
                        order(number),
                        task="order",
                        instance=number - 1,
                    )

            def changes():
                for at, record in CHANGES:
                    yield env.timeout(at - env.now)
                    env.publish_label(record)

            env.process(source())
            env.process(changes())


        def run() -> None:
            """Runs the model unpaced: the orders to one sink, the labels to another."""
            env = DynamicRealtimeEnvironment(factor=0, **ENVIRONMENT)
            env.setup_egress([ConsoleEgress(), ConsoleEgress()], labels=[False, True])
            build(env)
            try:
                env.run(until=UNTIL)
            finally:
                env.teardown()


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            run()
        ```
