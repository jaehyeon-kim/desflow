# Training and Test Data

Tables for testing a query engine, a classifier or a training pipeline. Where there is a right answer, it is in the data. For card payments with the fraud marked, see [A Stolen Card](payments-and-bets.md#a-stolen-card).

---

## Before You Start

[Install desflow](../../get-started/installation.md). Each entry shows the lines of its model that matter most, and the command that runs it. Copy the whole file from [Full Files](#full-files) and save it under the name in its title. `--stdout` prints the records, so the YAML form needs no service.

Each block of records shows only the ones that make the point, with their `timestamp` shortened to `...`.

---

## Entries

### A Table for Group-By Tests

This table compares data frame libraries and SQL engines on one question: how fast do they group and sum? Three keys are text (`id1` to `id3`, with 100, 100 and 100,000 values), three are whole numbers (`id4` to `id6`), and `v1` to `v3` are the measures. The run makes 1,000 rows, one each second.

The first five rows:

<!-- records: gallery-group_by_table -->
```text
{"stream_type":"event","sim_ts":1.0,"timestamp":"...","key":"rows-1","task":"row","instance":0,"value":{"id1":"id065","id2":"id052","id3":"id0000092102","id4":90,"id5":54,"id6":79667,"v1":3,"v2":8,"v3":98.973392}}
{"stream_type":"event","sim_ts":2.0,"timestamp":"...","key":"rows-2","task":"row","instance":1,"value":{"id1":"id046","id2":"id037","id3":"id0000094548","id4":11,"id5":16,"id6":19271,"v1":1,"v2":2,"v3":25.314477}}
{"stream_type":"event","sim_ts":3.0,"timestamp":"...","key":"rows-3","task":"row","instance":2,"value":{"id1":"id099","id2":"id045","id3":"id0000044421","id4":18,"id5":74,"id6":43698,"v1":2,"v2":4,"v3":51.069601}}
{"stream_type":"event","sim_ts":4.0,"timestamp":"...","key":"rows-4","task":"row","instance":3,"value":{"id1":"id032","id2":"id014","id3":"id0000028409","id4":50,"id5":82,"id6":95333,"v1":2,"v2":9,"v3":39.159243}}
{"stream_type":"event","sim_ts":5.0,"timestamp":"...","key":"rows-5","task":"row","instance":4,"value":{"id1":"id084","id2":"id019","id3":"id0000033540","id4":97,"id5":97,"id6":38451,"v1":1,"v2":1,"v3":51.161482}}
```

A typical test sums `v1` for each `id1`, which gives 100 groups, and then for each `id3`, which gives almost one group per row.

=== "YAML"

    ```yaml title="examples/gallery/group_by_table.yaml:key"
    row:
      payload:
        id1:
          gen: format
          template: "id{n:03d}"
          names:
            n: {gen: integer, bounds: [1, 100]}
        id2:
          gen: format
          template: "id{n:03d}"
          names:
            n: {gen: integer, bounds: [1, 100]}
        id3:
          gen: format
          template: "id{n:010d}"
          names:
            n: {gen: integer, bounds: [1, 100000]}
        id4: {gen: integer, bounds: [1, 100]}
        id5: {gen: integer, bounds: [1, 100]}
        id6: {gen: integer, bounds: [1, 100000]}
        v1: {gen: integer, bounds: [1, 5]}
        v2: {gen: integer, bounds: [1, 15]}
        v3: {gen: uniform, low: 0, high: 100, decimals: 6}
    ```

    ```bash
    desflow run group_by_table.yaml --stdout
    ```

=== "Builder"

    ```python title="examples/gallery/group_by_table_builder.py:key"
    row_payload = Template(
        {
            "id1": {
                "gen": "format",
                "template": "id{n:03d}",
                "names": {"n": {"gen": "integer", "bounds": [1, 100]}},
            },
            "id2": {
                "gen": "format",
                "template": "id{n:03d}",
                "names": {"n": {"gen": "integer", "bounds": [1, 100]}},
            },
            "id3": {
                "gen": "format",
                "template": "id{n:010d}",
                "names": {"n": {"gen": "integer", "bounds": [1, 100000]}},
            },
            "id4": {"gen": "integer", "bounds": [1, 100]},
            "id5": {"gen": "integer", "bounds": [1, 100]},
            "id6": {"gen": "integer", "bounds": [1, 100000]},
            "v1": {"gen": "integer", "bounds": [1, 5]},
            "v2": {"gen": "integer", "bounds": [1, 15]},
            "v3": {"gen": "uniform", "low": 0, "high": 100, "decimals": 6},
        },
        name="tasks.row",
    )
    ```

    ```bash
    python group_by_table_builder.py
    ```

=== "Low-level"

    ```python title="examples/gallery/group_by_table_low_level.py:key"
    def source():
        for number in range(1, 1001):
            yield env.timeout(1)
            row = {
                "id1": f"id{integer(id1, 1, 100):03d}",
                "id2": f"id{integer(id2, 1, 100):03d}",
                "id3": f"id{integer(id3, 1, 100000):010d}",
                "id4": integer(id4, 1, 100),
                "id5": integer(id5, 1, 100),
                "id6": integer(id6, 1, 100000),
                "v1": integer(v1, 1, 5),
                "v2": integer(v2, 1, 15),
                "v3": round(100 * v3.random(), 6),
            }
            env.publish_event(f"rows-{number}", row, task="row", instance=number - 1)
    ```

    ```bash
    python group_by_table_low_level.py
    ```

### Messages and Reviews with Labels

Each message has an intent and each review a sentiment. The label is drawn first, and the text is then written from a template for that label. The right answer is therefore known for every record, which lets you score a classifier or a language model.

The first five records:

<!-- records: gallery-labelled_text -->
```text
{"stream_type":"event","sim_ts":0.501883476100159,"timestamp":"...","key":"reviews-1","task":"review","instance":0,"value":{"review_id":1,"sentiment":"neutral","text":"The lamp is fine, nothing special."}}
{"stream_type":"event","sim_ts":5.9294365045675255,"timestamp":"...","key":"reviews-2","task":"review","instance":1,"value":{"review_id":2,"sentiment":"neutral","text":"The notebook is fine, nothing special."}}
{"stream_type":"event","sim_ts":6.9507388220227355,"timestamp":"...","key":"messages-1","task":"message","instance":0,"value":{"message_id":1,"intent":"hello","text":"Hello, is anyone there?"}}
{"stream_type":"event","sim_ts":7.1569152417580275,"timestamp":"...","key":"reviews-3","task":"review","instance":2,"value":{"review_id":3,"sentiment":"negative","text":"The notebook broke after a week."}}
{"stream_type":"event","sim_ts":7.847108166885388,"timestamp":"...","key":"messages-2","task":"message","instance":1,"value":{"message_id":2,"intent":"order_status","text":"Where is my order 8831?"}}
```

Give a classifier the `text` only, and compare its answer with `sentiment` or `intent`.

=== "YAML"

    ```yaml title="examples/gallery/labelled_text.yaml:key"
    review:
      vars:
        sentiment:
          gen: weighted
          options: {positive: 6, neutral: 2, negative: 2}
        product: {gen: one_of, choices: [lamp, notebook, backpack, headphones]}
      payload:
        review_id: {gen: sequence, start: 1}
        sentiment: {gen: var, name: sentiment}
        text:
          gen: switch
          on: {gen: var, name: sentiment}
          cases:
            positive:
              gen: weighted
              choices:
                - value:
                    gen: format
                    template: "The {product} is great and arrived early."
                  weight: 1
                - value:
                    gen: format
                    template: "I love this {product}, I would buy it again."
                  weight: 1
            neutral: {gen: format, template: "The {product} is fine, nothing special."}
            negative:
              gen: weighted
              choices:
                - value: {gen: format, template: "The {product} broke after a week."}
                  weight: 1
                - value: {gen: format, template: "I would not recommend this {product}."}
                  weight: 1
    ```

    ```bash
    desflow run labelled_text.yaml --stdout
    ```

=== "Builder"

    ```python title="examples/gallery/labelled_text_builder.py:key"
    review_payload = Template(
        {
            "review_id": {"gen": "sequence", "start": 1},
            "sentiment": {"gen": "var", "name": "sentiment"},
            "text": {
                "gen": "switch",
                "on": {"gen": "var", "name": "sentiment"},
                "cases": {
                    "positive": {
                        "gen": "weighted",
                        "choices": [
                            {
                                "value": says(
                                    "The {product} is great and arrived early."
                                ),
                                "weight": 1,
                            },
                            {
                                "value": says(
                                    "I love this {product}, I would buy it again."
                                ),
                                "weight": 1,
                            },
                        ],
                    },
                    "neutral": says("The {product} is fine, nothing special."),
                    "negative": {
                        "gen": "weighted",
                        "choices": [
                            {
                                "value": says("The {product} broke after a week."),
                                "weight": 1,
                            },
                            {
                                "value": says("I would not recommend this {product}."),
                                "weight": 1,
                            },
                        ],
                    },
                },
            },
        },
        name="tasks.review",
        vars={
            "sentiment": {
                "gen": "weighted",
                "options": {"positive": 6, "neutral": 2, "negative": 2},
            },
            "product": {
                "gen": "one_of",
                "choices": ["lamp", "notebook", "backpack", "headphones"],
            },
        },
    )
    ```

    ```bash
    python labelled_text_builder.py
    ```

=== "Low-level"

    ```python title="examples/gallery/labelled_text_low_level.py:key"
    def review():
        counts["review"] += 1
        label = list(SENTIMENTS)[position(sentiment, list(SENTIMENTS.values()))]
        name = PRODUCTS[int(product.integers(len(PRODUCTS)))]
        return {
            "review_id": counts["review"],
            "sentiment": label,
            "text": review_text(label, name),
        }
    ```

    ```bash
    python labelled_text_low_level.py
    ```

### A Point-in-Time Training Set

A model that predicts whether a customer leaves must be trained only on what was known at the time. Here five customers each get a feature record every day, with their sessions and spend over the last 30 days. Seven days later a label record says whether the customer left, which is more likely when the sessions were few. The features are drawn anew each day, so use this set to test the join, not to train a model.

Two feature records of one customer and their labels:

<!-- records: gallery-point_in_time_training_set -->
```text
{"stream_type":"event","sim_ts":86400.0,"timestamp":"...","key":"customer-4","task":"features","instance":3,"value":{"customer_id":"customer-4","as_of":"2026-01-02T00:00:00.000+00:00","sessions_30d":4,"spend_30d":157.73}}
{"stream_type":"event","sim_ts":172800.0,"timestamp":"...","key":"customer-4","task":"features","instance":8,"value":{"customer_id":"customer-4","as_of":"2026-01-03T00:00:00.000+00:00","sessions_30d":20,"spend_30d":268.58}}
{"stream_type":"event","sim_ts":691200.0,"timestamp":"...","key":"customer-4","task":"label","instance":3,"value":{"customer_id":"customer-4","as_of":"2026-01-02T00:00:00.000+00:00","churned":true}}
{"stream_type":"event","sim_ts":777600.0,"timestamp":"...","key":"customer-4","task":"label","instance":8,"value":{"customer_id":"customer-4","as_of":"2026-01-03T00:00:00.000+00:00","churned":false}}
```

The label carries `as_of`, the time of the feature record it follows. With 4 sessions the customer left, and with 20 they stayed. Join each label to the newest feature record of the same customer that is at least 7 days older than the label. No feature from after the start of the 7 days then reaches the training set.

=== "YAML"

    ```yaml title="examples/gallery/point_in_time_training_set.yaml:key"
    features:
      payload:
        customer_id: {gen: entity}
        as_of: {gen: now}
        sessions_30d: {gen: integer, bounds: [0, 30]}
        spend_30d: {gen: uniform, low: 0, high: 500, decimals: 2}
      next: label

    label:
      wait: {timeout: 7 days}
      payload:
        customer_id: {gen: entity}
        as_of: {gen: upstream, path: as_of}
        churned:
          gen: when
          condition: upstream.sessions_30d < 5
          then: {gen: boolean, p: 0.6}
          else: {gen: boolean, p: 0.05}
    ```

    ```bash
    desflow run point_in_time_training_set.yaml --stdout
    ```

=== "Builder"

    ```python title="examples/gallery/point_in_time_training_set_builder.py:key"
    features_payload = Template(
        {
            "customer_id": {"gen": "entity"},
            "as_of": {"gen": "now"},
            "sessions_30d": {"gen": "integer", "bounds": [0, 30]},
            "spend_30d": {"gen": "uniform", "low": 0, "high": 500, "decimals": 2},
        },
        name="tasks.features",
    )
    label_payload = Template(
        {
            "customer_id": {"gen": "entity"},
            "as_of": {"gen": "upstream", "path": "as_of"},
            "churned": {
                "gen": "when",
                "condition": "upstream.sessions_30d < 5",
                "then": {"gen": "boolean", "p": 0.6},
                "else": {"gen": "boolean", "p": 0.05},
            },
        },
        name="tasks.label",
    )
    ```

    ```bash
    python point_in_time_training_set_builder.py
    ```

=== "Low-level"

    ```python title="examples/gallery/point_in_time_training_set_low_level.py:key"
    def flow(key):
        """The features of a customer now, then the label 7 days later."""
        moment = START + timedelta(seconds=env.now)
        features = {
            "customer_id": key,
            "as_of": moment.isoformat(timespec="milliseconds"),
            "sessions_30d": int(sessions.integers(0, 31)),
            "spend_30d": round(500 * spend.random(), 2),
        }
        env.publish_event(key, features, task="features", instance=counts["features"])
        counts["features"] += 1
        instance = counts["label"]  # the label waits, so it is queued first
        counts["label"] += 1
        env.publish_event(key, {"status": "queued"}, task="label", instance=instance)
        yield env.timeout(7 * 86400)
        env.publish_event(key, {"status": "started"}, task="label", instance=instance)
        # A customer with few sessions leaves with a high chance
        chance, rng = (0.6, few) if features["sessions_30d"] < 5 else (0.05, many)
        label = {
            "customer_id": key,
            "as_of": features["as_of"],
            "churned": bool(rng.random() < chance),
        }
        env.publish_event(key, label, task="label", instance=instance)
    ```

    ```bash
    python point_in_time_training_set_low_level.py
    ```

---

## Full Files

??? example "A Table for Group-By Tests"

    === "YAML"

        ```yaml title="examples/gallery/group_by_table.yaml"
        # A table for group-by benchmarks.
        #
        # Each row has three keys that are text (id1 to id3, with 100, 100 and 100,000 values),
        # three that are whole numbers (id4 to id6) and three measures (v1, v2 and v3). A
        # group-by on a key and a sum of a measure is the usual test of a data frame library.
        # One row a second, 1,000 rows.
        #
        # Needs: nothing
        # Run it with: desflow run examples/gallery/group_by_table.yaml

        simulation:
          sim_id: Table
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        egress:
          - {type: Console}

        arrivals:
          rows: {dist: constant, value: 1, spawn: row, max_events: 1000}

        tasks:
          row:
            payload:
              id1:
                gen: format
                template: "id{n:03d}"
                names:
                  n: {gen: integer, bounds: [1, 100]}
              id2:
                gen: format
                template: "id{n:03d}"
                names:
                  n: {gen: integer, bounds: [1, 100]}
              id3:
                gen: format
                template: "id{n:010d}"
                names:
                  n: {gen: integer, bounds: [1, 100000]}
              id4: {gen: integer, bounds: [1, 100]}
              id5: {gen: integer, bounds: [1, 100]}
              id6: {gen: integer, bounds: [1, 100000]}
              v1: {gen: integer, bounds: [1, 5]}
              v2: {gen: integer, bounds: [1, 15]}
              v3: {gen: uniform, low: 0, high: 100, decimals: 6}

        run:
          # The 1,000th row is at 1,000 s, and a run stops before the events due at its end
          # time, so it ends 1 s later.
          until: 1001
        ```

    === "Builder"

        ```python title="examples/gallery/group_by_table_builder.py"
        """A table for group-by benchmarks, builder API.

        The builder version of `group_by_table.yaml`: 1,000 rows, one a second, each with the
        keys id1 to id6 and the measures v1 to v3.

        Needs: nothing
        Run it with: python examples/gallery/group_by_table_builder.py
        """

        import logging
        from datetime import datetime, timezone

        from desflow import ConsoleEgress, SimulationContext
        from desflow.values import Template

        # The 1,000th row is at 1,000 s, and a run stops before the events due at its end
        # time, so it ends 1 s later.
        UNTIL = 1001


        def build() -> SimulationContext:
            """Builds the table."""
            app = SimulationContext(
                sim_id="Table",
                factor=0,
                random_seed=42,
                logical_start_time=datetime(2026, 1, 1, tzinfo=timezone.utc),
            )
            app.add_egress(ConsoleEgress())
            app.add_arrival("rows", "constant", value=1, spawn="row", max_events=1000)
            row_payload = Template(
                {
                    "id1": {
                        "gen": "format",
                        "template": "id{n:03d}",
                        "names": {"n": {"gen": "integer", "bounds": [1, 100]}},
                    },
                    "id2": {
                        "gen": "format",
                        "template": "id{n:03d}",
                        "names": {"n": {"gen": "integer", "bounds": [1, 100]}},
                    },
                    "id3": {
                        "gen": "format",
                        "template": "id{n:010d}",
                        "names": {"n": {"gen": "integer", "bounds": [1, 100000]}},
                    },
                    "id4": {"gen": "integer", "bounds": [1, 100]},
                    "id5": {"gen": "integer", "bounds": [1, 100]},
                    "id6": {"gen": "integer", "bounds": [1, 100000]},
                    "v1": {"gen": "integer", "bounds": [1, 5]},
                    "v2": {"gen": "integer", "bounds": [1, 15]},
                    "v3": {"gen": "uniform", "low": 0, "high": 100, "decimals": 6},
                },
                name="tasks.row",
            )

            @app.task(name="row")
            def row(task_id):
                """Gives one row."""
                return row_payload

            return app


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            build().run(until=UNTIL)
        ```

    === "Low-level"

        ```python title="examples/gallery/group_by_table_low_level.py"
        """A table for group-by benchmarks, low-level API.

        The low-level version of `group_by_table.yaml`: plain SimPy on a `DynamicRealtimeEnvironment`,
        which publishes each record with `publish_event`. Each draw is made with
        `Sampler.generator(<name>)`, from the random sequence the blueprint's generator at that
        place uses, so the draws are the blueprint's.

        Needs: nothing
        Run it with: python examples/gallery/group_by_table_low_level.py
        """

        import logging
        from datetime import datetime, timezone

        from desflow import ConsoleEgress, DynamicRealtimeEnvironment, Sampler

        # The 1,000th row is at 1,000 s, and a run stops before the events due at its end
        # time, so it ends 1 s later.
        UNTIL = 1001
        START = datetime(2026, 1, 1, tzinfo=timezone.utc)
        ENVIRONMENT = {"logical_start_time": START, "timezone": "UTC"}


        def integer(rng, low, high):
            """A whole number from `low` to `high`, both included, as `integer` draws it."""
            return int(rng.integers(low, high + 1))


        def build(env: DynamicRealtimeEnvironment) -> None:
            """Starts the arrivals on `env`."""
            sampler = Sampler(seed=42)
            place = "tasks.row.payload"
            id1 = sampler.generator(f"{place}.id1.names.n")
            id2 = sampler.generator(f"{place}.id2.names.n")
            id3 = sampler.generator(f"{place}.id3.names.n")
            id4 = sampler.generator(f"{place}.id4")
            id5 = sampler.generator(f"{place}.id5")
            id6 = sampler.generator(f"{place}.id6")
            v1 = sampler.generator(f"{place}.v1")
            v2 = sampler.generator(f"{place}.v2")
            v3 = sampler.generator(f"{place}.v3")

            def source():
                for number in range(1, 1001):
                    yield env.timeout(1)
                    row = {
                        "id1": f"id{integer(id1, 1, 100):03d}",
                        "id2": f"id{integer(id2, 1, 100):03d}",
                        "id3": f"id{integer(id3, 1, 100000):010d}",
                        "id4": integer(id4, 1, 100),
                        "id5": integer(id5, 1, 100),
                        "id6": integer(id6, 1, 100000),
                        "v1": integer(v1, 1, 5),
                        "v2": integer(v2, 1, 15),
                        "v3": round(100 * v3.random(), 6),
                    }
                    env.publish_event(f"rows-{number}", row, task="row", instance=number - 1)


            env.process(source())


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

??? example "Messages and Reviews with Labels"

    === "YAML"

        ```yaml title="examples/gallery/labelled_text.yaml"
        # Messages and reviews with a known intent or sentiment.
        #
        # Each message has an intent and each review a sentiment, drawn first by weight. The
        # text is then written from one of the templates for that label, so the label is known
        # for every record, and can be used to check a classifier, a retrieval system or a
        # language model against what it should find.
        #
        # Needs: nothing
        # Run it with: desflow run examples/gallery/labelled_text.yaml

        simulation:
          sim_id: Text
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        egress:
          - {type: Console}

        arrivals:
          messages: {dist: exponential, rate: 0.5, spawn: message}
          reviews: {dist: exponential, rate: 0.2, spawn: review}

        tasks:
          message:
            vars:
              intent:
                gen: weighted
                options: {order_status: 4, refund: 2, cancel: 1, hello: 3}
            payload:
              message_id: {gen: sequence, start: 1}
              intent: {gen: var, name: intent}
              text:
                gen: switch
                on: {gen: var, name: intent}
                cases:
                  order_status:
                    gen: weighted
                    choices:
                      - value:
                          gen: format
                          template: "Where is my order {n}?"
                          names:
                            n: {gen: integer, bounds: [1000, 9999]}
                        weight: 2
                      - {value: "Has my parcel been sent yet?", weight: 1}
                  refund:
                    gen: weighted
                    choices:
                      - {value: "I want my money back for this order.", weight: 2}
                      - value:
                          gen: format
                          template: "Please refund order {n}."
                          names:
                            n: {gen: integer, bounds: [1000, 9999]}
                        weight: 1
                  cancel:
                    gen: weighted
                    choices:
                      - {value: "Cancel my order, I changed my mind.", weight: 1}
                      - {value: "Please stop my subscription.", weight: 1}
                  hello:
                    gen: weighted
                    choices:
                      - {value: "Hi, I have a question.", weight: 1}
                      - {value: "Hello, is anyone there?", weight: 1}

          review:
            vars:
              sentiment:
                gen: weighted
                options: {positive: 6, neutral: 2, negative: 2}
              product: {gen: one_of, choices: [lamp, notebook, backpack, headphones]}
            payload:
              review_id: {gen: sequence, start: 1}
              sentiment: {gen: var, name: sentiment}
              text:
                gen: switch
                on: {gen: var, name: sentiment}
                cases:
                  positive:
                    gen: weighted
                    choices:
                      - value:
                          gen: format
                          template: "The {product} is great and arrived early."
                        weight: 1
                      - value:
                          gen: format
                          template: "I love this {product}, I would buy it again."
                        weight: 1
                  neutral: {gen: format, template: "The {product} is fine, nothing special."}
                  negative:
                    gen: weighted
                    choices:
                      - value: {gen: format, template: "The {product} broke after a week."}
                        weight: 1
                      - value: {gen: format, template: "I would not recommend this {product}."}
                        weight: 1

        run: {until: 10 min}
        ```

    === "Builder"

        ```python title="examples/gallery/labelled_text_builder.py"
        """Messages and reviews with a known intent or sentiment, builder API.

        The builder version of `labelled_text.yaml`: a label is drawn first by weight, and the
        text is written from a template for that label.

        Needs: nothing
        Run it with: python examples/gallery/labelled_text_builder.py
        """

        import logging
        from datetime import datetime, timezone

        from desflow import ConsoleEgress, SimulationContext
        from desflow.values import Template

        UNTIL = 600


        def _number(low: int, high: int) -> dict:
            return {"gen": "integer", "bounds": [low, high]}


        def build() -> SimulationContext:
            """Builds the support desk and the shop."""
            app = SimulationContext(
                sim_id="Text",
                factor=0,
                random_seed=42,
                logical_start_time=datetime(2026, 1, 1, tzinfo=timezone.utc),
            )
            app.add_egress(ConsoleEgress())
            app.add_arrival("messages", "exponential", rate=0.5, spawn="message")
            app.add_arrival("reviews", "exponential", rate=0.2, spawn="review")

            def says(template: str, **names: dict) -> dict:
                return {"gen": "format", "template": template, "names": names}

            message_payload = Template(
                {
                    "message_id": {"gen": "sequence", "start": 1},
                    "intent": {"gen": "var", "name": "intent"},
                    "text": {
                        "gen": "switch",
                        "on": {"gen": "var", "name": "intent"},
                        "cases": {
                            "order_status": {
                                "gen": "weighted",
                                "choices": [
                                    {
                                        "value": says(
                                            "Where is my order {n}?", n=_number(1000, 9999)
                                        ),
                                        "weight": 2,
                                    },
                                    {"value": "Has my parcel been sent yet?", "weight": 1},
                                ],
                            },
                            "refund": {
                                "gen": "weighted",
                                "choices": [
                                    {
                                        "value": "I want my money back for this order.",
                                        "weight": 2,
                                    },
                                    {
                                        "value": says(
                                            "Please refund order {n}.", n=_number(1000, 9999)
                                        ),
                                        "weight": 1,
                                    },
                                ],
                            },
                            "cancel": {
                                "gen": "weighted",
                                "choices": [
                                    {
                                        "value": "Cancel my order, I changed my mind.",
                                        "weight": 1,
                                    },
                                    {"value": "Please stop my subscription.", "weight": 1},
                                ],
                            },
                            "hello": {
                                "gen": "weighted",
                                "choices": [
                                    {"value": "Hi, I have a question.", "weight": 1},
                                    {"value": "Hello, is anyone there?", "weight": 1},
                                ],
                            },
                        },
                    },
                },
                name="tasks.message",
                vars={
                    "intent": {
                        "gen": "weighted",
                        "options": {"order_status": 4, "refund": 2, "cancel": 1, "hello": 3},
                    }
                },
            )
            review_payload = Template(
                {
                    "review_id": {"gen": "sequence", "start": 1},
                    "sentiment": {"gen": "var", "name": "sentiment"},
                    "text": {
                        "gen": "switch",
                        "on": {"gen": "var", "name": "sentiment"},
                        "cases": {
                            "positive": {
                                "gen": "weighted",
                                "choices": [
                                    {
                                        "value": says(
                                            "The {product} is great and arrived early."
                                        ),
                                        "weight": 1,
                                    },
                                    {
                                        "value": says(
                                            "I love this {product}, I would buy it again."
                                        ),
                                        "weight": 1,
                                    },
                                ],
                            },
                            "neutral": says("The {product} is fine, nothing special."),
                            "negative": {
                                "gen": "weighted",
                                "choices": [
                                    {
                                        "value": says("The {product} broke after a week."),
                                        "weight": 1,
                                    },
                                    {
                                        "value": says("I would not recommend this {product}."),
                                        "weight": 1,
                                    },
                                ],
                            },
                        },
                    },
                },
                name="tasks.review",
                vars={
                    "sentiment": {
                        "gen": "weighted",
                        "options": {"positive": 6, "neutral": 2, "negative": 2},
                    },
                    "product": {
                        "gen": "one_of",
                        "choices": ["lamp", "notebook", "backpack", "headphones"],
                    },
                },
            )

            @app.task(name="message")
            def message(task_id):
                """Gives one message with its intent."""
                return message_payload

            @app.task(name="review")
            def review(task_id):
                """Gives one review with its sentiment."""
                return review_payload

            return app


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            build().run(until=UNTIL)
        ```

    === "Low-level"

        ```python title="examples/gallery/labelled_text_low_level.py"
        """Messages and reviews with a known intent or sentiment, low-level API.

        The low-level version of `labelled_text.yaml`: plain SimPy on a `DynamicRealtimeEnvironment`,
        which publishes each record with `publish_event`. Each draw is made with
        `Sampler.generator(<name>)`, from the random sequence the blueprint's generator at that
        place uses, so the draws are the blueprint's.

        Needs: nothing
        Run it with: python examples/gallery/labelled_text_low_level.py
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

        UNTIL = 600
        START = datetime(2026, 1, 1, tzinfo=timezone.utc)
        ENVIRONMENT = {"logical_start_time": START, "timezone": "UTC"}
        INTENTS = {"order_status": 4, "refund": 2, "cancel": 1, "hello": 3}
        SENTIMENTS = {"positive": 6, "neutral": 2, "negative": 2}
        PRODUCTS = ["lamp", "notebook", "backpack", "headphones"]
        # The texts of a message, by intent. A text with {n} takes an order number
        MESSAGES = {
            "order_status": [
                ("Where is my order {n}?", 2),
                ("Has my parcel been sent yet?", 1),
            ],
            "refund": [
                ("I want my money back for this order.", 2),
                ("Please refund order {n}.", 1),
            ],
            "cancel": [
                ("Cancel my order, I changed my mind.", 1),
                ("Please stop my subscription.", 1),
            ],
            "hello": [("Hi, I have a question.", 1), ("Hello, is anyone there?", 1)],
        }
        # The texts of a review, by sentiment. A text takes the product
        REVIEWS = {
            "positive": [
                ("The {product} is great and arrived early.", 1),
                ("I love this {product}, I would buy it again.", 1),
            ],
            "neutral": [("The {product} is fine, nothing special.", 1)],
            "negative": [
                ("The {product} broke after a week.", 1),
                ("I would not recommend this {product}.", 1),
            ],
        }


        def position(rng, weights):
            """The position of one weight, chosen by its size, as the `weighted` generator does."""
            point = rng.random() * sum(weights)
            running = 0.0
            for index, weight in enumerate(weights):
                running += weight
                if point < running:
                    return index
            return len(weights) - 1


        def build(env: DynamicRealtimeEnvironment) -> None:
            """Starts the arrivals on `env`."""
            sampler = Sampler(seed=42)
            intent = sampler.generator("tasks.message.vars.intent")
            sentiment = sampler.generator("tasks.review.vars.sentiment")
            product = sampler.generator("tasks.review.vars.product")
            counts = {"message": 0, "review": 0}

            def message_text(label):
                """The text of a message: a template chosen by weight, with an order number."""
                place = f"tasks.message.payload.text.cases.{label}"
                templates = MESSAGES[label]
                chosen = position(sampler.generator(place), [w for _, w in templates])
                template = templates[chosen][0]
                number = sampler.generator(f"{place}.choices.{chosen}.value.names.n")
                return template.format(n=int(number.integers(1000, 10000)))

            def review_text(label, name):
                """The text of a review: a template chosen by weight, for the product."""
                templates = REVIEWS[label]
                weights = [w for _, w in templates]
                place = f"tasks.review.payload.text.cases.{label}"
                chosen = 0 if len(weights) == 1 else position(sampler.generator(place), weights)
                return templates[chosen][0].format(product=name)

            def message():
                counts["message"] += 1
                label = list(INTENTS)[position(intent, list(INTENTS.values()))]
                return {
                    "message_id": counts["message"],
                    "intent": label,
                    "text": message_text(label),
                }

            def review():
                counts["review"] += 1
                label = list(SENTIMENTS)[position(sentiment, list(SENTIMENTS.values()))]
                name = PRODUCTS[int(product.integers(len(PRODUCTS)))]
                return {
                    "review_id": counts["review"],
                    "sentiment": label,
                    "text": review_text(label, name),
                }


            def arrival(name, task, make, rate):
                gap = DistributionConfig(dist="exponential", rate=rate)
                gap.stream = f"arrival.{name}"

                def source():
                    for number in itertools.count(1):
                        yield env.timeout(sampler.sample(gap))
                        env.publish_event(
                            f"{name}-{number}", make(), task=task, instance=number - 1
                        )

                env.process(source())

            arrival("messages", "message", message, 0.5)
            arrival("reviews", "review", review, 0.2)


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

??? example "A Point-in-Time Training Set"

    === "YAML"

        ```yaml title="examples/gallery/point_in_time_training_set.yaml"
        # A point-in-time training set: feature records and the label that follows each.
        #
        # Five customers each get a feature record every day (sessions and spend over the last
        # 30 days). Seven days after each one a label record says whether the customer left,
        # with a high chance when the sessions were few. The label carries `as_of`, the time of
        # the feature record it follows. To build the training set, join each label to the
        # newest feature record of the same customer whose `sim_ts` is at or before the label's
        # `sim_ts` less 7 days, so no feature that came after the start of the label's window
        # reaches it.
        #
        # Needs: nothing
        # Run it with: desflow run examples/gallery/point_in_time_training_set.yaml

        simulation:
          sim_id: Churn
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        egress:
          - {type: Console}

        arrivals:
          customers:
            count: 5
            key: {gen: sequence, format: "customer-{}", start: 1}
            dist: constant
            value: 1 day
            spawn: features

        tasks:
          features:
            payload:
              customer_id: {gen: entity}
              as_of: {gen: now}
              sessions_30d: {gen: integer, bounds: [0, 30]}
              spend_30d: {gen: uniform, low: 0, high: 500, decimals: 2}
            next: label

          label:
            wait: {timeout: 7 days}
            payload:
              customer_id: {gen: entity}
              as_of: {gen: upstream, path: as_of}
              churned:
                gen: when
                condition: upstream.sessions_30d < 5
                then: {gen: boolean, p: 0.6}
                else: {gen: boolean, p: 0.05}

        run: {until: 40 days}
        ```

    === "Builder"

        ```python title="examples/gallery/point_in_time_training_set_builder.py"
        """A point-in-time training set: feature records and the label that follows each,
        builder API.

        The builder version of `point_in_time_training_set.yaml`: five customers, each with a
        feature record every day and, 7 days after each, a label record.

        Needs: nothing
        Run it with: python examples/gallery/point_in_time_training_set_builder.py
        """

        import logging
        from datetime import datetime, timezone

        from desflow import ConsoleEgress, SimulationContext, Wait
        from desflow.values import Template

        UNTIL = 40 * 86400
        CUSTOMERS = 5


        def build() -> SimulationContext:
            """Builds the customers. A blueprint's `count: 5` is five arrivals here, each with
            the key of its customer."""
            app = SimulationContext(
                sim_id="Churn",
                factor=0,
                random_seed=42,
                logical_start_time=datetime(2026, 1, 1, tzinfo=timezone.utc),
            )
            app.add_egress(ConsoleEgress())
            for number in range(1, CUSTOMERS + 1):
                app.add_arrival(
                    f"customers{number}",
                    "constant",
                    value=86400,  # 1 day
                    spawn="features",
                    key=lambda n, number=number: f"customer-{number}",
                )
            features_payload = Template(
                {
                    "customer_id": {"gen": "entity"},
                    "as_of": {"gen": "now"},
                    "sessions_30d": {"gen": "integer", "bounds": [0, 30]},
                    "spend_30d": {"gen": "uniform", "low": 0, "high": 500, "decimals": 2},
                },
                name="tasks.features",
            )
            label_payload = Template(
                {
                    "customer_id": {"gen": "entity"},
                    "as_of": {"gen": "upstream", "path": "as_of"},
                    "churned": {
                        "gen": "when",
                        "condition": "upstream.sessions_30d < 5",
                        "then": {"gen": "boolean", "p": 0.6},
                        "else": {"gen": "boolean", "p": 0.05},
                    },
                },
                name="tasks.label",
            )

            @app.task(name="features", next="label")
            def features(task_id):
                """Gives the features of a customer."""
                return features_payload

            @app.task(name="label", wait=Wait(timeout="7 days"))
            def label(task_id):
                """Says, 7 days later, whether the customer left."""
                return label_payload

            return app


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            build().run(until=UNTIL)
        ```

    === "Low-level"

        ```python title="examples/gallery/point_in_time_training_set_low_level.py"
        """A point-in-time training set: feature records and the label that follows each, low-level API.

        The low-level version of `point_in_time_training_set.yaml`: plain SimPy on a `DynamicRealtimeEnvironment`,
        which publishes each record with `publish_event`. Each draw is made with
        `Sampler.generator(<name>)`, from the random sequence the blueprint's generator at that
        place uses, so the draws are the blueprint's.

        Needs: nothing
        Run it with: python examples/gallery/point_in_time_training_set_low_level.py
        """

        import itertools
        import logging
        from datetime import datetime, timedelta, timezone

        from desflow import ConsoleEgress, DynamicRealtimeEnvironment, Sampler

        UNTIL = 40 * 86400
        START = datetime(2026, 1, 1, tzinfo=timezone.utc)
        ENVIRONMENT = {"logical_start_time": START, "timezone": "UTC"}


        def build(env: DynamicRealtimeEnvironment) -> None:
            """Starts the customers on `env`."""
            sampler = Sampler(seed=42)
            sessions = sampler.generator("tasks.features.payload.sessions_30d")
            spend = sampler.generator("tasks.features.payload.spend_30d")
            few = sampler.generator("tasks.label.payload.churned.then")
            many = sampler.generator("tasks.label.payload.churned.else")
            counts = {"features": 0, "label": 0}

            def customer(key):
                for _ in itertools.count():
                    yield env.timeout(86400)
                    env.process(flow(key))

            def flow(key):
                """The features of a customer now, then the label 7 days later."""
                moment = START + timedelta(seconds=env.now)
                features = {
                    "customer_id": key,
                    "as_of": moment.isoformat(timespec="milliseconds"),
                    "sessions_30d": int(sessions.integers(0, 31)),
                    "spend_30d": round(500 * spend.random(), 2),
                }
                env.publish_event(key, features, task="features", instance=counts["features"])
                counts["features"] += 1
                instance = counts["label"]  # the label waits, so it is queued first
                counts["label"] += 1
                env.publish_event(key, {"status": "queued"}, task="label", instance=instance)
                yield env.timeout(7 * 86400)
                env.publish_event(key, {"status": "started"}, task="label", instance=instance)
                # A customer with few sessions leaves with a high chance
                chance, rng = (0.6, few) if features["sessions_30d"] < 5 else (0.05, many)
                label = {
                    "customer_id": key,
                    "as_of": features["as_of"],
                    "churned": bool(rng.random() < chance),
                }
                env.publish_event(key, label, task="label", instance=instance)


            for number in range(1, 6):
                env.process(customer(f"customer-{number}"))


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
