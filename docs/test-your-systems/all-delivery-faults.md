# Delivery Faults

A sink can receive faulty records on purpose, to test how a pipeline handles them: records that are late, repeated, missing or changed. These are **delivery faults**. A second sink without faults holds the correct records for the comparison.

---

## Fault Types

| Fault | What the sink receives | Other settings |
|---|---|---|
| `drop` | nothing: the record is missing | |
| `repeat` | the record and `times` extra copies of it | `times`, 1 by default |
| `delay` | the record later, so out of order, with the time it was made unchanged | `seconds` |
| `null_field` | the record with some fields set to null | `fields`, a list of names |
| `shift_time` | the record with a wrong `timestamp`; `sim_ts` stays right | `seconds`, earlier when negative |
| `change_value` | the record, then a second one with the same key and other values, as a correction | `fields`, each with its new value |

Each fault has a `rate`, the share of the records it hits. 0.02 is one in fifty. A record gets one fault at most. A time such as `-1 h` can have a unit, but the numbers inside a generator are plain seconds: `{gen: uniform, low: 3600, high: 21600}` is one to six hours.

**The shop itself does not change.** Only the sink with `faults` gets the faulty records. No record says that it is faulty. To find the faulty ones, compare the two sinks by the id in your payload, such as `order_id`, or the order and the line of an item: an id that is missing was dropped, and one that comes twice was repeated or corrected. The `key` works only when each entity writes one record, because the items of an order share its key. [A script](test-a-data-pipeline.md#check-the-result) names the fault of each order in this way, also the late ones and those with a wrong time.

**A wrong type is not among the faults**, nor is a field that is missing, or text that cannot be parsed. To test these, let the model write them: `total: {gen: one_of, choices: [12.5, twelve, null]}` gives a number, a text or nothing. Every sink then gets the same value.

---

## Configure the Faults

The first sink writes what was sent, and the second what your pipeline would get:

=== "YAML"

    ```yaml title="examples/yaml/faults.yaml:faults"
    egress:
      # What the shop sent: every record once, in order
      - type: Jsonl
        config: {default_path: data/faults/sent.jsonl}
      # What the pipeline receives
      - type: Jsonl
        name: pipeline
        config: {default_path: data/faults/received.jsonl}
        faults:
          where: record.value.event_type == 'order_packed'
          drop: {rate: 0.02}
          repeat: {rate: 0.03}
          # No record is late until the scenario raises the rate
          delay:
            rate: 0
            seconds: {gen: uniform, low: 60, high: 300}
          null_field: {rate: 0.02, fields: [weight]}
          shift_time: {rate: 0.01, seconds: -1 h}
          # A second record with the same key and another weight, as a correction
          change_value:
            rate: 0.02
            fields:
              weight: {gen: uniform, low: 1, high: 5}
      # When each fault began and ended
      - type: Jsonl
        config: {default_path: data/faults/labels.jsonl}
        when: labels
    ```

=== "Builder"

    Each fault has a class of its own. `where` is a function of the record, and a setting that is drawn for each record is a `generator`:

    ```python title="examples/builder/faults_example.py:faults"
    def is_packed(record):
        """Only a finished order can be faulted."""
        return record["value"].get("event_type") == "order_packed"


    FAULTS = Faults(
        where=is_packed,
        drop=Drop(rate=0.02),
        repeat=Repeat(rate=0.03),
        # No record is late until the scenario raises the rate
        delay=Delay(rate=0, seconds=generator({"gen": "uniform", "low": 60, "high": 300})),
        null_field=NullField(rate=0.02, fields=["weight"]),
        shift_time=ShiftTime(rate=0.01, seconds="-1 h"),
        # A second record with the same key and another weight, as a correction
        change_value=ChangeValue(
            rate=0.02,
            fields={"weight": generator({"gen": "uniform", "low": 1, "high": 5})},
        ),
    )

    app = (
        SimulationContext(
            sim_id="Shop",
            factor=0,
            random_seed=42,
            logical_start_time=datetime(2026, 1, 5, 9, tzinfo=timezone.utc),
        )
        # What the shop sent: every record once, in order
        .add_egress(JsonlStorageEgress(default_path="data/faults/sent.jsonl"))
        # What the pipeline receives
        .add_egress(
            JsonlStorageEgress(default_path="data/faults/received.jsonl"),
            name="pipeline",
            faults=FAULTS,
        )
        # When each fault began and ended
        .add_egress(
            JsonlStorageEgress(default_path="data/faults/labels.jsonl"), when="labels"
        )
    ```

=== "Low-level"

    `setup_egress` takes the faults in `faults`, one `SinkFaults` or None for each sink by position. A setting that is drawn is a function:

    ```python title="examples/low-level/faults_example.py:faults"
    def is_packed(record):
        """Only a finished order can be faulted."""
        return record["value"].get("event_type") == "order_packed"


    def pipeline_faults(sampler):
        """The faults of the second sink. A setting that is drawn is a function."""
        late = sampler.generator("egress.1.faults.delay.seconds")
        weight = sampler.generator("egress.1.faults.change_value.fields.weight")
        return SinkFaults(
            "pipeline",
            Faults(
                where=is_packed,
                drop=Drop(rate=0.02),
                repeat=Repeat(rate=0.03),
                # No record is late until the scenario raises the rate
                delay=Delay(rate=0, seconds=lambda rng: late.uniform(60, 300)),
                null_field=NullField(rate=0.02, fields=["weight"]),
                shift_time=ShiftTime(rate=0.01, seconds="-1 h"),
                # A second record with the same key and another weight, as a correction
                change_value=ChangeValue(
                    rate=0.02, fields={"weight": lambda rng: float(weight.uniform(1, 5))}
                ),
            ),
            sim_id="Shop",
            rng=sampler.generator("faults.pipeline"),
        )


    def add_sinks(env, sampler):
        env.setup_egress(
            [
                # What the shop sent: every record once, in order
                JsonlStorageEgress(default_path="data/faults/sent.jsonl"),
                # What the pipeline receives
                JsonlStorageEgress(default_path="data/faults/received.jsonl"),
                # When each fault began and ended
                JsonlStorageEgress(default_path="data/faults/labels.jsonl"),
            ],
            labels=[False, False, True],
            faults=[None, pipeline_faults(sampler), None],
        )
    ```

Three orders from the second sink. One has lost its weight, one came twice, and one was corrected by a second record:

<!-- records: faults-received -->
```text
{"sim_ts": 117.07709156584856, "timestamp": "2026-01-05T09:01:57.077+00:00", "key": "orders-36", "event_type": "order_packed", "weight": null}
{"sim_ts": 150.03316127440496, "timestamp": "2026-01-05T09:02:30.033+00:00", "key": "orders-45", "event_type": "order_packed", "weight": 2.1433403993180606}
{"sim_ts": 150.03316127440496, "timestamp": "2026-01-05T09:02:30.033+00:00", "key": "orders-45", "event_type": "order_packed", "weight": 2.1433403993180606}
{"sim_ts": 29.62160688204782, "timestamp": "2026-01-05T09:00:29.621+00:00", "key": "orders-8", "event_type": "order_packed", "weight": 1.3391320430886458}
{"sim_ts": 29.62160688204782, "timestamp": "2026-01-05T09:00:29.621+00:00", "key": "orders-8", "event_type": "order_packed", "weight": 2.616027023106612}
```

---

## Select Records

`where` picks the records, as in the example above, where only finished orders are hit. Normally only events get faults. The numbers of planted faults, `system.faults.*`, are telemetry, which a file sink leaves out. Read them from another sink, such as the console. With `streams`, telemetry can get faults too:

=== "YAML"

    ```yaml title="docs/snippets/yaml/fault_streams.yaml:faults"
    egress:
      - type: Console
        name: monitor
        faults:
          streams: [event, telemetry]
          drop: {rate: 0.05}
          # Three in all: the record and two copies
          repeat: {rate: 0.05, times: 2}
          report_interval: 10 min
    ```

=== "Builder"

    ```python title="docs/snippets/full/delivery-faults/fault_streams.py:faults"
    app.add_egress(
        ConsoleEgress(),
        name="monitor",
        faults=Faults(
            streams=["event", "telemetry"],
            drop=Drop(rate=0.05),
            # Three in all: the record and two copies
            repeat=Repeat(rate=0.05, times=2),
            report_interval="10 min",
        ),
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/full/delivery-faults/fault_streams_low_level.py:faults"
    faults = Faults(
        streams=["event", "telemetry"],
        drop=Drop(rate=0.05),
        # Three in all: the record and two copies
        repeat=Repeat(rate=0.05, times=2),
        report_interval="10 min",
    )
    rng = sampler.generator("faults.monitor")
    env.setup_egress(
        [ConsoleEgress()],
        faults=[SinkFaults("monitor", faults, sim_id="Shop", rng=rng)],
    )
    ```

`report_interval` says how often the run counts its faults, 60 seconds by default. Look for `system.faults.<name>.dropped`, `repeated`, `delayed`, `nulled`, `shifted` and `changed`.

---

## Change a Fault Rate During a Run

The rate of each fault is a [path](../run-live/change-values-live.md#find-the-path), `<sim_id>.faults.<name>.<fault>.rate`, so a scenario can change it:

=== "YAML"

    ```yaml title="examples/yaml/faults.yaml:schedule"
    scenario:
      # The network is slow for ten minutes
      - {at: 20 min, path: Shop.faults.pipeline.delay.rate, value: 0.3}
      - {at: 30 min, path: Shop.faults.pipeline.delay.rate, value: 0}
    ```

=== "Builder"

    ```python title="examples/builder/faults_example.py:schedule"
    # The network is slow for ten minutes
    app.add_step(at="20 min", path="Shop.faults.pipeline.delay.rate", value=0.3)
    app.add_step(at="30 min", path="Shop.faults.pipeline.delay.rate", value=0)
    ```

=== "Low-level"

    ```python title="examples/low-level/faults_example.py:schedule"
    # The network is slow for ten minutes
    SCHEDULE = [
        Step(at=1200, path="Shop.faults.pipeline.delay.rate", value=0.3),
        Step(at=1800, path="Shop.faults.pipeline.delay.rate", value=0),
    ]
    ```

Start with `rate: 0`, and nothing happens until then. A message from outside or the page of the [server](../server/index.md) can change it as well. If the sink has no `name`, use its place in the list, from 0.

---

## Compare with the Correct Records

Run your pipeline on `received_*.jsonl`, and compare the result with the right answer from `sent_*.jsonl`. The page [Data Pipeline Tests](test-a-data-pipeline.md) does this step by step.

**The clean copy does not hold the corrections of `change_value`.** It has the value from before. So a pipeline that rightly keeps the last record of each key differs from it at the corrected keys. When you compare values and not only counts, leave `change_value` out, or compare those keys apart: they are the ones that come twice with different values.

**`shift_time` puts a record into another hour.** A right pipeline that counts by `timestamp` then differs from the clean copy too. Count by `sim_ts`, which stays right, or leave those keys out of the comparison.

A sink with `when: labels` records when each change of a rate took effect, to compare with the output of a monitor:

<!-- records: faults-labels -->
```text
{"stream_type": "label", "sim_ts": 1200.0, "timestamp": "2026-01-05T09:20:00.000+00:00", "path": "Shop.faults.pipeline.delay.rate", "old": 0.0, "new": 0.3, "label": {"fault": "delay", "sink": "pipeline"}}
{"stream_type": "label", "sim_ts": 1800.0, "timestamp": "2026-01-05T09:30:00.000+00:00", "path": "Shop.faults.pipeline.delay.rate", "old": 0.3, "new": 0.0, "label": {"fault": "delay", "sink": "pipeline"}}
```

---

## Rules and Limits

- **Faults repeat with the seed**, and nothing else in the run changes.
- **A late record waits in simulated time**, and others overtake it. What still waits at the end is sent then.
- **Faults begin after the warm-up.**
- **A table with [`upsert_keys`](../generate-and-send-data/write-records-out/write-to-iceberg-tables.md#replace-rows-instead-of-adding) hides a repeated record**, because the second one replaces the first.
- **A preview shows no faults.** `desflow run --sample` and `--stdout` print every record once.
- **Some records are never hit:** labels, the trace, the counts of the faults, `lag_seconds`, and the log of [decisions](../build-a-model/custom-logic-in-code/external-decisions.md). A sink for labels or the trace takes no faults, and neither does OpenTelemetry.
- **If rates add up to more than 1** after a change, they are made smaller to fit, with a warning.

---

## Example: Delivery Faults

The shop of this page runs for an hour and packs 1,454 orders. The pipeline misses 21 of them, 27 have no weight, and 81 come more than once, as copies or corrections. It needs no other service and ends on its own.

=== "YAML"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install "desflow[parquet]"

        # 2. Download the example
        desflow examples get faults --api yaml
        cd faults/yaml

        # 3. Run it
        desflow run faults.yaml
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install "desflow[parquet]"

        # 2. Download the example
        desflow examples get faults --api yaml
        cd faults/yaml

        # 3. Run it
        desflow run faults.yaml
        ```

    The whole file is in [Full Files](#full-files).

=== "Builder"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install "desflow[parquet]"

        # 2. Download the example
        desflow examples get faults --api builder
        cd faults/builder

        # 3. Run it
        uv run --no-project --with "desflow[parquet]" faults_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install "desflow[parquet]"

        # 2. Download the example
        desflow examples get faults --api builder
        cd faults/builder

        # 3. Run it
        python faults_example.py
        ```

    The whole file is in [Full Files](#full-files).

=== "Low-level"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install "desflow[parquet]"

        # 2. Download the example
        desflow examples get faults --api low-level
        cd faults/low-level

        # 3. Run it
        uv run --no-project --with "desflow[parquet]" faults_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install "desflow[parquet]"

        # 2. Download the example
        desflow examples get faults --api low-level
        cd faults/low-level

        # 3. Run it
        python faults_example.py
        ```

    The whole file is in [Full Files](#full-files).

---

## Full Files

??? example "Example: Delivery Faults"

    === "YAML"

        ```yaml title="examples/yaml/faults.yaml"
        # Delivery faults: records that arrive late, twice, damaged or not at all, in YAML.
        #
        # The YAML version of faults_example.py, which --api builder downloads. Two sinks
        # receive the orders a shop packs in one hour. The files sent_*.jsonl hold every
        # record once and in order. received_*.jsonl hold what a pipeline would get: of the
        # finished orders, some are missing, repeated, corrected later or lack their weight,
        # and some have a wrong timestamp. From 20 to 30 minutes three in ten also arrive up
        # to 5 minutes late.
        # labels_*.jsonl say when each fault began and ended.
        #
        # Needs no containers. Runs unpaced and ends after 1 simulation hour.
        # Run it from its folder with: desflow run faults.yaml

        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-05T09:00:00Z

        egress:
          # What the shop sent: every record once, in order
          - type: Jsonl
            config: {default_path: data/faults/sent.jsonl}
          # What the pipeline receives
          - type: Jsonl
            name: pipeline
            config: {default_path: data/faults/received.jsonl}
            faults:
              where: record.value.event_type == 'order_packed'
              drop: {rate: 0.02}
              repeat: {rate: 0.03}
              # No record is late until the scenario raises the rate
              delay:
                rate: 0
                seconds: {gen: uniform, low: 60, high: 300}
              null_field: {rate: 0.02, fields: [weight]}
              shift_time: {rate: 0.01, seconds: -1 h}
              # A second record with the same key and another weight, as a correction
              change_value:
                rate: 0.02
                fields:
                  weight: {gen: uniform, low: 1, high: 5}
          # When each fault began and ended
          - type: Jsonl
            config: {default_path: data/faults/labels.jsonl}
            when: labels

        resources:
          packers: {current_cap: 2}

        services:
          packing: {dist: gamma, shape: 4, scale: 1}

        arrivals:
          orders: {dist: exponential, rate: 0.4, spawn: pack}

        tasks:
          pack:
            service: packing
            resource: packers
            payload:
              event_type: order_packed
              weight: {gen: uniform, low: 1, high: 5}

        scenario:
          # The network is slow for ten minutes
          - {at: 20 min, path: Shop.faults.pipeline.delay.rate, value: 0.3}
          - {at: 30 min, path: Shop.faults.pipeline.delay.rate, value: 0}

        run: {until: 1 h}
        ```

    === "Builder"

        ```python title="examples/builder/faults_example.py"
        """Delivery faults: records that arrive late, twice, damaged or not at all, builder API.

        The builder version of `yaml/faults.yaml`. Two sinks receive the orders a shop packs
        in one hour. The files sent_*.jsonl hold every record once and in order.
        received_*.jsonl hold what a pipeline would get: of the finished orders, some are
        missing, repeated, corrected later or lack their weight, and some have a wrong
        timestamp. From 20 to 30 minutes three in ten also arrive up to 5 minutes late.
        labels_*.jsonl say when each fault began and ended.

        Needs no containers. Runs unpaced and ends after 1 simulation hour.
        """

        import logging
        from datetime import datetime, timezone

        from desflow import (
            ChangeValue,
            Delay,
            Drop,
            Faults,
            JsonlStorageEgress,
            NullField,
            Repeat,
            ShiftTime,
            SimulationContext,
        )
        from desflow.values import Template, generator

        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
            datefmt="%H:%M:%S",
        )


        def is_packed(record):
            """Only a finished order can be faulted."""
            return record["value"].get("event_type") == "order_packed"


        FAULTS = Faults(
            where=is_packed,
            drop=Drop(rate=0.02),
            repeat=Repeat(rate=0.03),
            # No record is late until the scenario raises the rate
            delay=Delay(rate=0, seconds=generator({"gen": "uniform", "low": 60, "high": 300})),
            null_field=NullField(rate=0.02, fields=["weight"]),
            shift_time=ShiftTime(rate=0.01, seconds="-1 h"),
            # A second record with the same key and another weight, as a correction
            change_value=ChangeValue(
                rate=0.02,
                fields={"weight": generator({"gen": "uniform", "low": 1, "high": 5})},
            ),
        )

        app = (
            SimulationContext(
                sim_id="Shop",
                factor=0,
                random_seed=42,
                logical_start_time=datetime(2026, 1, 5, 9, tzinfo=timezone.utc),
            )
            # What the shop sent: every record once, in order
            .add_egress(JsonlStorageEgress(default_path="data/faults/sent.jsonl"))
            # What the pipeline receives
            .add_egress(
                JsonlStorageEgress(default_path="data/faults/received.jsonl"),
                name="pipeline",
                faults=FAULTS,
            )
            # When each fault began and ended
            .add_egress(
                JsonlStorageEgress(default_path="data/faults/labels.jsonl"), when="labels"
            )
            .add_resource("packers", current_cap=2)
            .add_service("packing", dist="gamma", shape=4, scale=1)
            .add_arrival("orders", dist="exponential", rate=0.4)
        )

        # The network is slow for ten minutes
        app.add_step(at="20 min", path="Shop.faults.pipeline.delay.rate", value=0.3)
        app.add_step(at="30 min", path="Shop.faults.pipeline.delay.rate", value=0)


        packed = Template(
            {
                "event_type": "order_packed",
                "weight": {"gen": "uniform", "low": 1, "high": 5},
            },
            name="tasks.pack",
        )


        @app.task(service_id="packing", resource_id="packers")
        def pack(task_id, context):
            """Packs one order."""
            return packed


        @app.arrival_loop("orders")
        def order_loop(context):
            while True:
                entity = yield context.wait_for_arrival("orders")
                context.spawn(pack(context.next_instance("pack"), context, entity=entity))


        def run():
            """Runs one simulation hour."""
            app.run(until="1 h")


        if __name__ == "__main__":
            run()
        ```

    === "Low-level"

        ```python title="examples/low-level/faults_example.py"
        """Delivery faults: records that arrive late, twice, damaged or not at all, low-level API.

        The low-level version of `builder/faults_example.py`. Two sinks receive the orders a
        shop packs in one hour. The files sent_*.jsonl hold every record once and in order.
        received_*.jsonl hold what a pipeline would get: of the finished orders, some are
        missing, repeated, corrected later or lack their weight, and some have a wrong
        timestamp. From 20 to 30 minutes three in ten also arrive up to 5 minutes late.
        labels_*.jsonl say when each fault began and ended.

        Needs no containers. Runs unpaced and ends after 1 simulation hour.
        """

        import itertools
        import logging
        from datetime import datetime, timezone

        from desflow import (
            CapacityConfig,
            ChangeValue,
            Delay,
            DistributionConfig,
            Drop,
            DynamicRealtimeEnvironment,
            DynamicResource,
            Faults,
            JsonlStorageEgress,
            NullField,
            Repeat,
            Sampler,
            ShiftTime,
            SimParameter,
            SinkFaults,
            Step,
            run_scenario,
        )

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )

        START = datetime(2026, 1, 5, 9, tzinfo=timezone.utc)
        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.4)},
            service={"packing": DistributionConfig(dist="gamma", shape=4, scale=1)},
            resources={"packers": CapacityConfig(current_cap=2)},
        )


        def is_packed(record):
            """Only a finished order can be faulted."""
            return record["value"].get("event_type") == "order_packed"


        def pipeline_faults(sampler):
            """The faults of the second sink. A setting that is drawn is a function."""
            late = sampler.generator("egress.1.faults.delay.seconds")
            weight = sampler.generator("egress.1.faults.change_value.fields.weight")
            return SinkFaults(
                "pipeline",
                Faults(
                    where=is_packed,
                    drop=Drop(rate=0.02),
                    repeat=Repeat(rate=0.03),
                    # No record is late until the scenario raises the rate
                    delay=Delay(rate=0, seconds=lambda rng: late.uniform(60, 300)),
                    null_field=NullField(rate=0.02, fields=["weight"]),
                    shift_time=ShiftTime(rate=0.01, seconds="-1 h"),
                    # A second record with the same key and another weight, as a correction
                    change_value=ChangeValue(
                        rate=0.02, fields={"weight": lambda rng: float(weight.uniform(1, 5))}
                    ),
                ),
                sim_id="Shop",
                rng=sampler.generator("faults.pipeline"),
            )


        def add_sinks(env, sampler):
            env.setup_egress(
                [
                    # What the shop sent: every record once, in order
                    JsonlStorageEgress(default_path="data/faults/sent.jsonl"),
                    # What the pipeline receives
                    JsonlStorageEgress(default_path="data/faults/received.jsonl"),
                    # When each fault began and ended
                    JsonlStorageEgress(default_path="data/faults/labels.jsonl"),
                ],
                labels=[False, False, True],
                faults=[None, pipeline_faults(sampler), None],
            )


        # The network is slow for ten minutes
        SCHEDULE = [
            Step(at=1200, path="Shop.faults.pipeline.delay.rate", value=0.3),
            Step(at=1800, path="Shop.faults.pipeline.delay.rate", value=0),
        ]


        def pack(env, sampler, packers, weights, key, task_id):
            """Packs one order."""
            path_id = "Shop.service.packing"

            def publish(value):
                env.publish_event(key, value, task="pack", instance=task_id)

            publish(
                {"path_id": path_id, "sim_id": "Shop", "service": "packing", "status": "queued"}
            )
            with packers.request() as request:
                yield request
                publish(
                    {
                        "path_id": path_id,
                        "sim_id": "Shop",
                        "service": "packing",
                        "status": "started",
                    }
                )
                yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
                publish({"event_type": "order_packed", "weight": float(weights.uniform(1, 5))})


        def order_generator(env, sampler, packers):
            gap = env.registry.get_config("Shop.arrival.orders")
            weights = sampler.generator("tasks.pack.payload.weight")
            for number in itertools.count(1):
                yield env.timeout(sampler.sample(gap))
                key = f"orders-{number}"
                env.process(pack(env, sampler, packers, weights, key, number - 1))


        def build(env):
            return DynamicResource(env, "Shop", "packers")


        def processes(env, sampler, packers):
            """The arrivals and the schedule, in the builder's order."""
            return [
                order_generator(env, sampler, packers),
                run_scenario(env, SCHEDULE, until=3600),
            ]


        def run():
            """Runs one simulation hour."""
            env = DynamicRealtimeEnvironment(factor=0, logical_start_time=START)
            env.registry.register_sim_parameter(PARAMS)
            sampler = Sampler(seed=42)
            add_sinks(env, sampler)
            packers = build(env)
            for process in processes(env, sampler, packers):
                env.process(process)
            try:
                env.run(until=3600)
            finally:
                env.teardown()


        if __name__ == "__main__":
            run()
        ```

??? example "Select Records"

    === "YAML"

        ```yaml title="docs/snippets/yaml/fault_streams.yaml"
        # A sink whose events and statistics can both arrive three times or not at all.
        # Run it with: desflow run fault_streams.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        resources:
          packers: {current_cap: 1}

        services:
          packing: {dist: constant, value: 1.5}

        arrivals:
          orders: {dist: exponential, rate: 0.5, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload: {event_type: order_packed}

        stats: basic

        egress:
          - type: Console
            name: monitor
            faults:
              streams: [event, telemetry]
              drop: {rate: 0.05}
              # Three in all: the record and two copies
              repeat: {rate: 0.05, times: 2}
              report_interval: 10 min

        run: {until: 1 hour}
        ```

    === "Builder"

        ```python title="docs/snippets/full/delivery-faults/fault_streams.py"
        """A sink whose events and statistics can both arrive three times or not at all, builder
        API.

        Run it with: python fault_streams.py
        """

        import logging

        from desflow import ConsoleEgress, Drop, Faults, Repeat, SimulationContext

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_resource("packers", current_cap=1)
        app.add_service("packing", dist="constant", value=1.5)
        app.add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")
        app.with_stats("basic")

        app.add_egress(
            ConsoleEgress(),
            name="monitor",
            faults=Faults(
                streams=["event", "telemetry"],
                drop=Drop(rate=0.05),
                # Three in all: the record and two copies
                repeat=Repeat(rate=0.05, times=2),
                report_interval="10 min",
            ),
        )


        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id):
            return {"event_type": "order_packed"}


        if __name__ == "__main__":
            # The text goes to the log, which Python shows only when it is set up
            logging.basicConfig(level=logging.INFO, format="%(message)s")
            app.run(until="1 hour")
        ```

    === "Low-level"

        ```python title="docs/snippets/full/delivery-faults/fault_streams_low_level.py"
        """A sink whose events and statistics can both arrive three times or not at all,
        low-level API.

        Run it with: python fault_streams_low_level.py
        """

        import itertools
        import logging

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            Drop,
            DynamicRealtimeEnvironment,
            DynamicResource,
            Faults,
            Repeat,
            Sampler,
            SimParameter,
            SimulationContext,
            SinkFaults,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
            service={"packing": DistributionConfig(dist="constant", value=1.5)},
            resources={"packers": CapacityConfig(current_cap=1)},
        )


        def pack_order(env, sampler, packers, key, task_id):
            """One order: it waits for a packer, is packed, and reports each step."""
            path = "Shop.service.packing"

            def publish(value):
                env.publish_event(key, value, task="pack_order", instance=task_id)

            step = {"path_id": path, "sim_id": "Shop", "service": "packing"}
            publish({**step, "status": "queued"})
            env.stats.task_queued("pack_order", task_id)
            with packers.request() as request:
                yield request
                publish({**step, "status": "started"})
                env.stats.task_started("pack_order", task_id)
                yield env.timeout(sampler.sample(env.registry.get_config(path)))
                publish({"event_type": "order_packed"})
                env.stats.task_finished("pack_order", task_id)


        def orders(env, sampler, packers):
            gap = env.registry.get_config("Shop.arrival.orders")
            for task_id in itertools.count():
                yield env.timeout(sampler.sample(gap))
                env.process(pack_order(env, sampler, packers, f"orders-{task_id + 1}", task_id))


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            packers = DynamicResource(env, "Shop", "packers")
            return [env.process(orders(env, sampler, packers))]


        # The desflow commands run this context, which has no sink of its own
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            # The text goes to the log, which Python shows only when it is set up
            logging.basicConfig(level=logging.INFO, format="%(message)s")
            env = DynamicRealtimeEnvironment(factor=0)
            sampler = Sampler(seed=42)
            faults = Faults(
                streams=["event", "telemetry"],
                drop=Drop(rate=0.05),
                # Three in all: the record and two copies
                repeat=Repeat(rate=0.05, times=2),
                report_interval="10 min",
            )
            rng = sampler.generator("faults.monitor")
            env.setup_egress(
                [ConsoleEgress()],
                faults=[SinkFaults("monitor", faults, sim_id="Shop", rng=rng)],
            )
            env.setup_stats("Shop", "basic")
            model(env, sampler)
            try:
                env.run(until=3600)
            finally:
                env.teardown()
        ```
