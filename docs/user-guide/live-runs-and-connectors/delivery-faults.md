# Delivery Fault Settings

Real records do not arrive nicely. A phone was offline and sends an hour of events at once. A program sends a message twice. A device has the wrong time. Can your pipeline cope? desflow can make these **delivery faults** on purpose, and it keeps the right records beside the bad ones, so you can check.

---

## What Can Go Wrong

| Fault | What the sink receives | Other settings |
|---|---|---|
| `drop` | nothing: the record is missing | |
| `repeat` | the record and `times` extra copies of it | `times`, 1 by default |
| `delay` | the record later, so out of order, with the time it was made unchanged | `seconds` |
| `null_field` | the record with some fields set to null | `fields`, a list of names |
| `shift_time` | the record with a wrong `timestamp`; `sim_ts` stays right | `seconds`, earlier when negative |
| `change_value` | the record, then a second one with the same key and other values, as a correction | `fields`, each with its new value |

Each fault has a `rate`, the share of the records it hits. 0.02 is one in fifty. A record gets one fault at most. A time such as `-1 h` can have a unit, but the numbers inside a generator are plain seconds: `{gen: uniform, low: 3600, high: 21600}` is one to six hours.

**The shop itself does not change.** Only one sink gets the bad records. Put a second sink without faults beside it, and you have the truth to compare with. No record says that it is faulty. To find the faulty ones, compare the two sinks by the id in your payload, such as `order_id`, or the order and the line of an item: an id that is missing was dropped, and one that comes twice was repeated or corrected. The `key` works only when each entity writes one record, because the items of an order share its key. [A script](../../how-to/analysis/test-on-faulty-records.md#check-the-result) names the fault of each order in this way, also the late ones and those with a wrong time.

**A wrong type is not among the faults**, nor is a field that is missing, or text that cannot be parsed. To test these, let the model write them: `total: {gen: one_of, choices: [12.5, twelve, null]}` gives a number, a text or nothing. Every sink then gets the same value.

---

## Give a Sink Its Faults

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

## Choose Which Records Can Be Faulted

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

    ```python title="docs/snippets/pages/scenario_forms.py:streams-builder"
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

    ```python title="docs/snippets/pages/scenario_forms.py:streams-low-level"
    faults = Faults(
        streams=["event", "telemetry"],
        drop=Drop(rate=0.05),
        # Three in all: the record and two copies
        repeat=Repeat(rate=0.05, times=2),
        report_interval="10 min",
    )
    rng = sampler.generator("faults.monitor")
    env.setup_egress(
        [ConsoleEgress()], faults=[SinkFaults("monitor", faults, sim_id="Shop", rng=rng)]
    )
    ```

`report_interval` says how often the run counts its faults, 60 seconds by default. Look for `system.faults.<name>.dropped`, `repeated`, `delayed`, `nulled`, `shifted` and `changed`.

---

## Switch a Fault On and Off

A network is not slow all day. The rate of each fault is a [path](live-parameters.md#find-the-path), `<sim_id>.faults.<name>.<fault>.rate`, so a scenario can change it:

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

Start with `rate: 0`, and nothing happens until then. A message from outside or the page of the [server](../../server/index.md) can change it as well. If the sink has no `name`, use its place in the list, from 0.

---

## Check a Pipeline Against the Truth

Run your pipeline on `received_*.jsonl`, and compare the result with the right answer from `sent_*.jsonl`. [Test a Data Pipeline](../../how-to/analysis/test-on-faulty-records.md) does this step by step.

**The clean copy does not hold the corrections of `change_value`.** It has the value from before. So a pipeline that rightly keeps the last record of each key differs from it at the corrected keys. When you compare values and not only counts, leave `change_value` out, or compare those keys apart: they are the ones that come twice with different values.

**`shift_time` puts a record into another hour.** A right pipeline that counts by `timestamp` then differs from the clean copy too. Count by `sim_ts`, which stays right, or leave those keys out of the comparison.

Did your monitoring notice the slow network? A sink with `when: labels` says when it really was:

<!-- records: faults-labels -->
```text
{"stream_type": "label", "sim_ts": 1200.0, "timestamp": "2026-01-05T09:20:00.000+00:00", "path": "Shop.faults.pipeline.delay.rate", "old": 0.0, "new": 0.3, "label": {"fault": "delay", "sink": "pipeline"}}
{"stream_type": "label", "sim_ts": 1800.0, "timestamp": "2026-01-05T09:30:00.000+00:00", "path": "Shop.faults.pipeline.delay.rate", "old": 0.3, "new": 0.0, "label": {"fault": "delay", "sink": "pipeline"}}
```

---

## Good to Know

- **Faults repeat with the seed**, and nothing else in the run changes.
- **A late record waits in simulated time**, and others overtake it. What still waits at the end is sent then.
- **Faults begin after the warm-up.**
- **A table with [`upsert_keys`](../../how-to/storage-and-tables/iceberg-tables.md#replace-rows-instead-of-adding) hides a repeated record**, because the second one replaces the first.
- **A preview shows no faults.** `desflow run --sample` and `--stdout` print every record once.
- **Some records are never hit:** labels, the trace, the counts of the faults, `lag_seconds`, and the log of [decisions](../tasks-and-processes/decisions.md). A sink for labels or the trace takes no faults, and neither does OpenTelemetry.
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

    The whole file is [`examples/yaml/faults.yaml`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/yaml/faults.yaml).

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

    The whole file is [`examples/builder/faults_example.py`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/builder/faults_example.py).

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

    The whole file is [`examples/low-level/faults_example.py`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/low-level/faults_example.py).
