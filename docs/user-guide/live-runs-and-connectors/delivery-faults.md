# Delivery Faults

This page shows how to make one sink receive records late, more than once, damaged or not at all, while the other sinks receive every record once and in order.

---

## What It Is

Records rarely reach a pipeline as they were sent. A phone was offline and sends an hour of events at once. A producer sends a message again after a timeout. A device has a wrong clock. A pipeline should give the right result in spite of this, and a test needs data in which it happens, together with the truth to compare with.

A sink with `faults` gives you that data. Each fault has a `rate`, the share of the records it takes:

| Fault | What the sink receives | Other settings |
|---|---|---|
| `drop` | nothing: the record is missing | |
| `repeat` | the record and `times` extra copies of it | `times`, 1 by default |
| `delay` | the record later, so out of order, with the time it was made unchanged | `seconds` |
| `null_field` | the record with some fields set to null | `fields`, a list of names |
| `shift_time` | the record with a wrong `timestamp`; `sim_ts` stays right | `seconds`, earlier when negative |
| `change_value` | the record, then a second one with the same key and other values, as a correction | `fields`, each with its new value |

The model does not notice any of this. Its queues, statistics and other sinks are the same with and without faults, so a sink with no faults, beside it, holds what really happened.

---

## How to Use It

### Give a Sink Its Faults

This shop sends its records to two sinks. The files `data/faults/sent_*.jsonl` hold each record as it was sent, and the files `data/faults/received_*.jsonl` hold what a pipeline would get. There are several of each, because a file sink writes [one file for each batch](egress.md#parquet-and-json-lines). The second sink has a `name`, which the parts below use:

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

    A setting that is drawn for each record is a `generator`:

    ```python title="examples/builder/faults_example.py:faults"
    FAULTS = {
        "where": "record.value.event_type == 'order_packed'",
        "drop": {"rate": 0.02},
        "repeat": {"rate": 0.03},
        # No record is late until the scenario raises the rate
        "delay": {
            "rate": 0,
            "seconds": generator({"gen": "uniform", "low": 60, "high": 300}),
        },
        "null_field": {"rate": 0.02, "fields": ["weight"]},
        "shift_time": {"rate": 0.01, "seconds": "-1 h"},
        # A second record with the same key and another weight, as a correction
        "change_value": {
            "rate": 0.02,
            "fields": {"weight": generator({"gen": "uniform", "low": 1, "high": 5})},
        },
    }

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
    def pipeline_faults(sampler):
        """The faults of the second sink. A setting that is drawn is a function."""
        late = sampler.generator("egress.1.faults.delay.seconds")
        weight = sampler.generator("egress.1.faults.change_value.fields.weight")
        return SinkFaults(
            "pipeline",
            {
                "where": "record.value.event_type == 'order_packed'",
                "drop": {"rate": 0.02},
                "repeat": {"rate": 0.03},
                # No record is late until the scenario raises the rate
                "delay": {"rate": 0, "seconds": lambda rng: late.uniform(60, 300)},
                "null_field": {"rate": 0.02, "fields": ["weight"]},
                "shift_time": {"rate": 0.01, "seconds": "-1 h"},
                # A second record with the same key and another weight, as a correction
                "change_value": {
                    "rate": 0.02,
                    "fields": {"weight": lambda rng: float(weight.uniform(1, 5))},
                },
            },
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

`seconds` is a number, a duration such as `5 min`, or a generator. A record gets one fault at most, so the rates add up to 1 or less.

Three orders of the run show what a pipeline has to deal with. The first lost its weight, the second came twice, and the third was corrected by a second record:

<!-- records: faults-received -->
```text
{"sim_ts": 117.07709156584856, "timestamp": "2026-01-05T09:01:57.077+00:00", "key": "orders-36", "event_type": "order_packed", "weight": null}
{"sim_ts": 150.03316127440496, "timestamp": "2026-01-05T09:02:30.033+00:00", "key": "orders-45", "event_type": "order_packed", "weight": 2.1433403993180606}
{"sim_ts": 150.03316127440496, "timestamp": "2026-01-05T09:02:30.033+00:00", "key": "orders-45", "event_type": "order_packed", "weight": 2.1433403993180606}
{"sim_ts": 29.62160688204782, "timestamp": "2026-01-05T09:00:29.621+00:00", "key": "orders-8", "event_type": "order_packed", "weight": 1.3391320430886458}
{"sim_ts": 29.62160688204782, "timestamp": "2026-01-05T09:00:29.621+00:00", "key": "orders-8", "event_type": "order_packed", "weight": 2.616027023106612}
```

### Choose Which Records Can Be Faulted

`where` limits the faults to the records it is true for. It is an expression over the record, as [`when`](egress.md#choose-what-each-sink-gets) takes one, or a function in the builder and the low-level API. In the shop it names the finished orders, so the `queued` and `started` records always arrive.

Only events are faulted unless `streams` says otherwise. This sink loses and repeats statistics too, and says every 10 minutes how many:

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

    `add_egress(faults={...})` takes the same keys, as in [Give a Sink Its Faults](#give-a-sink-its-faults).

=== "Low-level"

    `SinkFaults` takes the same keys, as in [Give a Sink Its Faults](#give-a-sink-its-faults).

### Switch a Fault On and Off

The rate of each fault is a parameter of the run, at `<sim_id>.faults.<name>.<fault>.rate`. So a scenario step can make the network slow for ten minutes:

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
    app.add_scenario(
        [
            {"at": "20 min", "path": "Shop.faults.pipeline.delay.rate", "value": 0.3},
            {"at": "30 min", "path": "Shop.faults.pipeline.delay.rate", "value": 0},
        ]
    )
    ```

=== "Low-level"

    ```python title="examples/low-level/faults_example.py:schedule"
    # The network is slow for ten minutes
    SCHEDULE = [
        {"at": 1200, "path": "Shop.faults.pipeline.delay.rate", "value": 0.3},
        {"at": 1800, "path": "Shop.faults.pipeline.delay.rate", "value": 0},
    ]
    ```

A fault that starts with `rate: 0` does nothing until something raises its rate. A message from an [ingress connector](ingress.md) can change it too, and so can the run's page on the [server](../../server/index.md). A sink with no `name` has its position in the list as its name, from 0.

### Check a Pipeline Against the Truth

A test of a pipeline compares its result for the `received_*.jsonl` files with the right answer from the `sent_*.jsonl` files. [Test a Pipeline](../../how-to/analysis/test-a-pipeline.md) shows how to write such a test. A sink with `when: labels` says when each fault was active, so a test can also check whether a monitor noticed it:

<!-- records: faults-labels -->
```text
{"stream_type": "label", "sim_ts": 1200.0, "timestamp": "2026-01-05T09:20:00.000+00:00", "path": "Shop.faults.pipeline.delay.rate", "old": 0.0, "new": 0.3, "label": {"fault": "delay", "sink": "pipeline"}}
{"stream_type": "label", "sim_ts": 1800.0, "timestamp": "2026-01-05T09:30:00.000+00:00", "path": "Shop.faults.pipeline.delay.rate", "old": 0.3, "new": 0.0, "label": {"fault": "delay", "sink": "pipeline"}}
```

Each change of a rate gives one label, and so does each rate above 0 at the start of the run. A scenario step with a `record` of its own writes that one instead, as [Live Parameters](live-parameters.md#record-what-a-change-was-for) describes.

The run also counts its faults, in the telemetry `system.faults.<name>.dropped`, `repeated`, `delayed`, `nulled`, `shifted` and `changed`. They are published every 60 simulation seconds, or every `report_interval`, and once at the end. Every sink that takes telemetry receives them. A file sink of events, as in this example, does not.

---

## How It Works

The faults act between the model and the sink. A record first passes the sink's `when`. Then one random number decides its fault, if any, and the record goes into the sink's buffer: once, several times, changed, or later.

- **A late record waits in simulation time.** It leaves when its delay has passed, and other records overtake it. The records still waiting when the run ends are sent then, in the order in which they were due.
- **Each sink has a random sequence of its own.** The same seed gives the same faults, and a fault on one sink moves no other random number of the run.
- **Faults begin when the warm-up ends,** because no sink receives a record before that.

`desflow explain` names the faults of each sink. Its estimates stay the same, because the process does.

---

## Stability and Limits

- **Some records are never faulted:** the labels, the event trace, the counters above, `system.simulation.lag_seconds`, and the record of a [decision](../tasks-and-processes/decisions.md), because a log that lacks one could not repeat the run. The faults have events of their own, so the `event_id` numbers in a trace are higher than without them. The order stays the same.
- **Some sinks take no faults:** one with `when: labels` or `when: trace`, and the OpenTelemetry sink, which sends whole tasks and not event records. The model is refused when it loads.
- **Rates that are changed to more than 1 together** are scaled to add up to 1, with one warning.
- **A sink that writes by key hides some faults.** PostgreSQL and Iceberg with `upsert_keys` keep one row for a key, so a repeated record leaves no trace there.
- **A preview shows no faults.** `desflow run --sample` and `--stdout` replace the sinks with the console, which receives every record once.

---

## Example: Delivery Faults

The `faults` example is the shop of this page for one hour. The pipeline should receive 1,454 packed orders. 21 of them are missing, 27 have no weight, and 81 come more than once, as copies or corrections. It needs no Docker service and ends on its own.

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
