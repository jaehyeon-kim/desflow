# Data Pipeline Tests

This page tests whether a pipeline gives correct numbers when records come twice, late or not at all. desflow sends the same orders to two sinks: one gets all of them, and the other gets them with faults. Run the pipeline on the faulty records, and compare its numbers with the complete ones.

---

## Before You Start

- Install the file sink: `pip install "desflow[parquet]"`.
- Have your pipeline ready. This page needs one that counts orders.

---

## Steps

### Send the Records to Two Places

The shop packs orders for three hours. The first sink gets every record. The second one has `faults`: it loses 2 in 100 packed orders, repeats 3 in 100, and holds 5 in 100 back for five minutes:

=== "YAML"

    ```yaml title="docs/snippets/yaml/test_a_data_pipeline.yaml:sinks"
    egress:
      # The truth: every record once, in order
      - type: Jsonl
        batch_size: 100000  # more than the run has, so one file holds them all
        config: {default_path: data/right.jsonl}
      # What your pipeline reads
      - type: Jsonl
        name: pipeline
        batch_size: 100000
        config: {default_path: data/faulty.jsonl}
        faults:
          where: record.value.event_type == 'order_packed'
          drop: {rate: 0.02}
          repeat: {rate: 0.03}
          delay: {rate: 0.05, seconds: 5 min}
    ```

    The whole file is in [Full Files](#full-files). Run it:

    ```bash
    desflow run test_a_data_pipeline.yaml
    ```

=== "Builder"

    ```python title="docs/snippets/guides/faulty_shop_builder.py:sinks"
    def is_packed(record):
        """Only a finished order can be faulted."""
        return record["value"].get("event_type") == "order_packed"


    # The truth: every record once, in order
    app.add_egress(
        JsonlStorageEgress(default_path="data/right.jsonl"),
        batch_size=100_000,  # more than the run has, so one file holds them all
    )
    # What your pipeline reads
    app.add_egress(
        JsonlStorageEgress(default_path="data/faulty.jsonl"),
        name="pipeline",
        batch_size=100_000,
        faults=Faults(
            where=is_packed,
            drop=Drop(rate=0.02),
            repeat=Repeat(rate=0.03),
            delay=Delay(rate=0.05, seconds="5 min"),
        ),
    )
    ```

    The whole file is in [Full Files](#full-files). Run it:

    ```bash
    python faulty_shop_builder.py
    ```

=== "Low-level"

    ```python title="docs/snippets/guides/faulty_shop_low_level.py:sinks"
    def is_packed(record):
        """Only a finished order can be faulted."""
        return record["value"].get("event_type") == "order_packed"


    def add_sinks(env, sampler):
        faults = Faults(
            where=is_packed,
            drop=Drop(rate=0.02),
            repeat=Repeat(rate=0.03),
            delay=Delay(rate=0.05, seconds="5 min"),
        )
        rng = sampler.generator("faults.pipeline")
        env.setup_egress(
            [
                # The truth: every record once, in order
                JsonlStorageEgress(default_path="data/right.jsonl"),
                # What your pipeline reads
                JsonlStorageEgress(default_path="data/faulty.jsonl"),
            ],
            batch_size=100_000,  # more than the run has, so one file holds them all
            faults=[None, SinkFaults("pipeline", faults, sim_id="Shop", rng=rng)],
        )
    ```

    The whole file is in [Full Files](#full-files). Run it:

    ```bash
    python faulty_shop_low_level.py
    ```

The truth is in `data/right_*.jsonl`, and the faulty records are in `data/faulty_*.jsonl`. Delete `data` before you run it again, because each run adds new files.

**`batch_size` puts all records of a sink into one file,** in the order in which they were sent. Without it, a sink writes a new file every 500 records, and the names of the files do not say which came first. A pipeline that reads them by name then sees many records late that were not.

### Run Your Pipeline

Let your pipeline read `data/faulty_*.jsonl`. For a pipeline that reads from Kafka or a database, change only the second sink, for example to `type: Kafka`, and keep its `faults`. [Choose a Sink](../generate-and-send-data/write-records-out/choose-a-sink.md) lists them all.

---

## Check the Result

This script prints the correct number of packed orders, in total and for each hour:

```python title="docs/snippets/guides/right_total.py"
"""The Data Pipeline Tests page: the numbers to compare your pipeline with.

Run it in the folder where you ran the shop: python right_total.py
"""

import json
from collections import Counter
from pathlib import Path


def orders(name):
    """The key and the hour of each packed order in the files of a sink."""
    files = Path("data").glob(f"{name}_*.jsonl")
    lines = [line for file in files for line in file.read_text("utf-8").splitlines()]
    records = [json.loads(line) for line in lines]
    packed = [r for r in records if r.get("event_type") == "order_packed"]
    return [(r["key"], r["timestamp"][11:13] + ":00") for r in packed]


right, faulty = orders("right"), orders("faulty")
print("packed:", len(right))
print("lost on the way:", len(set(right) - set(faulty)))
print("records that arrived:", len(faulty))
print("your pipeline should count:", len(set(faulty)))
print("in each hour:", dict(sorted(Counter(hour for _, hour in set(faulty)).items())))
```

```text
packed: 4348
lost on the way: 79
records that arrived: 4409
your pipeline should count: 4269
in each hour: {'09:00': 1432, '10:00': 1439, '11:00': 1398}
```

Compare the total with that of your pipeline:

| Your pipeline counts | What is wrong |
|---|---|
| 4269 | nothing: it counts each order once, also the late ones |
| more | it counts an order twice when its record comes twice |
| fewer | it drops late records |
| 4269, but other numbers in the hours | it counts a late order in the hour in which it arrived, not in the hour of its `timestamp` |

No pipeline can recover a lost record. So the right answer is 4269 and not 4348.

**The fault of each order** is in no record, but a comparison with the complete records shows it. This script names the fault of each order, also those of [Delivery Faults](all-delivery-faults.md) that this page does not use:

```python title="docs/snippets/guides/name_the_faults.py"
"""The Data Pipeline Tests page: says what was done to each packed order.

Run it in the folder where you ran the shop: python name_the_faults.py
"""

import json
from collections import Counter
from pathlib import Path


def packed(name):
    """The packed orders of a sink, in the order in which they arrived."""
    [file] = Path("data").glob(f"{name}_*.jsonl")  # each sink writes one file
    records = [json.loads(line) for line in file.read_text("utf-8").splitlines()]
    return [r for r in records if r.get("event_type") == "order_packed"]


right = {record["key"]: record for record in packed("right")}
faults = {}
newest = 0.0
for record in packed("faulty"):
    key, sent = record["key"], right[record["key"]]
    if key in faults:
        # The second record of an order: a copy, or a correction with another value
        faults[key] = "repeated" if record == sent else "corrected"
    elif record["sim_ts"] < newest:
        faults[key] = "late"
    elif record["timestamp"] != sent["timestamp"]:
        faults[key] = "wrong time"
    elif record != sent:
        faults[key] = "field emptied"
    else:
        faults[key] = "none"
    newest = max(newest, record["sim_ts"])

for key in right:
    faults.setdefault(key, "lost")
print(dict(Counter(faults.values()).most_common()))
print([(key, fault) for key, fault in faults.items() if fault != "none"][:3])
```

```text
{'none': 3899, 'late': 230, 'repeated': 140, 'lost': 79}
[('orders-45', 'repeated'), ('orders-56', 'repeated'), ('orders-65', 'repeated')]
```

**A right count can still hold wrong values.** With a fault that changes a field, such as `null_field` or `change_value`, also compare each order that arrived with the same order in the `right` file.

[Delivery Faults](all-delivery-faults.md) has more faults to try, such as wrong times and empty fields.

---

## Run the Test on Every Change

A CI job can run this test before each change is merged. The records are the same in every run, because the shop has a `random_seed` and a `logical_start_time`, so the job fails only when the pipeline changes.

Let your pipeline write its total to `data/count.txt`. This test compares it with the orders that arrived:

```python title="docs/snippets/ci/test_pipeline.py"
"""The Data Pipeline Tests page: fails when the pipeline counts another number of orders
than reached it. Run it after the pipeline: pytest test_pipeline.py"""

import json
from pathlib import Path


def test_the_pipeline_counts_each_order_once():
    [file] = Path("data").glob("faulty_*.jsonl")
    records = [json.loads(line) for line in file.read_text("utf-8").splitlines()]
    orders = {r["key"] for r in records if r.get("event_type") == "order_packed"}
    assert int(Path("data/count.txt").read_text("utf-8")) == len(orders)
```

For GitHub Actions, save this as `.github/workflows/pipeline.yml`:

```yaml title="docs/snippets/ci/pipeline.yml"
name: Pipeline
on: [push, pull_request]

permissions:
  contents: read

jobs:
  pipeline:
    runs-on: ubuntu-latest
    timeout-minutes: 15
    steps:
      - uses: actions/checkout@v7
      - uses: actions/setup-python@v7
        with: {python-version: "3.12"}
      - run: pip install "desflow[parquet]" pytest

      # For Python, run your script here, such as: python faulty_shop_builder.py
      - run: desflow run test_a_data_pipeline.yaml

      # Your pipeline runs here. It reads data/faulty_*.jsonl and writes data/count.txt

      - run: pytest test_pipeline.py
```

A pipeline that reads from Kafka needs a broker in the job. `pip install odctl` and `odctl up kafka-lite` start one in Docker, before the shop runs. [Local Services](../get-started/local-services.md) has the other services.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/yaml/test_a_data_pipeline.yaml"
        # The Data Pipeline Tests page: three hours of a shop, sent to two places. One gets
        # every record as it is, and the other gets some of them twice, late or not at all.
        # Run it with: desflow run test_a_data_pipeline.yaml
        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-05T09:00:00

        resources:
          packers: {current_cap: 2}

        services:
          packing: {dist: constant, value: 4}

        arrivals:
          orders: {dist: exponential, rate: 0.4, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload:
              event_type: order_packed
              weight: {gen: uniform, low: 1, high: 5, decimals: 2}

        egress:
          # The truth: every record once, in order
          - type: Jsonl
            batch_size: 100000  # more than the run has, so one file holds them all
            config: {default_path: data/right.jsonl}
          # What your pipeline reads
          - type: Jsonl
            name: pipeline
            batch_size: 100000
            config: {default_path: data/faulty.jsonl}
            faults:
              where: record.value.event_type == 'order_packed'
              drop: {rate: 0.02}
              repeat: {rate: 0.03}
              delay: {rate: 0.05, seconds: 5 min}

        run: {until: 3 h}
        ```

    === "Builder"

        ```python title="docs/snippets/guides/faulty_shop_builder.py"
        """The Data Pipeline Tests page, builder form: three hours of a shop, sent to two places.

        Run it with: python faulty_shop_builder.py
        """

        from datetime import datetime, timezone

        from desflow import Delay, Drop, Faults, JsonlStorageEgress, Repeat, SimulationContext
        from desflow.values import Template

        app = (
            SimulationContext(
                sim_id="Shop",
                factor=0,
                random_seed=42,
                logical_start_time=datetime(2026, 1, 5, 9, tzinfo=timezone.utc),
            )
            .add_resource("packers", current_cap=2)
            .add_service("packing", dist="constant", value=4)
            .add_arrival("orders", dist="exponential", rate=0.4, spawn="pack_order")
        )


        def is_packed(record):
            """Only a finished order can be faulted."""
            return record["value"].get("event_type") == "order_packed"


        # The truth: every record once, in order
        app.add_egress(
            JsonlStorageEgress(default_path="data/right.jsonl"),
            batch_size=100_000,  # more than the run has, so one file holds them all
        )
        # What your pipeline reads
        app.add_egress(
            JsonlStorageEgress(default_path="data/faulty.jsonl"),
            name="pipeline",
            batch_size=100_000,
            faults=Faults(
                where=is_packed,
                drop=Drop(rate=0.02),
                repeat=Repeat(rate=0.03),
                delay=Delay(rate=0.05, seconds="5 min"),
            ),
        )

        PACKED = Template(
            {
                "event_type": "order_packed",
                "weight": {"gen": "uniform", "low": 1, "high": 5, "decimals": 2},
            },
            name="tasks.pack_order",
        )


        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id):
            """Packs one order."""
            return PACKED


        if __name__ == "__main__":
            app.run(until="3 h")
        ```

    === "Low-level"

        ```python title="docs/snippets/guides/faulty_shop_low_level.py"
        """The Data Pipeline Tests page, low-level form: three hours of a shop, sent to two places.

        Run it with: python faulty_shop_low_level.py
        """

        import itertools
        from datetime import datetime, timezone

        from desflow import (
            CapacityConfig,
            Delay,
            DistributionConfig,
            Drop,
            DynamicRealtimeEnvironment,
            DynamicResource,
            Faults,
            JsonlStorageEgress,
            Repeat,
            Sampler,
            SimParameter,
            SinkFaults,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.4)},
            service={"packing": DistributionConfig(dist="constant", value=4)},
            resources={"packers": CapacityConfig(current_cap=2)},
        )


        def is_packed(record):
            """Only a finished order can be faulted."""
            return record["value"].get("event_type") == "order_packed"


        def add_sinks(env, sampler):
            faults = Faults(
                where=is_packed,
                drop=Drop(rate=0.02),
                repeat=Repeat(rate=0.03),
                delay=Delay(rate=0.05, seconds="5 min"),
            )
            rng = sampler.generator("faults.pipeline")
            env.setup_egress(
                [
                    # The truth: every record once, in order
                    JsonlStorageEgress(default_path="data/right.jsonl"),
                    # What your pipeline reads
                    JsonlStorageEgress(default_path="data/faulty.jsonl"),
                ],
                batch_size=100_000,  # more than the run has, so one file holds them all
                faults=[None, SinkFaults("pipeline", faults, sim_id="Shop", rng=rng)],
            )


        def pack_order(env, packers, sampler, weights, key, task_id):
            """Packs one order."""
            with packers.request() as unit:
                yield unit
                yield env.timeout(
                    sampler.sample(env.registry.get_config("Shop.service.packing"))
                )
                value = {
                    "event_type": "order_packed",
                    "weight": round(float(weights.uniform(1, 5)), 2),
                }
                env.publish_event(key, value, "pack_order", task_id)


        def orders(env, packers, sampler):
            gap = env.registry.get_config("Shop.arrival.orders")
            weights = sampler.generator("tasks.pack_order.payload.weight")
            for number in itertools.count(1):
                yield env.timeout(sampler.sample(gap))
                key = f"orders-{number}"
                env.process(pack_order(env, packers, sampler, weights, key, number - 1))


        if __name__ == "__main__":
            start = datetime(2026, 1, 5, 9, tzinfo=timezone.utc)
            env = DynamicRealtimeEnvironment(factor=0, logical_start_time=start)
            env.registry.register_sim_parameter(PARAMS)
            sampler = Sampler(seed=42)
            add_sinks(env, sampler)
            env.process(orders(env, DynamicResource(env, "Shop", "packers"), sampler))
            try:
                env.run(until=3 * 3600)
            finally:
                env.teardown()
        ```

??? example "Check the Result"

    ```python title="docs/snippets/guides/right_total.py"
    """The Data Pipeline Tests page: the numbers to compare your pipeline with.

    Run it in the folder where you ran the shop: python right_total.py
    """

    import json
    from collections import Counter
    from pathlib import Path


    def orders(name):
        """The key and the hour of each packed order in the files of a sink."""
        files = Path("data").glob(f"{name}_*.jsonl")
        lines = [line for file in files for line in file.read_text("utf-8").splitlines()]
        records = [json.loads(line) for line in lines]
        packed = [r for r in records if r.get("event_type") == "order_packed"]
        return [(r["key"], r["timestamp"][11:13] + ":00") for r in packed]


    right, faulty = orders("right"), orders("faulty")
    print("packed:", len(right))
    print("lost on the way:", len(set(right) - set(faulty)))
    print("records that arrived:", len(faulty))
    print("your pipeline should count:", len(set(faulty)))
    print("in each hour:", dict(sorted(Counter(hour for _, hour in set(faulty)).items())))
    ```

    ```python title="docs/snippets/guides/name_the_faults.py"
    """The Data Pipeline Tests page: says what was done to each packed order.

    Run it in the folder where you ran the shop: python name_the_faults.py
    """

    import json
    from collections import Counter
    from pathlib import Path


    def packed(name):
        """The packed orders of a sink, in the order in which they arrived."""
        [file] = Path("data").glob(f"{name}_*.jsonl")  # each sink writes one file
        records = [json.loads(line) for line in file.read_text("utf-8").splitlines()]
        return [r for r in records if r.get("event_type") == "order_packed"]


    right = {record["key"]: record for record in packed("right")}
    faults = {}
    newest = 0.0
    for record in packed("faulty"):
        key, sent = record["key"], right[record["key"]]
        if key in faults:
            # The second record of an order: a copy, or a correction with another value
            faults[key] = "repeated" if record == sent else "corrected"
        elif record["sim_ts"] < newest:
            faults[key] = "late"
        elif record["timestamp"] != sent["timestamp"]:
            faults[key] = "wrong time"
        elif record != sent:
            faults[key] = "field emptied"
        else:
            faults[key] = "none"
        newest = max(newest, record["sim_ts"])

    for key in right:
        faults.setdefault(key, "lost")
    print(dict(Counter(faults.values()).most_common()))
    print([(key, fault) for key, fault in faults.items() if fault != "none"][:3])
    ```

??? example "Run the Test on Every Change"

    ```python title="docs/snippets/ci/test_pipeline.py"
    """The Data Pipeline Tests page: fails when the pipeline counts another number of orders
    than reached it. Run it after the pipeline: pytest test_pipeline.py"""

    import json
    from pathlib import Path


    def test_the_pipeline_counts_each_order_once():
        [file] = Path("data").glob("faulty_*.jsonl")
        records = [json.loads(line) for line in file.read_text("utf-8").splitlines()]
        orders = {r["key"] for r in records if r.get("event_type") == "order_packed"}
        assert int(Path("data/count.txt").read_text("utf-8")) == len(orders)
    ```

    ```yaml title="docs/snippets/ci/pipeline.yml"
    name: Pipeline
    on: [push, pull_request]

    permissions:
      contents: read

    jobs:
      pipeline:
        runs-on: ubuntu-latest
        timeout-minutes: 15
        steps:
          - uses: actions/checkout@v7
          - uses: actions/setup-python@v7
            with: {python-version: "3.12"}
          - run: pip install "desflow[parquet]" pytest

          # For Python, run your script here, such as: python faulty_shop_builder.py
          - run: desflow run test_a_data_pipeline.yaml

          # Your pipeline runs here. It reads data/faulty_*.jsonl and writes data/count.txt

          - run: pytest test_pipeline.py
    ```
