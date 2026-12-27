# Test on Every Code Change

This page sets up a GitHub Actions job that tests a data pipeline before a change is merged. The job starts Kafka, runs a simulation that sends its records to it, runs the pipeline, and compares the result with what was sent. To test the model itself on each change, without Kafka, take the job in [Test a Model](../how-to/analysis/test-a-model.md#run-the-tests-on-every-change).

---

## Generate Repeatable Records

The shop runs ten minutes and sends its records to a file and to Kafka. **The file holds the expected records, and the pipeline reads the topic:**

=== "YAML"

    Save it as `orders.yaml`:

    ```yaml title="docs/snippets/ci/orders.yaml"
    # The Test on Every Code Change page: ten minutes of a shop, sent to Kafka and to a
    # file. Run it with: desflow run orders.yaml
    simulation:
      sim_id: Shop
      factor: 0
      random_seed: 42
      # Without this, every timestamp starts at the time of the run
      logical_start_time: 2026-01-01T09:00:00

    resources:
      packers: {current_cap: 2, max_cap: 5}

    services:
      packing: {dist: constant, value: 1.5}

    arrivals:
      # An order every 2 seconds on average
      orders: {dist: exponential, rate: 0.5, spawn: pack_order}

    tasks:
      pack_order:
        service: packing
        resource: packers
        payload:
          event_type: order_packed
          weight: {gen: uniform, low: 1, high: 5, decimals: 2}

    egress:
      # What the shop sent: the right answer
      - type: Jsonl
        config: {default_path: data/sent.jsonl}
        when: events
      # What your pipeline reads
      - type: Kafka
        config:
          bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}
          event_topic: ci-orders
          # An empty topic for each run. This deletes the topic with everything in it
          topic_policy: drop_and_create
        when: events

    run: {until: 10 min}
    ```

=== "Builder"

    Save it as `orders.py`:

    ```python title="docs/snippets/ci/orders.py"
    """The Test on Every Code Change page, builder API: ten minutes of a shop, sent to Kafka
    and to a file. Run it with: python orders.py"""

    import os
    import sys
    from datetime import datetime

    from desflow import JsonlStorageEgress, KafkaEgress, SimulationContext
    from desflow.values import Template


    def shop() -> SimulationContext:
        """The shop, with no sink."""
        app = (
            SimulationContext(
                sim_id="Shop",
                factor=0,
                random_seed=42,
                # Without this, every timestamp starts at the time of the run
                logical_start_time=datetime(2026, 1, 1, 9),
            )
            .add_resource("packers", current_cap=2, max_cap=5)
            .add_service("packing", dist="constant", value=1.5)
            # An order every 2 seconds on average
            .add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")
        )
        payload = Template(
            {
                "event_type": "order_packed",
                "weight": {"gen": "uniform", "low": 1, "high": 5, "decimals": 2},
            },
            name="tasks.pack_order",
        )

        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id):
            return payload

        return app


    # desflow check reads this context
    app = shop()

    if __name__ == "__main__":
        # What the shop sent: the right answer
        app.add_egress(JsonlStorageEgress(default_path="data/sent.jsonl"), when="events")
        # What your pipeline reads
        kafka = KafkaEgress(
            bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
            event_topic="ci-orders",
            # An empty topic for each run. This deletes the topic with everything in it
            topic_policy="drop_and_create",
        )
        app.add_egress(kafka, when="events")
        app.run(until="10 min")
        if app.env.lost_records:
            # Exit code 1, so the job fails when a sink lost a record
            sys.exit(f"Records are lost: {app.env.lost_records}")
    ```

=== "Low-level"

    Save it as `orders_low_level.py`:

    ```python title="docs/snippets/ci/orders_low_level.py"
    """The Test on Every Code Change page, low-level API: ten minutes of a shop, sent to
    Kafka and to a file. Run it with: python orders_low_level.py"""

    import itertools
    import os
    import sys
    from datetime import datetime

    from desflow import (
        CapacityConfig,
        DistributionConfig,
        DynamicRealtimeEnvironment,
        DynamicResource,
        JsonlStorageEgress,
        KafkaEgress,
        Sampler,
        SimParameter,
        SimulationContext,
    )

    PARAMS = SimParameter(
        sim_id="Shop",
        # An order every 2 seconds on average
        arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
        service={"packing": DistributionConfig(dist="constant", value=1.5)},
        resources={"packers": CapacityConfig(current_cap=2, max_cap=5)},
    )
    SERVICE = "Shop.service.packing"


    def pack_order(env, packers, weights, task_id):
        """One order, with the records of its three steps."""

        def publish(value):
            key = f"orders-{task_id + 1}"
            env.publish_event(key, value, task="pack_order", instance=task_id)

        step = {"path_id": SERVICE, "sim_id": "Shop", "service": "packing"}
        publish({**step, "status": "queued"})
        with packers.request() as request:
            yield request
            publish({**step, "status": "started"})
            weight = round(float(weights.uniform(1, 5)), 2)
            yield env.timeout(env.registry.get_config(SERVICE).value)
            publish({"event_type": "order_packed", "weight": weight})


    def orders(env, sampler, packers):
        gap = env.registry.get_config("Shop.arrival.orders")
        weights = sampler.generator("tasks.pack_order.payload.weight")
        for task_id in itertools.count():
            yield env.timeout(sampler.sample(gap))
            env.process(pack_order(env, packers, weights, task_id))


    def model(env, sampler):
        """Builds the shop in the environment it is given, and returns its arrivals."""
        env.registry.register_sim_parameter(PARAMS)
        packers = DynamicResource(env, "Shop", "packers")
        return [env.process(orders(env, sampler, packers))]


    # desflow check reads this context
    app = SimulationContext(sim_id="Shop", factor=0, random_seed=42).add_low_level(model)


    def run(sinks) -> DynamicRealtimeEnvironment:
        """Runs ten minutes of the shop into `sinks`."""
        env = DynamicRealtimeEnvironment(
            factor=0,
            # Without this, every timestamp starts at the time of the run
            logical_start_time=datetime(2026, 1, 1, 9),
        )
        env.setup_egress(sinks)
        model(env, Sampler(seed=42))
        try:
            env.run(until=600)
        finally:
            env.teardown()
        return env


    if __name__ == "__main__":
        # What the shop sent: the right answer
        sent = JsonlStorageEgress(default_path="data/sent.jsonl")
        # What your pipeline reads
        kafka = KafkaEgress(
            bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
            event_topic="ci-orders",
            # An empty topic for each run. This deletes the topic with everything in it
            topic_policy="drop_and_create",
        )
        env = run([sent, kafka])
        if env.lost_records:
            # Exit code 1, so the job fails when a sink lost a record
            sys.exit(f"Records are lost: {env.lost_records}")
    ```

All three send the same records.

Two settings make every run the same: `random_seed`, and `logical_start_time`, without which the timestamps start at the time of the run. `factor: 0` runs as fast as possible: these ten minutes take about a second.

---

## Write the Test

The test reads the topic to its end, and expects each packed order exactly once. **In your own project, read the output of your pipeline here in place of the topic:**

```python title="docs/snippets/ci/test_orders.py"
"""The Test on Every Code Change page: compares the topic with what the shop sent.

Run it after the shop, in any of its forms: pytest test_orders.py
"""

import asyncio
import json
import os
from pathlib import Path

from aiokafka import AIOKafkaConsumer, TopicPartition

SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")


def sent_records():
    """What the shop sent, from its files."""
    lines = []
    for path in Path("data").glob("sent*.jsonl"):
        lines += path.read_text(encoding="utf-8").splitlines()
    return [json.loads(line) for line in lines]


async def read_topic(topic):
    """Every record that a topic with one partition holds now."""
    part = TopicPartition(topic, 0)
    consumer = AIOKafkaConsumer(bootstrap_servers=SERVERS)
    await consumer.start()
    try:
        consumer.assign([part])
        await consumer.seek_to_beginning(part)
        end = (await consumer.end_offsets([part]))[part]
        records = []
        while await consumer.position(part) < end:
            batch = await consumer.getmany(part, timeout_ms=1000)
            records += [json.loads(message.value) for message in batch.get(part, [])]
        return records
    finally:
        await consumer.stop()


def test_kafka_holds_every_order_once():
    received = asyncio.run(read_topic("ci-orders"))
    in_topic = [r["key"] for r in received if "weight" in r["value"]]
    # A file has the fields of the payload beside the key, and Kafka has them in `value`
    in_file = [
        r["key"] for r in sent_records() if r.get("event_type") == "order_packed"
    ]
    assert sorted(in_topic) == sorted(in_file)
```

**With [`faults`](../user-guide/live-runs-and-connectors/delivery-faults.md) on the Kafka sink,** the topic no longer holds each order once, so this test would fail. Compare the output of your pipeline with the orders that arrived at least once: `sorted(output) == sorted(set(in_topic))`.

---

## Add the Workflow

Save this as `.github/workflows/tests.yml`. It runs the YAML shop:

```yaml title="docs/snippets/ci/tests.yml"
name: Tests
on: [push, pull_request]

permissions:
  contents: read

jobs:
  records:
    runs-on: ubuntu-latest
    timeout-minutes: 15
    steps:
      - uses: actions/checkout@v7
      - uses: actions/setup-python@v7
        with: {python-version: "3.12"}
      - run: pip install -r requirements.txt

      # Finds a mistake in the blueprint in a second, before anything starts
      - run: desflow check orders.yaml

      # Returns when Kafka is ready, so nothing has to wait for it
      - run: odctl up kafka-lite

      # Makes the records. Exit code 1 when a sink lost one
      - run: desflow run orders.yaml

      # Your pipeline runs here, and reads the topic ci-orders

      - run: pytest test_orders.py
```

For the other forms, change the two steps that name `orders.yaml`:

=== "YAML"

    ```bash
    desflow check orders.yaml
    desflow run orders.yaml
    ```

=== "Builder"

    ```bash
    desflow check orders.py
    python orders.py
    ```

=== "Low-level"

    ```bash
    desflow check orders_low_level.py
    python orders_low_level.py
    ```

The records need about a second. Installing the packages and starting Kafka take most of the time, and the page of the run on GitHub shows how long each step took. The 15 minutes are only the limit at which GitHub stops the job. `requirements.txt` names the packages. Give each the version that you use, such as `pytest==9.2.0`, so that a new release does not change your test on its own. [odctl](../get-started/local-services.md) starts Kafka in Docker, which GitHub's Ubuntu machines have:

```text title="docs/snippets/ci/requirements.txt"
desflow[kafka,parquet]
odctl>=1.0,<2
pytest
```

A step fails when its command ends with an exit code other than 0:

| Command | Ends with 1 when |
|---|---|
| `desflow check` | the blueprint or the Python file has a mistake |
| `desflow run` | the model fails on the way, or a sink could not write all its records, for example because Kafka does not answer |
| `python orders.py` | the same, because the script reads `lost_records` after the run and calls `sys.exit` |
| `desflow test` | a number is not the expected one, as in [Test a Model](../how-to/analysis/test-a-model.md#write-tests-in-the-blueprint) |
| `pytest` | a test fails |

---

## Run the Test Locally

Save the shop, `test_orders.py` and `requirements.txt` in one folder, and run what the job runs:

=== "YAML"

    ```bash
    pip install -r requirements.txt
    odctl up kafka-lite
    desflow run orders.yaml
    pytest test_orders.py
    ```

=== "Builder"

    ```bash
    pip install -r requirements.txt
    odctl up kafka-lite
    python orders.py
    pytest test_orders.py
    ```

=== "Low-level"

    ```bash
    pip install -r requirements.txt
    odctl up kafka-lite
    python orders_low_level.py
    pytest test_orders.py
    ```

pytest reports 1 passed. Delete `data` before you run the shop again, because each run adds new files to it. `odctl down kafka-lite --volumes` stops Kafka.

---

## Test Records without Kafka

A test that the records stay the same, for example after an upgrade, needs no service. This test keeps the records [in memory](../how-to/storage-and-tables/keep-records-in-memory.md) and compares them with a file that you saved once.

??? example "The test and its shop"

    === "YAML"

        Save both files in one folder. Write the right records once with `python test_records.py`, and commit `saved_records.json`. The job needs `desflow[parquet]` and `pytest`, each with its version, and runs `pytest test_records.py`.

        ```python title="docs/snippets/ci/test_records.py"
        """The Test on Every Code Change page: a test of all records of a blueprint,
        with no Kafka and no files.

        Run it with: pytest test_records.py
        Save the records that are right with: python test_records.py
        """

        import json
        from pathlib import Path

        from desflow import InMemoryEgress, SimulationContext

        HERE = Path(__file__).parent
        SAVED = HERE / "saved_records.json"


        def records():
            """Every event of the run, in order."""
            memory = InMemoryEgress()
            app = SimulationContext.from_yaml(HERE / "shop_records.yaml").add_egress(memory)
            app.run()
            return memory.table("events").to_pylist()


        def test_the_records_did_not_change():
            assert records() == json.loads(SAVED.read_text(encoding="utf-8"))


        def test_every_order_that_started_was_packed_or_is_still_open():
            status = {}
            for record in records():
                status[record["key"]] = record["status"] or record["event_type"]
            assert set(status.values()) <= {"queued", "started", "order_packed"}


        if __name__ == "__main__":
            SAVED.write_text(json.dumps(records(), indent=1), encoding="utf-8")
        ```

        ```yaml title="docs/snippets/ci/shop_records.yaml"
        # The Test on Every Code Change page: ten minutes of a shop, with no sink.
        # The test keeps the records in memory.
        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          # Without this, every timestamp starts at the time of the run
          logical_start_time: 2026-01-01T09:00:00

        resources:
          packers: {current_cap: 2, max_cap: 5}

        services:
          packing: {dist: constant, value: 1.5}

        arrivals:
          # An order every 2 seconds on average
          orders: {dist: exponential, rate: 0.5, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload:
              event_type: order_packed
              weight: {gen: uniform, low: 1, high: 5, decimals: 2}

        run: {until: 10 min}
        ```

    === "Builder"

        Save the test beside the `orders.py` [above](#generate-repeatable-records). It uses `shop()`, which has no sink. Write the right records once with `python test_records_builder.py`, and commit `saved_records.json`. The job needs `desflow[kafka,parquet]` and `pytest`, each with its version, and runs `pytest test_records_builder.py`.

        ```python title="docs/snippets/ci/test_records_builder.py"
        """The Test on Every Code Change page: a test of all records of the
        builder shop, with no Kafka and no files.

        Run it with: pytest test_records_builder.py
        Save the records that are right with: python test_records_builder.py
        """

        import json
        from pathlib import Path

        from orders import shop

        from desflow import InMemoryEgress

        SAVED = Path(__file__).parent / "saved_records.json"


        def records():
            """Every event of the run, in order."""
            memory = InMemoryEgress()
            shop().add_egress(memory).run(until="10 min")
            return memory.table("events").to_pylist()


        def test_the_records_did_not_change():
            assert records() == json.loads(SAVED.read_text(encoding="utf-8"))


        def test_every_order_that_started_was_packed_or_is_still_open():
            status = {}
            for record in records():
                status[record["key"]] = record["status"] or record["event_type"]
            assert set(status.values()) <= {"queued", "started", "order_packed"}


        if __name__ == "__main__":
            SAVED.write_text(json.dumps(records(), indent=1), encoding="utf-8")
        ```

    === "Low-level"

        Save the test beside the `orders_low_level.py` [above](#generate-repeatable-records). It gives `run()` a sink of its own. Write the right records once with `python test_records_low_level.py`, and commit `saved_records.json`. The job needs `desflow[kafka,parquet]` and `pytest`, each with its version, and runs `pytest test_records_low_level.py`.

        ```python title="docs/snippets/ci/test_records_low_level.py"
        """The Test on Every Code Change page: a test of all records of the
        low-level shop, with no Kafka and no files.

        Run it with: pytest test_records_low_level.py
        Save the records that are right with: python test_records_low_level.py
        """

        import json
        from pathlib import Path

        from orders_low_level import run

        from desflow import InMemoryEgress

        SAVED = Path(__file__).parent / "saved_records.json"


        def records():
            """Every event of the run, in order."""
            memory = InMemoryEgress()
            run([memory])
            return memory.table("events").to_pylist()


        def test_the_records_did_not_change():
            assert records() == json.loads(SAVED.read_text(encoding="utf-8"))


        def test_every_order_that_started_was_packed_or_is_still_open():
            status = {}
            for record in records():
                status[record["key"]] = record["status"] or record["event_type"]
            assert set(status.values()) <= {"queued", "started", "order_packed"}


        if __name__ == "__main__":
            SAVED.write_text(json.dumps(records(), indent=1), encoding="utf-8")
        ```

### Differences Between Runs

A test that fails without an intended change has one of these causes:

- **No seed, or no `logical_start_time`.**
- **Another version** of desflow, NumPy or Faker. Each may draw its random numbers in another way after an upgrade. The [Changelog](../about/changelog.md) of desflow says when it does.
- **A part of the model has a new name.** Each task, arrival and field draws its own random numbers, and its name decides which.
- **Another `timezone` in the model.** The time zone of the machine does not matter. The machine itself should not matter either: desflow's tests compare the records on Linux and Windows, as [Parts Without a Guarantee](../about/compatibility.md#parts-without-a-guarantee) says.
- **Another version of a file** that the model reads.

---

## Related Pages

- [Test a Data Pipeline](../how-to/analysis/test-on-faulty-records.md): send some records late, twice or not at all.
- [Test a Model](../how-to/analysis/test-a-model.md): test the numbers of the model and not its records.

---

## Full Files

??? example "Generate Repeatable Records"

    === "YAML"

        ```yaml title="docs/snippets/ci/orders.yaml"
        # The Test on Every Code Change page: ten minutes of a shop, sent to Kafka and to a
        # file. Run it with: desflow run orders.yaml
        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          # Without this, every timestamp starts at the time of the run
          logical_start_time: 2026-01-01T09:00:00

        resources:
          packers: {current_cap: 2, max_cap: 5}

        services:
          packing: {dist: constant, value: 1.5}

        arrivals:
          # An order every 2 seconds on average
          orders: {dist: exponential, rate: 0.5, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload:
              event_type: order_packed
              weight: {gen: uniform, low: 1, high: 5, decimals: 2}

        egress:
          # What the shop sent: the right answer
          - type: Jsonl
            config: {default_path: data/sent.jsonl}
            when: events
          # What your pipeline reads
          - type: Kafka
            config:
              bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}
              event_topic: ci-orders
              # An empty topic for each run. This deletes the topic with everything in it
              topic_policy: drop_and_create
            when: events

        run: {until: 10 min}
        ```

    === "Builder"

        ```python title="docs/snippets/ci/orders.py"
        """The Test on Every Code Change page, builder API: ten minutes of a shop, sent to Kafka
        and to a file. Run it with: python orders.py"""

        import os
        import sys
        from datetime import datetime

        from desflow import JsonlStorageEgress, KafkaEgress, SimulationContext
        from desflow.values import Template


        def shop() -> SimulationContext:
            """The shop, with no sink."""
            app = (
                SimulationContext(
                    sim_id="Shop",
                    factor=0,
                    random_seed=42,
                    # Without this, every timestamp starts at the time of the run
                    logical_start_time=datetime(2026, 1, 1, 9),
                )
                .add_resource("packers", current_cap=2, max_cap=5)
                .add_service("packing", dist="constant", value=1.5)
                # An order every 2 seconds on average
                .add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")
            )
            payload = Template(
                {
                    "event_type": "order_packed",
                    "weight": {"gen": "uniform", "low": 1, "high": 5, "decimals": 2},
                },
                name="tasks.pack_order",
            )

            @app.task(service_id="packing", resource_id="packers")
            def pack_order(task_id):
                return payload

            return app


        # desflow check reads this context
        app = shop()

        if __name__ == "__main__":
            # What the shop sent: the right answer
            app.add_egress(JsonlStorageEgress(default_path="data/sent.jsonl"), when="events")
            # What your pipeline reads
            kafka = KafkaEgress(
                bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
                event_topic="ci-orders",
                # An empty topic for each run. This deletes the topic with everything in it
                topic_policy="drop_and_create",
            )
            app.add_egress(kafka, when="events")
            app.run(until="10 min")
            if app.env.lost_records:
                # Exit code 1, so the job fails when a sink lost a record
                sys.exit(f"Records are lost: {app.env.lost_records}")
        ```

    === "Low-level"

        ```python title="docs/snippets/ci/orders_low_level.py"
        """The Test on Every Code Change page, low-level API: ten minutes of a shop, sent to
        Kafka and to a file. Run it with: python orders_low_level.py"""

        import itertools
        import os
        import sys
        from datetime import datetime

        from desflow import (
            CapacityConfig,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            JsonlStorageEgress,
            KafkaEgress,
            Sampler,
            SimParameter,
            SimulationContext,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            # An order every 2 seconds on average
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
            service={"packing": DistributionConfig(dist="constant", value=1.5)},
            resources={"packers": CapacityConfig(current_cap=2, max_cap=5)},
        )
        SERVICE = "Shop.service.packing"


        def pack_order(env, packers, weights, task_id):
            """One order, with the records of its three steps."""

            def publish(value):
                key = f"orders-{task_id + 1}"
                env.publish_event(key, value, task="pack_order", instance=task_id)

            step = {"path_id": SERVICE, "sim_id": "Shop", "service": "packing"}
            publish({**step, "status": "queued"})
            with packers.request() as request:
                yield request
                publish({**step, "status": "started"})
                weight = round(float(weights.uniform(1, 5)), 2)
                yield env.timeout(env.registry.get_config(SERVICE).value)
                publish({"event_type": "order_packed", "weight": weight})


        def orders(env, sampler, packers):
            gap = env.registry.get_config("Shop.arrival.orders")
            weights = sampler.generator("tasks.pack_order.payload.weight")
            for task_id in itertools.count():
                yield env.timeout(sampler.sample(gap))
                env.process(pack_order(env, packers, weights, task_id))


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            packers = DynamicResource(env, "Shop", "packers")
            return [env.process(orders(env, sampler, packers))]


        # desflow check reads this context
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42).add_low_level(model)


        def run(sinks) -> DynamicRealtimeEnvironment:
            """Runs ten minutes of the shop into `sinks`."""
            env = DynamicRealtimeEnvironment(
                factor=0,
                # Without this, every timestamp starts at the time of the run
                logical_start_time=datetime(2026, 1, 1, 9),
            )
            env.setup_egress(sinks)
            model(env, Sampler(seed=42))
            try:
                env.run(until=600)
            finally:
                env.teardown()
            return env


        if __name__ == "__main__":
            # What the shop sent: the right answer
            sent = JsonlStorageEgress(default_path="data/sent.jsonl")
            # What your pipeline reads
            kafka = KafkaEgress(
                bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
                event_topic="ci-orders",
                # An empty topic for each run. This deletes the topic with everything in it
                topic_policy="drop_and_create",
            )
            env = run([sent, kafka])
            if env.lost_records:
                # Exit code 1, so the job fails when a sink lost a record
                sys.exit(f"Records are lost: {env.lost_records}")
        ```

??? example "Write the Test, and Add the Workflow"

    ```python title="docs/snippets/ci/test_orders.py"
    """The Test on Every Code Change page: compares the topic with what the shop sent.

    Run it after the shop, in any of its forms: pytest test_orders.py
    """

    import asyncio
    import json
    import os
    from pathlib import Path

    from aiokafka import AIOKafkaConsumer, TopicPartition

    SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")


    def sent_records():
        """What the shop sent, from its files."""
        lines = []
        for path in Path("data").glob("sent*.jsonl"):
            lines += path.read_text(encoding="utf-8").splitlines()
        return [json.loads(line) for line in lines]


    async def read_topic(topic):
        """Every record that a topic with one partition holds now."""
        part = TopicPartition(topic, 0)
        consumer = AIOKafkaConsumer(bootstrap_servers=SERVERS)
        await consumer.start()
        try:
            consumer.assign([part])
            await consumer.seek_to_beginning(part)
            end = (await consumer.end_offsets([part]))[part]
            records = []
            while await consumer.position(part) < end:
                batch = await consumer.getmany(part, timeout_ms=1000)
                records += [json.loads(message.value) for message in batch.get(part, [])]
            return records
        finally:
            await consumer.stop()


    def test_kafka_holds_every_order_once():
        received = asyncio.run(read_topic("ci-orders"))
        in_topic = [r["key"] for r in received if "weight" in r["value"]]
        # A file has the fields of the payload beside the key, and Kafka has them in `value`
        in_file = [
            r["key"] for r in sent_records() if r.get("event_type") == "order_packed"
        ]
        assert sorted(in_topic) == sorted(in_file)
    ```

    ```text title="docs/snippets/ci/requirements.txt"
    desflow[kafka,parquet]
    odctl>=1.0,<2
    pytest
    ```

    ```yaml title="docs/snippets/ci/tests.yml"
    name: Tests
    on: [push, pull_request]

    permissions:
      contents: read

    jobs:
      records:
        runs-on: ubuntu-latest
        timeout-minutes: 15
        steps:
          - uses: actions/checkout@v7
          - uses: actions/setup-python@v7
            with: {python-version: "3.12"}
          - run: pip install -r requirements.txt

          # Finds a mistake in the blueprint in a second, before anything starts
          - run: desflow check orders.yaml

          # Returns when Kafka is ready, so nothing has to wait for it
          - run: odctl up kafka-lite

          # Makes the records. Exit code 1 when a sink lost one
          - run: desflow run orders.yaml

          # Your pipeline runs here, and reads the topic ci-orders

          - run: pytest test_orders.py
    ```

??? example "Test Records without Kafka"

    === "YAML"

        ```python title="docs/snippets/ci/test_records.py"
        """The Test on Every Code Change page: a test of all records of a blueprint,
        with no Kafka and no files.

        Run it with: pytest test_records.py
        Save the records that are right with: python test_records.py
        """

        import json
        from pathlib import Path

        from desflow import InMemoryEgress, SimulationContext

        HERE = Path(__file__).parent
        SAVED = HERE / "saved_records.json"


        def records():
            """Every event of the run, in order."""
            memory = InMemoryEgress()
            app = SimulationContext.from_yaml(HERE / "shop_records.yaml").add_egress(memory)
            app.run()
            return memory.table("events").to_pylist()


        def test_the_records_did_not_change():
            assert records() == json.loads(SAVED.read_text(encoding="utf-8"))


        def test_every_order_that_started_was_packed_or_is_still_open():
            status = {}
            for record in records():
                status[record["key"]] = record["status"] or record["event_type"]
            assert set(status.values()) <= {"queued", "started", "order_packed"}


        if __name__ == "__main__":
            SAVED.write_text(json.dumps(records(), indent=1), encoding="utf-8")
        ```

        ```yaml title="docs/snippets/ci/shop_records.yaml"
        # The Test on Every Code Change page: ten minutes of a shop, with no sink.
        # The test keeps the records in memory.
        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          # Without this, every timestamp starts at the time of the run
          logical_start_time: 2026-01-01T09:00:00

        resources:
          packers: {current_cap: 2, max_cap: 5}

        services:
          packing: {dist: constant, value: 1.5}

        arrivals:
          # An order every 2 seconds on average
          orders: {dist: exponential, rate: 0.5, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload:
              event_type: order_packed
              weight: {gen: uniform, low: 1, high: 5, decimals: 2}

        run: {until: 10 min}
        ```

    === "Builder"

        ```python title="docs/snippets/ci/test_records_builder.py"
        """The Test on Every Code Change page: a test of all records of the
        builder shop, with no Kafka and no files.

        Run it with: pytest test_records_builder.py
        Save the records that are right with: python test_records_builder.py
        """

        import json
        from pathlib import Path

        from orders import shop

        from desflow import InMemoryEgress

        SAVED = Path(__file__).parent / "saved_records.json"


        def records():
            """Every event of the run, in order."""
            memory = InMemoryEgress()
            shop().add_egress(memory).run(until="10 min")
            return memory.table("events").to_pylist()


        def test_the_records_did_not_change():
            assert records() == json.loads(SAVED.read_text(encoding="utf-8"))


        def test_every_order_that_started_was_packed_or_is_still_open():
            status = {}
            for record in records():
                status[record["key"]] = record["status"] or record["event_type"]
            assert set(status.values()) <= {"queued", "started", "order_packed"}


        if __name__ == "__main__":
            SAVED.write_text(json.dumps(records(), indent=1), encoding="utf-8")
        ```

    === "Low-level"

        ```python title="docs/snippets/ci/test_records_low_level.py"
        """The Test on Every Code Change page: a test of all records of the
        low-level shop, with no Kafka and no files.

        Run it with: pytest test_records_low_level.py
        Save the records that are right with: python test_records_low_level.py
        """

        import json
        from pathlib import Path

        from orders_low_level import run

        from desflow import InMemoryEgress

        SAVED = Path(__file__).parent / "saved_records.json"


        def records():
            """Every event of the run, in order."""
            memory = InMemoryEgress()
            run([memory])
            return memory.table("events").to_pylist()


        def test_the_records_did_not_change():
            assert records() == json.loads(SAVED.read_text(encoding="utf-8"))


        def test_every_order_that_started_was_packed_or_is_still_open():
            status = {}
            for record in records():
                status[record["key"]] = record["status"] or record["event_type"]
            assert set(status.values()) <= {"queued", "started", "order_packed"}


        if __name__ == "__main__":
            SAVED.write_text(json.dumps(records(), indent=1), encoding="utf-8")
        ```
