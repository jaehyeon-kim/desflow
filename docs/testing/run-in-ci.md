# Run Tests in CI

You want each change of your pipeline tested before it is merged, with the same data every time. This page sets up a job for GitHub Actions: it starts a real Kafka, sends the records of a shop to it, and compares what arrived with what was sent. Nothing outside the job is needed.

---

## Make the Same Records Every Time

The shop runs ten minutes and sends its records to a file and to Kafka. **The file is the right answer, and the topic is what your pipeline reads:**

```yaml title="docs/snippets/ci/orders.yaml"
# The Run Tests in CI page: ten minutes of a shop, sent to Kafka and to a file.
# Run it with: desflow run orders.yaml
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

Two settings make every run the same: `random_seed`, and `logical_start_time`, without which the timestamps start at the time of the run. `factor: 0` runs as fast as possible: these ten minutes take about a second.

---

## Write the Tests

Save `test_orders.py` from [Full Files](#full-files). It has two tests. The first finds any change of the records, in any field. It compares them with a file that you saved once:

```python title="docs/snippets/ci/test_orders.py:records"
def sent_lines():
    """The lines of the files, sorted, because the files have random names."""
    lines = []
    for path in Path("data").glob("sent*.jsonl"):
        lines += path.read_text(encoding="utf-8").splitlines()
    return sorted(lines)


def test_the_records_did_not_change():
    assert sent_lines() == SAVED.read_text(encoding="utf-8").splitlines()
```

The second reads the topic to its end, and expects each packed order exactly once:

```python title="docs/snippets/ci/test_orders.py:kafka"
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
    sent = [json.loads(line) for line in sent_lines()]
    in_file = [r["key"] for r in sent if r.get("event_type") == "order_packed"]
    assert sorted(in_topic) == sorted(in_file)
```

In your own project, read the output of your pipeline here in place of the topic.

---

## Add the Workflow

Save this as `.github/workflows/tests.yml`:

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

The records need about a second. Installing the packages and starting Kafka take most of the time, and the page of the run on GitHub shows how long each step took. The 15 minutes are only the limit at which GitHub stops the job. `requirements.txt` names the packages. [odctl](../get-started/local-services.md) starts Kafka in Docker, which GitHub's Ubuntu machines have:

```text title="docs/snippets/ci/requirements.txt"
desflow[kafka,parquet]
odctl>=1.0,<2
pytest
```

Add the version that you use to each line, such as `==` and the number that `pip show desflow` prints. Add a line for `numpy` with its version, and for `faker` if you use it: they draw the random numbers. A new release of one of them may draw others, and then the first test fails. [What Is Not Covered](../about/compatibility.md#what-is-not-covered) says what stays the same.

A step fails when its command ends with an exit code other than 0:

| Command | Ends with 1 when |
|---|---|
| `desflow check` | the blueprint has a mistake |
| `desflow run` | the model fails on the way, or a sink could not write all its records, for example because Kafka does not answer |
| `desflow test` | a number is not the expected one, as in [Test a Model](../how-to/analysis/test-a-model.md#write-tests-in-the-blueprint) |
| `pytest` | a test fails |

### Test Records without Kafka

Do you only want to know that the data stays the same? Then no service is needed. The shop has no sink, and the test keeps the records [in memory](../how-to/storage-and-tables/keep-records-in-memory.md):

```python title="docs/snippets/ci/test_records.py"
"""The Run Tests in CI page: a test of all records of a blueprint, with no Kafka and no
files.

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

Save it beside the blueprint, write the right records once with `python test_records.py`, and commit `saved_records.json`. The job needs `desflow[parquet]` and `pytest`, and runs `pytest test_records.py`.

### Test a Python Model without Kafka

A model on its own needs no service either. Its `requirements.txt` names desflow, numpy, pytest and mypy with their versions, because the test compares with saved numbers. Run `python -c "import test_a_model; test_a_model.save_results()"` once and commit the file that it writes. This one checks and tests the shop of [Test a Model](../how-to/analysis/test-a-model.md):

```yaml title="docs/snippets/ci/model-tests.yml"
name: Model
on: [push, pull_request]

permissions:
  contents: read

jobs:
  model:
    runs-on: ubuntu-latest
    timeout-minutes: 10
    steps:
      - uses: actions/checkout@v7
      - uses: actions/setup-python@v7
        with: {python-version: "3.12"}
      # desflow, numpy, pytest and mypy, each with its version
      - run: pip install -r requirements.txt

      # Builds the model without running it. The file needs an `app` at its top level
      - run: desflow check test_a_model.py

      - run: mypy --strict test_a_model.py
      - run: pytest test_a_model.py
```

---

## Try It on Your Machine

Save `orders.yaml`, `test_orders.py` and `requirements.txt` in one folder. Run the shop, save its records as the right ones, and test:

```bash
pip install -r requirements.txt
odctl up kafka-lite
desflow run orders.yaml
python test_orders.py
pytest test_orders.py
```

pytest reports 2 passed. Commit `saved_orders.jsonl`, but not the folder `data`. Delete `data` before you run the shop again, because each run adds new files to it.

Now change `high: 5` to `high: 6`, delete `data` and run again. The first test fails, because the weights are different. If you wanted the change, run `python test_orders.py` to save the new records. `odctl down kafka-lite --volumes` stops Kafka.

---

## When the Records Differ

If the first test fails and you changed nothing on purpose, look for one of these:

- **No seed, or no `logical_start_time`.**
- **Another version** of desflow, NumPy or Faker. Each may draw its random numbers in another way after an upgrade. The [Changelog](../about/changelog.md) of desflow says when it does.
- **A part of the model has a new name.** Each task, arrival and field draws its own random numbers, and its name decides which.
- **Files of an earlier run** are still in `data`.
- **Another `timezone` in the model.** The time zone of the machine does not matter, and neither does the machine itself, as [What Is Not Covered](../about/compatibility.md#what-is-not-covered) says in detail.
- **Another version of a file** that the model reads.

---

## Full Files

??? example "Full files"

    ```yaml title="docs/snippets/ci/shop_records.yaml"
    # The Run Tests in CI page: ten minutes of a shop, with no sink. The test keeps the
    # records in memory.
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

    ```python title="docs/snippets/ci/test_orders.py"
    """The Run Tests in CI page: tests of the records that `desflow run orders.yaml` made.

    Run it with: pytest test_orders.py
    Save the records that are right with: python test_orders.py
    """

    import asyncio
    import json
    import os
    from pathlib import Path

    from aiokafka import AIOKafkaConsumer, TopicPartition

    SAVED = Path("saved_orders.jsonl")
    SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")


    def sent_lines():
        """The lines of the files, sorted, because the files have random names."""
        lines = []
        for path in Path("data").glob("sent*.jsonl"):
            lines += path.read_text(encoding="utf-8").splitlines()
        return sorted(lines)


    def test_the_records_did_not_change():
        assert sent_lines() == SAVED.read_text(encoding="utf-8").splitlines()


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
        sent = [json.loads(line) for line in sent_lines()]
        in_file = [r["key"] for r in sent if r.get("event_type") == "order_packed"]
        assert sorted(in_topic) == sorted(in_file)


    if __name__ == "__main__":
        SAVED.write_text("\n".join(sent_lines()) + "\n", encoding="utf-8")
    ```

---

## Where to Go Next

- [Test a Data Pipeline](../how-to/analysis/test-on-faulty-records.md): send some records late, twice or not at all.
- [Test a Model](../how-to/analysis/test-a-model.md): test the numbers of the model and not its records.
- [Keep Records in Memory](../how-to/storage-and-tables/keep-records-in-memory.md): read the records of a run as tables in Python.
