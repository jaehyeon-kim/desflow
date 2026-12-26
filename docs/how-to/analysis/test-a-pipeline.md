# Score Alerts with True Labels

You have an alert that should fire when something goes wrong. Does it? You cannot wait for a real accident to find out. A simulation can plant one at a known time and write down when. This page plants a sudden rush of orders, and scores a detector that must find it.

---

## Before You Start

- [Scenarios](../../user-guide/live-runs-and-connectors/scenarios.md#record-what-a-change-was-for) explains the step that changes a run and its label.
- Here the shop itself has a fault. If the shop is fine but its records arrive late or twice, see [Test a Data Pipeline](test-on-faulty-records.md).
- Install `pip install pytest "desflow[parquet]"`.

---

## Steps

### Plant a Fault and Label It

An order comes every 2 seconds on average. At 300 seconds, three times as many come, and at 360 seconds it is over. Each step has a `record`, which publishes a **label**: the true time at which the fault begins or ends.

Two sinks write the results. One gets the events, and one gets the labels. The detector reads only the events, so it cannot see the answer:

=== "YAML"

    ```yaml title="docs/snippets/yaml/test_a_pipeline.yaml:sinks"
    egress:
      # The data under test: events only, with no label
      - type: Jsonl
        config: {default_path: "${OUT:-output}/data/events.jsonl"}
        when: events
      # The labels only, for the scorer
      - type: Jsonl
        config: {default_path: "${OUT:-output}/labels/labels.jsonl"}
        when: labels
    ```

    ```yaml title="docs/snippets/yaml/test_a_pipeline.yaml:scenario"
    scenario:
      # The fault: the order rate triples at 300 seconds, and a label says so
      - at: 300
        path: Shop.arrival.orders.rate
        value: 1.5
        record: {fault: order_surge, phase: start}
      # The end of the fault, with a label too
      - at: 360
        path: Shop.arrival.orders.rate
        value: 0.5
        record: {fault: order_surge, phase: end}
    ```

    `run_shop` runs the blueprint and sets the folder:

    ```python title="docs/snippets/guides/pipeline_shop_yaml.py:shop"
    def run_shop(folder: Path) -> None:
        """Runs the shop of the blueprint, writing its data and labels under `folder`."""
        blueprint = Path(__file__).with_name("test_a_pipeline.yaml")
        SimulationContext.from_yaml(blueprint, variables={"OUT": str(folder)}).run()
    ```

=== "Builder"

    ```python title="docs/snippets/guides/pipeline_shop_builder.py:shop"
    def run_shop(folder: Path) -> None:
        """Runs the shop, writing its data and labels under `folder`."""
        app = (
            SimulationContext(sim_id="Shop", factor=0, random_seed=7)
            .add_resource("packers", current_cap=3, max_cap=5)
            .add_service("packing", dist="constant", value=1.5)
            .add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")
            # The data under test: events only, with no label
            .add_egress(
                JsonlStorageEgress(default_path=f"{folder}/data/events.jsonl"),
                when=lambda record: record["stream_type"] == "event",
            )
            # The labels only, for the scorer
            .add_egress(
                JsonlStorageEgress(default_path=f"{folder}/labels/labels.jsonl"),
                when="labels",
            )
            .add_scenario(
                [
                    # The fault: the order rate triples at 300 seconds, and a label says so
                    {
                        "at": 300,
                        "path": "Shop.arrival.orders.rate",
                        "value": 1.5,
                        "record": {"fault": "order_surge", "phase": "start"},
                    },
                    # The end of the fault, with a label too
                    {
                        "at": 360,
                        "path": "Shop.arrival.orders.rate",
                        "value": 0.5,
                        "record": {"fault": "order_surge", "phase": "end"},
                    },
                ]
            )
        )

        @app.task(name="pack_order", service_id="packing", resource_id="packers")
        def pack_order(task_id):
            return {"event_type": "order_packed"}

        app.run(until="10 min")
    ```

=== "Low-level"

    ```python title="docs/snippets/guides/pipeline_shop_low_level.py:shop"
    def run_shop(folder: Path) -> None:
        """Runs the shop, writing its data and labels under `folder`."""
        env = DynamicRealtimeEnvironment(factor=0)
        env.registry.register_sim_parameter(PARAMS)
        env.setup_egress(
            [
                # The data under test: events only, with no label
                JsonlStorageEgress(default_path=f"{folder}/data/events.jsonl"),
                # The labels only, for the scorer
                JsonlStorageEgress(default_path=f"{folder}/labels/labels.jsonl"),
            ],
            predicates=[lambda record: record["stream_type"] == "event", None],
            labels=[False, True],
        )
        packers = DynamicResource(env, "Shop", "packers")
        env.process(run_scenario(env, STEPS, until=600))
        env.process(orders(env, packers, Sampler(seed=7)))
        try:
            env.run(until=600)
        finally:
            env.teardown()
    ```

The label file holds two lines: one with `sim_ts` 300 and the phase `start`, and one with 360 and `end`.

### Write the Pipeline Under Test

The detector counts the finished orders in each 10 seconds. If there are more than 2.5 times as many as in a usual window of the last two minutes, it sends an alert. **It looks only at the past.** A detector that compares with the whole day uses data that it would not have yet, and scores too well:

```python title="docs/snippets/guides/pipeline_under_test.py:pipeline"
def count_orders(events: list[dict], window: int) -> list[int]:
    """Returns the number of finished orders in each window, from the first window."""
    packed: Counter = Counter()
    for event in events:
        if "event_type" in event:
            packed[int(event["sim_ts"] // window)] += 1
    return [packed[number] for number in range(max(packed) + 1)]


def find_surges(
    events: list[dict], window: int = 10, factor: float = 2.5, before: int = 12
) -> list[int]:
    """Returns the time of each alert: the end of a window with more than `factor` times
    the usual orders of the `before` windows ahead of it."""
    counts = count_orders(events, window)
    alerts = []
    for number in range(before, len(counts)):
        usual = statistics.median(counts[number - before : number])
        if counts[number] > factor * usual:
            alerts.append((number + 1) * window)
    return alerts
```

### Score It Against the Labels

An alert is right when it comes during a fault or up to 30 seconds after it. Three numbers say how good the detector is:

- **Precision:** the share of the alerts that are right. Low means many false alarms.
- **Recall:** the share of the faults that are caught. Low means that it misses many.
- **Delay:** the time from the start of a fault to its first alert.


```python title="docs/snippets/guides/pipeline_under_test.py:score"
def score(alerts: list[int], labels: list[dict], grace: int = 30) -> dict:
    """Compares the alerts with the planted faults. An alert belongs to a fault when it
    comes between its start and `grace` seconds after its end."""
    starts = [each["sim_ts"] for each in labels if each["label"]["phase"] == "start"]
    ends = [each["sim_ts"] for each in labels if each["label"]["phase"] == "end"]
    delays, right = [], set()
    # A fault that is still going on when the run stops has no end
    for start, end in zip_longest(starts, ends, fillvalue=float("inf")):
        hits = [alert for alert in alerts if start <= alert <= end + grace]
        right.update(hits)
        if hits:
            delays.append(hits[0] - start)
    return {
        "caught": len(delays),
        "missed": len(starts) - len(delays),
        "false": len(alerts) - len(right),
        # The share of the alerts that are right, and of the faults that are caught
        "precision": len(right) / len(alerts) if alerts else None,
        "recall": len(delays) / len(starts),
        # Seconds from the start of a fault to its first alert, on average
        "delay": statistics.mean(delays) if delays else None,
    }
```

For this run the alerts come at 330, 340 and 350 seconds. The first is 30 seconds after the start of the fault, because the rush needs time to show in the finished orders. Precision and recall are both 1.

**One fault proves little.** With the seed 2 the same detector also sends a false alarm, and with the seed 5 it misses the fault. For a score that you can trust, plant many faults. A [random incident](../../user-guide/live-runs-and-connectors/scenarios.md#random-incidents) takes the place of the two steps, and the shop runs for a day:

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

    Call `add_incident` in place of `add_scenario`, with the same values. [Random Incidents](../../user-guide/live-runs-and-connectors/scenarios.md#random-incidents) shows the call.

=== "Low-level"

    Use an `IncidentConfig`, as [Random Incidents](../../user-guide/live-runs-and-connectors/scenarios.md#random-incidents) shows.

It writes the same labels, with the phases `start` and `end`, so `score` works as it is. Save the day from [Full Files](#full-files) and this script beside `pipeline_under_test.py`, and run both:

```python title="docs/snippets/guides/score_the_day.py"
"""The Score Alerts with True Labels page: the score of a whole day with many faults.
Run test_a_pipeline_day.yaml first, with this file and pipeline_under_test.py beside it.
"""

from pipeline_under_test import find_surges, read_lines, score

alerts = find_surges(read_lines("output/data"))
result = score(alerts, read_lines("output/labels"))
print(len(alerts), "alerts")
for name, value in result.items():
    print(f"{name}: {value:.2f}")
```

```bash
desflow run test_a_pipeline_day.yaml
python score_the_day.py
```

This day has 24 rushes. The detector finds 22 of them, after 18 seconds on average, and only 41% of its 160 alerts are right. That is a much worse score than the single fault gave.

### Write the Tests

Turn this into tests. The last one matters: **it shows that the test can fail.** A detector that waits for ten times the usual orders must miss the fault:

```python title="docs/snippets/guides/test_a_pipeline.py:tests"
def test_the_labels_name_the_planted_fault(run):
    _, labels = run
    assert [label["label"]["phase"] for label in labels] == ["start", "end"]
    assert [label["sim_ts"] for label in labels] == [300.0, 360.0]


def test_the_data_carries_no_label(run):
    events, _ = run
    assert {event["stream_type"] for event in events} == {"event"}


def test_the_pipeline_catches_the_fault_without_a_false_alarm(run):
    events, labels = run
    result = score(find_surges(events), labels)
    assert result["recall"] == 1.0 and result["precision"] == 1.0
    assert result["delay"] <= 30


def test_a_pipeline_that_is_too_strict_misses_the_fault(run):
    events, labels = run
    assert score(find_surges(events, factor=10), labels)["missed"] == 1
```

---

## Check the Result

Save the shop of your form as `pipeline_shop.py`, in a folder with `pipeline_under_test.py` and `test_a_pipeline.py`. The YAML form also needs `test_a_pipeline.yaml`. Then run:

```bash
pytest test_a_pipeline.py
```

pytest reports 4 passed, in all three forms.

The numbers belong to one seed. A new release of desflow may draw its random numbers in another way, so after an upgrade run the tests again and look at what changed.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/yaml/test_a_pipeline_day.yaml"
        # The Score Alerts with True Labels page: a day of the shop with many rushes of orders,
        # at random times, each with a label at its start and at its end.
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
            config: {default_path: "${OUT:-output}/data/events.jsonl"}
            when: events
          - type: Jsonl
            config: {default_path: "${OUT:-output}/labels/labels.jsonl"}
            when: labels

        run: {until: 24 h}
        ```

    === "Builder"

        The day of rushes is in YAML only.

    === "Low-level"

        The day of rushes is in YAML only.

    ```python title="docs/snippets/guides/pipeline_under_test.py"
    """The pipeline under test and its scorer, for the Score Alerts with True Labels page.

    The pipeline reads the events of a run and flags the windows with unusually many orders.
    The scorer compares what it flagged with the labels of the faults the run planted.
    """

    import glob
    import json
    import statistics
    from collections import Counter
    from itertools import zip_longest


    def read_lines(folder: str) -> list[dict]:
        """Every JSON line of every file under `folder`, in time order."""
        lines = []
        for path in glob.glob(f"{folder}/*.jsonl"):
            with open(path) as file:
                lines += [json.loads(line) for line in file]
        return sorted(lines, key=lambda line: line["sim_ts"])


    def count_orders(events: list[dict], window: int) -> list[int]:
        """Returns the number of finished orders in each window, from the first window."""
        packed: Counter = Counter()
        for event in events:
            if "event_type" in event:
                packed[int(event["sim_ts"] // window)] += 1
        return [packed[number] for number in range(max(packed) + 1)]


    def find_surges(
        events: list[dict], window: int = 10, factor: float = 2.5, before: int = 12
    ) -> list[int]:
        """Returns the time of each alert: the end of a window with more than `factor` times
        the usual orders of the `before` windows ahead of it."""
        counts = count_orders(events, window)
        alerts = []
        for number in range(before, len(counts)):
            usual = statistics.median(counts[number - before : number])
            if counts[number] > factor * usual:
                alerts.append((number + 1) * window)
        return alerts


    def score(alerts: list[int], labels: list[dict], grace: int = 30) -> dict:
        """Compares the alerts with the planted faults. An alert belongs to a fault when it
        comes between its start and `grace` seconds after its end."""
        starts = [each["sim_ts"] for each in labels if each["label"]["phase"] == "start"]
        ends = [each["sim_ts"] for each in labels if each["label"]["phase"] == "end"]
        delays, right = [], set()
        # A fault that is still going on when the run stops has no end
        for start, end in zip_longest(starts, ends, fillvalue=float("inf")):
            hits = [alert for alert in alerts if start <= alert <= end + grace]
            right.update(hits)
            if hits:
                delays.append(hits[0] - start)
        return {
            "caught": len(delays),
            "missed": len(starts) - len(delays),
            "false": len(alerts) - len(right),
            # The share of the alerts that are right, and of the faults that are caught
            "precision": len(right) / len(alerts) if alerts else None,
            "recall": len(delays) / len(starts),
            # Seconds from the start of a fault to its first alert, on average
            "delay": statistics.mean(delays) if delays else None,
        }


    ```

    ```python title="docs/snippets/guides/test_a_pipeline.py"
    """The Score Alerts with True Labels page: tests of a pipeline against the labels of a
    planted fault.

    Save the shop of your form from the page as pipeline_shop.py in the folder of this file,
    with pipeline_under_test.py, and run: pytest test_a_pipeline.py
    """

    import pytest
    from pipeline_shop import run_shop
    from pipeline_under_test import find_surges, read_lines, score


    @pytest.fixture(scope="module")
    def run(tmp_path_factory):
        """One run of the shop: its events and its labels."""
        folder = tmp_path_factory.mktemp("run")
        run_shop(folder)
        return read_lines(f"{folder}/data"), read_lines(f"{folder}/labels")


    def test_the_labels_name_the_planted_fault(run):
        _, labels = run
        assert [label["label"]["phase"] for label in labels] == ["start", "end"]
        assert [label["sim_ts"] for label in labels] == [300.0, 360.0]


    def test_the_data_carries_no_label(run):
        events, _ = run
        assert {event["stream_type"] for event in events} == {"event"}


    def test_the_pipeline_catches_the_fault_without_a_false_alarm(run):
        events, labels = run
        result = score(find_surges(events), labels)
        assert result["recall"] == 1.0 and result["precision"] == 1.0
        assert result["delay"] <= 30


    def test_a_pipeline_that_is_too_strict_misses_the_fault(run):
        events, labels = run
        assert score(find_surges(events, factor=10), labels)["missed"] == 1


    ```

    === "YAML"

        ```yaml title="docs/snippets/yaml/test_a_pipeline.yaml"
        # The Score Alerts with True Labels page: a shop with a planted fault. Orders surge at
        # 300 seconds and the label of the fault goes only to the labels sink. OUT is the folder
        # the two sinks write under. Run it with: desflow run test_a_pipeline.yaml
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
          # The data under test: events only, with no label
          - type: Jsonl
            config: {default_path: "${OUT:-output}/data/events.jsonl"}
            when: events
          # The labels only, for the scorer
          - type: Jsonl
            config: {default_path: "${OUT:-output}/labels/labels.jsonl"}
            when: labels

        scenario:
          # The fault: the order rate triples at 300 seconds, and a label says so
          - at: 300
            path: Shop.arrival.orders.rate
            value: 1.5
            record: {fault: order_surge, phase: start}
          # The end of the fault, with a label too
          - at: 360
            path: Shop.arrival.orders.rate
            value: 0.5
            record: {fault: order_surge, phase: end}

        run: {until: 10 min}
        ```

        ```python title="docs/snippets/guides/pipeline_shop_yaml.py"
        """The Score Alerts with True Labels page, YAML form: runs test_a_pipeline.yaml, beside
        this file, with its sinks under `folder`. Save it as pipeline_shop.py for the tests."""

        from pathlib import Path

        from desflow import SimulationContext


        def run_shop(folder: Path) -> None:
            """Runs the shop of the blueprint, writing its data and labels under `folder`."""
            blueprint = Path(__file__).with_name("test_a_pipeline.yaml")
            SimulationContext.from_yaml(blueprint, variables={"OUT": str(folder)}).run()


        ```

    === "Builder"

        ```python title="docs/snippets/guides/pipeline_shop_builder.py"
        """The Score Alerts with True Labels page, builder form: the shop with a planted fault.
        Save it as pipeline_shop.py for the tests."""

        from pathlib import Path

        from desflow import JsonlStorageEgress, SimulationContext


        def run_shop(folder: Path) -> None:
            """Runs the shop, writing its data and labels under `folder`."""
            app = (
                SimulationContext(sim_id="Shop", factor=0, random_seed=7)
                .add_resource("packers", current_cap=3, max_cap=5)
                .add_service("packing", dist="constant", value=1.5)
                .add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")
                # The data under test: events only, with no label
                .add_egress(
                    JsonlStorageEgress(default_path=f"{folder}/data/events.jsonl"),
                    when=lambda record: record["stream_type"] == "event",
                )
                # The labels only, for the scorer
                .add_egress(
                    JsonlStorageEgress(default_path=f"{folder}/labels/labels.jsonl"),
                    when="labels",
                )
                .add_scenario(
                    [
                        # The fault: the order rate triples at 300 seconds, and a label says so
                        {
                            "at": 300,
                            "path": "Shop.arrival.orders.rate",
                            "value": 1.5,
                            "record": {"fault": "order_surge", "phase": "start"},
                        },
                        # The end of the fault, with a label too
                        {
                            "at": 360,
                            "path": "Shop.arrival.orders.rate",
                            "value": 0.5,
                            "record": {"fault": "order_surge", "phase": "end"},
                        },
                    ]
                )
            )

            @app.task(name="pack_order", service_id="packing", resource_id="packers")
            def pack_order(task_id):
                return {"event_type": "order_packed"}

            app.run(until="10 min")


        ```

    === "Low-level"

        ```python title="docs/snippets/guides/pipeline_shop_low_level.py"
        """The Score Alerts with True Labels page, low-level form: the shop with a planted
        fault. Save it as pipeline_shop.py for the tests."""

        import itertools
        from pathlib import Path

        from desflow import (
            CapacityConfig,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            JsonlStorageEgress,
            Sampler,
            SimParameter,
            run_scenario,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
            service={"packing": DistributionConfig(dist="constant", value=1.5)},
            resources={"packers": CapacityConfig(current_cap=3, max_cap=5)},
        )

        # The fault: the order rate triples at 300 seconds, and a label says so
        STEPS = [
            {
                "at": 300,
                "path": "Shop.arrival.orders.rate",
                "value": 1.5,
                "record": {"fault": "order_surge", "phase": "start"},
            },
            # The end of the fault, with a label too
            {
                "at": 360,
                "path": "Shop.arrival.orders.rate",
                "value": 0.5,
                "record": {"fault": "order_surge", "phase": "end"},
            },
        ]


        def pack_order(env, packers, sampler, key, task_id):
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


        def run_shop(folder: Path) -> None:
            """Runs the shop, writing its data and labels under `folder`."""
            env = DynamicRealtimeEnvironment(factor=0)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress(
                [
                    # The data under test: events only, with no label
                    JsonlStorageEgress(default_path=f"{folder}/data/events.jsonl"),
                    # The labels only, for the scorer
                    JsonlStorageEgress(default_path=f"{folder}/labels/labels.jsonl"),
                ],
                predicates=[lambda record: record["stream_type"] == "event", None],
                labels=[False, True],
            )
            packers = DynamicResource(env, "Shop", "packers")
            env.process(run_scenario(env, STEPS, until=600))
            env.process(orders(env, packers, Sampler(seed=7)))
            try:
                env.run(until=600)
            finally:
                env.teardown()


        ```
