# Long and Large Runs

This page generates a month of orders for 1,000 customers as Parquet files, one for each day, and checks that none is missing. The run is not paced, so it takes seconds.

To make a run faster, see [Tune Performance](tune-performance.md).

---

## Before You Start

- [Files, S3 and Cloud Storage](../write-records-out/files-s3-and-cloud-storage.md#write-a-file-for-each-day) explains `__path__` and how the sinks name their files.
- [Time and Run Control](../../build-a-model/time-and-run-control/index.md) explains `factor` and `logical_start_time`.
- Install the extra: `pip install "desflow[parquet]"`.
- Try it with little data first: `OUT=trial_output CUSTOMERS=20 DAYS=3` in front of the command. `OUT` is the folder of the files, `scale_output` by default, and a trial in a folder of its own is not counted with the full run.

---

## Steps

### Set the Span

Three settings make the month: `factor: 0` does not wait, `logical_start_time` is the first day, and `run.until` is the length:

=== "YAML"

    ```yaml title="docs/snippets/yaml/data_at_scale.yaml:span"
    simulation:
      sim_id: Shop
      factor: 0
      random_seed: ${SEED:-42}
      timezone: UTC
      logical_start_time: "2026-01-01T00:00:00+00:00"

    run: {until: "${DAYS:-30} days"}
    ```

=== "Builder"

    ```python title="docs/snippets/guides/data_at_scale.py:span"
    def new_shop() -> SimulationContext:
        """A shop that runs without waiting and starts on 1 January 2026, UTC."""
        return SimulationContext(
            sim_id="Shop",
            factor=0,
            random_seed=int(os.getenv("SEED", "42")),
            timezone="UTC",
            logical_start_time=datetime(2026, 1, 1, tzinfo=timezone.utc),
        )
    ```

=== "Low-level"

    ```python title="docs/snippets/guides/data_at_scale_low_level.py:span"
    def new_env() -> DynamicRealtimeEnvironment:
        """An environment that runs without waiting and starts on 1 January 2026, UTC."""
        return DynamicRealtimeEnvironment(
            factor=0,
            logical_start_time=datetime(2026, 1, 1, tzinfo=timezone.utc),
            timezone="UTC",
        )
    ```

The period is 30 days unless `DAYS` says otherwise.

### Set the Volume

How many records you get depends on how many customers there are, and how often each one orders. Here 1,000 customers each order every 12 to 36 hours, about once a day. That is about 30,000 orders in a month. For more data, change `CUSTOMERS` or the gap. For 30 days, expect about this on a laptop:

| `CUSTOMERS` | Orders | Time | Memory | Files |
|---|---|---|---|---|
| 1,000 | 29,480 | 2 seconds | 215 MB | 1.5 MB |
| 40,000 | 1,181,670 | 54 seconds | 330 MB | 57 MB |

The settings are these:

=== "YAML"

    ```yaml title="docs/snippets/yaml/data_at_scale.yaml:volume"
    arrivals:
      # Each customer orders about once a day: a gap of 12 to 36 hours, drawn again after
      # each order
      customers:
        dist: uniform
        low: 43200
        high: 129600
        spawn: place_order
        count: ${CUSTOMERS:-1000}
        key: {gen: sequence, start: "${FIRST:-1}", format: "customer-{}"}
    ```

=== "Builder"

    ```python title="docs/snippets/guides/data_at_scale.py:volume"
    def add_customers(app: SimulationContext) -> None:
        """One arrival for each customer, ordering about once a day (12 to 36 hours apart).
        A blueprint's `count` is one arrival here, each with its own key."""
        for number in range(FIRST, FIRST + CUSTOMERS):
            app.add_arrival(
                f"customer-{number}",
                "uniform",
                low=43200,
                high=129600,
                spawn="place_order",
                key=lambda n, number=number: f"customer-{number}",
            )
    ```

=== "Low-level"

    ```python title="docs/snippets/guides/data_at_scale_low_level.py:volume"
    def add_customers(env: DynamicRealtimeEnvironment) -> None:
        """One process for each customer, ordering about once a day (12 to 36 hours apart)."""
        sampler = Sampler(seed=int(os.getenv("SEED", "42")))
        gap = DistributionConfig(dist="uniform", low=43200, high=129600)
        amounts = sampler.generator("tasks.place_order.payload.amount")
        sent = {"orders": 0}

        def customer(key):
            while True:
                yield env.timeout(sampler.sample(gap))
                amount = round(float(amounts.normal(40, 10)), 2)
                order = order_row(env, key, sent["orders"], amount)
                env.publish_event(key, order, task="place_order", instance=sent["orders"])
                sent["orders"] += 1

        for number in range(FIRST, FIRST + CUSTOMERS):
            env.process(customer(f"customer-{number}"))
    ```

If you want names of your own instead of numbers, give a list in `keys`.

### Write a File for Each Day

`__path__` in the payload names the file, here by the day. Each group of records becomes one file, so set a large `batch_size`. With the default of 500 you get many small files:

=== "YAML"

    ```yaml title="docs/snippets/yaml/data_at_scale.yaml:files"
    tasks:
      place_order:
        payload:
          # Numbered within the run, so the first customer of the run is part of the id
          order_id: {gen: sequence, format: "${FIRST:-1}-{}"}
          customer: {gen: entity}
          amount: {gen: normal, mean: 40, std: 10, decimals: 2}
          # The file of the order: the day it was placed, in the simulated calendar
          __path__: {gen: format_time, format: "${OUT:-scale_output}/%Y-%m-%d.parquet"}

    egress:
      - type: Parquet
        # One file for each batch, so a large batch gives few, large files
        batch_size: 10000
        config:
          default_path: ${OUT:-scale_output}/other.parquet
    ```

=== "Builder"

    ```python title="docs/snippets/guides/data_at_scale.py:files"
    def add_files(app: SimulationContext) -> None:
        """A Parquet sink with a large batch, and an order that names the file of its day."""
        # One file for each batch, so a large batch gives few, large files
        app.add_egress(
            ParquetStorageEgress(default_path=f"{OUT}/other.parquet"), batch_size=10000
        )
        order = Template(
            {
                # Numbered within the run, so the first customer of the run is part of the id
                "order_id": {"gen": "sequence", "format": f"{FIRST}-{{}}"},
                "customer": {"gen": "entity"},
                "amount": {"gen": "normal", "mean": 40, "std": 10, "decimals": 2},
                # The file of the order: the day it was placed, in the simulated calendar
                "__path__": {"gen": "format_time", "format": f"{OUT}/%Y-%m-%d.parquet"},
            },
            name="tasks.place_order",
        )

        @app.task(name="place_order")
        def place_order(task_id):
            return order
    ```

=== "Low-level"

    ```python title="docs/snippets/guides/data_at_scale_low_level.py:files"
    def setup_files(env: DynamicRealtimeEnvironment) -> None:
        """A Parquet sink with a large batch. One file for each batch, so a large batch
        gives few, large files."""
        env.setup_egress(
            [ParquetStorageEgress(default_path=f"{OUT}/other.parquet")], batch_size=10000
        )


    def order_row(env: DynamicRealtimeEnvironment, key: str, number: int, amount: float):
        """An order that names the file of its day."""
        # The file of the order: the day it was placed, in the simulated calendar
        day = env.start_datetime + timedelta(seconds=env.now)
        return {
            # Numbered within the run, so the first customer of the run is part of the id
            "order_id": f"{FIRST}-{number}",
            "customer": key,
            "amount": amount,
            "__path__": day.strftime(f"{OUT}/%Y-%m-%d.parquet"),
        }
    ```

### Split a Large Job

When one run is too slow or needs too much memory, run several at the same time, each with its own customers. Give each its own `FIRST`, `CUSTOMERS` and `SEED`, so that no two make the same customer or draw the same numbers. They can write into the same folder.

**No run may need what another run changes while both are running.** When it does, let desflow split the job, as [Runs That Share Data](runs-that-share-data.md) shows. Runs that you start yourself each have their own simulated time: one can be at day 20 while another is at day 3. Data in Redis or PostgreSQL does not change that, because the first run would read a status that is 17 days old. What you can split depends on the data:

| The runs share | How to split |
|---|---|
| Nothing | as below |
| Fixed data, such as the name and country of each customer | Every run reads [the same file or table](../related-records/link-orders-to-customers.md#keep-the-same-customers-in-every-run) |
| Data that changes, such as the status of a customer | With [`share`](runs-that-share-data.md#split-the-model). When the changes are already in a file or table, every run can [replay them](../../build-a-model/when-things-happen/replay-recorded-arrivals.md#read-the-rows-from-storage-or-a-database) instead |
| A number that all change, such as the stock of a shop | With [`add`](runs-that-share-data.md#split-the-model) |
| Workers, such as the same packers | Not between the customers of one warehouse. Split by warehouse, so that everything that waits for the same packers is in one run |

=== "YAML"

    ```bash
    desflow run data_at_scale.yaml --var FIRST=1 --var CUSTOMERS=500 --seed 1 &
    desflow run data_at_scale.yaml --var FIRST=501 --var CUSTOMERS=500 --seed 2 &
    wait
    ```

=== "Builder"

    ```bash
    FIRST=1 CUSTOMERS=500 SEED=1 python data_at_scale.py &
    FIRST=501 CUSTOMERS=500 SEED=2 python data_at_scale.py &
    wait
    ```

=== "Low-level"

    ```bash
    FIRST=1 CUSTOMERS=500 SEED=1 python data_at_scale_low_level.py &
    FIRST=501 CUSTOMERS=500 SEED=2 python data_at_scale_low_level.py &
    wait
    ```

A day then has one file from each run. The order ids begin with the first customer of the run, so they stay unique.

---

## Check the Result

Run the trial with the file of your form: `OUT=trial_output CUSTOMERS=20 DAYS=3 desflow run data_at_scale.yaml`, or with `python data_at_scale.py` or `python data_at_scale_low_level.py` after the same variables. Then count the rows of each day and compare the sum with what you expect. Save `data_at_scale_check.py` from [Full Files](#full-files) and run it in the same folder:

```python title="docs/snippets/guides/data_at_scale_check.py:check"
import sys
from collections import Counter
from pathlib import Path

import pyarrow.parquet as pq


def check(folder: str, customers: int, days: int) -> int:
    """Prints the files and rows of each day and returns the total rows."""
    rows: Counter = Counter()
    files: Counter = Counter()
    for path in sorted(Path(folder).glob("*.parquet")):
        day = path.name[:10]  # the day in the file name, such as 2026-01-01
        files[day] += 1
        rows[day] += pq.ParquetFile(path).metadata.num_rows
    for day in sorted(rows):
        print(f"{day}  {files[day]} file  {rows[day]:>7} rows")
    # Each customer orders once a day on average. Its first order comes 12 to 36 hours
    # in, so the total is about half a day short of customers * days.
    expected = customers * (days - 0.46)
    total = sum(rows.values())
    print(f"total {total} rows, expected about {expected:.0f}")
    assert len(rows) == days, f"{len(rows)} days have a file, expected {days}"
    assert abs(total - expected) < 0.1 * expected, (
        "the total is far from the expected volume"
    )
    return total


if __name__ == "__main__":
    folder = sys.argv[1] if len(sys.argv) > 1 else "scale_output"
    customers = int(sys.argv[2]) if len(sys.argv) > 2 else 1000
    days = int(sys.argv[3]) if len(sys.argv) > 3 else 30
    check(folder, customers, days)
```

```bash
python data_at_scale_check.py trial_output 20 3
```

```text
2026-01-01  1 file        9 rows
2026-01-02  1 file       20 rows
2026-01-03  1 file       18 rows
total 47 rows, expected about 51
```

The check fails when a day has no file, or when the sum is more than 10% from what you expect. Expect about half a day less than customers times days, because the first orders come only after 12 to 36 hours.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/yaml/data_at_scale.yaml"
        # The large data guide: a month of orders for 1,000 customers, written as one Parquet
        # file for each day. CUSTOMERS, DAYS and OUT change the size and the folder, FIRST names
        # the number of the first customer and SEED the random seed, so that separate runs can
        # each cover some of the customers. Run it with: desflow run data_at_scale.yaml
        simulation:
          sim_id: Shop
          factor: 0
          random_seed: ${SEED:-42}
          timezone: UTC
          logical_start_time: "2026-01-01T00:00:00+00:00"

        run: {until: "${DAYS:-30} days"}

        arrivals:
          # Each customer orders about once a day: a gap of 12 to 36 hours, drawn again after
          # each order
          customers:
            dist: uniform
            low: 43200
            high: 129600
            spawn: place_order
            count: ${CUSTOMERS:-1000}
            key: {gen: sequence, start: "${FIRST:-1}", format: "customer-{}"}

        tasks:
          place_order:
            payload:
              # Numbered within the run, so the first customer of the run is part of the id
              order_id: {gen: sequence, format: "${FIRST:-1}-{}"}
              customer: {gen: entity}
              amount: {gen: normal, mean: 40, std: 10, decimals: 2}
              # The file of the order: the day it was placed, in the simulated calendar
              __path__: {gen: format_time, format: "${OUT:-scale_output}/%Y-%m-%d.parquet"}

        egress:
          - type: Parquet
            # One file for each batch, so a large batch gives few, large files
            batch_size: 10000
            config:
              default_path: ${OUT:-scale_output}/other.parquet
        ```

    === "Builder"

        ```python title="docs/snippets/guides/data_at_scale.py"
        """The large data guide, built with the builder API: a month of orders for 1,000
        customers, written as Parquet files, one for each day.

        CUSTOMERS, DAYS, FIRST (the number of the first customer), SEED and OUT change the size,
        the customers, the random seed and the folder. Run it with `python data_at_scale.py`.
        """

        import logging
        import os
        from datetime import datetime, timezone

        from desflow import ParquetStorageEgress, SimulationContext
        from desflow.values import Template

        CUSTOMERS = int(os.getenv("CUSTOMERS", "1000"))
        DAYS = int(os.getenv("DAYS", "30"))
        FIRST = int(os.getenv("FIRST", "1"))
        OUT = os.getenv("OUT", "scale_output")


        def new_shop() -> SimulationContext:
            """A shop that runs without waiting and starts on 1 January 2026, UTC."""
            return SimulationContext(
                sim_id="Shop",
                factor=0,
                random_seed=int(os.getenv("SEED", "42")),
                timezone="UTC",
                logical_start_time=datetime(2026, 1, 1, tzinfo=timezone.utc),
            )


        def add_customers(app: SimulationContext) -> None:
            """One arrival for each customer, ordering about once a day (12 to 36 hours apart).
            A blueprint's `count` is one arrival here, each with its own key."""
            for number in range(FIRST, FIRST + CUSTOMERS):
                app.add_arrival(
                    f"customer-{number}",
                    "uniform",
                    low=43200,
                    high=129600,
                    spawn="place_order",
                    key=lambda n, number=number: f"customer-{number}",
                )


        def add_files(app: SimulationContext) -> None:
            """A Parquet sink with a large batch, and an order that names the file of its day."""
            # One file for each batch, so a large batch gives few, large files
            app.add_egress(
                ParquetStorageEgress(default_path=f"{OUT}/other.parquet"), batch_size=10000
            )
            order = Template(
                {
                    # Numbered within the run, so the first customer of the run is part of the id
                    "order_id": {"gen": "sequence", "format": f"{FIRST}-{{}}"},
                    "customer": {"gen": "entity"},
                    "amount": {"gen": "normal", "mean": 40, "std": 10, "decimals": 2},
                    # The file of the order: the day it was placed, in the simulated calendar
                    "__path__": {"gen": "format_time", "format": f"{OUT}/%Y-%m-%d.parquet"},
                },
                name="tasks.place_order",
            )

            @app.task(name="place_order")
            def place_order(task_id):
                return order


        def build_shop() -> SimulationContext:
            app = new_shop()
            add_customers(app)
            add_files(app)
            return app


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            build_shop().run(until=f"{DAYS} days")
        ```

    === "Low-level"

        ```python title="docs/snippets/guides/data_at_scale_low_level.py"
        """The large data guide, low-level API: a month of orders for 1,000 customers, written
        as Parquet files, one for each day.

        CUSTOMERS, DAYS, FIRST (the number of the first customer), SEED and OUT change the size,
        the customers, the random seed and the folder. Run it with `python data_at_scale_low_level.py`.
        """

        import logging
        import os
        from datetime import datetime, timedelta, timezone

        from desflow import (
            DistributionConfig,
            DynamicRealtimeEnvironment,
            ParquetStorageEgress,
            Sampler,
        )

        CUSTOMERS = int(os.getenv("CUSTOMERS", "1000"))
        DAYS = int(os.getenv("DAYS", "30"))
        FIRST = int(os.getenv("FIRST", "1"))
        OUT = os.getenv("OUT", "scale_output")


        def new_env() -> DynamicRealtimeEnvironment:
            """An environment that runs without waiting and starts on 1 January 2026, UTC."""
            return DynamicRealtimeEnvironment(
                factor=0,
                logical_start_time=datetime(2026, 1, 1, tzinfo=timezone.utc),
                timezone="UTC",
            )


        def setup_files(env: DynamicRealtimeEnvironment) -> None:
            """A Parquet sink with a large batch. One file for each batch, so a large batch
            gives few, large files."""
            env.setup_egress(
                [ParquetStorageEgress(default_path=f"{OUT}/other.parquet")], batch_size=10000
            )


        def order_row(env: DynamicRealtimeEnvironment, key: str, number: int, amount: float):
            """An order that names the file of its day."""
            # The file of the order: the day it was placed, in the simulated calendar
            day = env.start_datetime + timedelta(seconds=env.now)
            return {
                # Numbered within the run, so the first customer of the run is part of the id
                "order_id": f"{FIRST}-{number}",
                "customer": key,
                "amount": amount,
                "__path__": day.strftime(f"{OUT}/%Y-%m-%d.parquet"),
            }


        def add_customers(env: DynamicRealtimeEnvironment) -> None:
            """One process for each customer, ordering about once a day (12 to 36 hours apart)."""
            sampler = Sampler(seed=int(os.getenv("SEED", "42")))
            gap = DistributionConfig(dist="uniform", low=43200, high=129600)
            amounts = sampler.generator("tasks.place_order.payload.amount")
            sent = {"orders": 0}

            def customer(key):
                while True:
                    yield env.timeout(sampler.sample(gap))
                    amount = round(float(amounts.normal(40, 10)), 2)
                    order = order_row(env, key, sent["orders"], amount)
                    env.publish_event(key, order, task="place_order", instance=sent["orders"])
                    sent["orders"] += 1

            for number in range(FIRST, FIRST + CUSTOMERS):
                env.process(customer(f"customer-{number}"))


        def shop() -> DynamicRealtimeEnvironment:
            env = new_env()
            setup_files(env)
            add_customers(env)
            return env


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            env = shop()
            try:
                env.run(until=DAYS * 24 * 3600)
            finally:
                env.teardown()
        ```

    ```python title="docs/snippets/guides/data_at_scale_check.py"
    """The check of the large data page: count the rows and the files of each day.

    Run it from the folder of the files with `python data_at_scale_check.py [folder]
    [customers] [days]`. It reads every Parquet file under the folder, prints the rows
    and the files of each day, and stops with an error when a day has no file or the
    total is far from the volume the model should give.
    """

    import sys
    from collections import Counter
    from pathlib import Path

    import pyarrow.parquet as pq


    def check(folder: str, customers: int, days: int) -> int:
        """Prints the files and rows of each day and returns the total rows."""
        rows: Counter = Counter()
        files: Counter = Counter()
        for path in sorted(Path(folder).glob("*.parquet")):
            day = path.name[:10]  # the day in the file name, such as 2026-01-01
            files[day] += 1
            rows[day] += pq.ParquetFile(path).metadata.num_rows
        for day in sorted(rows):
            print(f"{day}  {files[day]} file  {rows[day]:>7} rows")
        # Each customer orders once a day on average. Its first order comes 12 to 36 hours
        # in, so the total is about half a day short of customers * days.
        expected = customers * (days - 0.46)
        total = sum(rows.values())
        print(f"total {total} rows, expected about {expected:.0f}")
        assert len(rows) == days, f"{len(rows)} days have a file, expected {days}"
        assert abs(total - expected) < 0.1 * expected, (
            "the total is far from the expected volume"
        )
        return total


    if __name__ == "__main__":
        folder = sys.argv[1] if len(sys.argv) > 1 else "scale_output"
        customers = int(sys.argv[2]) if len(sys.argv) > 2 else 1000
        days = int(sys.argv[3]) if len(sys.argv) > 3 else 30
        check(folder, customers, days)
    ```
