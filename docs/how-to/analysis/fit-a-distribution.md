# Fit a Distribution

You have measured how long something takes, or when orders came in. Which distribution should your model use? desflow tries the common ones on your numbers and tells you which fit. This page does it for the gaps between orders in a log, and puts the result into a model.

---

## Before You Start

- [Fitting the Inputs](../../learn/inputs/fit-the-inputs.md) fits the shop's packing times and checks what the choice changes.
- [All Fitting Options](../../user-guide/model-parts/input-fitting.md) describes every option.
- Fitting needs the `fit` extra: `pip install "desflow[fit]"`.

---

## Steps

### Make the Column

For a service, use its durations as they are. For arrivals, use **the gaps between orders**, not the times at which they came. So turn the times of the log into gaps:

```python title="docs/snippets/guides/fit_a_distribution.py:gaps"
with LOG.open(newline="", encoding="utf-8") as handle:
    placed = [
        datetime.fromisoformat(row["placed_at"]) for row in csv.DictReader(handle)
    ]
# An arrival is fitted to the gaps between orders, not to the times themselves
return [
    (later - earlier).total_seconds() for earlier, later in zip(placed, placed[1:])
]
```

`order_log.csv` holds 300 orders of one afternoon, made up for this page. To use the command `desflow fit`, write the gaps into a CSV file with the header `gap_seconds`:

```python title="docs/snippets/guides/fit_a_distribution.py:write-gaps"
path = Path(folder) / "gaps.csv"
path.write_text("gap_seconds\n" + "".join(f"{gap}\n" for gap in gaps()))
```

`python fit_a_distribution.py` writes this `gaps.csv` for you.

### Fit It

Say in which unit the numbers are, and what they cannot be. A gap is in seconds and never below 0:

```python title="docs/snippets/guides/fit_a_distribution.py:fit"
result = fit_column(gaps(), unit="s", lower=0)
print(result.text())  # every candidate, its status and diagnostics
```

The command does the same: `desflow fit gaps.csv --column gap_seconds --unit s --lower 0 --out fitted/orders.yaml`. Both print this table. Its parameters are in seconds, whatever the `--unit` of your numbers is:

<!-- records: fit-gaps -->
```text
299 rows: 299 used, 0 missing, 0 invalid
family            status              AIC  KS stat KS p (approx.)  parameters or reason
exponential *     fitted             1205  0.03517         0.8404  rate=0.36388
normal            fitted             1487   0.1707      4.359e-08  mean=2.74816, std=2.88857 (can draw below the lower bound 0)
lognormal         skipped                                          lognormal needs every value above 0; 5 are not
truncated_normal  did not fit                                      RuntimeError: Maximum number of function evaluations has been exceeded.
constant          skipped                                          the values are not all equal
uniform           rejected                                         its mean is 12.75, the data's is 2.748: more than 25% apart
triangular        rejected                                         out of the family's range: triangular low is a time and must be 0 or more, got -1.2701238878321361
gamma             skipped                                          gamma needs every value above 0; 5 are not
weibull           skipped                                          weibull needs every value above 0; 5 are not
empirical         fitted                                           values: 299 numbers
* best: exponential
```

### Read the Table

- **Skipped** means that it cannot fit your data at all. The log gives times to a tenth of a second, so 5 gaps are 0, and `gamma`, `weibull` and `lognormal` need values above 0.
- **Did not fit** means that the search for its numbers failed. The truncated normal is too far from the shape of these gaps.
- **Rejected** means that it was fitted, but its mean or spread is more than 25% off, or it makes impossible values. Here `uniform` reaches far beyond most gaps, and `triangular` starts below 0.
- **Fitted** means that its numbers were found, not yet that it is a good choice. When its **KS p** is below about 0.05, do not use it. Among the others, the lowest [AIC](../../user-guide/model-parts/input-fitting.md#aic-and-the-ks-test) is the best. That is `exponential`, with `rate: 0.36388`: an order every 2.75 seconds on average. `normal` was fitted too, but its KS p is almost 0, and it can draw a gap below 0.

**Are two of them close?** Then run the model with each and see whether your answer changes, as [Fitting the Inputs](../../learn/inputs/fit-the-inputs.md#try-both-close-fits) does. And look at the picture, not only at the table: `--plot fit.png`, or `result.plot("fit.png")`.

### Load It

=== "YAML"

    `--out` has written the best fit to a file. From Python, this does it:

    ```python title="docs/snippets/guides/fit_a_distribution.py:write"
    path = Path(folder) / "fitted" / "orders.yaml"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(result.yaml(source="order_log.csv, gaps between placed_at"))
    ```

    Include the file in your blueprint. An arrival also needs the task that it starts, so add `spawn`:

    ```yaml title="docs/snippets/yaml/fit_a_distribution.yaml:include"
    arrivals:
      # The fitted gaps, with the task each order starts added to them
      orders: !include {file: fitted/orders.yaml, spawn: pack_order}
    ```

    The file:

    ```yaml title="docs/snippets/yaml/fitted/orders.yaml"
    # Fitted by desflow fit from order_log.csv, gaps between placed_at: exponential, from
    # 299 values in s, written in seconds.
    dist: exponential

    rate: 0.36388
    ```

=== "Builder"

    ```python title="docs/snippets/guides/fit_a_distribution.py:load"
    # The best fit's settings, such as dist="exponential", rate=0.36388
    .add_arrival("orders", **result.settings())
    ```

=== "Low-level"

    ```python title="docs/snippets/guides/fit_a_distribution_low_level.py:load"
    def params(result) -> SimParameter:
        """One packer, with the fitted arrivals."""
        return SimParameter(
            sim_id="Shop",
            # The best fit's settings, such as dist="exponential", rate=0.36388
            arrival={"orders": DistributionConfig(**result.settings())},
            service={"packing": DistributionConfig(dist="gamma", shape=4, scale=0.375)},
            resources={"packers": CapacityConfig(current_cap=1, max_cap=2)},
        )
    ```

To take another one than the best, use `result.settings("normal")`.

### When Nothing Fits

If no distribution fits, desflow uses your data itself: it draws one of your values at random. This is the `empirical` distribution. For many values, a histogram is shorter:

```python title="docs/snippets/guides/fit_a_distribution.py:empirical"
result = fit_column(gaps(), unit="s", candidates=["empirical"], bins=10)
```

On the command line, add `--candidates empirical --bins 10`. Such a distribution never draws a value outside your data. If your longest gap was 20 seconds, the model never sees a longer one.

---

## Check the Result

Save the files of your form from [Full Files](#full-files) in one folder, and `fitted/orders.yaml` in a folder `fitted` inside it. The scripts also need the log:

```bash
curl -O https://raw.githubusercontent.com/jaehyeon-kim/desflow/main/docs/snippets/guides/order_log.csv
```

Each form then runs the shop for an hour. One packer packs 1,335 orders in all of them, because they use the same seed:

=== "YAML"

    The run prints its records, and this keeps the last count of finished orders:

    ```bash
    desflow run fit_a_distribution.yaml --stdout | grep flows.orders.finished | tail -n 1
    ```

    ```text
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.flows.orders.finished","value":1335}
    ```

=== "Builder"

    ```bash
    python fit_a_distribution.py
    ```

    ```text
    orders packed in an hour: 1335
    ```

    The script prints the table first, and writes `gaps.csv`.

=== "Low-level"

    ```bash
    python fit_a_distribution_low_level.py
    ```

    ```text
    orders packed in an hour: 1335
    ```

    The script needs `fit_a_distribution.py` beside it, and prints the table first.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/yaml/fit_a_distribution.yaml"
        # The Fit a Distribution guide: the shop with arrivals fitted to an order log.
        # The fitted/ folder beside it holds the best fit, orders.yaml. write() in
        # docs/snippets/guides/fit_a_distribution.py, or desflow fit on gaps.csv with
        # --out fitted/orders.yaml, writes it again. Run it with: desflow run
        # fit_a_distribution.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        resources:
          packers: {current_cap: 1, max_cap: 2}

        services:
          packing: {dist: gamma, shape: 4, scale: 0.375}

        arrivals:
          # The fitted gaps, with the task each order starts added to them
          orders: !include {file: fitted/orders.yaml, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload: {event_type: order_packed}

        stats: basic

        run: {until: 1 h}
        ```

        ```yaml title="docs/snippets/yaml/fitted/orders.yaml"
        # Fitted by desflow fit from order_log.csv, gaps between placed_at: exponential, from
        # 299 values in s, written in seconds.
        dist: exponential

        rate: 0.36388
        ```

    === "Builder"

        ```python title="docs/snippets/guides/fit_a_distribution.py"
        """Fit a Distribution: the gaps between orders in an order log, fitted and loaded.

        order_log.csv is an illustrative log of 300 orders placed one afternoon, with the
        time each was placed. The script turns the times into the gaps between orders,
        fits them, prints the table of candidates, and runs the shop for an hour with the
        fitted arrivals. `write_gaps` writes the gaps to gaps.csv, and `write` saves the settings for a blueprint's `!include`.
        """

        import csv
        import logging
        from datetime import datetime
        from pathlib import Path

        from desflow import SimulationContext, fit_column

        logging.basicConfig(
            level=logging.WARNING, format="%(levelname)s [%(asctime)s] %(message)s"
        )
        LOG = Path(__file__).resolve().parent / "order_log.csv"


        def gaps():
            """The gaps between consecutive orders, in seconds."""
            with LOG.open(newline="", encoding="utf-8") as handle:
                placed = [
                    datetime.fromisoformat(row["placed_at"]) for row in csv.DictReader(handle)
                ]
            # An arrival is fitted to the gaps between orders, not to the times themselves
            return [
                (later - earlier).total_seconds() for earlier, later in zip(placed, placed[1:])
            ]


        def write_gaps(folder):
            """Writes the gaps to a CSV column, for `desflow fit`."""
            path = Path(folder) / "gaps.csv"
            path.write_text("gap_seconds\n" + "".join(f"{gap}\n" for gap in gaps()))
            return path


        def fit():
            """Every family fitted to the gaps."""
            result = fit_column(gaps(), unit="s", lower=0)
            print(result.text())  # every candidate, its status and diagnostics
            return result


        def histogram():
            """The empirical alternative: the gaps as a histogram of 10 bins."""
            result = fit_column(gaps(), unit="s", candidates=["empirical"], bins=10)
            return result


        def write(result, folder):
            """Writes the best fit where a blueprint includes it."""
            path = Path(folder) / "fitted" / "orders.yaml"
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(result.yaml(source="order_log.csv, gaps between placed_at"))
            return path


        def shop(result) -> SimulationContext:
            """One packer, with the fitted arrivals."""
            app = (
                SimulationContext(sim_id="Shop", factor=0, random_seed=42)
                .add_resource("packers", current_cap=1, max_cap=2)
                .add_service("packing", dist="gamma", shape=4, scale=0.375)
                # The best fit's settings, such as dist="exponential", rate=0.36388
                .add_arrival("orders", **result.settings())
                .with_stats("basic")
            )

            @app.task(service_id="packing", resource_id="packers")
            def pack_order(task_id):
                return {"event_type": "order_packed"}

            @app.arrival_loop("orders")
            def order_loop(context):
                task_id = 0
                while True:
                    order = yield context.wait_for_arrival("orders")
                    context.spawn(pack_order(task_id, entity=order))
                    task_id += 1

            return app


        if __name__ == "__main__":
            write_gaps(".")  # the column that `desflow fit` reads
            app = shop(fit())
            app.run(until="1 h")
            finished = app.env.stats.readings()["Shop.stats.flows.orders.finished"]
            print(f"orders packed in an hour: {finished}")
        ```

    === "Low-level"

        ```python title="docs/snippets/guides/fit_a_distribution_low_level.py"
        """The Fit a Distribution guide, low-level API: the shop with arrivals fitted to an
        order log.

        python fit_a_distribution_low_level.py fits the gaps between the orders in
        order_log.csv, as fit_a_distribution.py does, and runs the shop for an hour with the
        fitted arrivals. It prints the number of orders packed.
        """

        import asyncio
        import itertools
        import queue

        from desflow import (
            CapacityConfig,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            Sampler,
            SimParameter,
        )
        from fit_a_distribution import fit


        class Count:
            """An egress that counts the orders packed."""

            def __init__(self):
                self.packed = 0

            async def run(self, egress_queue):
                try:
                    while True:
                        try:
                            for record in egress_queue.get_nowait():
                                value = record["value"]
                                self.packed += value.get("event_type") == "order_packed"
                        except queue.Empty:
                            await asyncio.sleep(0.01)
                except asyncio.CancelledError:
                    pass


        def params(result) -> SimParameter:
            """One packer, with the fitted arrivals."""
            return SimParameter(
                sim_id="Shop",
                # The best fit's settings, such as dist="exponential", rate=0.36388
                arrival={"orders": DistributionConfig(**result.settings())},
                service={"packing": DistributionConfig(dist="gamma", shape=4, scale=0.375)},
                resources={"packers": CapacityConfig(current_cap=1, max_cap=2)},
            )


        def pack_order(env, packers, sampler, key, task_id):
            path_id = "Shop.service.packing"
            env.publish_event(
                key,
                {
                    "path_id": path_id,
                    "sim_id": "Shop",
                    "service": "packing",
                    "status": "queued",
                },
                "pack_order",
                task_id,
            )
            with packers.request() as unit:
                yield unit
                env.publish_event(
                    key,
                    {
                        "path_id": path_id,
                        "sim_id": "Shop",
                        "service": "packing",
                        "status": "started",
                    },
                    "pack_order",
                    task_id,
                )
                yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
                env.publish_event(key, {"event_type": "order_packed"}, "pack_order", task_id)


        def orders(env, packers, sampler):
            gap = env.registry.get_config("Shop.arrival.orders")
            for number in itertools.count(1):
                yield env.timeout(sampler.sample(gap))
                env.process(pack_order(env, packers, sampler, f"orders-{number}", number - 1))


        def run(result, until: float = 3600) -> int:
            """Runs the shop for an hour and returns the number of orders packed."""
            count = Count()
            env = DynamicRealtimeEnvironment(factor=0)
            env.registry.register_sim_parameter(params(result))
            env.setup_egress([count])
            packers = DynamicResource(env, "Shop", "packers")
            env.process(orders(env, packers, Sampler(seed=42)))
            env.run(until=until)
            env.teardown()  # waits until the sink has taken every batch
            return count.packed


        if __name__ == "__main__":
            print(f"orders packed in an hour: {run(fit())}")
        ```
