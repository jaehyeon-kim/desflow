# Fit a Distribution

desflow fits the common distributions to measured values, such as service times or gaps between arrivals, and ranks them. This page fits the gaps between the orders of a log and loads the result into a model.

---

## Before You Start

- [Fitting the Inputs](../../learn/inputs/fit-the-inputs.md) fits the shop's packing times and checks what the choice changes.
- [desflow fit](../../cli/fit.md#options) describes every option.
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

### Fit the Column

Set the unit of the numbers and their limits. A gap is in seconds and never below 0:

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
- **Fitted** means that its numbers were found, not yet that it is a good choice. When its **KS p** is below about 0.05, do not use it. Among the others, the lowest [AIC](../../cli/fit.md#aic-and-the-ks-test) is the best. That is `exponential`, with `rate: 0.36388`: an order every 2.75 seconds on average. `normal` was fitted too, but its KS p is almost 0, and it can draw a gap below 0.

??? note "Every status and what to do"

    | Status | Cause | What to do |
    |---|---|---|
    | `skipped` | fewer values than `--min-count` | collect more data, or use the `empirical` candidate, which is still offered; lower `--min-count` only if the values are known to be typical |
    | `skipped` | a value of 0 or below, for `gamma`, `weibull` or `lognormal`, which are defined above 0 only | find out what the zeros are: rounding (record finer times), a different kind of event (remove it from the data), or real zero durations (use a family with no positive-only support, such as `exponential` or `truncated_normal`) |
    | `skipped` | `poisson` or `geometric` named in `--candidates`, with the reason `<family> counts whole numbers, and fit tries families of times only` | fit the times with a family of times; the two families are for counts, not times |
    | `skipped` | every value is the same, so only `constant` and `empirical` are fitted | use `constant`, or check that the column is the one meant |
    | `skipped` | a value below `low`, for `truncated_normal`, whose `low` is `--lower`, or 0 | set `--lower` to the true lower bound |
    | `did not fit` | scipy's fit raised an error or its search did not settle; the reason is scipy's message | the data is far from that family's shape: choose another family; more data can help |
    | `rejected` | a fitted parameter is not finite or is out of the family's range | as for `did not fit` |
    | `rejected` | the fitted mean or standard deviation is more than `--tolerance` from the data's | look for outliers: correct or remove a value that is a recording error, and keep one that is real. `--upper` leaves out values above it only with `--drop-invalid`; without it, such a value stops the fit with status 2. With `--upper`, only the families bounded above, `uniform` and `triangular`, can be chosen as best, then `empirical`. Or use `--bins` for an empirical histogram |
    | `rejected` | a value lies where the family cannot draw | as for the zeros above |
    | `fitted` with a bounds note | the family can draw below `--lower` or above `--upper`, such as `normal` below 0 | it is chosen only when nothing within the bounds fits; prefer a family with the right support |

### Quality of the Fit

**Look at the plot.** The left side shows your data over values drawn from the fit. On the right, the points should lie on the line. If they leave it at one end, the fit is wrong for the shortest or the longest times.

**Read the warnings.** The fit treats each value as independent of the others. It warns when your file says otherwise:

- The times get longer or shorter along the file. Something changed, so fit each part on its own.
- Neighbours are alike, such as several large orders in a row. In the model the queues will be shorter than in reality. Fit each kind on its own.
- The file is sorted. Then neither pattern can be detected. Use the order in which the times were measured.

**Try the second best.** If two are close, run your model with both. When the answer stays the same, the choice does not matter. [Try Both Close Fits](../../learn/inputs/fit-the-inputs.md#try-both-close-fits) shows it.

A good fit does not validate the model. Compare the results of the model with observed values, as in [Compare With Observed Values](../../run-a-study/compare-designs/experiment-results.md#compare-with-observed-values).

### Load the Fit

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

To use a fit other than the best, call `result.settings("normal")`.

### No Good Fit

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
        # --out fitted/orders.yaml, writes it again.
        # Run it with: desflow run fit_a_distribution.yaml --stdout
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

        ```text title="docs/snippets/guides/order_log.csv"
        order_id,placed_at
        1,2026-10-12T13:00:00.400
        2,2026-10-12T13:00:03.600
        3,2026-10-12T13:00:04.700
        4,2026-10-12T13:00:06.400
        5,2026-10-12T13:00:08.800
        6,2026-10-12T13:00:11.500
        7,2026-10-12T13:00:14.700
        8,2026-10-12T13:00:14.700
        9,2026-10-12T13:00:17.000
        10,2026-10-12T13:00:18.600
        11,2026-10-12T13:00:22.800
        12,2026-10-12T13:00:29.800
        13,2026-10-12T13:00:33.200
        14,2026-10-12T13:00:34.300
        15,2026-10-12T13:00:34.700
        16,2026-10-12T13:00:36.100
        17,2026-10-12T13:00:36.800
        18,2026-10-12T13:00:39.100
        19,2026-10-12T13:00:40.000
        20,2026-10-12T13:00:42.600
        21,2026-10-12T13:00:50.300
        22,2026-10-12T13:00:51.500
        23,2026-10-12T13:00:53.700
        24,2026-10-12T13:00:53.800
        25,2026-10-12T13:00:57.000
        26,2026-10-12T13:01:00.000
        27,2026-10-12T13:01:02.000
        28,2026-10-12T13:01:06.700
        29,2026-10-12T13:01:07.700
        30,2026-10-12T13:01:14.200
        31,2026-10-12T13:01:16.700
        32,2026-10-12T13:01:19.000
        33,2026-10-12T13:01:20.500
        34,2026-10-12T13:01:23.400
        35,2026-10-12T13:01:24.300
        36,2026-10-12T13:01:29.000
        37,2026-10-12T13:01:35.700
        38,2026-10-12T13:01:36.100
        39,2026-10-12T13:01:42.000
        40,2026-10-12T13:01:42.500
        41,2026-10-12T13:01:42.800
        42,2026-10-12T13:01:43.100
        43,2026-10-12T13:01:43.900
        44,2026-10-12T13:01:50.800
        45,2026-10-12T13:01:53.000
        46,2026-10-12T13:01:56.800
        47,2026-10-12T13:02:00.900
        48,2026-10-12T13:02:02.300
        49,2026-10-12T13:02:03.300
        50,2026-10-12T13:02:06.800
        51,2026-10-12T13:02:08.800
        52,2026-10-12T13:02:12.100
        53,2026-10-12T13:02:17.900
        54,2026-10-12T13:02:21.800
        55,2026-10-12T13:02:23.000
        56,2026-10-12T13:02:30.700
        57,2026-10-12T13:02:31.300
        58,2026-10-12T13:02:32.100
        59,2026-10-12T13:02:32.100
        60,2026-10-12T13:02:39.600
        61,2026-10-12T13:02:41.100
        62,2026-10-12T13:02:42.100
        63,2026-10-12T13:02:43.500
        64,2026-10-12T13:02:44.300
        65,2026-10-12T13:02:50.100
        66,2026-10-12T13:02:59.800
        67,2026-10-12T13:03:01.000
        68,2026-10-12T13:03:09.600
        69,2026-10-12T13:03:13.400
        70,2026-10-12T13:03:15.200
        71,2026-10-12T13:03:20.200
        72,2026-10-12T13:03:22.300
        73,2026-10-12T13:03:24.300
        74,2026-10-12T13:03:31.100
        75,2026-10-12T13:03:34.900
        76,2026-10-12T13:03:35.300
        77,2026-10-12T13:03:37.500
        78,2026-10-12T13:03:38.000
        79,2026-10-12T13:03:40.600
        80,2026-10-12T13:03:42.000
        81,2026-10-12T13:03:43.000
        82,2026-10-12T13:03:44.600
        83,2026-10-12T13:03:45.300
        84,2026-10-12T13:03:45.500
        85,2026-10-12T13:03:47.300
        86,2026-10-12T13:03:48.100
        87,2026-10-12T13:03:50.600
        88,2026-10-12T13:03:53.800
        89,2026-10-12T13:04:19.300
        90,2026-10-12T13:04:20.600
        91,2026-10-12T13:04:34.500
        92,2026-10-12T13:04:36.200
        93,2026-10-12T13:04:43.800
        94,2026-10-12T13:04:45.300
        95,2026-10-12T13:04:49.700
        96,2026-10-12T13:04:50.700
        97,2026-10-12T13:04:52.200
        98,2026-10-12T13:04:54.600
        99,2026-10-12T13:05:07.100
        100,2026-10-12T13:05:07.700
        101,2026-10-12T13:05:09.600
        102,2026-10-12T13:05:12.000
        103,2026-10-12T13:05:14.300
        104,2026-10-12T13:05:15.200
        105,2026-10-12T13:05:17.300
        106,2026-10-12T13:05:29.900
        107,2026-10-12T13:05:36.100
        108,2026-10-12T13:05:36.400
        109,2026-10-12T13:05:43.500
        110,2026-10-12T13:05:46.300
        111,2026-10-12T13:05:50.800
        112,2026-10-12T13:05:51.300
        113,2026-10-12T13:05:52.700
        114,2026-10-12T13:05:53.000
        115,2026-10-12T13:05:53.400
        116,2026-10-12T13:05:54.600
        117,2026-10-12T13:05:55.100
        118,2026-10-12T13:05:55.300
        119,2026-10-12T13:05:56.800
        120,2026-10-12T13:05:58.100
        121,2026-10-12T13:05:58.500
        122,2026-10-12T13:06:02.600
        123,2026-10-12T13:06:05.000
        124,2026-10-12T13:06:05.800
        125,2026-10-12T13:06:08.900
        126,2026-10-12T13:06:15.600
        127,2026-10-12T13:06:18.100
        128,2026-10-12T13:06:20.100
        129,2026-10-12T13:06:27.500
        130,2026-10-12T13:06:30.600
        131,2026-10-12T13:06:31.300
        132,2026-10-12T13:06:32.300
        133,2026-10-12T13:06:34.100
        134,2026-10-12T13:06:37.900
        135,2026-10-12T13:06:39.300
        136,2026-10-12T13:06:53.900
        137,2026-10-12T13:06:55.900
        138,2026-10-12T13:07:01.200
        139,2026-10-12T13:07:04.900
        140,2026-10-12T13:07:09.700
        141,2026-10-12T13:07:10.000
        142,2026-10-12T13:07:10.900
        143,2026-10-12T13:07:12.200
        144,2026-10-12T13:07:14.500
        145,2026-10-12T13:07:14.800
        146,2026-10-12T13:07:15.200
        147,2026-10-12T13:07:15.600
        148,2026-10-12T13:07:16.700
        149,2026-10-12T13:07:17.500
        150,2026-10-12T13:07:17.800
        151,2026-10-12T13:07:23.000
        152,2026-10-12T13:07:23.500
        153,2026-10-12T13:07:26.800
        154,2026-10-12T13:07:34.100
        155,2026-10-12T13:07:34.400
        156,2026-10-12T13:07:43.000
        157,2026-10-12T13:07:50.200
        158,2026-10-12T13:07:52.300
        159,2026-10-12T13:07:55.000
        160,2026-10-12T13:07:58.000
        161,2026-10-12T13:08:03.600
        162,2026-10-12T13:08:03.800
        163,2026-10-12T13:08:06.200
        164,2026-10-12T13:08:06.400
        165,2026-10-12T13:08:07.500
        166,2026-10-12T13:08:07.900
        167,2026-10-12T13:08:09.100
        168,2026-10-12T13:08:16.400
        169,2026-10-12T13:08:17.500
        170,2026-10-12T13:08:21.800
        171,2026-10-12T13:08:22.700
        172,2026-10-12T13:08:22.800
        173,2026-10-12T13:08:29.500
        174,2026-10-12T13:08:29.900
        175,2026-10-12T13:08:35.800
        176,2026-10-12T13:08:37.600
        177,2026-10-12T13:08:41.000
        178,2026-10-12T13:08:48.100
        179,2026-10-12T13:08:51.500
        180,2026-10-12T13:08:52.600
        181,2026-10-12T13:08:54.400
        182,2026-10-12T13:09:00.600
        183,2026-10-12T13:09:00.800
        184,2026-10-12T13:09:02.800
        185,2026-10-12T13:09:03.200
        186,2026-10-12T13:09:04.300
        187,2026-10-12T13:09:04.900
        188,2026-10-12T13:09:07.100
        189,2026-10-12T13:09:11.300
        190,2026-10-12T13:09:18.400
        191,2026-10-12T13:09:29.200
        192,2026-10-12T13:09:30.200
        193,2026-10-12T13:09:30.600
        194,2026-10-12T13:09:31.600
        195,2026-10-12T13:09:32.600
        196,2026-10-12T13:09:36.600
        197,2026-10-12T13:09:41.000
        198,2026-10-12T13:09:41.300
        199,2026-10-12T13:09:41.600
        200,2026-10-12T13:09:42.300
        201,2026-10-12T13:09:42.900
        202,2026-10-12T13:09:43.100
        203,2026-10-12T13:09:43.900
        204,2026-10-12T13:09:48.400
        205,2026-10-12T13:09:52.800
        206,2026-10-12T13:09:57.300
        207,2026-10-12T13:10:03.100
        208,2026-10-12T13:10:03.400
        209,2026-10-12T13:10:04.500
        210,2026-10-12T13:10:04.500
        211,2026-10-12T13:10:05.700
        212,2026-10-12T13:10:05.800
        213,2026-10-12T13:10:08.000
        214,2026-10-12T13:10:10.700
        215,2026-10-12T13:10:11.000
        216,2026-10-12T13:10:12.300
        217,2026-10-12T13:10:14.400
        218,2026-10-12T13:10:18.900
        219,2026-10-12T13:10:22.200
        220,2026-10-12T13:10:25.200
        221,2026-10-12T13:10:27.700
        222,2026-10-12T13:10:29.900
        223,2026-10-12T13:10:31.400
        224,2026-10-12T13:10:33.500
        225,2026-10-12T13:10:33.700
        226,2026-10-12T13:10:34.400
        227,2026-10-12T13:10:37.200
        228,2026-10-12T13:10:47.100
        229,2026-10-12T13:10:52.100
        230,2026-10-12T13:10:53.500
        231,2026-10-12T13:10:54.600
        232,2026-10-12T13:11:01.600
        233,2026-10-12T13:11:03.500
        234,2026-10-12T13:11:04.600
        235,2026-10-12T13:11:08.800
        236,2026-10-12T13:11:18.600
        237,2026-10-12T13:11:21.900
        238,2026-10-12T13:11:22.400
        239,2026-10-12T13:11:22.500
        240,2026-10-12T13:11:23.900
        241,2026-10-12T13:11:24.000
        242,2026-10-12T13:11:24.900
        243,2026-10-12T13:11:25.600
        244,2026-10-12T13:11:29.100
        245,2026-10-12T13:11:29.100
        246,2026-10-12T13:11:36.000
        247,2026-10-12T13:11:39.100
        248,2026-10-12T13:11:40.200
        249,2026-10-12T13:11:41.100
        250,2026-10-12T13:11:48.100
        251,2026-10-12T13:11:49.900
        252,2026-10-12T13:11:51.200
        253,2026-10-12T13:11:55.400
        254,2026-10-12T13:11:58.400
        255,2026-10-12T13:12:05.500
        256,2026-10-12T13:12:08.000
        257,2026-10-12T13:12:08.900
        258,2026-10-12T13:12:09.800
        259,2026-10-12T13:12:10.600
        260,2026-10-12T13:12:10.800
        261,2026-10-12T13:12:17.100
        262,2026-10-12T13:12:17.200
        263,2026-10-12T13:12:19.900
        264,2026-10-12T13:12:21.200
        265,2026-10-12T13:12:23.500
        266,2026-10-12T13:12:23.600
        267,2026-10-12T13:12:24.000
        268,2026-10-12T13:12:24.800
        269,2026-10-12T13:12:26.100
        270,2026-10-12T13:12:28.200
        271,2026-10-12T13:12:28.900
        272,2026-10-12T13:12:30.500
        273,2026-10-12T13:12:32.000
        274,2026-10-12T13:12:34.500
        275,2026-10-12T13:12:38.300
        276,2026-10-12T13:12:43.400
        277,2026-10-12T13:12:48.100
        278,2026-10-12T13:12:50.100
        279,2026-10-12T13:12:51.200
        280,2026-10-12T13:12:53.400
        281,2026-10-12T13:12:53.900
        282,2026-10-12T13:12:57.000
        283,2026-10-12T13:13:00.600
        284,2026-10-12T13:13:07.900
        285,2026-10-12T13:13:09.200
        286,2026-10-12T13:13:09.500
        287,2026-10-12T13:13:10.100
        288,2026-10-12T13:13:11.700
        289,2026-10-12T13:13:16.200
        290,2026-10-12T13:13:20.000
        291,2026-10-12T13:13:21.600
        292,2026-10-12T13:13:21.600
        293,2026-10-12T13:13:23.800
        294,2026-10-12T13:13:24.600
        295,2026-10-12T13:13:26.000
        296,2026-10-12T13:13:31.800
        297,2026-10-12T13:13:35.100
        298,2026-10-12T13:13:40.000
        299,2026-10-12T13:13:40.100
        300,2026-10-12T13:13:42.100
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

        ```text title="docs/snippets/guides/order_log.csv"
        order_id,placed_at
        1,2026-10-12T13:00:00.400
        2,2026-10-12T13:00:03.600
        3,2026-10-12T13:00:04.700
        4,2026-10-12T13:00:06.400
        5,2026-10-12T13:00:08.800
        6,2026-10-12T13:00:11.500
        7,2026-10-12T13:00:14.700
        8,2026-10-12T13:00:14.700
        9,2026-10-12T13:00:17.000
        10,2026-10-12T13:00:18.600
        11,2026-10-12T13:00:22.800
        12,2026-10-12T13:00:29.800
        13,2026-10-12T13:00:33.200
        14,2026-10-12T13:00:34.300
        15,2026-10-12T13:00:34.700
        16,2026-10-12T13:00:36.100
        17,2026-10-12T13:00:36.800
        18,2026-10-12T13:00:39.100
        19,2026-10-12T13:00:40.000
        20,2026-10-12T13:00:42.600
        21,2026-10-12T13:00:50.300
        22,2026-10-12T13:00:51.500
        23,2026-10-12T13:00:53.700
        24,2026-10-12T13:00:53.800
        25,2026-10-12T13:00:57.000
        26,2026-10-12T13:01:00.000
        27,2026-10-12T13:01:02.000
        28,2026-10-12T13:01:06.700
        29,2026-10-12T13:01:07.700
        30,2026-10-12T13:01:14.200
        31,2026-10-12T13:01:16.700
        32,2026-10-12T13:01:19.000
        33,2026-10-12T13:01:20.500
        34,2026-10-12T13:01:23.400
        35,2026-10-12T13:01:24.300
        36,2026-10-12T13:01:29.000
        37,2026-10-12T13:01:35.700
        38,2026-10-12T13:01:36.100
        39,2026-10-12T13:01:42.000
        40,2026-10-12T13:01:42.500
        41,2026-10-12T13:01:42.800
        42,2026-10-12T13:01:43.100
        43,2026-10-12T13:01:43.900
        44,2026-10-12T13:01:50.800
        45,2026-10-12T13:01:53.000
        46,2026-10-12T13:01:56.800
        47,2026-10-12T13:02:00.900
        48,2026-10-12T13:02:02.300
        49,2026-10-12T13:02:03.300
        50,2026-10-12T13:02:06.800
        51,2026-10-12T13:02:08.800
        52,2026-10-12T13:02:12.100
        53,2026-10-12T13:02:17.900
        54,2026-10-12T13:02:21.800
        55,2026-10-12T13:02:23.000
        56,2026-10-12T13:02:30.700
        57,2026-10-12T13:02:31.300
        58,2026-10-12T13:02:32.100
        59,2026-10-12T13:02:32.100
        60,2026-10-12T13:02:39.600
        61,2026-10-12T13:02:41.100
        62,2026-10-12T13:02:42.100
        63,2026-10-12T13:02:43.500
        64,2026-10-12T13:02:44.300
        65,2026-10-12T13:02:50.100
        66,2026-10-12T13:02:59.800
        67,2026-10-12T13:03:01.000
        68,2026-10-12T13:03:09.600
        69,2026-10-12T13:03:13.400
        70,2026-10-12T13:03:15.200
        71,2026-10-12T13:03:20.200
        72,2026-10-12T13:03:22.300
        73,2026-10-12T13:03:24.300
        74,2026-10-12T13:03:31.100
        75,2026-10-12T13:03:34.900
        76,2026-10-12T13:03:35.300
        77,2026-10-12T13:03:37.500
        78,2026-10-12T13:03:38.000
        79,2026-10-12T13:03:40.600
        80,2026-10-12T13:03:42.000
        81,2026-10-12T13:03:43.000
        82,2026-10-12T13:03:44.600
        83,2026-10-12T13:03:45.300
        84,2026-10-12T13:03:45.500
        85,2026-10-12T13:03:47.300
        86,2026-10-12T13:03:48.100
        87,2026-10-12T13:03:50.600
        88,2026-10-12T13:03:53.800
        89,2026-10-12T13:04:19.300
        90,2026-10-12T13:04:20.600
        91,2026-10-12T13:04:34.500
        92,2026-10-12T13:04:36.200
        93,2026-10-12T13:04:43.800
        94,2026-10-12T13:04:45.300
        95,2026-10-12T13:04:49.700
        96,2026-10-12T13:04:50.700
        97,2026-10-12T13:04:52.200
        98,2026-10-12T13:04:54.600
        99,2026-10-12T13:05:07.100
        100,2026-10-12T13:05:07.700
        101,2026-10-12T13:05:09.600
        102,2026-10-12T13:05:12.000
        103,2026-10-12T13:05:14.300
        104,2026-10-12T13:05:15.200
        105,2026-10-12T13:05:17.300
        106,2026-10-12T13:05:29.900
        107,2026-10-12T13:05:36.100
        108,2026-10-12T13:05:36.400
        109,2026-10-12T13:05:43.500
        110,2026-10-12T13:05:46.300
        111,2026-10-12T13:05:50.800
        112,2026-10-12T13:05:51.300
        113,2026-10-12T13:05:52.700
        114,2026-10-12T13:05:53.000
        115,2026-10-12T13:05:53.400
        116,2026-10-12T13:05:54.600
        117,2026-10-12T13:05:55.100
        118,2026-10-12T13:05:55.300
        119,2026-10-12T13:05:56.800
        120,2026-10-12T13:05:58.100
        121,2026-10-12T13:05:58.500
        122,2026-10-12T13:06:02.600
        123,2026-10-12T13:06:05.000
        124,2026-10-12T13:06:05.800
        125,2026-10-12T13:06:08.900
        126,2026-10-12T13:06:15.600
        127,2026-10-12T13:06:18.100
        128,2026-10-12T13:06:20.100
        129,2026-10-12T13:06:27.500
        130,2026-10-12T13:06:30.600
        131,2026-10-12T13:06:31.300
        132,2026-10-12T13:06:32.300
        133,2026-10-12T13:06:34.100
        134,2026-10-12T13:06:37.900
        135,2026-10-12T13:06:39.300
        136,2026-10-12T13:06:53.900
        137,2026-10-12T13:06:55.900
        138,2026-10-12T13:07:01.200
        139,2026-10-12T13:07:04.900
        140,2026-10-12T13:07:09.700
        141,2026-10-12T13:07:10.000
        142,2026-10-12T13:07:10.900
        143,2026-10-12T13:07:12.200
        144,2026-10-12T13:07:14.500
        145,2026-10-12T13:07:14.800
        146,2026-10-12T13:07:15.200
        147,2026-10-12T13:07:15.600
        148,2026-10-12T13:07:16.700
        149,2026-10-12T13:07:17.500
        150,2026-10-12T13:07:17.800
        151,2026-10-12T13:07:23.000
        152,2026-10-12T13:07:23.500
        153,2026-10-12T13:07:26.800
        154,2026-10-12T13:07:34.100
        155,2026-10-12T13:07:34.400
        156,2026-10-12T13:07:43.000
        157,2026-10-12T13:07:50.200
        158,2026-10-12T13:07:52.300
        159,2026-10-12T13:07:55.000
        160,2026-10-12T13:07:58.000
        161,2026-10-12T13:08:03.600
        162,2026-10-12T13:08:03.800
        163,2026-10-12T13:08:06.200
        164,2026-10-12T13:08:06.400
        165,2026-10-12T13:08:07.500
        166,2026-10-12T13:08:07.900
        167,2026-10-12T13:08:09.100
        168,2026-10-12T13:08:16.400
        169,2026-10-12T13:08:17.500
        170,2026-10-12T13:08:21.800
        171,2026-10-12T13:08:22.700
        172,2026-10-12T13:08:22.800
        173,2026-10-12T13:08:29.500
        174,2026-10-12T13:08:29.900
        175,2026-10-12T13:08:35.800
        176,2026-10-12T13:08:37.600
        177,2026-10-12T13:08:41.000
        178,2026-10-12T13:08:48.100
        179,2026-10-12T13:08:51.500
        180,2026-10-12T13:08:52.600
        181,2026-10-12T13:08:54.400
        182,2026-10-12T13:09:00.600
        183,2026-10-12T13:09:00.800
        184,2026-10-12T13:09:02.800
        185,2026-10-12T13:09:03.200
        186,2026-10-12T13:09:04.300
        187,2026-10-12T13:09:04.900
        188,2026-10-12T13:09:07.100
        189,2026-10-12T13:09:11.300
        190,2026-10-12T13:09:18.400
        191,2026-10-12T13:09:29.200
        192,2026-10-12T13:09:30.200
        193,2026-10-12T13:09:30.600
        194,2026-10-12T13:09:31.600
        195,2026-10-12T13:09:32.600
        196,2026-10-12T13:09:36.600
        197,2026-10-12T13:09:41.000
        198,2026-10-12T13:09:41.300
        199,2026-10-12T13:09:41.600
        200,2026-10-12T13:09:42.300
        201,2026-10-12T13:09:42.900
        202,2026-10-12T13:09:43.100
        203,2026-10-12T13:09:43.900
        204,2026-10-12T13:09:48.400
        205,2026-10-12T13:09:52.800
        206,2026-10-12T13:09:57.300
        207,2026-10-12T13:10:03.100
        208,2026-10-12T13:10:03.400
        209,2026-10-12T13:10:04.500
        210,2026-10-12T13:10:04.500
        211,2026-10-12T13:10:05.700
        212,2026-10-12T13:10:05.800
        213,2026-10-12T13:10:08.000
        214,2026-10-12T13:10:10.700
        215,2026-10-12T13:10:11.000
        216,2026-10-12T13:10:12.300
        217,2026-10-12T13:10:14.400
        218,2026-10-12T13:10:18.900
        219,2026-10-12T13:10:22.200
        220,2026-10-12T13:10:25.200
        221,2026-10-12T13:10:27.700
        222,2026-10-12T13:10:29.900
        223,2026-10-12T13:10:31.400
        224,2026-10-12T13:10:33.500
        225,2026-10-12T13:10:33.700
        226,2026-10-12T13:10:34.400
        227,2026-10-12T13:10:37.200
        228,2026-10-12T13:10:47.100
        229,2026-10-12T13:10:52.100
        230,2026-10-12T13:10:53.500
        231,2026-10-12T13:10:54.600
        232,2026-10-12T13:11:01.600
        233,2026-10-12T13:11:03.500
        234,2026-10-12T13:11:04.600
        235,2026-10-12T13:11:08.800
        236,2026-10-12T13:11:18.600
        237,2026-10-12T13:11:21.900
        238,2026-10-12T13:11:22.400
        239,2026-10-12T13:11:22.500
        240,2026-10-12T13:11:23.900
        241,2026-10-12T13:11:24.000
        242,2026-10-12T13:11:24.900
        243,2026-10-12T13:11:25.600
        244,2026-10-12T13:11:29.100
        245,2026-10-12T13:11:29.100
        246,2026-10-12T13:11:36.000
        247,2026-10-12T13:11:39.100
        248,2026-10-12T13:11:40.200
        249,2026-10-12T13:11:41.100
        250,2026-10-12T13:11:48.100
        251,2026-10-12T13:11:49.900
        252,2026-10-12T13:11:51.200
        253,2026-10-12T13:11:55.400
        254,2026-10-12T13:11:58.400
        255,2026-10-12T13:12:05.500
        256,2026-10-12T13:12:08.000
        257,2026-10-12T13:12:08.900
        258,2026-10-12T13:12:09.800
        259,2026-10-12T13:12:10.600
        260,2026-10-12T13:12:10.800
        261,2026-10-12T13:12:17.100
        262,2026-10-12T13:12:17.200
        263,2026-10-12T13:12:19.900
        264,2026-10-12T13:12:21.200
        265,2026-10-12T13:12:23.500
        266,2026-10-12T13:12:23.600
        267,2026-10-12T13:12:24.000
        268,2026-10-12T13:12:24.800
        269,2026-10-12T13:12:26.100
        270,2026-10-12T13:12:28.200
        271,2026-10-12T13:12:28.900
        272,2026-10-12T13:12:30.500
        273,2026-10-12T13:12:32.000
        274,2026-10-12T13:12:34.500
        275,2026-10-12T13:12:38.300
        276,2026-10-12T13:12:43.400
        277,2026-10-12T13:12:48.100
        278,2026-10-12T13:12:50.100
        279,2026-10-12T13:12:51.200
        280,2026-10-12T13:12:53.400
        281,2026-10-12T13:12:53.900
        282,2026-10-12T13:12:57.000
        283,2026-10-12T13:13:00.600
        284,2026-10-12T13:13:07.900
        285,2026-10-12T13:13:09.200
        286,2026-10-12T13:13:09.500
        287,2026-10-12T13:13:10.100
        288,2026-10-12T13:13:11.700
        289,2026-10-12T13:13:16.200
        290,2026-10-12T13:13:20.000
        291,2026-10-12T13:13:21.600
        292,2026-10-12T13:13:21.600
        293,2026-10-12T13:13:23.800
        294,2026-10-12T13:13:24.600
        295,2026-10-12T13:13:26.000
        296,2026-10-12T13:13:31.800
        297,2026-10-12T13:13:35.100
        298,2026-10-12T13:13:40.000
        299,2026-10-12T13:13:40.100
        300,2026-10-12T13:13:42.100
        ```
