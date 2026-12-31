# Fit a Distribution

`desflow fit` writes a model of one step from an event log. The model has the distribution of the step's time, its arrivals, and its workers with their hours. This page fits the packing step of an online shop, with 1,661 orders in four weeks and two packers:

1. **Input:** the log and the name of the step, as in `desflow fit shop_log.csv --activity pack`.
2. **Distribution:** the command fits every distribution family to the packing times and selects the best one. Here it is `lognormal`, with a mean of 530 seconds.
3. **Arrivals and workers:** the command measures the arrivals in each hour, the number of packers and their hours, and writes a model that runs.

The steps before and after packing are not in this model. [Discover a Model](discover-a-model.md) finds the whole process, and [Build from Your Data](index.md) compares the two.

---

## Before You Start

- Download [shop_log.csv](../../assets/data/shop_log.csv) into an empty folder, or use a log of your own. One row is one step of one order:

    ```text
    case_id,activity,resource,enabled_time,start_time,end_time
    order-1,pick,ann,2026-09-07T09:02:21,2026-09-07T09:02:21,2026-09-07T09:08:50
    order-2,pick,bob,2026-09-07T09:08:40,2026-09-07T09:08:40,2026-09-07T09:13:42
    order-1,pack,dan,2026-09-07T09:08:50,2026-09-07T09:08:50,2026-09-07T09:13:28
    ```

- The log needs the order, the step, its start and its end. [Log Format](discover-a-model.md#log-format) describes each column, and [Log Sources and Formats](log-sources-and-formats.md) the files and databases that can hold it.
- Fitting needs the `fit` extra: `pip install "desflow[fit]"`.

---

## Steps

### Write a Model of the Step

```bash
desflow fit shop_log.csv --activity pack
```

It writes the model to `fitted.yaml` and prints a report. For columns with other names, set the options of the columns, for example `--case order_id --activity-column step`. Without `--activity`, the command lists the steps of the log.

### Read the Table of Distributions

The report starts with one row for each distribution. The parameters are in seconds:

<!-- records: fit-times -->
```text
1661 rows: 1661 used, 0 missing, 0 invalid
family            status              AIC  KS stat KS p (approx.)  parameters or reason
exponential       rejected                                         its std is 530.3, the data's is 237.1: more than 25% apart
normal            fitted        2.288e+04  0.08968       4.49e-12  mean=530.308, std=237.137 (can draw below the lower bound 0)
lognormal *       fitted        2.245e+04  0.01233         0.9597  mean=530.493, std=238.852
truncated_normal  fitted        2.283e+04  0.07898      1.847e-09  mean=518.461, std=250.032, low=0
constant          skipped                                          the values are not all equal
uniform           rejected                                         its mean is 1154, the data's is 530.3: more than 25% apart
triangular        rejected                                         its mean is 854.5, the data's is 530.3: more than 25% apart
gamma             fitted        2.249e+04   0.0388        0.01311  shape=5.59942, scale=94.7076
weibull           fitted         2.27e+04    0.062      5.408e-06  shape=2.34499, scale=599.353
empirical         fitted                                           edges: 21 numbers, counts: 20 numbers
* best: lognormal

The blueprint has lognormal, mean 530.5, std 238.9.
```

- **Fitted** means that the numbers of a distribution were found, not yet that it is a good choice. The lowest [AIC](../../cli/fit.md#aic-and-the-ks-test) is the best, here `lognormal`. Its **KS p** of 0.96 is consistent with the times. For `gamma` and `weibull` it is below 0.05, and `normal` can even draw a time below 0.
- **Rejected** means that its mean or spread is more than 25% off, or that it makes impossible values. `exponential` has a much larger spread than these times.
- **Skipped** means that it cannot fit your data at all. `constant` needs values that are all equal.
- **Did not fit** means that the search for its numbers failed.

The log was made with known numbers: `lognormal`, with a mean of 540 seconds and a spread of 240. The fit found 530 and 239.

??? note "Every status and what to do"

    | Status | Cause | What to do |
    |---|---|---|
    | `skipped` | fewer values than `--min-count` | collect more data. The model gets the measured times themselves; lower `--min-count` only if the values are known to be typical |
    | `skipped` | a value of 0 or below, for `gamma`, `weibull` or `lognormal`, which are defined above 0 only | find out what the zeros are: rounding (record finer times), a different kind of event (remove it from the data), or real zero durations (use a family that allows 0, such as `exponential` or `truncated_normal`) |
    | `skipped` | `poisson` or `geometric` named in `--candidates`, with the reason `<family> counts whole numbers, and fit tries families of times only` | fit the times with a family of times; the two families are for counts, not times |
    | `skipped` | every value is the same, so only `constant` and `empirical` are fitted | use `constant`, or check that the step is the one meant |
    | `skipped` | a value below `low`, for `truncated_normal`, whose `low` is `--lower`, or 0 | set `--lower` to the true lower bound |
    | `did not fit` | scipy's fit raised an error or its search did not settle; the reason is scipy's message | the data is far from that family's shape: choose another family; more data can help |
    | `rejected` | a fitted parameter is not finite or is out of the family's range | as for `did not fit` |
    | `rejected` | the fitted mean or standard deviation is more than `--tolerance` from the data's | look for outliers: correct or remove a value that is a recording error, and keep one that is real. `--upper` leaves out values above it only with `--drop-invalid`; without it, such a value stops the fit with status 2. With `--upper`, only the families bounded above, `uniform` and `triangular`, can be chosen as best, then `empirical` |
    | `rejected` | a value lies where the family cannot draw | as for the zeros above |
    | `fitted` with a bounds note | the family can draw below `--lower` or above `--upper`, such as `normal` below 0 | it is chosen only when nothing within the bounds fits; prefer a family with the right support |

### Check the Arrivals and the People

The report goes on with the other two parts of the model:

<!-- records: fit-rest -->
```report title="desflow fit"
## Arrivals

| Hours | Cases an hour |
| --- | --- |
| Mon-Fri 00:00-09:00 and 18:00-24:00, Sat-Sun 00:00-24:00 | 0 |
| Mon-Fri 09:00-17:00 | 10.2 |
| Mon-Fri 17:00-18:00 | 1.75 |

## Resource

| Pool | Members | Most units | Activities | Hours |
| --- | --- | --- | --- | --- |
| pack_pool | 2 | 2 | pack | Mon-Fri 09:00-18:00 |
```

- **Arrivals:** an order arrives at this step when the step before it ended, or at `enabled_time` when the log has that column. So 10.2 orders an hour reach the packers.
- **Resource:** `Members` counts the names in the log, and `Most units` is how many worked at once. The packers are there from 9:00 to 18:00. A night or a weekend in the middle of a packing is not counted as work.

Two options replace a number that the log does not show or shows wrongly: `--every 10min` for the mean time between two orders while the shop is open, and `--capacity 3` for the packers.

### Judge the Quality of the Fit

**Look at the plot.** `--plot pack.png` draws your data beside values from the fit. In the second picture, the points should lie on the line. If they leave it at one end, the fit is wrong for the shortest or the longest times.

**Ask what the data is.** Averill Law's [tutorial on input distributions](https://www.informs-sim.org/wsc16papers/012.pdf) names two reasons why no distribution may fit. The times can belong to several kinds of work, for example small and large orders: fit each kind on its own. Or they are rounded, for example to whole hours: record them more exactly.

**Do not trust the KS test alone.** With few times, almost every distribution passes. With thousands, almost none does, because no real process follows a formula exactly. A small `KS stat` and a good plot count more then.

**Read the warnings.** The fit treats each value as independent of the others. It warns when your log says otherwise:

- The times get longer or shorter along the log. Something changed, so fit each part on its own.
- Neighbours are alike, such as several large orders in a row. In the model the queues will be shorter than in reality. Fit each kind on its own.
- The times are sorted. Then neither pattern can be detected.

**Try the second best.** If two are close, run your model with both, the second with `--candidates gamma`. When the answer stays the same, the choice does not matter. [Try Both Close Fits](../../learn/inputs/fit-the-inputs.md#try-both-close-fits) shows it.

**Do not use the mean alone.** With a constant time of 530 seconds, the packers would never have a run of long orders, and the queue would be much too short.

### Use the Measured Times

If no distribution is close, desflow uses your data itself, the `empirical` distribution. It divides the times into 20 bins and draws from them as often as your log has them. `--bins` sets another number, and `--candidates empirical` asks for it even when a distribution fits.

A few very long times, such as a step that was not closed in time, would put almost all others into one bin. When bins of equal width would change the mean by more than 5%, desflow makes the bins narrow where most of the times are.

Such a distribution never draws a value outside your data. If your longest packing took an hour, the model never sees a longer one. So a distribution that fits is the better choice, above all when you have few times.

### Use the Fit in Another Model

You may have a model already, and need only the packing time:

=== "YAML"

    Copy the line under `services` of `fitted.yaml`:

    ```yaml title="docs/snippets/yaml/fit_a_distribution.yaml:service"
    services:
      pick: {dist: gamma, shape: 4, scale: 120}
      # Copied from fitted.yaml, which desflow fit wrote
      pack: {dist: lognormal, mean: 530.493, std: 238.852}
    ```

=== "Builder"

    `fit_column` fits a list of numbers, here the times of one step, and prints the same table:

    ```python title="docs/snippets/guides/fit_a_distribution.py:fit"
    def fit(file, step):
        """Fits every family to the times of one step of a log, and prints the table."""
        with open(file, newline="", encoding="utf-8") as log:
            rows = [row for row in csv.DictReader(log) if row["activity"] == step]
        times = [
            (
                datetime.fromisoformat(row["end_time"])
                - datetime.fromisoformat(row["start_time"])
            ).total_seconds()
            for row in rows
        ]
        result = fit_column(times, unit="s", lower=0)
        print(result.text())
        return result
    ```

    Its settings go into the service:

    ```python title="docs/snippets/guides/fit_a_distribution.py:service"
    .add_service("pick", dist="gamma", shape=4, scale=120)
    # The settings of the best family
    .add_service("pack", **packing.settings())
    ```

    `packing.settings("gamma")` gives the settings of another distribution. For a histogram, give the number of bins:

    ```python title="docs/snippets/guides/fit_a_distribution.py:empirical"
    result = fit_column(times, unit="s", candidates=["empirical"], bins=20)
    ```

=== "Low-level"

    The function `fit` of the Builder tab gives the settings, and they go into a `DistributionConfig`:

    ```python title="docs/snippets/guides/fit_a_distribution_low_level.py:service"
    def params(packing) -> SimParameter:
        """The shop, with the fitted packing time."""
        return SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", mean=360)},
            service={
                "pick": DistributionConfig(dist="gamma", shape=4, scale=120),
                # The settings of the best family
                "pack": DistributionConfig(**packing.settings()),
            },
            resources={
                "pickers": CapacityConfig(current_cap=2, max_cap=2),
                "packers": CapacityConfig(current_cap=2, max_cap=2),
            },
        )
    ```

This shop has a picker's step before packing, and no closing time. Run it for 160 hours, as long as the shop was open in the log:

=== "YAML"

    ```bash
    desflow run fit_a_distribution.yaml --stdout | grep -E "pack.(wait|service)_mean" | tail -n 2
    ```

    ```text
    {"stream_type":"telemetry","sim_ts":576000.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack.wait_mean","value":318.6458569689634}
    {"stream_type":"telemetry","sim_ts":576000.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack.service_mean","value":538.1394455644439}
    ```

=== "Builder"

    ```bash
    python fit_a_distribution.py
    ```

    After the table it prints:

    ```text
    mean packing time: 538 s
    mean wait to pack: 319 s
    ```

=== "Low-level"

    ```bash
    python fit_a_distribution_low_level.py
    ```

    After the table it prints:

    ```text
    mean packing time: 538 s
    mean wait to pack: 319 s
    ```

In the log, packing takes 530 seconds and an order waits 281 seconds for it. The packing time agrees within 2%. The wait is 38 seconds longer, because the orders of this run are other random orders, and a few busy hours change the wait. To see what is usual, run the model [several times](../../run-a-study/repeat-the-run/number-of-runs-and-warm-up.md).

---

## Check the Result

At the end of the report, `desflow fit` runs its model once and compares the records with your log:

<!-- records: fit-run -->
```text
log: 1661 cases, 65.6 a day
simulated: 1704 cases, 67.2 a day

measure                 distance  noise  unit
order                          0      0  0 to 1
arrival_gaps                1.58   4.87  min
arrivals_by_hour           0.457  0.679  cases an hour
cycle_time                  1.71    1.1  min
resource_use pack_pool    0.0549  0.076  busy units
```

Each number is a distance from the log, so 0 is perfect. **Noise** is how far one half of the log is from the other half. `cycle_time` is the time of an order at this step, with its wait: the model is 1.7 minutes off, against a noise of 1.1. That is within 3 times the noise, which is close enough for most questions. [desflow compare](../../cli/compare.md#read-the-distances) explains each row.

**Are two packers enough?** Write the model with one packer, `--capacity 1`, and the distance of `cycle_time` rises to more than 8,000 minutes: the queue grows from day to day. So the shop needs both.

`fitted.yaml` is a normal model, so [experiments](../../run-a-study/compare-designs/run-experiments.md) and every other command work on it. A good fit does not validate a model. Compare its results with observed values, as in [Compare With Observed Values](../../run-a-study/compare-designs/experiment-results.md#compare-with-observed-values).

### A Real Log

The shop log above is simulated, and a real log is less regular. This log holds the loan applications of a Dutch bank, which Boudewijn van Dongen published as [BPI Challenge 2017](https://doi.org/10.4121/uuid:5f3067df-f10b-45da-b98b-86ae4c7a310b). David Chapela-Campa and Marlon Dumas prepared it for simulation, with a start and an end for each step, in [Zenodo record 10435849](https://zenodo.org/records/10435849) (CC BY 4.0). The files hold the loans that began in four weeks of March and April 2016, with new numbers.

The step is `Complete application`, in which an employee completes the application for a loan. A loan can have it more than once. Its first two weeks are in [applications_first.csv](../../assets/data/applications_first.csv), and the next two in [applications_rest.csv](../../assets/data/applications_rest.csv). The model is made from the first file only. The times are in UTC, and the option for the time zone gives the hours on the clocks of the bank:

```bash
desflow fit applications_first.csv --activity "Complete application" --timezone Europe/Amsterdam --out applications.yaml
```

A run of this model, compared with the two weeks that it has not seen:

| | First two weeks | Next two weeks | Run | |
|---|---|---|---|---|
| Minutes for one application, mean | 6.21 | 5.91 | 6.24 | close |
| Minutes for one application, median | 2.86 | 2.53 | 3.42 | not close |
| Applications on a usual working day | 183 | 136.5 | 191.5 | not close |

- **Mean: 6% too high.** It is the number that decides how much work there is, so the work of one application is right.
- **Median: 35% too high.** No distribution matches these times well: the best, `gamma`, has a KS p of almost 0. The model has fewer very short applications than the bank. `--candidates empirical` brings the median to 2.91 minutes.
- **Applications: 40% too many.** The model has the rate of the first two weeks, and then fewer customers came, also because of Easter. No fit can know this. If you know the new rate, give it with `--every`.
- **Waits are not compared.** For more than half of the rows, the log does not show when the application could have started. The report says so, and the wait before them is not in the model.

[A Real Log](discover-a-model.md#a-real-log) in Discover a Model builds the whole process of this bank.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/yaml/fit_a_distribution.yaml"
        # A shop written by hand, with the packing time that desflow fit found in shop_log.csv.
        #
        # Fit, then run it:
        #   desflow fit shop_log.csv --activity pack
        #   desflow run fit_a_distribution.yaml --stdout
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        resources:
          pickers: {current_cap: 2}
          packers: {current_cap: 2}

        services:
          pick: {dist: gamma, shape: 4, scale: 120}
          # Copied from fitted.yaml, which desflow fit wrote
          pack: {dist: lognormal, mean: 530.493, std: 238.852}

        arrivals:
          orders: {dist: exponential, mean: 6 min, spawn: pick}

        tasks:
          pick:
            service: pick
            resource: pickers
            payload: {activity: pick}
            next: pack
          pack:
            service: pack
            resource: packers
            payload: {activity: pack}

        stats: {level: typical, interval: 1 hour}

        # The 20 working days of the log, each 8 hours long
        run: {until: 160 hours}
        ```

    === "Builder"

        ```python title="docs/snippets/guides/fit_a_distribution.py"
        """A shop written by hand, with a packing time that is fitted to its log.

        Run it beside shop_log.csv with: python fit_a_distribution.py
        """

        import csv
        from datetime import datetime

        from desflow import SimulationContext, fit_column


        def fit(file, step):
            """Fits every family to the times of one step of a log, and prints the table."""
            with open(file, newline="", encoding="utf-8") as log:
                rows = [row for row in csv.DictReader(log) if row["activity"] == step]
            times = [
                (
                    datetime.fromisoformat(row["end_time"])
                    - datetime.fromisoformat(row["start_time"])
                ).total_seconds()
                for row in rows
            ]
            result = fit_column(times, unit="s", lower=0)
            print(result.text())
            return result


        def shop(packing) -> SimulationContext:
            """The shop, with the fitted packing time."""
            app = (
                SimulationContext(sim_id="Shop", factor=0, random_seed=42)
                .add_resource("pickers", current_cap=2)
                .add_resource("packers", current_cap=2)
                .add_service("pick", dist="gamma", shape=4, scale=120)
                # The settings of the best family
                .add_service("pack", **packing.settings())
                .add_arrival("orders", spawn="pick", dist="exponential", mean="6 min")
                .with_stats("typical", interval="1 hour")
            )

            @app.task(service_id="pick", resource_id="pickers", next="pack")
            def pick(task_id):
                return {"activity": "pick"}

            @app.task(service_id="pack", resource_id="packers")
            def pack(task_id):
                return {"activity": "pack"}

            return app


        def empirical(times):
            """The histogram of the times, for when no family fits."""
            result = fit_column(times, unit="s", candidates=["empirical"], bins=20)
            return result


        if __name__ == "__main__":
            app = shop(fit("shop_log.csv", "pack"))
            # The 20 working days of the log, each 8 hours long
            app.run(until="160 hours")
            found = app.env.stats.readings()
            print(f"mean packing time: {found['Shop.stats.tasks.pack.service_mean']:.0f} s")
            print(f"mean wait to pack: {found['Shop.stats.tasks.pack.wait_mean']:.0f} s")
        ```

    === "Low-level"

        ```python title="docs/snippets/guides/fit_a_distribution_low_level.py"
        """A shop written by hand, with a packing time that is fitted to its log: the low-level
        API.

        fit_a_distribution.py has to be in the same folder, because its function fits the times.
        Run it beside shop_log.csv with: python fit_a_distribution_low_level.py
        """

        import itertools

        from desflow import (
            CapacityConfig,
            DistributionConfig,
            DynamicResource,
            SimParameter,
            SimulationContext,
        )
        from fit_a_distribution import fit


        def params(packing) -> SimParameter:
            """The shop, with the fitted packing time."""
            return SimParameter(
                sim_id="Shop",
                arrival={"orders": DistributionConfig(dist="exponential", mean=360)},
                service={
                    "pick": DistributionConfig(dist="gamma", shape=4, scale=120),
                    # The settings of the best family
                    "pack": DistributionConfig(**packing.settings()),
                },
                resources={
                    "pickers": CapacityConfig(current_cap=2, max_cap=2),
                    "packers": CapacityConfig(current_cap=2, max_cap=2),
                },
            )


        def step(env, sampler, name, pool, number, key):
            """One step: wait for somebody of the pool, and work."""
            env.stats.task_queued(name, number)
            with pool.request() as request:
                yield request
                env.stats.task_started(name, number)
                time = env.registry.get_config(f"Shop.service.{name}")
                yield env.timeout(sampler.sample(time))
            env.stats.task_finished(name, number)
            env.publish_event(key, {"activity": name}, name, number)


        def order(env, sampler, pools, number):
            key = f"orders-{number + 1}"
            yield from step(env, sampler, "pick", pools["pickers"], number, key)
            yield from step(env, sampler, "pack", pools["packers"], number, key)


        def arrivals(env, sampler, pools):
            gap = env.registry.get_config("Shop.arrival.orders")
            for number in itertools.count():
                yield env.timeout(sampler.sample(gap))
                env.process(order(env, sampler, pools, number))


        def shop(packing) -> SimulationContext:
            def model(env, sampler):
                env.registry.register_sim_parameter(params(packing))
                pools = {
                    name: DynamicResource(env, "Shop", name) for name in ("pickers", "packers")
                }
                return [env.process(arrivals(env, sampler, pools))]

            app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            return app.add_low_level(model).with_stats("typical", interval="1 hour")


        if __name__ == "__main__":
            app = shop(fit("shop_log.csv", "pack"))
            # The 20 working days of the log, each 8 hours long
            app.run(until="160 hours")
            found = app.env.stats.readings()
            print(f"mean packing time: {found['Shop.stats.tasks.pack.service_mean']:.0f} s")
            print(f"mean wait to pack: {found['Shop.stats.tasks.pack.wait_mean']:.0f} s")
        ```
