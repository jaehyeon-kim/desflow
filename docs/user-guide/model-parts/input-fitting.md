# All Fitting Options

`desflow fit` finds the distribution that matches a column of measured times, and writes it into a file that a model can load.

This page describes the command in full. To learn it on an example, read [Fitting the Inputs](../../learn/inputs/fit-the-inputs.md). To do it with your own file, follow [Fit a Distribution](../../how-to/analysis/fit-a-distribution.md).

---

## Fit a Column

You need the `fit` extra: `pip install "desflow[fit]"`. Then name the file and the column:

```bash
# Fit the packing times, write the best fit and plot it
desflow fit packing_times.csv --column packing_seconds --unit s --lower 0 --out packing_fit.yaml --plot fit.png
```

You get a table of all distributions that were tried, with the best one marked. `--out` writes that one to a file, and `--plot` draws it beside your data. In Python, `fit_column(times, unit="s", lower=0)` does the same. `fit_column` takes any list of numbers. `read_column`, from `desflow.analysis`, reads one from a CSV file.

---

## Load the Result

A blueprint reads the file that `--out` wrote. Python can fit and load in one script:

=== "YAML"

    ```yaml title="examples/yaml/fitting.yaml:include"
    services:
      # The fitted distribution, read from the file desflow fit wrote
      packing: !include packing_fit.yaml
    ```

=== "Builder"

    ```python title="examples/builder/fitting_example.py:fit"
    times = read_column(DATA, "packing_seconds")
    result = fit_column(times, unit="s", lower=0)
    print(result.text())  # every candidate, its status and diagnostics
    ```

    ```python title="examples/builder/fitting_example.py:service"
    # The best candidate's settings, such as dist="triangular", low=0.546332
    .add_service("packing", **result.settings())
    ```

=== "Low-level"

    ```python title="examples/low-level/fitting_example.py:fit"
    result = fit_column(read_column(DATA, "packing_seconds"), unit="s", lower=0)
    print(result.text())  # every candidate, its status and diagnostics
    PARAMS = SimParameter(
        sim_id="Shop",
        # An order every 1.25 s on average (rate 0.8)
        arrival={"orders": DistributionConfig(dist="exponential", rate=0.8)},
        # The best candidate's settings, such as dist="triangular", low=0.546332
        service={"packing": DistributionConfig(**result.settings())},
        resources={"packers": CapacityConfig(current_cap=2, max_cap=4)},
    )
    ```

An arrival also needs its `spawn`, which [Load the Fit](../../how-to/analysis/fit-a-distribution.md#load-the-fit) adds.

**Errors in the included file.** A key the fitted file already has is refused at the `!include` line, and the error names the key and both files. A YAML syntax error in the included file, or a file that is not a mapping, names that file and its line. A wrong key or value in it is reported at the blueprint's `!include` line, and so is a missing file. A file that includes itself, directly or through another, is refused at the `!include` that closes the loop.

---

## Quality of the Fit

**Look at the plot.** The left side shows your data over values drawn from the fit. On the right, the points should lie on the line. If they leave it at one end, the fit is wrong for the shortest or the longest times.

**Read the warnings.** The fit treats each value as independent of the others. It warns when your file says otherwise:

- The times get longer or shorter along the file. Something changed, so fit each part on its own.
- Neighbours are alike, such as several large orders in a row. In the model the queues will be shorter than in reality. Fit each kind on its own.
- The file is sorted. Then neither pattern can be detected. Use the order in which the times were measured.

**Try the second best.** If two are close, run your model with both. When the answer stays the same, the choice does not matter. [Try Both Close Fits](../../learn/inputs/fit-the-inputs.md#try-both-close-fits) shows it.

A good fit does not validate the model. Compare the results of the model with observed values, as in [Compare With Observed Values](../results/experiment-results.md#compare-with-observed-values).

---

## Options

| Command option | `fit_column` argument | What it sets | Default |
|---|---|---|---|
| `--column` | | the CSV column to fit | required |
| `--unit` | `unit` | the data's unit: `ms`, `s`, `min` or `h`; the settings are always in seconds | `s` |
| `--candidates` | `candidates` | the families to try, such as `gamma,lognormal`; spaces around a name are ignored, and an unknown name is refused, quoted; `poisson` and `geometric` are skipped, as they count whole numbers | every family of times |
| `--lower`, `--upper` | `lower`, `upper` | the plausible range, in the data's unit: a value outside it is invalid, and a family that can draw outside it is flagged; a NaN bound is refused | none |
| `--bins` | `bins` | offer the empirical distribution as a histogram with this many bins | the values themselves |
| `--min-count` | `min_count` | the fewest values a family is fitted to | 20 |
| `--tolerance` | `tolerance` | how far a fitted mean and standard deviation may be from the data's, as a share of the data's; NaN and a negative number are refused | 0.25 |
| `--drop-invalid` | `drop_invalid` | leave invalid values out, counted, rather than stopping | off |
| `--out` | `result.yaml()` | write the best candidate's settings as YAML | |
| `--plot` | `result.plot(path)` | draw the data against the best candidate | |

A value that is no number, or outside `--lower` and `--upper`, stops the fit, unless you add `--drop-invalid`. The first line of the table says how many values were used, missing and invalid.

The command ends with status 0 when it found something, 1 when nothing was usable, and 2 when the input was wrong.

---

## When a Distribution Is Not Used

Each line of the table has a status. Only `fitted` ones can be the best. The others say why not:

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

`empirical` is your data itself: the model draws from the values you measured. It nearly always works, but it never gives a time longer than the longest you saw.

---

## Results in Python

`fit_column` returns a `FitResult`:

| Name | What you get |
|---|---|
| `best` | the name of the best distribution |
| `settings()` | its settings, for `add_service(name, **settings)`. `settings("gamma")` gives those of another one |
| `table` | one row for each distribution: `family`, `status`, `reason`, `parameters`, `log_likelihood`, `aic`, `ks_statistic`, `ks_p_value`, `bounds` and `best` |
| `warnings` | the warnings from above, as sentences |
| `text()` | the table as the command prints it |
| `yaml()` | what `--out` writes |
| `plot(path)` | what `--plot` draws |

---

## Selection Method

For each distribution, the fit looks for the parameters that make your data most probable. This is called maximum likelihood, and scipy does it. Then it checks that mean and spread are close to those of your data.

The best is the one with the lowest AIC. A distribution that could draw a value outside `--lower` and `--upper` comes last, even after `empirical`. If all your values are equal, the answer is `constant`.

### AIC and the KS Test

When you fit a distribution to measured times, `desflow fit` gives each candidate two scores. They answer different questions.

**AIC asks: which of these fits best?** Lower is better. Only the difference counts, and a difference below 2 means that the data cannot tell the two apart. In [Fitting the Inputs](../../learn/inputs/fit-the-inputs.md#fit-the-packing-times), the triangular has 56.68 and the gamma 56.79, so neither wins. AIC rewards a close fit and takes points off for each number that had to be fitted.

**The KS test asks: could the data come from this one at all?** It finds the largest gap between the data and the curve, and gives a **p-value**: how often a gap that large would come from chance alone. Below about 0.05, drop the candidate. A high value does not prove that it is right. The value also comes out somewhat too high here, because the curve was fitted to the same data.

When two candidates are equally good, run the model with both. If the answer is the same, the choice does not matter.

??? note "The scipy call for each distribution"

    A gamma or a Weibull in desflow starts at 0. scipy can also move the start, which desflow has no parameter for, so the start is fixed with `floc=0`.

    | Family | Fitted with | desflow's parameters |
    |---|---|---|
    | `exponential` | `scipy.stats.expon.fit(x, floc=0)` | `rate` = 1 ÷ scale |
    | `normal` | `scipy.stats.norm.fit(x)` | `mean`, `std` |
    | `lognormal` | `scipy.stats.lognorm.fit(x, floc=0)` | the variable's `mean` = scale × e^(s²/2) and `std` = mean × √(e^(s²) − 1) |
    | `truncated_normal` | the likelihood of `scipy.stats.truncnorm` with `low` fixed, maximised by `scipy.optimize.minimize` | `mean`, `std`, `low` |
    | `uniform` | `scipy.stats.uniform.fit(x)` | `low`, `high` |
    | `triangular` | `scipy.stats.triang.fit(x)` | `low`, `mode`, `high` |
    | `gamma` | `scipy.stats.gamma.fit(x, floc=0)` | `shape`, `scale` |
    | `weibull` | `scipy.stats.weibull_min.fit(x, floc=0)` | `shape`, `scale` |
    | `constant` | every value is the same | `value` |
    | `empirical` | the values, or `numpy.histogram` with `--bins` | `values`, or `edges` and `counts` |

---

## Example: Fitted Inputs

The 40 packing times of the tutorial are fitted, and a shop with two packers runs for an hour with the result. It needs no other service and ends on its own.

=== "YAML"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install "desflow[fit]"

        # 2. Download the example
        desflow examples get fitting --api yaml
        cd fitting/yaml

        # 3. Run it
        desflow fit ../packing_times.csv --column packing_seconds --lower 0 --out packing_fit.yaml && desflow run fitting.yaml
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install "desflow[fit]"

        # 2. Download the example
        desflow examples get fitting --api yaml
        cd fitting/yaml

        # 3. Run it
        desflow fit ../packing_times.csv --column packing_seconds --lower 0 --out packing_fit.yaml && desflow run fitting.yaml
        ```

    The file the fit writes, which the download already holds:

    ```yaml title="examples/yaml/packing_fit.yaml"
    # Fitted by desflow fit from packing_times.csv, column packing_seconds: triangular, from
    # 40 values in s, written in seconds.
    dist: triangular

    low: 0.546332

    mode: 1.2

    high: 2.83766
    ```

    The whole blueprint is in [Full Files](#full-files).

=== "Builder"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install "desflow[fit]"

        # 2. Download the example
        desflow examples get fitting --api builder
        cd fitting/builder

        # 3. Run it
        uv run --no-project --with "desflow[fit]" fitting_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install "desflow[fit]"

        # 2. Download the example
        desflow examples get fitting --api builder
        cd fitting/builder

        # 3. Run it
        python fitting_example.py
        ```

    The whole file is in [Full Files](#full-files).

=== "Low-level"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install "desflow[fit]"

        # 2. Download the example
        desflow examples get fitting --api low-level
        cd fitting/low-level

        # 3. Run it
        uv run --no-project --with "desflow[fit]" fitting_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install "desflow[fit]"

        # 2. Download the example
        desflow examples get fitting --api low-level
        cd fitting/low-level

        # 3. Run it
        python fitting_example.py
        ```

    The whole file is in [Full Files](#full-files).

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="examples/yaml/fitting.yaml"
        # Fitted inputs in YAML: the shop's packing time, fitted from 40 measured times.
        #
        # The YAML version of fitting_example.py, which --api builder downloads.
        # packing_fit.yaml holds the distribution desflow fit chose for the 40 packing times in
        # ../packing_times.csv; the Quick Start runs the fit again, which writes the same file.
        # Two packers, and an order every 1.25 seconds on average (48 a minute, rate 0.8). The
        # run prints every event and the statistics, and ends after one simulation hour.
        #
        # Needs no containers.
        # Fit and run it with:
        #   desflow fit ../packing_times.csv --column packing_seconds --lower 0 \
        #     --out packing_fit.yaml
        #   desflow run fitting.yaml

        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        resources:
          packers: {current_cap: 2, max_cap: 4}

        services:
          # The fitted distribution, read from the file desflow fit wrote
          packing: !include packing_fit.yaml

        arrivals:
          orders: {dist: exponential, rate: 0.8, spawn: pack}

        tasks:
          pack:
            service: packing
            resource: packers
            payload: {event_type: order_packed}

        stats: {level: typical, interval: 10 min}

        run: {until: 1 h}
        ```

        ```yaml title="examples/yaml/packing_fit.yaml"
        # Fitted by desflow fit from packing_times.csv, column packing_seconds: triangular, from
        # 40 values in s, written in seconds.
        dist: triangular

        low: 0.546332

        mode: 1.2

        high: 2.83766
        ```

        ```text title="examples/packing_times.csv"
        bench_order,packing_seconds
        1,1.5
        2,2.5
        3,2.4
        4,1.2
        5,1.3
        6,1.2
        7,1.8
        8,1.4
        9,2.0
        10,0.7
        11,2.7
        12,1.4
        13,1.9
        14,1.4
        15,1.3
        16,1.8
        17,2.0
        18,1.4
        19,1.4
        20,1.9
        21,1.1
        22,0.8
        23,1.7
        24,1.1
        25,0.7
        26,1.1
        27,1.2
        28,0.9
        29,0.8
        30,1.5
        31,2.1
        32,1.3
        33,1.1
        34,1.7
        35,1.9
        36,1.3
        37,1.8
        38,2.2
        39,1.4
        40,1.1
        ```

    === "Builder"

        ```python title="examples/builder/fitting_example.py"
        """Fitted inputs, builder API: the shop's packing time, fitted from 40 measured times.

        `fit_column` fits the 40 packing times in ../packing_times.csv to every family, and
        the script prints the table of candidates. `add_service` takes the best one's
        settings, the same numbers `desflow fit` writes for the YAML version. Two packers,
        and an order every 1.25 seconds on average (48 a minute, rate 0.8). The run prints
        every event and the statistics, and ends after one simulation hour.

        Needs no containers, and the fit extra: pip install "desflow[fit]".
        """

        import logging
        from pathlib import Path

        from desflow import ConsoleEgress, SimulationContext, fit_column
        from desflow.analysis import read_column

        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
            datefmt="%H:%M:%S",
        )
        DATA = Path(__file__).resolve().parent.parent / "packing_times.csv"


        def fitted():
            """Fits the measured packing times; none is below 0 seconds."""
            times = read_column(DATA, "packing_seconds")
            result = fit_column(times, unit="s", lower=0)
            print(result.text())  # every candidate, its status and diagnostics
            return result


        def shop() -> SimulationContext:
            """The shop, with the fitted packing time."""
            result = fitted()
            app = (
                SimulationContext(sim_id="Shop", factor=0, random_seed=42)
                .add_egress(ConsoleEgress())
                .add_resource("packers", current_cap=2, max_cap=4)
                # The best candidate's settings, such as dist="triangular", low=0.546332
                .add_service("packing", **result.settings())
                # An order every 1.25 s on average (rate 0.8)
                .add_arrival("orders", dist="exponential", rate=0.8)
                .with_stats("typical", interval=600)
            )

            @app.task(service_id="packing", resource_id="packers")
            def pack(task_id, context):
                """Packs one order."""
                return {"event_type": "order_packed"}

            @app.arrival_loop("orders")
            def order_loop(context):
                """Spawns a pack task for every order."""
                task_id = 0
                while True:
                    entity = yield context.wait_for_arrival("orders")
                    context.spawn(pack(task_id, context, entity=entity))
                    task_id += 1

            return app


        def run():
            """Runs one simulation hour."""
            shop().run(until="1 h")


        if __name__ == "__main__":
            run()
        ```

        ```text title="examples/packing_times.csv"
        bench_order,packing_seconds
        1,1.5
        2,2.5
        3,2.4
        4,1.2
        5,1.3
        6,1.2
        7,1.8
        8,1.4
        9,2.0
        10,0.7
        11,2.7
        12,1.4
        13,1.9
        14,1.4
        15,1.3
        16,1.8
        17,2.0
        18,1.4
        19,1.4
        20,1.9
        21,1.1
        22,0.8
        23,1.7
        24,1.1
        25,0.7
        26,1.1
        27,1.2
        28,0.9
        29,0.8
        30,1.5
        31,2.1
        32,1.3
        33,1.1
        34,1.7
        35,1.9
        36,1.3
        37,1.8
        38,2.2
        39,1.4
        40,1.1
        ```

    === "Low-level"

        ```python title="examples/low-level/fitting_example.py"
        """Fitted inputs, low-level API: the shop's packing time, fitted from 40 measured times.

        The low-level version of `builder/fitting_example.py`. `fit_column` fits the 40 packing
        times in ../packing_times.csv to every family, and the script prints the table of
        candidates. The best one's settings make the packing `DistributionConfig`, the same
        numbers `desflow fit` writes for the YAML version. Two packers, and an order every
        1.25 seconds on average (48 a minute, rate 0.8). The pack task reports each step to
        `env.stats`, as the builder's tasks do for you. The run prints every event and the
        statistics, and ends after one simulation hour.

        Needs no containers, and the fit extra: pip install "desflow[fit]".
        """

        import logging
        from pathlib import Path

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            Sampler,
            SimParameter,
            fit_column,
        )
        from desflow.analysis import read_column

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )
        DATA = Path(__file__).resolve().parent.parent / "packing_times.csv"

        result = fit_column(read_column(DATA, "packing_seconds"), unit="s", lower=0)
        print(result.text())  # every candidate, its status and diagnostics
        PARAMS = SimParameter(
            sim_id="Shop",
            # An order every 1.25 s on average (rate 0.8)
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.8)},
            # The best candidate's settings, such as dist="triangular", low=0.546332
            service={"packing": DistributionConfig(**result.settings())},
            resources={"packers": CapacityConfig(current_cap=2, max_cap=4)},
        )


        def pack(env, sampler, packers, key, task_id):
            """The task lifecycle, reported to the statistics at each step."""
            path_id = "Shop.service.packing"

            def publish(value):
                env.publish_event(key, value, task="pack", instance=task_id)

            env.stats.flow_started("orders")  # the order enters the shop
            publish(
                {"path_id": path_id, "sim_id": "Shop", "service": "packing", "status": "queued"}
            )
            env.stats.task_queued("pack", task_id)
            with packers.request() as req:
                yield req
                publish(
                    {
                        "path_id": path_id,
                        "sim_id": "Shop",
                        "service": "packing",
                        "status": "started",
                    }
                )
                env.stats.task_started("pack", task_id)
                yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
                publish({"event_type": "order_packed"})
                env.stats.task_finished("pack", task_id)
            env.stats.flow_finished("orders")


        def order_generator(env, sampler, packers):
            """Spawns a pack task for every order, keyed orders-1, orders-2 and so on."""
            gap = env.registry.get_config("Shop.arrival.orders")
            task_id = 0
            while True:
                yield env.timeout(sampler.sample(gap))
                env.process(pack(env, sampler, packers, f"orders-{task_id + 1}", task_id))
                task_id += 1


        def build(env):
            """Builds the packers."""
            return DynamicResource(env, "Shop", "packers")


        def processes(env, sampler, packers):
            """The orders."""
            return [order_generator(env, sampler, packers)]


        def run():
            """Runs one simulation hour."""
            env = DynamicRealtimeEnvironment(factor=0)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_stats("Shop", "typical", interval=600)
            env.setup_egress([ConsoleEgress()])
            sampler = Sampler(seed=42)
            for process in processes(env, sampler, build(env)):
                env.process(process)
            try:
                env.run(until=3600)
            finally:
                env.teardown()


        if __name__ == "__main__":
            run()
        ```

        ```text title="examples/packing_times.csv"
        bench_order,packing_seconds
        1,1.5
        2,2.5
        3,2.4
        4,1.2
        5,1.3
        6,1.2
        7,1.8
        8,1.4
        9,2.0
        10,0.7
        11,2.7
        12,1.4
        13,1.9
        14,1.4
        15,1.3
        16,1.8
        17,2.0
        18,1.4
        19,1.4
        20,1.9
        21,1.1
        22,0.8
        23,1.7
        24,1.1
        25,0.7
        26,1.1
        27,1.2
        28,0.9
        29,0.8
        30,1.5
        31,2.1
        32,1.3
        33,1.1
        34,1.7
        35,1.9
        36,1.3
        37,1.8
        38,2.2
        39,1.4
        40,1.1
        ```
