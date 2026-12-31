# desflow fit

Writes a model of one step from an event log: how often a case reaches the step, how long it takes, and who does it. It needs the `fit` extra: `uv tool install "desflow[fit]"`, or `pip install "desflow[fit]"`. [shop_log.csv](../assets/data/shop_log.csv) holds 1,661 orders of a shop, one row for each step of an order:

```bash
desflow fit shop_log.csv --activity pack
```

It writes the model to `fitted.yaml`, and prints a report: every distribution it tried, the arrivals, the people with their hours, and a comparison of one run with the log. [Fit a Distribution](../build-a-model/build-from-your-data/fit-a-distribution.md) reads this report line by line. These commands set more:

```bash
# Name each column, the time zone and the file, and do not compare a run with the log
desflow fit shop_log.csv --activity pack --case case_id --activity-column activity --start start_time --end end_time --enabled enabled_time --resource resource --timezone Europe/Amsterdam --no-run --out pack.yaml

# An order every 10 minutes, and three packers
desflow fit shop_log.csv --activity pack --every 10min --capacity 3 --out pack.yaml --force
```

The log can be a CSV, Parquet, JSON Lines, XES or OCEL file, a folder, or a path in cloud storage. A YAML file describes one in PostgreSQL, Iceberg or Kafka. [Log Sources and Formats](../build-a-model/build-from-your-data/log-sources-and-formats.md) shows each. For the whole process, use [`desflow discover`](discover.md).

## Fit a Column of Times

`--column` fits one column of a CSV file, and writes only the settings of the best distribution. **It is deprecated**, and prints a warning: use `--activity` with a log, or `fit_column` in Python for a plain list of times. The `fitting` example holds 40 packing times:

```bash
desflow examples get fitting --api yaml
desflow fit fitting/packing_times.csv --column packing_seconds --lower 0
```

<!-- records: cli-fit -->
```text
40 rows: 40 used, 0 missing, 0 invalid
family            status              AIC  KS stat KS p (approx.)  parameters or reason
exponential       rejected                                         its std is 1.5, the data's is 0.4832: more than 25% apart
normal            fitted            59.33    0.157         0.2504  mean=1.5, std=0.483218 (can draw below the lower bound 0)
lognormal         fitted            57.33  0.09406         0.8385  mean=1.50251, std=0.511854
truncated_normal  fitted            59.25   0.1558         0.2579  mean=1.49836, std=0.48579, low=0
constant          skipped                                          the values are not all equal
uniform           fitted            59.45    0.225        0.02923  low=0.7, high=2.7
triangular *      fitted            56.68   0.1258          0.511  low=0.546332, mode=1.2, high=2.83766
gamma             fitted            56.79   0.1157         0.6165  shape=9.55777, scale=0.15694
weibull           fitted            58.99   0.1502         0.2972  shape=3.33522, scale=1.67203
empirical         fitted                                           values: 40 numbers
* best: triangular
```

A lower [AIC](#aic-and-the-ks-test) is a better fit. The `triangular` has the lowest, 56.68. The `gamma` is so close that the data cannot tell the two apart, and [Fitting the Inputs](../learn/inputs/fit-the-inputs.md#try-both-close-fits) checks what the choice changes.

## Use the Fit in a Model

=== "YAML"

    `--out packing_fit.yaml` writes the best fit, and the blueprint includes the file. A model that `--activity` wrote has the fit in its `services` already:

    ```yaml title="examples/yaml/fitting.yaml:include"
    services:
      # The fitted distribution, read from the file desflow fit wrote
      packing: !include packing_fit.yaml
    ```

=== "Builder"

    `fit_column` fits the same column, and `settings()` goes into the service:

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

    `fit_column` fits the same column, and `settings()` goes into a `DistributionConfig`:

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

## Run the Example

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
        desflow run fitting.yaml
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install "desflow[fit]"

        # 2. Download the example
        desflow examples get fitting --api yaml
        cd fitting/yaml

        # 3. Run it
        desflow run fitting.yaml
        ```

    The fit of the 40 times is in the download:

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

## Options

| Command option | `fit_column` argument | What it sets | Default |
|---|---|---|---|
| `--activity` | | the step of the log to fit. Without it, the command lists the steps | |
| `--every` | | the mean time between two cases while the step is open, in place of what the log shows | from the log |
| `--capacity` | | how many cases the step serves at once, in place of what the log shows | from the log |
| `--case`, `--activity-column`, `--start`, `--end`, `--enabled`, `--resource` | | the columns of the log | as in [Log Format](../build-a-model/build-from-your-data/discover-a-model.md#log-format) |
| `--object` | | in an OCEL file, the kind of object that is a case. Such a log has no start times, so use `desflow discover`, which estimates them | |
| `--timezone` | | the zone of times that have none, and of the hours of the day | `UTC` |
| `--no-run` | | do not run the model to compare it with the log | off |
| `--force` | | write over a model that exists | off |
| `--column` | | deprecated: the CSV column to fit. It takes none of the options above | |
| `--unit` | `unit` | the unit of `--lower` and `--upper`, and with `--column` of the data: `ms`, `s`, `min` or `h`; the settings are always in seconds | `s` |
| `--candidates` | `candidates` | the families to try, such as `gamma,lognormal`; spaces around a name are ignored, and an unknown name is refused, quoted; `poisson` and `geometric` are skipped, as they count whole numbers | every family of times |
| `--lower`, `--upper` | `lower`, `upper` | the plausible range, in the data's unit: a value outside it is invalid, and a family that can draw outside it is flagged; a NaN bound is refused | none |
| `--bins` | `bins` | offer the empirical distribution as a histogram with this many bins | 20 with `--activity`, else the values themselves |
| `--min-count` | `min_count` | the fewest values a family is fitted to | 20 |
| `--tolerance` | `tolerance` | how far a fitted mean and standard deviation may be from the data's, as a share of the data's; NaN and a negative number are refused | 0.25 |
| `--drop-invalid` | `drop_invalid` | leave invalid values out, counted, rather than stopping | off |
| `--out` | `result.yaml()` | the file of the model. With `--column`, write the best candidate's settings as YAML | `fitted.yaml` with `--activity` |
| `--plot` | `result.plot(path)` | draw the data against the best candidate | |

A value that is no number, or outside `--lower` and `--upper`, stops the fit, unless you add `--drop-invalid`. The first line of the table says how many values were used, missing and invalid.

A log that shows no arrivals or no start times stops the command too. The message names what is missing and the option that gives it.

The command ends with status 0 when it found something, 1 when nothing was usable, and 2 when the input was wrong.

```bash
# Three families, a histogram of 8 bins, and the best fit written for the blueprint
desflow fit fitting/packing_times.csv --column packing_seconds --unit s --lower 0 --upper 10 --candidates triangular,gamma,empirical --bins 8 --min-count 30 --tolerance 0.2 --drop-invalid --out fitting/yaml/packing_fit.yaml --plot packing_fit.png
```

<!-- records: cli-fit-options -->
```text
40 rows: 40 used, 0 missing, 0 invalid
family            status              AIC  KS stat KS p (approx.)  parameters or reason
triangular *      fitted            56.68   0.1258          0.511  low=0.546332, mode=1.2, high=2.83766
gamma             fitted            56.79   0.1157         0.6165  shape=9.55777, scale=0.15694 (can draw above the upper bound 10)
empirical         fitted                                           edges: 9 numbers, counts: 8 numbers
* best: triangular
Wrote fitting/yaml/packing_fit.yaml
Wrote packing_fit.png
```

## Selection Method

For each distribution, the fit looks for the parameters that make your data most probable. This is called maximum likelihood, and scipy does it. Then it checks that mean and spread are close to those of your data.

The best is the one with the lowest AIC. A distribution that could draw a value outside `--lower` and `--upper` comes last, even after `empirical`. If all your values are equal, the answer is `constant`.

### AIC and the KS Test

When you fit a distribution to measured times, `desflow fit` gives each candidate two scores. They answer different questions.

**AIC asks: which of these fits best?** Lower is better. Only the difference counts, and a difference below 2 means that the data cannot tell the two apart. In [Fitting the Inputs](../learn/inputs/fit-the-inputs.md#fit-the-packing-times), the triangular has 56.68 and the gamma 56.79, so neither wins. AIC rewards a close fit and takes points off for each number that had to be fitted.

**The KS test asks: could the data come from this one at all?** It finds the largest gap between the data and the curve, and gives a **p-value**: how often a gap that large would come from chance alone. Below about 0.05, drop the candidate. A high value does not prove that it is right. The value also comes out somewhat too high here, because the curve was fitted to the same data.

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

## Results in Python

`fit_column` returns a `FitResult`:

| Name | What you get |
|---|---|
| `best` | the name of the best distribution |
| `settings()` | its settings, for `add_service(name, **settings)`. `settings("gamma")` gives those of another one |
| `table` | one row for each distribution: `family`, `status`, `reason`, `parameters`, `log_likelihood`, `aic`, `ks_statistic`, `ks_p_value`, `bounds` and `best` |
| `warnings` | the warnings about the order of the values, as sentences |
| `text()` | the table as the command prints it |
| `yaml()` | what `--out` writes |
| `plot(path)` | what `--plot` draws |

## Help

<!-- help: desflow fit -->

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="examples/yaml/fitting.yaml"
        # Fitted inputs in YAML: the shop's packing time, fitted from 40 measured times.
        #
        # The YAML version of fitting_example.py, which --api builder downloads.
        # packing_fit.yaml holds the distribution desflow fit chose for the 40 packing times in
        # ../packing_times.csv. fit_column in Python gives the same settings.
        # Two packers, and an order every 1.25 seconds on average (48 a minute, rate 0.8). The
        # run prints every event and the statistics, and ends after one simulation hour.
        #
        # Needs no containers.
        # Run it with: desflow run fitting.yaml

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
