# Fitting the Inputs

The packing times of [Choosing Inputs](choosing-inputs.md) are a list of 40 numbers. A list can only repeat itself: the longest time in it is 2.7 seconds, so the model never sees an order that takes 3. A **fitted** distribution is a smooth curve through the same data, so it can also draw the times in between and a little beyond. This page finds the curves that fit the 40 times, and measures whether the choice changes the answer.

desflow tries every distribution it knows and shows how well each fits. It needs the `fit` extra: `uv tool install "desflow[fit]"` or `pip install "desflow[fit]"`. A Python file needs it too, for example with `uv run --no-project --with "desflow[fit]" fit_the_inputs.py`.

---

## Fit the Packing Times

Save the files from [Full Files](#full-files) in one folder, with the three files of the `fitted` folder in a folder of that name. The 40 times are in `packing_times.csv`. A time cannot be below 0, and `--lower 0` says so:

=== "YAML"

    ```bash
    # Fit the packing times, write the best fit and plot it
    desflow fit packing_times.csv --column packing_seconds --lower 0 --out fitted/packing.yaml --plot fit.png
    ```

    `packing_times.csv`, in [Full Files](#full-files), has a column `packing_seconds` with the 40 times. `--out` writes the best candidate's settings, and `--plot` draws the data against it. `--column` is deprecated, so desflow prints a warning. With an event log, use `--activity`, as [Fit a Distribution](../../build-a-model/build-from-your-data/fit-a-distribution.md) shows.

=== "Builder"

    ```python title="docs/snippets/tutorials/fit_the_inputs.py:fit"
    # The 40 packing times, in seconds; none can be below 0
    result = fit_column(MEASURED, unit="s", lower=0)
    print(result.text())  # every candidate, its status and diagnostics
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/fit_the_inputs_low_level.py:fit"
    # The 40 packing times, in seconds; none can be below 0
    result = fit_column(MEASURED, unit="s", lower=0)
    print(result.text())  # every candidate, its status and diagnostics
    ```

desflow prints one row for each distribution:

<!-- records: fit-table -->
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

Look at two columns:

- **`AIC`** compares the fits with each other. Lower is better. A difference of less than about 2 is too small to choose by.
- **`KS p`** warns of a bad fit. Below 0.05 the curve does not look like the data, as with `uniform` here. A high value does not prove a good fit: it comes out too high, because the curve was fitted to the same data.

`triangular` has the lowest AIC, 56.68, so desflow marks it as the best. `gamma` is only 0.11 behind, so on this evidence the two fit equally well. `exponential` is out, because its times would vary three times as much as the measured ones.

[AIC and the KS Test](../../cli/fit.md#aic-and-the-ks-test) explains both scores.

**A fit treats each time as independent of the one before.** Real times can depend on each other, for example several large orders in a row. The model then makes shorter queues than the shop has. Keep the times in the order in which you measured them, because `desflow fit` [warns](../../build-a-model/build-from-your-data/fit-a-distribution.md#judge-the-quality-of-the-fit) when they rise or fall along the file, or when neighbours are alike.

---

## Look at the Fit

Numbers can hide a bad fit, so look at it too. `--plot` draws the data beside values from the best curve:

![On the left, the histogram of the 40 packing times over the histogram of 10,000 values drawn from the fitted triangular between 0.55 and 2.84 seconds with its mode at 1.2. On the right, a Q-Q plot whose points lie close to the diagonal from 0.7 to 2.7 seconds](../../assets/charts/fit-the-inputs.png)

On the left, the two shapes cover the same range. On the right, each point compares a measured time with the curve's own, and points near the diagonal line mean that they agree.

---

## Use the Fit in the Model

`--out` wrote the settings to a file, and the model reads that file in place of the list:

=== "YAML"

    ```yaml title="docs/snippets/yaml/fit_the_inputs.yaml:include"
    services:
      # The best fit of the 40 packing times, as desflow fit wrote it, or the fit
      # file the PACKING_FIT variable names
      packing: !include ${PACKING_FIT:-fitted/packing.yaml}
    ```

    `!include` reads a mapping from another file, relative to the blueprint. The file `desflow fit` wrote:

    ```yaml title="docs/snippets/yaml/fitted/packing.yaml"
    # Fitted by desflow fit from packing_times.csv, column packing_seconds: triangular, from
    # 40 values in s, written in seconds.
    dist: triangular

    low: 0.546332

    mode: 1.2

    high: 2.83766
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/fit_the_inputs.py:service"
    # The best fit's settings: dist="triangular", low, mode and high
    .add_service("packing", packing)
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/fit_the_inputs_low_level.py:service"
    params = SimParameter(
        sim_id="Shop",
        arrival={"orders": DistributionConfig(dist="exponential", rate=1.8)},
        # The best fit's settings: dist="triangular", low, mode and high
        service={"packing": packing},
        resources={"packers": CapacityConfig(current_cap=3, max_cap=10)},
    )
    ```

---

## Try Both Close Fits

The scores cannot choose between `triangular` and `gamma`. The model can: run the busy hour with each and see whether the answer changes. First write the gamma's settings too:

```bash
desflow fit packing_times.csv --column packing_seconds --lower 0 --candidates gamma --out fitted/packing_gamma.yaml
```

```yaml title="docs/snippets/yaml/fitted/packing_gamma.yaml"
# Fitted by desflow fit from packing_times.csv, column packing_seconds: gamma, from 40
# values in s, written in seconds.
dist: gamma

shape: 9.55777

scale: 0.15694
```

Then run the hour 40 times with each, and with the 40 measured times for comparison. In Python, `result.settings("gamma")` gives the same settings:

=== "YAML"

    ```bash
    # The triangular, the best fit, from fitted/packing.yaml
    desflow run fit_the_inputs.yaml --replications 40 --measure tasks.pack_order.wait_mean | grep '^tasks'
    # The gamma
    PACKING_FIT=fitted/packing_gamma.yaml desflow run fit_the_inputs.yaml --replications 40 --measure tasks.pack_order.wait_mean | grep '^tasks'
    # The 40 times
    PACKING_FIT=fitted/packing_times.yaml desflow run fit_the_inputs.yaml --replications 40 --measure tasks.pack_order.wait_mean | grep '^tasks'
    ```

    ```text
    tasks.pack_order.wait_mean    40         2.583              0.1278
    tasks.pack_order.wait_mean    40          2.11              0.1004
    tasks.pack_order.wait_mean    40           2.1              0.1004
    ```

    ```yaml title="docs/snippets/yaml/fitted/packing_times.yaml"
    # The 40 packing times of packing_times.csv, column packing_seconds, as they are, in
    # seconds.
    dist: empirical

    values: [1.5, 2.5, 2.4, 1.2, 1.3, 1.2, 1.8, 1.4, 2.0, 0.7, 2.7, 1.4, 1.9, 1.4, 1.3, 1.8,
             2.0, 1.4, 1.4, 1.9, 1.1, 0.8, 1.7, 1.1, 0.7, 1.1, 1.2, 0.9, 0.8, 1.5, 2.1, 1.3,
             1.1, 1.7, 1.9, 1.3, 1.8, 2.2, 1.4, 1.1]
    ```

=== "Builder"

    ```bash
    python fit_the_inputs.py 2>/dev/null | tail -3
    ```

    ```text
    triangular: mean wait 2.58 ± 0.13 s
    gamma: mean wait 2.11 ± 0.10 s
    empirical: mean wait 2.10 ± 0.10 s
    ```

=== "Low-level"

    ```bash
    python fit_the_inputs_low_level.py 2>/dev/null | tail -3
    ```

    ```text
    triangular: mean wait 2.58 ± 0.13 s
    gamma: mean wait 2.11 ± 0.10 s
    empirical: mean wait 2.10 ± 0.10 s
    ```

| Packing time | Average packing time | Mean wait over 40 runs |
|---|---|---|
| triangular, the lowest AIC | 1.53 s | 2.58 ± 0.13 s |
| gamma | 1.50 s | 2.11 ± 0.10 s |
| the 40 measured times | 1.50 s | 2.10 ± 0.10 s |

The number after ± says how far chance alone could move the mean, as [Trusting Results](../studies/trusting-results.md) explains. Each run leaves out its first 2 minutes, when the shop is still empty.

**Use the gamma.** It fits as well as the triangular and gives the same wait as the measured times. The triangular gives a wait that is almost a quarter longer.

The two curves fit equally well, but their averages differ. The triangular's is 1.53 seconds and not 1.50, only 2% more. But the packers are busy 90% of the time, so they have 10% to spare, and 2% more work takes away about a fifth of it. When a resource is this busy, a small error in the average becomes a large error in the wait.

---

## Key Takeaways

- `desflow fit` tries every distribution on your measured times. Do not take the first one without looking: a small difference in AIC means nothing.
- Check the average of the fit against the average of the data, above all when the resource is busy.
- When two fits are close, run your question with both.

[A Simulation Study](../concepts/a-simulation-study.md#conceptual-model-and-data) shows where this step belongs in a whole study. To fit a column of your own, follow [Fit a Distribution](../../build-a-model/build-from-your-data/fit-a-distribution.md), and for every option read [desflow fit](../../cli/fit.md).

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/yaml/fit_the_inputs.yaml"
        # The Fitting the Inputs tutorial: the busy hour, with a packing time fitted to the
        # data. Fit, then run it:
        #   desflow fit packing_times.csv --column packing_seconds --lower 0 \
        #     --out fitted/packing.yaml
        #   desflow run fit_the_inputs.yaml --stdout
        # 40 replications: desflow run fit_the_inputs.yaml --replications 40 --measure \
        #   tasks.pack_order.wait_mean
        # The gamma fit instead: write fitted/packing_gamma.yaml with --candidates gamma, then
        #   PACKING_FIT=fitted/packing_gamma.yaml desflow run fit_the_inputs.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42, warmup: 2 min}

        resources:
          packers: {current_cap: 3, max_cap: 10}

        arrivals:
          orders: {dist: exponential, rate: 1.8, spawn: pack_order}

        services:
          # The best fit of the 40 packing times, as desflow fit wrote it, or the fit
          # file the PACKING_FIT variable names
          packing: !include ${PACKING_FIT:-fitted/packing.yaml}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload: {event_type: order_packed}

        stats: typical

        run: {until: 1 h}
        ```

        ```yaml title="docs/snippets/yaml/fitted/packing.yaml"
        # Fitted by desflow fit from packing_times.csv, column packing_seconds: triangular, from
        # 40 values in s, written in seconds.
        dist: triangular

        low: 0.546332

        mode: 1.2

        high: 2.83766
        ```

        ```yaml title="docs/snippets/yaml/fitted/packing_gamma.yaml"
        # Fitted by desflow fit from packing_times.csv, column packing_seconds: gamma, from 40
        # values in s, written in seconds.
        dist: gamma

        shape: 9.55777

        scale: 0.15694
        ```

        ```yaml title="docs/snippets/yaml/fitted/packing_times.yaml"
        # The 40 packing times of packing_times.csv, column packing_seconds, as they are, in
        # seconds.
        dist: empirical

        values: [1.5, 2.5, 2.4, 1.2, 1.3, 1.2, 1.8, 1.4, 2.0, 0.7, 2.7, 1.4, 1.9, 1.4, 1.3, 1.8,
                 2.0, 1.4, 1.4, 1.9, 1.1, 0.8, 1.7, 1.1, 0.7, 1.1, 1.2, 0.9, 0.8, 1.5, 2.1, 1.3,
                 1.1, 1.7, 1.9, 1.3, 1.8, 2.2, 1.4, 1.1]
        ```

        ```csv title="docs/snippets/yaml/packing_times.csv"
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

        The three fitted files go in a folder `fitted` beside the blueprint. `desflow fit` can write `packing.yaml` and `packing_gamma.yaml` as the page shows. `packing_times.yaml` is the 40 times as they are, so save it from here.

    === "Builder"

        ```python title="docs/snippets/tutorials/fit_the_inputs.py"
        """The Fitting the Inputs tutorial: which distribution fits the 40 packing times? builder.

        Fits every family to the 40 packing times measured at the bench and prints the table
        of candidates. Then it runs the busy hour 40 times with each of three packing
        distributions: the best fit, the gamma fit and the 40 times themselves. Each run
        leaves out a 2-minute warm-up. The script prints the mean wait for each distribution.
        """

        import logging

        from desflow import DistributionConfig, SimulationContext, fit_column, replicate
        from measuring_a_run import MEASURED

        # The imported model logs at INFO; replications log only their warnings
        logging.getLogger("desflow").setLevel(logging.WARNING)


        def fitted():
            """Every family fitted to the measured times."""
            # The 40 packing times, in seconds; none can be below 0
            result = fit_column(MEASURED, unit="s", lower=0)
            print(result.text())  # every candidate, its status and diagnostics
            return result


        def shop(packing=None) -> SimulationContext:
            """The busy hour; `packing` is a fit's settings, or None for the 40 times."""
            if packing is None:
                packing = DistributionConfig("empirical", values=MEASURED)
            app = (
                SimulationContext(sim_id="Shop", factor=0, random_seed=42, warmup="2 min")
                .add_resource("packers", current_cap=3, max_cap=10)
                .add_arrival("orders", dist="exponential", rate=1.8)
                # The best fit's settings: dist="triangular", low, mode and high
                .add_service("packing", packing)
                .with_stats("typical")
            )

            @app.task(service_id="packing", resource_id="packers")
            def pack_order(task_id: int):
                return {"event_type": "order_packed"}

            @app.arrival_loop("orders")
            def order_generator(context: SimulationContext):
                task_id = 0
                while True:
                    order = yield context.wait_for_arrival("orders")
                    context.spawn(pack_order(task_id, entity=order))
                    task_id += 1

            return app


        def mean_waits(result) -> dict:
            """The mean wait over 40 replications, with each packing distribution."""
            choices = {
                "triangular": DistributionConfig(**result.settings()),
                "gamma": DistributionConfig(**result.settings("gamma")),
                "empirical": None,
            }
            return {
                name: replicate(
                    lambda: shop(packing),
                    40,
                    seed=42,
                    until="1 h",
                    measures=["tasks.pack_order.wait_mean"],
                ).summary[0]
                for name, packing in choices.items()
            }


        if __name__ == "__main__":
            for name, row in mean_waits(fitted()).items():
                print(f"{name}: mean wait {row['mean']:.2f} ± {row['half_width']:.2f} s")
        ```

        ```python title="docs/snippets/tutorials/measuring_a_run.py"
        """The Measuring a Run tutorial: the busy hour, with built-in statistics, builder.

        Three packers, orders at 1.8 a second and the measured packing times. Every record,
        the statistics included, is printed to the terminal, and the script prints the final
        statistics again at the end.
        """

        import logging

        from desflow import ConsoleEgress, SimulationContext

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )

        # The 40 packing times measured at the bench, in seconds
        MEASURED = [
            1.5, 2.5, 2.4, 1.2, 1.3, 1.2, 1.8, 1.4, 2.0, 0.7,
            2.7, 1.4, 1.9, 1.4, 1.3, 1.8, 2.0, 1.4, 1.4, 1.9,
            1.1, 0.8, 1.7, 1.1, 0.7, 1.1, 1.2, 0.9, 0.8, 1.5,
            2.1, 1.3, 1.1, 1.7, 1.9, 1.3, 1.8, 2.2, 1.4, 1.1,
        ]  # fmt: skip

        app = (
            SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            .add_resource("packers", current_cap=3, max_cap=10)
            .add_arrival("orders", dist="exponential", rate=1.8, spawn="pack_order")
            .add_service("packing", dist="empirical", values=MEASURED)
            # Counts, time averages, and the mean and maximum wait and service, every 10 s
            .with_stats("typical")
            .add_egress(ConsoleEgress())
        )


        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id: int):
            return {"event_type": "order_packed"}


        if __name__ == "__main__":
            app.run(until="1 h")
            # The statistics are telemetry, so the console printed them; read them here too
            for name, value in app.env.stats.readings().items():
                print(f"{name} = {value}")
        ```

    === "Low-level"

        ```python title="docs/snippets/tutorials/fit_the_inputs_low_level.py"
        """The Fitting the Inputs tutorial: which distribution fits the 40 packing times? low-level.

        Fits every family to the 40 packing times measured at the bench and prints the table
        of candidates. Then it runs the busy hour 40 times with each of three packing
        distributions: the best fit, the gamma fit and the 40 times themselves. Each run
        leaves out a 2-minute warm-up. The script prints the mean wait for each distribution.
        """

        import logging

        from desflow import (
            CapacityConfig,
            DistributionConfig,
            DynamicResource,
            LowLevelModel,
            SimParameter,
            fit_column,
            replicate,
        )
        from measuring_a_run_low_level import MEASURED, order_generator

        # The imported model logs at INFO; replications log only their warnings
        logging.getLogger("desflow").setLevel(logging.WARNING)

        # Records and statistics start after the first 2 minutes of each run
        WARMUP = 120.0  # seconds


        def fitted():
            """Every family fitted to the measured times."""
            # The 40 packing times, in seconds; none can be below 0
            result = fit_column(MEASURED, unit="s", lower=0)
            print(result.text())  # every candidate, its status and diagnostics
            return result


        def busy_hour(packing):
            """The busy hour's model, with a packing distribution's settings."""
            params = SimParameter(
                sim_id="Shop",
                arrival={"orders": DistributionConfig(dist="exponential", rate=1.8)},
                # The best fit's settings: dist="triangular", low, mode and high
                service={"packing": packing},
                resources={"packers": CapacityConfig(current_cap=3, max_cap=10)},
            )

            def model(env, sampler):
                env.registry.register_sim_parameter(params)
                packers = DynamicResource(env, "Shop", "packers")
                env.process(order_generator(env, sampler, packers))

            return LowLevelModel(model, sim_id="Shop")


        def mean_waits(result) -> dict:
            """The mean wait over 40 replications, with each packing distribution."""
            choices = {
                "triangular": DistributionConfig(**result.settings()),
                "gamma": DistributionConfig(**result.settings("gamma")),
                "empirical": DistributionConfig("empirical", values=MEASURED),
            }
            return {
                name: replicate(
                    busy_hour(packing),
                    40,
                    seed=42,
                    until=3600,
                    warmup=WARMUP,
                    measures=["tasks.pack_order.wait_mean"],
                ).summary[0]
                for name, packing in choices.items()
            }


        if __name__ == "__main__":
            for name, row in mean_waits(fitted()).items():
                print(f"{name}: mean wait {row['mean']:.2f} ± {row['half_width']:.2f} s")
        ```

        ```python title="docs/snippets/tutorials/measuring_a_run_low_level.py"
        """The Measuring a Run tutorial: the busy hour, with built-in statistics, low-level.

        Three packers, orders at 1.8 a second and the measured packing times. The order
        process reports each step to the environment's statistics, which publish them as
        telemetry; the script prints the final statistics again at the end.
        """

        import logging

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            Sampler,
            SimParameter,
        )

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )

        # The 40 packing times measured at the bench, in seconds
        MEASURED = [
            1.5, 2.5, 2.4, 1.2, 1.3, 1.2, 1.8, 1.4, 2.0, 0.7,
            2.7, 1.4, 1.9, 1.4, 1.3, 1.8, 2.0, 1.4, 1.4, 1.9,
            1.1, 0.8, 1.7, 1.1, 0.7, 1.1, 1.2, 0.9, 0.8, 1.5,
            2.1, 1.3, 1.1, 1.7, 1.9, 1.3, 1.8, 2.2, 1.4, 1.1,
        ]  # fmt: skip

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=1.8)},
            service={"packing": DistributionConfig(dist="empirical", values=MEASURED)},
            resources={"packers": CapacityConfig(current_cap=3, max_cap=10)},
        )


        def pack_order(env, sampler, packers, key, task_id):
            """One order, which reports each step to the statistics."""
            path_id = "Shop.service.packing"

            def publish(value):
                env.publish_event(key, value, task="pack_order", instance=task_id)

            publish(
                {"path_id": path_id, "sim_id": "Shop", "service": "packing", "status": "queued"}
            )
            env.stats.task_queued("pack_order", task_id)
            with packers.request() as request:
                yield request
                publish(
                    {
                        "path_id": path_id,
                        "sim_id": "Shop",
                        "service": "packing",
                        "status": "started",
                    }
                )
                env.stats.task_started("pack_order", task_id)
                yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
                publish({"event_type": "order_packed"})
            env.stats.task_finished("pack_order", task_id)
            env.stats.flow_finished("orders")  # the order leaves the shop


        def order_generator(env, sampler, packers):
            arrival = env.registry.get_config("Shop.arrival.orders")
            task_id = 0
            while True:
                yield env.timeout(sampler.sample(arrival))
                env.stats.flow_started("orders")  # the order enters the shop
                env.process(pack_order(env, sampler, packers, f"orders-{task_id + 1}", task_id))
                task_id += 1


        def run(until=3600, factor=0.0):
            env = DynamicRealtimeEnvironment(factor=factor)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress([ConsoleEgress()])
            # Counts, time averages, and the mean and maximum wait and service, every 10 s
            env.setup_stats("Shop", "typical", interval=10)
            packers = DynamicResource(env, "Shop", "packers")
            env.process(order_generator(env, Sampler(seed=42), packers))
            try:
                env.run(until=until)
            finally:
                env.teardown()
            return env


        if __name__ == "__main__":
            env = run()
            # The statistics are telemetry, so the console printed them; read them here too
            for name, value in env.stats.readings().items():
                print(f"{name} = {value}")
        ```
