# desflow fit

Finds the distribution that fits your measured times. It needs the `fit` extra: `uv tool install "desflow[fit]"`, or `pip install "desflow[fit]"`. The `fitting` example holds 40 packing times:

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

A lower [AIC](../user-guide/model-parts/input-fitting.md#aic-and-the-ks-test) is a better fit. The `triangular` has the lowest, 56.68. The `gamma` is so close that the data cannot tell the two apart, and [Fitting the Inputs](../learn/inputs/fit-the-inputs.md#try-both-close-fits) checks what the choice changes.

## Use the Fit in a Model

=== "YAML"

    `--out packing_fit.yaml` writes the best fit, and the blueprint includes the file:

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

## Options

- `--unit` is the unit of the data: `ms`, `s`, `min` or `h`. The result is in seconds.
- `--lower` and `--upper` are the lowest and the highest plausible value. A family that can draw above `--upper` is marked.
- `--candidates` names the families to try. Without it, all ten that fit times are tried.
- `--bins` offers your data as a histogram with that many bins.
- `--min-count` is the fewest values that a family is fitted to.
- `--tolerance` is how far the mean and the standard deviation of a fit may be from those of the data, as a share.
- `--drop-invalid` leaves out values that are not numbers or lie outside the bounds.
- `--out` writes the best fit as YAML that a blueprint can include, and `--plot` draws it against the data.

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

[All Fitting Options](../user-guide/model-parts/input-fitting.md) explains each option and the method.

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
