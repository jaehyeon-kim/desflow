# Comparing Designs

With three packers an order waits about 2.1 seconds in the busy hour, as [Trusting Results](trusting-results.md) found. The shop could hire a fourth. **How much shorter would the wait be, and can you be sure that the difference is not luck?**

You could run both shops by hand and compare. An **experiment** does it for you: one file names the model, the designs and the question, and one command runs everything and writes a report.

---

## Name the Model

The experiment uses the busy hour of Trusting Results as it is, 20 runs for each design:

=== "YAML"

    ```yaml title="docs/snippets/yaml/comparing_designs_experiment.yaml:model"
    # The busy hour of Trusting Results, with its 2-minute warm-up
    model: trusting_results.yaml

    until: 1 h

    replications: 20

    seed: 42
    ```

    The path is read from the experiment file's folder.

=== "Builder"

    ```python title="docs/snippets/tutorials/comparing_designs.py:model"
    # A function returning a new busy hour, with its 2-minute warm-up
    model=shop,
    until="1 h",
    replications=20,
    seed=42,
    ```

    `shop` is the function of Trusting Results that returns a new busy hour. The experiment calls it once per run.

=== "Low-level"

    ```python title="docs/snippets/tutorials/comparing_designs_low_level.py:model"
    # The function that builds the busy hour, and its 2-minute warm-up
    model=LowLevelModel(model, sim_id="Shop"),
    warmup=WARMUP,
    until=3600,
    replications=20,
    seed=42,
    ```

    The low-level model has no [warm-up](../concepts/output-analysis.md#one-run-starts-empty) of its own, so the experiment gives it one.

---

## Compare Two Designs

Each variant lists only what it changes. `three` changes nothing, and `four` sets the number of packers to 4:

=== "YAML"

    ```yaml title="docs/snippets/yaml/comparing_designs_experiment.yaml:compare"
    # Every design runs with the same 20 seeds, so they are compared seed by seed
    pairing: common

    measures: [tasks.pack_order.wait_mean, resources.packers.utilization_avg]

    variants:
      three: {}
      four: {Shop.resources.packers.current_cap: 4}

    compare:
      - {baseline: three, variant: four}
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/comparing_designs.py:compare"
    # Every design runs with the same 20 seeds, so they are compared seed by seed
    pairing="common",
    measures=["tasks.pack_order.wait_mean", "resources.packers.utilization_avg"],
    variants={"three": {}, "four": {"Shop.resources.packers.current_cap": 4}},
    compare=[Compare(baseline="three", variant="four")],
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/comparing_designs_low_level.py:compare"
    # Every design runs with the same 20 seeds, so they are compared seed by seed
    pairing="common",
    measures=["tasks.pack_order.wait_mean", "resources.packers.utilization_avg"],
    variants={"three": {}, "four": {"Shop.resources.packers.current_cap": 4}},
    compare=[Compare(baseline="three", variant="four")],
    ```

`pairing: common` is the important line. It gives both shops the same 20 hours: the same customers at the same moments, with the same packing times, because this shop serves them in the order in which they come. So a difference comes from the fourth packer, and not from one shop having had an easier day. This is called **[common random numbers](../concepts/output-analysis.md#comparing-designs)**.

Save the files from [Full Files](#full-files) in one folder and run the experiment:

=== "YAML"

    ```bash
    desflow experiment comparing_designs_experiment.yaml
    ```

=== "Builder"

    ```bash
    python comparing_designs.py
    ```

=== "Low-level"

    ```bash
    python comparing_designs_low_level.py
    ```

It writes a folder, `results/four-packers`. `report.md` there is a text file with every number, the assumptions and the checks. Any editor opens it, and VS Code shows its tables with **Open Preview**. There are also CSV files, and `summary.csv` opens in a spreadsheet. They use the names of the statistics, in seconds. [Experiment Results](../../user-guide/results/experiment-results.md) explains each table of the report. In plain words they say:

| | Mean wait | Packers busy |
|---|---|---|
| Three packers | 2.15 ± 0.15 seconds | 89.99 ± 0.60% |
| Four packers | 0.27 ± 0.01 seconds | 67.51 ± 0.46% |
| **Difference** | **-1.89 ± 0.14 seconds** | **-22.49 ± 0.15 points** |

![Bars of the busy hour's mean wait over 20 replications of each design with the same seeds: 2.15 ± 0.15 seconds with three packers and 0.27 ± 0.01 seconds with four, which is under the dashed half-second bound](../../assets/charts/comparing-waits.png)

The differences are worked out before rounding, so the last digit can be one off.

**A fourth packer cuts the wait by about 1.9 seconds, to almost nothing.** The difference has its own ±, and that is what you read to decide. The whole range, from -2.03 to -1.74, is below zero, so luck does not explain it. If the range held zero, you could not say that the fourth packer helps.

The price is in the other column: each packer is now busy two thirds of the time in place of nine tenths. Whether 1.9 seconds is worth a wage is for the shop to decide. The model gives the numbers for it.

---

## Check the Answer

Write down what the answer has to be, and the experiment tells you whether it is. This check asks for a wait of under half a second with four packers. A plain number is in seconds, and `max: 10 min` works too:

=== "YAML"

    ```yaml title="docs/snippets/yaml/comparing_designs_experiment.yaml:checks"
    checks:
      # The upper end of the interval must be under half a second
      - {measure: tasks.pack_order.wait_mean, variant: four, max: 0.5}
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/comparing_designs.py:checks"
    # The upper end of the interval must be under half a second
    checks=[Check(measure="tasks.pack_order.wait_mean", variant="four", max=0.5)],
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/comparing_designs_low_level.py:checks"
    # The upper end of the interval must be under half a second
    checks=[Check(measure="tasks.pack_order.wait_mean", variant="four", max=0.5)],
    ```

A check must hold for the whole range, not only for the mean. Here the range ends at 0.28 seconds, so it passes. When a check fails, the command ends with an error after it has written the results. That makes it useful as a test that runs after every change to the model.

---

## Say What the Answer Rests On

Somebody who reads the report later needs to know what you assumed. Add it to the experiment, and it goes into the report:

```yaml title="docs/snippets/yaml/comparing_designs_experiment.yaml:report"
assumptions:
  - Orders arrive at random, at a steady 1.8 a second, through the busy hour.
  - The 40 packing times measured at the bench stand for every packer.

inputs:
  Shop.service.packing: 40 packing times measured at the bench, in seconds

limits: [One busy hour only; the rest of the day is not modelled.]

output: results/four-packers
```

The report also lists what you did not say. Here it notes that the source of the arrival rate is missing.

---

## Key Takeaways

- Give both designs the same seeds, so that you compare the designs and not the luck.
- Read the range of the difference. If it does not hold zero, chance alone is an unlikely reason for the difference.
- A check turns your decision rule into a test.

[Compare Designs (Experiments)](../../user-guide/results/experiments.md) covers every key and every file that the command writes. To compare more than two designs, read [Output Analysis](../concepts/output-analysis.md#comparing-designs) first.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/yaml/comparing_designs_experiment.yaml"
        # The Comparing Designs tutorial: does a fourth packer cut the busy hour's mean wait?
        # Run it with: desflow experiment comparing_designs_experiment.yaml
        # Each design separately: change pairing to independent and remove compare.
        experiment: four-packers

        question: Does a fourth packer cut the mean wait of the busy hour, and by how much?

        # The busy hour of Trusting Results, with its 2-minute warm-up
        model: trusting_results.yaml

        until: 1 h

        replications: 20

        seed: 42

        # Every design runs with the same 20 seeds, so they are compared seed by seed
        pairing: common

        measures: [tasks.pack_order.wait_mean, resources.packers.utilization_avg]

        variants:
          three: {}
          four: {Shop.resources.packers.current_cap: 4}

        compare:
          - {baseline: three, variant: four}

        checks:
          # The upper end of the interval must be under half a second
          - {measure: tasks.pack_order.wait_mean, variant: four, max: 0.5}

        assumptions:
          - Orders arrive at random, at a steady 1.8 a second, through the busy hour.
          - The 40 packing times measured at the bench stand for every packer.

        inputs:
          Shop.service.packing: 40 packing times measured at the bench, in seconds

        limits: [One busy hour only; the rest of the day is not modelled.]

        output: results/four-packers
        ```

        ```yaml title="docs/snippets/yaml/trusting_results.yaml"
        # The Trusting Results tutorial: the busy hour, measured after a warm-up.
        # Run it with: desflow run trusting_results.yaml
        # Without the warm-up: WARMUP=0 desflow run trusting_results.yaml
        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          # Records and statistics start after the first 2 minutes; 0 keeps everything
          warmup: ${WARMUP:-2 min}

        resources:
          packers: {current_cap: 3, max_cap: 10}

        arrivals:
          orders: {dist: exponential, rate: 1.8, spawn: pack_order}

        services:
          # The 40 packing times measured at the bench, in seconds
          packing:
            dist: empirical
            values: [1.5, 2.5, 2.4, 1.2, 1.3, 1.2, 1.8, 1.4, 2.0, 0.7, 2.7, 1.4, 1.9, 1.4, 1.3,
                     1.8, 2.0, 1.4, 1.4, 1.9, 1.1, 0.8, 1.7, 1.1, 0.7, 1.1, 1.2, 0.9, 0.8, 1.5,
                     2.1, 1.3, 1.1, 1.7, 1.9, 1.3, 1.8, 2.2, 1.4, 1.1]

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload: {event_type: order_packed}

        # Every 10 seconds, wait_mean is the mean wait so far: plot it against sim_ts
        stats: {level: typical, interval: 10}

        egress:
          - {type: Console}

        run: {until: 1 h}
        ```

    === "Builder"

        ```python title="docs/snippets/tutorials/comparing_designs.py"
        """The Comparing Designs tutorial: a fourth packer, builder.

        Runs the busy hour of Trusting Results 20 times with three packers and 20 times with
        four, with the same seeds, and compares the two designs seed by seed. The experiment
        writes its artifacts and report to results/four-packers, and the script prints the
        comparison and the check.
        """

        import logging

        from desflow import Check, Compare, ExperimentSpec, run_experiment
        from trusting_results import shop

        # The imported model logs at INFO; an experiment logs only its warnings
        logging.getLogger("desflow").setLevel(logging.WARNING)

        EXPERIMENT = ExperimentSpec(
            experiment="four-packers",
            question="Does a fourth packer cut the mean wait of the busy hour, and by how much?",
            # A function returning a new busy hour, with its 2-minute warm-up
            model=shop,
            until="1 h",
            replications=20,
            seed=42,
            # Every design runs with the same 20 seeds, so they are compared seed by seed
            pairing="common",
            measures=["tasks.pack_order.wait_mean", "resources.packers.utilization_avg"],
            variants={"three": {}, "four": {"Shop.resources.packers.current_cap": 4}},
            compare=[Compare(baseline="three", variant="four")],
            # The upper end of the interval must be under half a second
            checks=[Check(measure="tasks.pack_order.wait_mean", variant="four", max=0.5)],
            assumptions=[
                "Orders arrive at random, at a steady 1.8 a second, through the busy hour.",
                "The 40 packing times measured at the bench stand for every packer.",
            ],
            inputs={
                "Shop.service.packing": "40 packing times measured at the bench, in seconds"
            },
            limits=["One busy hour only; the rest of the day is not modelled."],
            output="results/four-packers",
        )


        def experiment(pairing="common", output=None):
            """Runs the experiment; independent pairing gives each design seeds of its own."""
            settings = EXPERIMENT.model_copy(update={"pairing": pairing})
            if pairing == "independent":
                settings.compare = []  # a comparison needs the same seeds
            return run_experiment(settings, output=output)


        if __name__ == "__main__":
            result = experiment()
            for row in result.comparisons:
                print(f"{row['measure']}: {row['difference']:.2f} ± {row['half_width']:.2f}")
            for row in result.checks:
                print(f"check {row['design']}: {row['value']:.3f} passed={row['passed']}")
        ```

        ```python title="docs/snippets/tutorials/trusting_results.py"
        """The Trusting Results tutorial: the busy hour, measured after a warm-up, builder.

        Three packers pack orders that arrive at 1.8 a second on average, with the packing
        times measured at the bench. Every record is printed to the terminal. At the end the
        script prints the mean wait without and with the warm-up, the mean wait of 5 runs
        after each of three candidate warm-ups, then the mean and half-width of two outputs
        over 5, 10, 20 and 40 replications. To see only those lines, run:
        python trusting_results.py 2>/dev/null
        With the argument start, it runs the first 15 minutes without a warm-up, to plot:
        python trusting_results.py start 2>&1
        """

        import logging
        import sys

        from desflow import ConsoleEgress, SimulationContext, replicate
        from desflow.analysis import interval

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


        def shop(warmup="2 min") -> SimulationContext:
            """The busy hour; records and statistics start after `warmup`."""
            app = (
                # Records and statistics start after the first 2 minutes; None keeps everything
                SimulationContext(sim_id="Shop", factor=0, random_seed=42, warmup=warmup)
                .add_resource("packers", current_cap=3, max_cap=10)
                .add_arrival("orders", dist="exponential", rate=1.8)
                .add_service("packing", dist="empirical", values=MEASURED)
                # Every 10 seconds, wait_mean is the mean wait so far: plot it against sim_ts
                .with_stats("typical", interval=10)
                .add_egress(ConsoleEgress())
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


        def busy_hour(warmup) -> dict:
            """Runs the busy hour and returns the statistics it measured."""
            app = shop(warmup)
            app.run(until="1 h")
            return app.env.stats.readings()


        def mean_wait(warmup) -> float:
            """Runs the busy hour and returns the mean wait it measured."""
            return busy_hour(warmup)["Shop.stats.tasks.pack_order.wait_mean"]


        MEASURES = ["tasks.pack_order.wait_mean", "resources.packers.utilization_avg"]


        def replications(n=40):
            """Runs the busy hour n times, each after the warm-up, with seeds spawned from 42."""
            return replicate(shop, n, seed=42, until="1 h", measures=MEASURES)


        def warmups(n=5) -> dict:
            """The mean wait of n runs after each candidate warm-up, with seeds spawned from 42."""
            wait = ["tasks.pack_order.wait_mean"]
            return {
                warmup: replicate(shop, n, seed=42, until="1 h", warmup=warmup, measures=wait)
                for warmup in ("1 min", "2 min", "4 min")
            }


        def precision(result) -> dict:
            """Each output's mean and half-width over the first 5, 10, 20 and 40 replications."""
            return {
                (measure, n): interval(result.values[measure][:n])
                for measure in MEASURES
                for n in (5, 10, 20, 40)
            }


        WAIT = "Shop.stats.tasks.pack_order.wait_mean"
        PACKED = "Shop.stats.tasks.pack_order.finished"
        QUEUE = "Shop.stats.resources.packers.queue_length_avg"


        def report() -> None:
            """Prints the mean waits, the Little's law figures and the precision."""
            print(f"without a warm-up: mean wait {mean_wait(None):.3f} s")
            warmed = busy_hour("2 min")
            print(f"with a 2 min warm-up: mean wait {warmed[WAIT]:.3f} s")
            print(
                f"after the warm-up: {warmed[PACKED]} orders packed, "
                f"queue_length_avg {warmed[QUEUE]:.2f}"
            )
            for warmup, result in warmups().items():
                row = result.summary[0]
                print(
                    f"warm-up {warmup}: mean wait {row['mean']:.3f} ± {row['half_width']:.2f} s"
                )
            for (measure, n), result in precision(replications()).items():
                share = result.half_width / result.mean
                print(
                    f"{measure}, {n} runs: {result.mean:.2f} ± {result.half_width:.2f} ({share:.1%})"
                )


        if __name__ == "__main__":
            if sys.argv[1:] == ["start"]:
                # The statistics every 10 seconds of the first 15 minutes, without a warm-up
                shop(None).run(until="15 min")
            else:
                report()
        ```

    === "Low-level"

        ```python title="docs/snippets/tutorials/comparing_designs_low_level.py"
        """The Comparing Designs tutorial: a fourth packer, low-level.

        Runs the busy hour of Trusting Results 20 times with three packers and 20 times with
        four, with the same seeds, and compares the two designs seed by seed. The experiment
        writes its artifacts and report to results/four-packers, and the script prints the
        comparison and the check.
        """

        import logging

        from desflow import Check, Compare, ExperimentSpec, LowLevelModel, run_experiment
        from trusting_results_low_level import WARMUP, model

        # The imported model logs at INFO; an experiment logs only its warnings
        logging.getLogger("desflow").setLevel(logging.WARNING)

        EXPERIMENT = ExperimentSpec(
            experiment="four-packers",
            question="Does a fourth packer cut the mean wait of the busy hour, and by how much?",
            # The function that builds the busy hour, and its 2-minute warm-up
            model=LowLevelModel(model, sim_id="Shop"),
            warmup=WARMUP,
            until=3600,
            replications=20,
            seed=42,
            # Every design runs with the same 20 seeds, so they are compared seed by seed
            pairing="common",
            measures=["tasks.pack_order.wait_mean", "resources.packers.utilization_avg"],
            variants={"three": {}, "four": {"Shop.resources.packers.current_cap": 4}},
            compare=[Compare(baseline="three", variant="four")],
            # The upper end of the interval must be under half a second
            checks=[Check(measure="tasks.pack_order.wait_mean", variant="four", max=0.5)],
            assumptions=[
                "Orders arrive at random, at a steady 1.8 a second, through the busy hour.",
                "The 40 packing times measured at the bench stand for every packer.",
            ],
            inputs={
                "Shop.service.packing": "40 packing times measured at the bench, in seconds"
            },
            limits=["One busy hour only; the rest of the day is not modelled."],
            output="results/four-packers",
        )


        def experiment(pairing="common", output=None):
            """Runs the experiment; independent pairing gives each design seeds of its own."""
            settings = EXPERIMENT.model_copy(update={"pairing": pairing})
            if pairing == "independent":
                settings.compare = []  # a comparison needs the same seeds
            return run_experiment(settings, output=output)


        if __name__ == "__main__":
            result = experiment()
            for row in result.comparisons:
                print(f"{row['measure']}: {row['difference']:.2f} ± {row['half_width']:.2f}")
            for row in result.checks:
                print(f"check {row['design']}: {row['value']:.3f} passed={row['passed']}")
        ```

        ```python title="docs/snippets/tutorials/trusting_results_low_level.py"
        """The Trusting Results tutorial: the busy hour, measured after a warm-up, low-level.

        Three packers pack orders that arrive at 1.8 a second on average, with the packing
        times measured at the bench. Every record is printed to the terminal. At the end the
        script prints the mean wait without and with the warm-up, the mean wait of 5 runs
        after each of three candidate warm-ups, then the mean and half-width of two outputs
        over 5, 10, 20 and 40 replications. To see only those lines, run:
        python trusting_results_low_level.py 2>/dev/null
        With the argument start, it runs the first 15 minutes without a warm-up, to plot:
        python trusting_results_low_level.py start 2>&1
        """

        import logging
        import sys

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            LowLevelModel,
            Sampler,
            SimParameter,
            replicate,
        )
        from desflow.analysis import interval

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
            env.stats.flow_started("orders")  # the order enters the shop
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
                env.process(pack_order(env, sampler, packers, f"orders-{task_id + 1}", task_id))
                task_id += 1


        # Records and statistics start after the first 2 minutes; None keeps everything
        WARMUP = 120.0  # seconds, passed to setup_egress in run below


        def run(warmup=WARMUP, until=3600, factor=0.0):
            env = DynamicRealtimeEnvironment(factor=factor)
            env.registry.register_sim_parameter(PARAMS)
            # Every 10 seconds, wait_mean is the mean wait so far: plot it against sim_ts
            env.setup_stats("Shop", "typical", interval=10)
            # The warm-up is set with the sinks: no sink receives a record stamped before it
            # ends, and the statistics start again from zero when it ends
            env.setup_egress([ConsoleEgress()], warmup=warmup)
            packers = DynamicResource(env, "Shop", "packers")
            env.process(order_generator(env, Sampler(seed=42), packers))
            try:
                env.run(until=until)
            finally:
                env.teardown()
            return env


        def mean_wait(warmup) -> float:
            """Runs the busy hour and returns the mean wait it measured."""
            return run(warmup).stats.readings()["Shop.stats.tasks.pack_order.wait_mean"]


        MEASURES = ["tasks.pack_order.wait_mean", "resources.packers.utilization_avg"]


        def model(env, sampler):
            """The busy hour in a given environment: replicate sets the statistics."""
            env.registry.register_sim_parameter(PARAMS)
            packers = DynamicResource(env, "Shop", "packers")
            env.process(order_generator(env, sampler, packers))


        def replications(n=40):
            """Runs the busy hour n times, each after the warm-up, with seeds spawned from 42."""
            shop = LowLevelModel(model, sim_id="Shop")
            return replicate(shop, n, seed=42, until=3600, warmup=WARMUP, measures=MEASURES)


        def warmups(n=5) -> dict:
            """The mean wait of n runs after each candidate warm-up, with seeds spawned from 42."""
            shop = LowLevelModel(model, sim_id="Shop")
            wait = ["tasks.pack_order.wait_mean"]
            return {
                warmup: replicate(shop, n, seed=42, until=3600, warmup=warmup, measures=wait)
                for warmup in (60, WARMUP, 240)
            }


        def precision(result) -> dict:
            """Each output's mean and half-width over the first 5, 10, 20 and 40 replications."""
            return {
                (measure, n): interval(result.values[measure][:n])
                for measure in MEASURES
                for n in (5, 10, 20, 40)
            }


        WAIT = "Shop.stats.tasks.pack_order.wait_mean"
        PACKED = "Shop.stats.tasks.pack_order.finished"
        QUEUE = "Shop.stats.resources.packers.queue_length_avg"


        def report() -> None:
            """Prints the mean waits, the Little's law figures and the precision."""
            print(f"without a warm-up: mean wait {mean_wait(None):.3f} s")
            warmed = run(WARMUP).stats.readings()
            print(f"with a 2 min warm-up: mean wait {warmed[WAIT]:.3f} s")
            print(
                f"after the warm-up: {warmed[PACKED]} orders packed, "
                f"queue_length_avg {warmed[QUEUE]:.2f}"
            )
            for warmup, result in warmups().items():
                row = result.summary[0]
                print(
                    f"warm-up {warmup:g} s: mean wait {row['mean']:.3f} ± {row['half_width']:.2f} s"
                )
            for (measure, n), result in precision(replications()).items():
                share = result.half_width / result.mean
                print(
                    f"{measure}, {n} runs: {result.mean:.2f} ± {result.half_width:.2f} ({share:.1%})"
                )


        if __name__ == "__main__":
            if sys.argv[1:] == ["start"]:
                # The statistics every 10 seconds of the first 15 minutes, without a warm-up
                run(None, until=900)
            else:
                report()
        ```
