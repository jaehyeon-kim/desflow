# Parameter Sweeps

[Comparing Designs](comparing-designs.md) showed that a fourth packer takes almost two seconds off the wait at 1.8 orders a second. But 1.8 is an estimate, and no day is exactly average. This page tests whether a fourth packer still helps if there are fewer orders than you think, or more.

---

## Try Several Rates

A `sweep` runs every design at every value you list. Two designs at four rates make eight, and each runs 20 times with the same seeds:

=== "YAML"

    ```yaml title="docs/snippets/yaml/parameter_sweeps_experiment.yaml:sweep"
    variants:
      three: {}
      four: {Shop.resources.packers.current_cap: 4}

    # Each variant at each rate: 8 designs, all run with the same 20 seeds
    sweep: {Shop.arrival.orders.rate: [1.6, 1.7, 1.8, 1.9]}
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/parameter_sweeps.py:sweep"
    variants={"three": {}, "four": {"Shop.resources.packers.current_cap": 4}},
    # Each variant at each rate: 8 designs, all run with the same 20 seeds
    sweep={"Shop.arrival.orders.rate": [1.6, 1.7, 1.8, 1.9]},
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/parameter_sweeps_low_level.py:sweep"
    variants={"three": {}, "four": {"Shop.resources.packers.current_cap": 4}},
    # Each variant at each rate: 8 designs, all run with the same 20 seeds
    sweep={"Shop.arrival.orders.rate": [1.6, 1.7, 1.8, 1.9]},
    ```

Save the files from [Full Files](#full-files) in one folder. Run `desflow experiment parameter_sweeps_experiment.yaml`, or one of the scripts with `python`. The mean waits are in `summary.csv`:

| Orders a second | Three packers | Four packers |
|---|---|---|
| 1.6 | 0.90 ± 0.05 seconds | 0.16 ± 0.01 seconds |
| 1.7 | 1.32 ± 0.07 seconds | 0.21 ± 0.01 seconds |
| 1.8, the estimate | 2.15 ± 0.15 seconds | 0.27 ± 0.01 seconds |
| 1.9 | 4.52 ± 0.64 seconds | 0.34 ± 0.02 seconds |

---

## Read the Result

![The busy hour's mean wait over 20 replications at 1.6, 1.7, 1.8 and 1.9 orders a second. With three packers it rises from 0.90 to 1.32, 2.15 and 4.52 seconds, and its interval widens with the rate. With four packers it stays between 0.16 and 0.34 seconds](../../assets/charts/sweep-waits.png)

**The fourth packer shortens the wait at every rate**, from 0.7 seconds at 1.6 orders a second to 4 seconds at 1.9.

If the shop stays with three, it needs a good estimate of the rate. Only 6% more orders than you expected, 1.9 in place of 1.8, more than doubles the wait. Three packers can pack 2 orders a second at most, so at 1.9 they are busy 95% of the time, and a small rise is enough to make the queue very long. Four packers are far from their limit and hardly notice. [Queueing Basics](../concepts/queueing-basics.md#waits-near-full-use) explains why waits grow so fast there.

Look at the ± as well. It grows with the rate, because a very busy shop has much better and much worse hours.

---

## Choose the Parameters

Changing one input at a time shows you which one your answer depends on. This is called **sensitivity analysis**. Start with the inputs that you know least about, and cover the range that you think is possible. If the decision stays the same over the whole range, stop there. If it changes, that input is the one to measure better.

You can sweep two inputs together, and desflow runs every combination. The number of runs grows quickly: four rates and four numbers of packers are 16 designs.

**One input can change the effect of another**, and changing one at a time does not show that. In the table above, 1.9 orders a second in place of 1.8 add 2.37 seconds with three packers and 0.07 with four. With exactly two values for each input, the report says how much each one changes the answer and how much one depends on the other.

**If you know an input only roughly, give its range.** Each run then draws its own value. With 1.7 to 1.9 orders a second and three packers, the mean wait is between 1.3 and 3.8 seconds in 90% of the runs. [Uncertain Inputs and Effects](../../run-a-study/compare-designs/run-experiments.md#uncertain-inputs-and-effects) shows both.

---

## Key Takeaways

- A sweep shows whether your decision survives a wrong estimate.
- Close to full use, a small change in demand makes a large change in the wait.
- Spend your time on measuring the input that changes the decision.

[Run Experiments](../../run-a-study/compare-designs/run-experiments.md) describes every setting of an experiment. desflow can also [search for the best value](../../run-a-study/compare-designs/search-and-calibrate.md#search-for-the-best-setting), in place of trying each one.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/yaml/parameter_sweeps_experiment.yaml"
        # The Parameter Sweeps tutorial: how much does the mean wait depend on the demand?
        # Run it with: desflow experiment parameter_sweeps_experiment.yaml
        experiment: demand

        question: How sensitive is the busy hour's mean wait to the arrival rate?

        # The busy hour of Trusting Results, with its 2-minute warm-up
        model: trusting_results.yaml

        until: 1 h

        replications: 20

        seed: 42

        measures: [tasks.pack_order.wait_mean]

        variants:
          three: {}
          four: {Shop.resources.packers.current_cap: 4}

        # Each variant at each rate: 8 designs, all run with the same 20 seeds
        sweep: {Shop.arrival.orders.rate: [1.6, 1.7, 1.8, 1.9]}

        output: results/demand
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

        ```python title="docs/snippets/tutorials/parameter_sweeps.py"
        """The Parameter Sweeps tutorial: the wait at four arrival rates, builder.

        Runs the busy hour of Trusting Results with three packers and with four, each at four
        arrival rates, 20 times with the same seeds. The experiment writes its artifacts and
        report to results/demand, and the script prints each design's mean wait.
        """

        import logging

        from desflow import ExperimentSpec, run_experiment
        from trusting_results import shop

        # The imported model logs at INFO; an experiment logs only its warnings
        logging.getLogger("desflow").setLevel(logging.WARNING)

        EXPERIMENT = ExperimentSpec(
            experiment="demand",
            question="How sensitive is the busy hour's mean wait to the arrival rate?",
            model=shop,
            until="1 h",
            replications=20,
            seed=42,
            measures=["tasks.pack_order.wait_mean"],
            variants={"three": {}, "four": {"Shop.resources.packers.current_cap": 4}},
            # Each variant at each rate: 8 designs, all run with the same 20 seeds
            sweep={"Shop.arrival.orders.rate": [1.6, 1.7, 1.8, 1.9]},
            output="results/demand",
        )


        def experiment(output=None):
            """Runs every design of the sweep."""
            return run_experiment(EXPERIMENT, output=output)


        if __name__ == "__main__":
            for row in experiment().summary:
                if row["statistic"] == "tasks.pack_order.wait_mean":
                    print(f"{row['design']}: {row['mean']:.2f} ± {row['half_width']:.2f} s")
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
                .add_arrival("orders", dist="exponential", rate=1.8, spawn="pack_order")
                .add_service("packing", dist="empirical", values=MEASURED)
                # Every 10 seconds, wait_mean is the mean wait so far: plot it against sim_ts
                .with_stats("typical", interval=10)
                .add_egress(ConsoleEgress())
            )

            @app.task(service_id="packing", resource_id="packers")
            def pack_order(task_id: int):
                return {"event_type": "order_packed"}

            return app


        app = shop()  # desflow check and desflow explain read this one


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

        ```python title="docs/snippets/tutorials/parameter_sweeps_low_level.py"
        """The Parameter Sweeps tutorial: the wait at four arrival rates, low-level.

        Runs the busy hour of Trusting Results with three packers and with four, each at four
        arrival rates, 20 times with the same seeds. The experiment writes its artifacts and
        report to results/demand, and the script prints each design's mean wait.
        """

        import logging

        from desflow import ExperimentSpec, LowLevelModel, run_experiment
        from trusting_results_low_level import WARMUP, model

        # The imported model logs at INFO; an experiment logs only its warnings
        logging.getLogger("desflow").setLevel(logging.WARNING)

        EXPERIMENT = ExperimentSpec(
            experiment="demand",
            question="How sensitive is the busy hour's mean wait to the arrival rate?",
            model=LowLevelModel(model, sim_id="Shop"),
            warmup=WARMUP,
            until=3600,
            replications=20,
            seed=42,
            measures=["tasks.pack_order.wait_mean"],
            variants={"three": {}, "four": {"Shop.resources.packers.current_cap": 4}},
            # Each variant at each rate: 8 designs, all run with the same 20 seeds
            sweep={"Shop.arrival.orders.rate": [1.6, 1.7, 1.8, 1.9]},
            output="results/demand",
        )


        def experiment(output=None):
            """Runs every design of the sweep."""
            return run_experiment(EXPERIMENT, output=output)


        if __name__ == "__main__":
            for row in experiment().summary:
                if row["statistic"] == "tasks.pack_order.wait_mean":
                    print(f"{row['design']}: {row['mean']:.2f} ± {row['half_width']:.2f} s")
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
