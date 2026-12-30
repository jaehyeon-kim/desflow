# Trusting Results

[Measuring a Run](../first-model/measuring-a-run.md) ran the busy hour once and found a mean wait of 2.01 seconds. With another seed the answer is another number. This page shows how many runs you need before you can act on the answer.

It leaves out the first minutes, when the shop is still empty. Then it runs the same hour many times, and reads the average and how far off it can be. The shop has 3 packers and the packing times measured at the bench.

---

## Remove the Warm-up

Every run starts with an empty shop. The first customers find free packers and hardly wait, which never happens in the middle of a real busy hour. Those first minutes make the average look too good.

Save the files from [Full Files](#full-files) in one folder. This runs the model with ten seeds and says when the start no longer matters:

=== "YAML"

    ```bash
    desflow warmup trusting_results.yaml --until "1 h" --measure tasks.pack_order.wait_mean --measure resources.packers.utilization_avg
    ```

=== "Builder"

    ```python title="docs/snippets/full/trusting-results/find_the_warmup.py:question"
    from trusting_results import shop

    from desflow.analysis import find_warmup

    MEASURES = ["tasks.pack_order.wait_mean", "resources.packers.utilization_avg"]
    found = find_warmup(shop, MEASURES, seed=42, until="1 h")
    print(found.text())
    ```

=== "Low-level"

    ```python title="docs/snippets/full/trusting-results/find_the_warmup_low_level.py:question"
    from trusting_results_low_level import model

    from desflow import LowLevelModel
    from desflow.analysis import find_warmup

    shop = LowLevelModel(model, sim_id="Shop")
    MEASURES = ["tasks.pack_order.wait_mean", "resources.packers.utilization_avg"]
    found = find_warmup(shop, MEASURES, seed=42, until=3600)
    print(found.text())
    ```

<!-- records: trusting-warmup -->
```text
10 replications of 3600 s, in windows of 36 s
measure                                 level  settled from
tasks.pack_order.wait_mean              1.981         108 s
resources.packers.utilization_avg       89.97         108 s
Suggested warm-up: 108 s
```

[Number of Runs and Warm-up](../../run-a-study/repeat-the-run/number-of-runs-and-warm-up.md#find-the-warm-up) says how it finds that moment. Here both numbers have settled after 108 seconds, so leave out the first 2 minutes:

=== "YAML"

    ```yaml title="docs/snippets/yaml/trusting_results.yaml:warmup"
    # Records and statistics start after the first 2 minutes; 0 keeps everything
    warmup: ${WARMUP:-2 min}
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/trusting_results.py:warmup"
    # Records and statistics start after the first 2 minutes; None keeps everything
    SimulationContext(sim_id="Shop", factor=0, random_seed=42, warmup=warmup)
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/trusting_results_low_level.py:warmup"
    # Records and statistics start after the first 2 minutes; None keeps everything
    WARMUP = 120.0  # seconds, passed to setup_egress in run below
    ```

    In the low-level API the warm-up is an argument of `env.setup_egress`, because the sinks are what leave the records out.

Records from before the warm-up ends are dropped, and the statistics start again from zero, so they describe only the rest of the run. An order already waiting at that moment still counts, with its whole wait.

The picture shows the mean wait of each 36 seconds, averaged over the ten runs. It climbs from the empty shop, reaches its usual level after about two minutes, and then moves up and down around it. One run alone moves so much that you could not see this. `desflow warmup` draws such a picture of your model with `--plot warmup.png`, which needs the `fit` extra:

![The mean wait over the busy hour as an average of ten runs. The smoothed curve starts at 0.8 seconds, climbs to about 1.7 seconds at 108 seconds, where a dashed line marks that it has settled, and then moves between about 1.6 and 2.6 seconds around the settled level of 1.98 seconds](../../assets/charts/trusting-warmup.png)

In a whole hour two minutes change little: 2.01 seconds without the warm-up and 2.05 with it, for the seed 42. In a run of ten minutes they would change a lot.

Do not leave out the start when the start is real. A shop that opens empty at nine and closes at five has a quiet first hour, and that hour belongs in the answer. For such a day, also [let the last customers finish](../first-model/end-conditions.md) with `drain`, or the waits of those who are still in the queue are missing. [Output Analysis](../concepts/output-analysis.md#terminating-or-steady-state) helps you tell the two cases apart.

---

## Run Replications

Each run with a new seed is another busy hour: the same shop, other customers. Repeating a run like this is called a **[replication](../concepts/output-analysis.md#replications)**. This runs ten of them:

=== "YAML"

    ```bash
    desflow run trusting_results.yaml --replications 10 --measure tasks.pack_order.wait_mean
    ```

=== "Builder"

    ```python title="docs/snippets/full/trusting-results/ten_runs.py:question"
    from trusting_results import shop

    from desflow import replicate

    WAIT = ["tasks.pack_order.wait_mean"]
    result = replicate(shop, 10, seed=42, until="1 h", measures=WAIT)
    print(result.summary_text())
    ```

=== "Low-level"

    ```python title="docs/snippets/full/trusting-results/ten_runs_low_level.py:question"
    from trusting_results_low_level import WARMUP, model

    from desflow import LowLevelModel, replicate

    shop = LowLevelModel(model, sim_id="Shop")
    WAIT = ["tasks.pack_order.wait_mean"]
    result = replicate(shop, 10, seed=42, until=3600, warmup=WARMUP, measures=WAIT)
    print(result.summary_text())
    ```

The answer is the small table at the end: a mean wait of 2.147 seconds, and the number after it says how far off that can be, here 0.3011. Now do the same with 5, 10, 20 and 40 runs:

=== "YAML"

    The loop repeats the command, `2>/dev/null` hides the lines that go by, and `grep` keeps only the answers:

    ```bash
    # 5, 10, 20 and 40 runs: the mean wait and the packers' utilisation, each with its interval
    for n in 5 10 20 40; do
      desflow run trusting_results.yaml --replications $n --measure tasks.pack_order.wait_mean --measure resources.packers.utilization_avg 2>/dev/null | grep -E '^(tasks|resources)'
    done
    ```

    ```text
    tasks.pack_order.wait_mean            5         2.006              0.4289
    resources.packers.utilization_avg     5          89.6               1.779
    tasks.pack_order.wait_mean           10         2.147              0.3011
    resources.packers.utilization_avg    10            90              1.084
    tasks.pack_order.wait_mean           20         2.151              0.1518
    resources.packers.utilization_avg    20         89.99              0.6034
    tasks.pack_order.wait_mean           40           2.1              0.1004
    resources.packers.utilization_avg    40         89.82              0.3858
    ```

    The columns are the measure, the number of runs, the mean, and how far off the mean can be.

=== "Builder"

    ```python title="docs/snippets/tutorials/trusting_results.py:replicate"
    MEASURES = ["tasks.pack_order.wait_mean", "resources.packers.utilization_avg"]


    def replications(n=40):
        """Runs the busy hour n times, each after the warm-up, with seeds spawned from 42."""
        return replicate(shop, n, seed=42, until="1 h", measures=MEASURES)
    ```

    ```bash
    python trusting_results.py 2>/dev/null | grep ' runs: '
    ```

    ```text
    tasks.pack_order.wait_mean, 5 runs: 2.01 ± 0.43 (21.4%)
    tasks.pack_order.wait_mean, 10 runs: 2.15 ± 0.30 (14.0%)
    tasks.pack_order.wait_mean, 20 runs: 2.15 ± 0.15 (7.1%)
    tasks.pack_order.wait_mean, 40 runs: 2.10 ± 0.10 (4.8%)
    resources.packers.utilization_avg, 5 runs: 89.60 ± 1.78 (2.0%)
    resources.packers.utilization_avg, 10 runs: 90.00 ± 1.08 (1.2%)
    resources.packers.utilization_avg, 20 runs: 89.99 ± 0.60 (0.7%)
    resources.packers.utilization_avg, 40 runs: 89.82 ± 0.39 (0.4%)
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/trusting_results_low_level.py:replicate"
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
    ```

    ```bash
    python trusting_results_low_level.py 2>/dev/null | grep ' runs: '
    ```

    It prints the same eight lines as the Builder script.

    `LowLevelModel` names the function that builds the model in an environment it is given, and the warm-up is an argument of `replicate`, because a replication has no sinks.

A command or a study leaves out the start of a statistic's name: `Shop.stats.tasks.pack_order.wait_mean` in the records is `tasks.pack_order.wait_mean` here. A setting that you change keeps its whole name, such as `Shop.resources.packers.current_cap`.

| Runs | Mean wait | How far off it can be |
|---|---|---|
| 5 | 2.01 seconds | ± 0.43 (21%) |
| 10 | 2.15 seconds | ± 0.30 (14%) |
| 20 | 2.15 seconds | ± 0.15 (7%) |
| 40 | 2.10 seconds | ± 0.10 (5%) |

The single runs behind this table give anything from 1.52 to 3.05 seconds. If you had run only one, you could have reported either.

The number after ± is the **half-width**. With 40 runs the answer is 2.10 ± 0.10, so the true mean wait is most likely between 2.00 and 2.20 seconds. "Most likely" means 95%: if you did the whole study again and again, about 19 of 20 such ranges would hold the true value. [Output Analysis](../concepts/output-analysis.md#interval-and-half-width) explains how it is worked out.

**The ± is about the average of many days, not about one day.** The average is between 2.00 and 2.20, but a single busy hour went up to 3.05. So promise the average for the average only. If you must promise something for each day, look at the single runs.

---

## Choose the Precision

There is no fixed number of runs that is always enough. Ask instead how exact the answer has to be. If 10% is close enough for your decision, let desflow add runs until it gets there:

=== "YAML"

    ```bash
    desflow run trusting_results.yaml --replications 10 --measure tasks.pack_order.wait_mean --precision 0.1
    ```

=== "Builder"

    ```python title="docs/snippets/full/trusting-results/precision.py:question"
    from trusting_results import shop

    from desflow import replicate

    WAIT = ["tasks.pack_order.wait_mean"]
    result = replicate(shop, 10, seed=42, until="1 h", measures=WAIT, precision=0.1)
    print(result.summary_text())
    ```

=== "Low-level"

    ```python title="docs/snippets/full/trusting-results/precision_low_level.py:question"
    from trusting_results_low_level import WARMUP, model

    from desflow import LowLevelModel, replicate

    shop = LowLevelModel(model, sim_id="Shop")
    WAIT = ["tasks.pack_order.wait_mean"]
    result = replicate(
        shop, 10, seed=42, until=3600, warmup=WARMUP, measures=WAIT, precision=0.1
    )
    print(result.summary_text())
    ```

It stops after 20 runs, with 2.15 ± 0.15 seconds.

Two things help you plan:

- **Twice as exact needs about four times as many runs.** 10 runs gave ± 0.30, so expect about ± 0.15 from 40.
- **Each number needs its own amount.** How busy the packers are is known to within 2% after 5 runs. The wait needs 20 runs for 10%, because it varies much more.

---

## Key Takeaways

- Use `desflow warmup` to find how much of the start to leave out, unless the empty start is part of what you study.
- Never report one run. Run the model many times and give the mean with its ±.
- Decide first how exact the answer must be, then let `--precision` find the number of runs.

[Number of Runs and Warm-up](../../run-a-study/repeat-the-run/number-of-runs-and-warm-up.md) has every option, such as another confidence level and runs in parallel.

---

## Full Files

??? example "Full files"

    === "YAML"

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

??? example "Run Replications"

    === "YAML"

        The command on the page needs only the model above.

    === "Builder"

        ```python title="docs/snippets/full/trusting-results/ten_runs.py"
        """Run the busy hour ten times, each with another seed.

        Run it with: python ten_runs.py
        """

        from trusting_results import shop

        from desflow import replicate

        WAIT = ["tasks.pack_order.wait_mean"]
        result = replicate(shop, 10, seed=42, until="1 h", measures=WAIT)
        print(result.summary_text())
        ```

    === "Low-level"

        ```python title="docs/snippets/full/trusting-results/ten_runs_low_level.py"
        """Run the busy hour ten times, each with another seed.

        Run it with: python ten_runs_low_level.py
        """

        from trusting_results_low_level import WARMUP, model

        from desflow import LowLevelModel, replicate

        shop = LowLevelModel(model, sim_id="Shop")
        WAIT = ["tasks.pack_order.wait_mean"]
        result = replicate(shop, 10, seed=42, until=3600, warmup=WARMUP, measures=WAIT)
        print(result.summary_text())
        ```

??? example "Choose the Precision"

    === "YAML"

        The command on the page needs only the model above.

    === "Builder"

        ```python title="docs/snippets/full/trusting-results/precision.py"
        """Add runs until the mean wait is known to within 10%.

        Run it with: python precision.py
        """

        from trusting_results import shop

        from desflow import replicate

        WAIT = ["tasks.pack_order.wait_mean"]
        result = replicate(shop, 10, seed=42, until="1 h", measures=WAIT, precision=0.1)
        print(result.summary_text())
        ```

    === "Low-level"

        ```python title="docs/snippets/full/trusting-results/precision_low_level.py"
        """Add runs until the mean wait is known to within 10%.

        Run it with: python precision_low_level.py
        """

        from trusting_results_low_level import WARMUP, model

        from desflow import LowLevelModel, replicate

        shop = LowLevelModel(model, sim_id="Shop")
        WAIT = ["tasks.pack_order.wait_mean"]
        result = replicate(
            shop, 10, seed=42, until=3600, warmup=WARMUP, measures=WAIT, precision=0.1
        )
        print(result.summary_text())
        ```

??? example "Remove the Warm-up"

    === "YAML"

        The command on the page needs only the model above.

    === "Builder"

        ```python title="docs/snippets/full/trusting-results/find_the_warmup.py"
        """Find the time from which the start of the run no longer matters.

        Run it with: python find_the_warmup.py
        """

        from trusting_results import shop

        from desflow.analysis import find_warmup

        MEASURES = ["tasks.pack_order.wait_mean", "resources.packers.utilization_avg"]
        found = find_warmup(shop, MEASURES, seed=42, until="1 h")
        print(found.text())
        ```

    === "Low-level"

        ```python title="docs/snippets/full/trusting-results/find_the_warmup_low_level.py"
        """Find the time from which the start of the run no longer matters.

        Run it with: python find_the_warmup_low_level.py
        """

        from trusting_results_low_level import model

        from desflow import LowLevelModel
        from desflow.analysis import find_warmup

        shop = LowLevelModel(model, sim_id="Shop")
        MEASURES = ["tasks.pack_order.wait_mean", "resources.packers.utilization_avg"]
        found = find_warmup(shop, MEASURES, seed=42, until=3600)
        print(found.text())
        ```
