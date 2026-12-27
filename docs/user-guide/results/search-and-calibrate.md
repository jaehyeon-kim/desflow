# Search and Calibrate

An [experiment](experiments.md) compares the designs that you name. Here desflow chooses them. A **search** finds the setting that is best for a goal, such as the fewest packers. A **calibration** finds the value of an input with which the model agrees with measured data.

---

## Search for the Best Setting

A search has a goal, limits to keep, and controls to change:

=== "YAML"

    ```yaml title="docs/snippets/yaml/search_experiment.yaml:search"
    search:
      # A measure, or measures and controls with a weight each
      minimize: {Shop.resources.packers.current_cap: 1}
      # Limits every setting has to keep, in the form of checks
      keep:
        - {measure: tasks.pack_order.wait_mean, max: 2}
      controls:
        Shop.resources.packers.current_cap: {low: 2, high: 8, step: 1}
      trials: 20
    ```

=== "Builder"

    ```python title="docs/snippets/full/search-and-calibrate/search_and_calibrate.py:search"
    PACKERS = "Shop.resources.packers.current_cap"
    CHEAPEST = ExperimentSpec(
        experiment="cheapest-shop",
        model=shop,  # a function that returns a new shop
        until="1 h",
        replications=5,
        seed=42,
        measures=MEASURES,
        search=Search(
            # A measure, or measures and controls with a weight each
            minimize={PACKERS: 1},
            # Limits every setting has to keep, in the form of checks
            keep=[Check(measure="tasks.pack_order.wait_mean", max=2)],
            controls={PACKERS: Control(low=2, high=8, step=1)},
            trials=20,
        ),
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/full/search-and-calibrate/search_and_calibrate_low_level.py:search"
    PACKERS = "Shop.resources.packers.current_cap"
    CHEAPEST = ExperimentSpec(
        experiment="cheapest-shop",
        model=LowLevelModel(model, sim_id="Shop"),
        until=3600,
        warmup=120,
        replications=5,
        seed=42,
        measures=MEASURES,
        search=Search(
            # A measure, or measures and controls with a weight each
            minimize={PACKERS: 1},
            # Limits every setting has to keep, in the form of checks
            keep=[Check(measure="tasks.pack_order.wait_mean", max=2)],
            controls={PACKERS: Control(low=2, high=8, step=1)},
            trials=20,
        ),
    )
    ```

This search finds the fewest packers, between 2 and 8, so that the mean wait is at most 2 seconds. The answer is 4. The report adds that 2 and 3 would be cheaper but break the limit.

| Setting | What you write |
|---|---|
| `minimize` or `maximize` | a measure, or several with a weight each, such as the cost of a packer and the cost of a second of waiting |
| `keep` | limits, written like [checks](experiment-results.md#check-results): a number, in seconds for a wait, or a time with its unit, such as `3 min`. The whole interval has to keep the limit, not only the mean |
| `controls` | the paths to change, from `low` to `high`. Whole numbers need a `step` |
| `trials` | how many settings to try. The default is 60. If there are fewer, all are tried |

---

## Fit a Model to Observed Values

Calibration finds an input that was not measured from a result that was. Here the wait is known and the arrival rate is not, so the experiment looks for the rate that gives this wait. When you have measured every input, change the one that you trust least:

```csv title="docs/snippets/yaml/checking_a_model_observed.csv"
measure,value,unit,population,horizon
tasks.pack_order.wait_mean,2.6,s,started instances,58 min
resources.packers.utilization_avg,91.0,percent,time average,58 min
```

The experiment names it under `observed`:

=== "YAML"

    ```yaml title="docs/snippets/yaml/calibration_experiment.yaml"
    # A calibration: the arrival rate with which the model gives the values observed in the
    # real shop. Run it with: desflow experiment calibration_experiment.yaml
    experiment: fitted-rate

    model: trusting_results.yaml

    until: 1 h

    replications: 5

    seed: 42

    measures: [tasks.pack_order.wait_mean, resources.packers.utilization_avg]

    observed: {file: checking_a_model_observed.csv}

    search:
      # Measures of the observed file, with how much each counts
      match: {tasks.pack_order.wait_mean: 1, resources.packers.utilization_avg: 1}
      controls:
        Shop.arrival.orders.rate: {low: 1.5, high: 2.1}
      trials: 20

    output: results/fitted-rate
    ```

=== "Builder"

    ```python title="docs/snippets/full/search-and-calibrate/search_and_calibrate.py:match"
    OBSERVED = Path(__file__).parent / "checking_a_model_observed.csv"
    FITTED = ExperimentSpec(
        experiment="fitted-rate",
        model=shop,
        until="1 h",
        replications=5,
        seed=42,
        measures=MEASURES,
        observed=Observed(file=str(OBSERVED)),
        search=Search(
            # Measures of the observed file, with how much each counts
            match={
                "tasks.pack_order.wait_mean": 1,
                "resources.packers.utilization_avg": 1,
            },
            controls={"Shop.arrival.orders.rate": Control(low=1.5, high=2.1)},
            trials=20,
        ),
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/full/search-and-calibrate/search_and_calibrate_low_level.py:match"
    OBSERVED = Path(__file__).parent / "checking_a_model_observed.csv"
    FITTED = ExperimentSpec(
        experiment="fitted-rate",
        model=LowLevelModel(model, sim_id="Shop"),
        until=3600,
        warmup=120,
        replications=5,
        seed=42,
        measures=MEASURES,
        observed=Observed(file=str(OBSERVED)),
        search=Search(
            # Measures of the observed file, with how much each counts
            match={
                "tasks.pack_order.wait_mean": 1,
                "resources.packers.utilization_avg": 1,
            },
            controls={"Shop.arrival.orders.rate": Control(low=1.5, high=2.1)},
            trials=20,
        ),
    )
    ```

`match` lists measures from your file of [observed values](experiment-results.md#compare-with-observed-values), and how much each one counts. Run it with `desflow experiment calibration_experiment.yaml`, or in Python with `run_experiment(FITTED)`. The model and the other files are in [Full Files](#full-files). It takes about half a minute, and the answer is about 1.84 orders a second.

**Look at the differences first.** The report compares each observed value with the model at the best setting: here the wait is 5.3% too long and the packers 0.9% too busy. **Distance** is the mean of these differences, by weight, so 0 is a perfect fit. If a difference is still large, such as 20%, give the experiment more `replications`, because a few runs are too noisy to find the right value. If it stays large, the model lacks something that no control can change.

**Look at the range as well.** The report says that every rate from 1.78 to 1.93 fits as well. A wide range means that these values cannot tell you the rate, and you need to measure something else too.

**The true rate can still lie outside the range.** It holds only the luck of the simulated runs. Your own measurement was one hour, and another hour would have given another wait. So run the model at rates further away, and look at the single runs: a rate stays possible as long as your observed value lies among them. [Compare With the Real Shop](../../learn/concepts/checking-and-validating.md#compare-with-observed-data) shows how to judge that. Then check your decision at the lowest and at the highest possible rate.

**Then test it with other numbers.** The model was made to agree with these values, so the agreement proves nothing. Keep some observed values aside and compare the model with them.

### Use the Fitted Value

The answer is in `results/fitted-rate/best.yaml`, as a path and its value. Copy the value into your model. If the model reads that input from a file with `!include`, write the value into that file. Or give it to every variant of the next experiment, for example to ask what a fourth packer does:

```yaml title="docs/snippets/yaml/staffing_experiment.yaml:variants"
variants:
  # The rate from results/fitted-rate/best.yaml
  three_packers: {Shop.arrival.orders.rate: 1.8354}
  four_packers:
    Shop.arrival.orders.rate: 1.8354
    Shop.resources.packers.current_cap: 4

compare:
  - {baseline: three_packers, variant: four_packers}
```

With three packers the mean wait is 2.66 seconds, and with four it is 0.29. A variant that needs only the fitted value can read the file: `fitted: !include results/fitted-rate/best.yaml`. A new search takes no variants, so for a search the value must be in the model.

---

## Uncertainty of the Result

- **Chance affects the best trial.** So the best settings run again with new seeds and three times as many runs, and only these count.
- **Only the variation of the runs is in the interval.** It does not say how sure your inputs are, such as a mean from 40 measured times. A normal experiment with [`inputs_range`](experiments.md#uncertain-inputs-and-effects) shows that.
- **There may be a better one**, unless every setting was tried. The report says which it was. More `trials` help.
- **First wide, then close:** the search first spreads its trials over the whole range, and then looks around the best so far. All trials use the same random numbers.

A search stands alone: no `variants`, `sweep`, `compare`, `checks` or `inputs_range` beside it, and no `precision`. Put its answer, `best.yaml`, into a normal experiment for these.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/yaml/search_experiment.yaml"
        # A search: the fewest packers that keep the busy hour's mean wait under 2 seconds.
        # Run it with: desflow experiment search_experiment.yaml
        experiment: cheapest-shop

        model: trusting_results.yaml

        until: 1 h

        replications: 5

        seed: 42

        measures: [tasks.pack_order.wait_mean, resources.packers.utilization_avg]

        search:
          # A measure, or measures and controls with a weight each
          minimize: {Shop.resources.packers.current_cap: 1}
          # Limits every setting has to keep, in the form of checks
          keep:
            - {measure: tasks.pack_order.wait_mean, max: 2}
          controls:
            Shop.resources.packers.current_cap: {low: 2, high: 8, step: 1}
          trials: 20

        output: results/cheapest-shop
        ```

        ```yaml title="docs/snippets/yaml/calibration_experiment.yaml"
        # A calibration: the arrival rate with which the model gives the values observed in the
        # real shop. Run it with: desflow experiment calibration_experiment.yaml
        experiment: fitted-rate

        model: trusting_results.yaml

        until: 1 h

        replications: 5

        seed: 42

        measures: [tasks.pack_order.wait_mean, resources.packers.utilization_avg]

        observed: {file: checking_a_model_observed.csv}

        search:
          # Measures of the observed file, with how much each counts
          match: {tasks.pack_order.wait_mean: 1, resources.packers.utilization_avg: 1}
          controls:
            Shop.arrival.orders.rate: {low: 1.5, high: 2.1}
          trials: 20

        output: results/fitted-rate
        ```

        ```yaml title="docs/snippets/yaml/staffing_experiment.yaml"
        # The Search and Calibrate page: the fitted arrival rate, used to compare three and four
        # packers. Run it with: desflow experiment staffing_experiment.yaml
        experiment: staffing

        question: How long do orders wait with three and with four packers?

        model: trusting_results.yaml

        until: 1 h

        replications: 20

        seed: 42

        measures: [tasks.pack_order.wait_mean]

        variants:
          # The rate from results/fitted-rate/best.yaml
          three_packers: {Shop.arrival.orders.rate: 1.8354}
          four_packers:
            Shop.arrival.orders.rate: 1.8354
            Shop.resources.packers.current_cap: 4

        compare:
          - {baseline: three_packers, variant: four_packers}

        output: results/staffing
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

        ```csv title="docs/snippets/yaml/checking_a_model_observed.csv"
        measure,value,unit,population,horizon
        tasks.pack_order.wait_mean,2.6,s,started instances,58 min
        resources.packers.utilization_avg,91.0,percent,time average,58 min
        ```

    === "Builder"

        ```python title="docs/snippets/full/search-and-calibrate/search_and_calibrate.py"
        """A search for the fewest packers, and a calibration of the arrival rate, on the busy
        hour. It prints the two reports. Keep checking_a_model_observed.csv in the same folder.

        Run it with: python search_and_calibrate.py
        """

        from pathlib import Path

        from desflow import (
            Check,
            Control,
            ExperimentSpec,
            Observed,
            Search,
            SimulationContext,
            run_experiment,
        )

        MEASURES = ["tasks.pack_order.wait_mean", "resources.packers.utilization_avg"]
        # The 40 packing times measured at the bench, in seconds
        MEASURED = [
            1.5, 2.5, 2.4, 1.2, 1.3, 1.2, 1.8, 1.4, 2.0, 0.7,
            2.7, 1.4, 1.9, 1.4, 1.3, 1.8, 2.0, 1.4, 1.4, 1.9,
            1.1, 0.8, 1.7, 1.1, 0.7, 1.1, 1.2, 0.9, 0.8, 1.5,
            2.1, 1.3, 1.1, 1.7, 1.9, 1.3, 1.8, 2.2, 1.4, 1.1,
        ]  # fmt: skip


        def shop() -> SimulationContext:
            """The busy hour, a new one each time: three packers, 1.8 orders a second."""
            app = (
                # Statistics start after the first 2 minutes
                SimulationContext(sim_id="Shop", factor=0, random_seed=42, warmup="2 min")
                .add_resource("packers", current_cap=3, max_cap=10)
                .add_service("packing", dist="empirical", values=MEASURED)
                .add_arrival("orders", dist="exponential", rate=1.8, spawn="pack_order")
            )

            @app.task(service_id="packing", resource_id="packers")
            def pack_order(task_id):
                return {"event_type": "order_packed"}

            return app


        PACKERS = "Shop.resources.packers.current_cap"
        CHEAPEST = ExperimentSpec(
            experiment="cheapest-shop",
            model=shop,  # a function that returns a new shop
            until="1 h",
            replications=5,
            seed=42,
            measures=MEASURES,
            search=Search(
                # A measure, or measures and controls with a weight each
                minimize={PACKERS: 1},
                # Limits every setting has to keep, in the form of checks
                keep=[Check(measure="tasks.pack_order.wait_mean", max=2)],
                controls={PACKERS: Control(low=2, high=8, step=1)},
                trials=20,
            ),
        )

        OBSERVED = Path(__file__).parent / "checking_a_model_observed.csv"
        FITTED = ExperimentSpec(
            experiment="fitted-rate",
            model=shop,
            until="1 h",
            replications=5,
            seed=42,
            measures=MEASURES,
            observed=Observed(file=str(OBSERVED)),
            search=Search(
                # Measures of the observed file, with how much each counts
                match={
                    "tasks.pack_order.wait_mean": 1,
                    "resources.packers.utilization_avg": 1,
                },
                controls={"Shop.arrival.orders.rate": Control(low=1.5, high=2.1)},
                trials=20,
            ),
        )

        if __name__ == "__main__":
            for experiment in (CHEAPEST, FITTED):
                result = run_experiment(experiment)
                print((result.output / "report.md").read_text())
        ```

        ```csv title="docs/snippets/full/search-and-calibrate/checking_a_model_observed.csv"
        measure,value,unit,population,horizon
        tasks.pack_order.wait_mean,2.6,s,started instances,58 min
        resources.packers.utilization_avg,91.0,percent,time average,58 min
        ```

    === "Low-level"

        ```python title="docs/snippets/full/search-and-calibrate/search_and_calibrate_low_level.py"
        """A search for the fewest packers, and a calibration of the arrival rate, on the busy
        hour. It prints the two reports. Keep checking_a_model_observed.csv in the same folder.

        Run it with: python search_and_calibrate_low_level.py
        """

        import itertools
        from pathlib import Path

        from desflow import (
            CapacityConfig,
            Check,
            Control,
            DistributionConfig,
            DynamicResource,
            ExperimentSpec,
            LowLevelModel,
            Observed,
            Search,
            SimParameter,
            run_experiment,
        )

        MEASURES = ["tasks.pack_order.wait_mean", "resources.packers.utilization_avg"]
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


        def pack_order(env, sampler, packers, task_id):
            """One order. It reports each step to the statistics."""
            env.stats.task_queued("pack_order", task_id)
            with packers.request() as request:
                yield request
                env.stats.task_started("pack_order", task_id)
                time = env.registry.get_config("Shop.service.packing")
                yield env.timeout(sampler.sample(time))
            env.publish_event(f"orders-{task_id + 1}", {"event_type": "order_packed"})
            env.stats.task_finished("pack_order", task_id)


        def orders(env, sampler, packers):
            gap = env.registry.get_config("Shop.arrival.orders")
            for task_id in itertools.count():
                yield env.timeout(sampler.sample(gap))
                env.process(pack_order(env, sampler, packers, task_id))


        def model(env, sampler):
            """Builds the shop in the environment it is given, drawing from sampler."""
            env.registry.register_sim_parameter(PARAMS)
            env.process(orders(env, sampler, DynamicResource(env, "Shop", "packers")))


        PACKERS = "Shop.resources.packers.current_cap"
        CHEAPEST = ExperimentSpec(
            experiment="cheapest-shop",
            model=LowLevelModel(model, sim_id="Shop"),
            until=3600,
            warmup=120,
            replications=5,
            seed=42,
            measures=MEASURES,
            search=Search(
                # A measure, or measures and controls with a weight each
                minimize={PACKERS: 1},
                # Limits every setting has to keep, in the form of checks
                keep=[Check(measure="tasks.pack_order.wait_mean", max=2)],
                controls={PACKERS: Control(low=2, high=8, step=1)},
                trials=20,
            ),
        )

        OBSERVED = Path(__file__).parent / "checking_a_model_observed.csv"
        FITTED = ExperimentSpec(
            experiment="fitted-rate",
            model=LowLevelModel(model, sim_id="Shop"),
            until=3600,
            warmup=120,
            replications=5,
            seed=42,
            measures=MEASURES,
            observed=Observed(file=str(OBSERVED)),
            search=Search(
                # Measures of the observed file, with how much each counts
                match={
                    "tasks.pack_order.wait_mean": 1,
                    "resources.packers.utilization_avg": 1,
                },
                controls={"Shop.arrival.orders.rate": Control(low=1.5, high=2.1)},
                trials=20,
            ),
        )

        if __name__ == "__main__":
            for experiment in (CHEAPEST, FITTED):
                result = run_experiment(experiment)
                print((result.output / "report.md").read_text())
        ```

        ```csv title="docs/snippets/full/search-and-calibrate/checking_a_model_observed.csv"
        measure,value,unit,population,horizon
        tasks.pack_order.wait_mean,2.6,s,started instances,58 min
        resources.packers.utilization_avg,91.0,percent,time average,58 min
        ```
