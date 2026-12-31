# What to Ask

This page gives a request for each further task on a model, with what the assistant answers and what to check in it. The model is the shop from [Draft a Model](draft-a-model.md): one packer, and an order every 2 seconds.

---

## Tests

Tests show when a later change breaks the model:

```text
Write tests for drafted_shop.yaml.
Take the expected values from the request, not from a run of the model.
```

For the drafted shop, the request gives two values. An order every 2 seconds is 18,000 orders in 10 hours. 1.5 seconds of packing for every 2 seconds keeps the packer busy 75% of the time. A run of an hour varies too much between seeds for a 10% change to stand out, so the tests run for 10 hours:

=== "YAML"

    ```yaml title="docs/snippets/ai/drafted_shop.yaml:tests"
    tests:
      # From the request: an order every 2 seconds is 18,000 orders in 10 hours. The
      # count varies by about 134 between seeds (the square root of 18,000), so 540 is
      # four standard deviations, and an arrival rate 10% higher, 19,800, fails
      - name: orders_packed_in_10_hours
        until: 10 hours  # long enough that a 10% change is more than the spread
        expect:
          tasks.pack_order.finished: {value: 18000, within: 540}
      # From the request: 1.5 seconds of packing for every 2 seconds is 75% of the
      # packer's time. Over 10 hours it varies by about 0.5 between seeds, so 2 is four
      # standard deviations, and the same 10% higher rate, 82.5%, fails
      - name: packer_busy_three_quarters
        until: 10 hours
        expect:
          resources.packers.utilization_avg: {value: 75, within: 2}
    ```

=== "Builder"

    The same entries stand in a `tests.yaml` beside `drafted_shop_builder.py`:

    ```yaml title="docs/snippets/ai/tests.yaml:tests"
    tests:
      # From the request: an order every 2 seconds is 18,000 orders in 10 hours. The
      # count varies by about 134 between seeds (the square root of 18,000), so 540 is
      # four standard deviations, and an arrival rate 10% higher, 19,800, fails
      - name: orders_packed_in_10_hours
        until: 10 hours  # long enough that a 10% change is more than the spread
        expect:
          tasks.pack_order.finished: {value: 18000, within: 540}
      # From the request: 1.5 seconds of packing for every 2 seconds is 75% of the
      # packer's time. Over 10 hours it varies by about 0.5 between seeds, so 2 is four
      # standard deviations, and the same 10% higher rate, 82.5%, fails
      - name: packer_busy_three_quarters
        until: 10 hours
        expect:
          resources.packers.utilization_avg: {value: 75, within: 2}
    ```

=== "Low-level"

    The same entries stand in a `tests.yaml` beside `drafted_shop_low_level.py`:

    ```yaml title="docs/snippets/ai/tests.yaml:tests"
    tests:
      # From the request: an order every 2 seconds is 18,000 orders in 10 hours. The
      # count varies by about 134 between seeds (the square root of 18,000), so 540 is
      # four standard deviations, and an arrival rate 10% higher, 19,800, fails
      - name: orders_packed_in_10_hours
        until: 10 hours  # long enough that a 10% change is more than the spread
        expect:
          tasks.pack_order.finished: {value: 18000, within: 540}
      # From the request: 1.5 seconds of packing for every 2 seconds is 75% of the
      # packer's time. Over 10 hours it varies by about 0.5 between seeds, so 2 is four
      # standard deviations, and the same 10% higher rate, 82.5%, fails
      - name: packer_busy_three_quarters
        until: 10 hours
        expect:
          resources.packers.utilization_avg: {value: 75, within: 2}
    ```

Each test runs the shop once, unpaced:

=== "YAML"

    ```bash
    desflow test drafted_shop.yaml
    ```

    ```text
    ok drafted_shop.yaml: orders_packed_in_10_hours
    ok drafted_shop.yaml: packer_busy_three_quarters
    ```

=== "Builder"

    ```bash
    desflow test drafted_shop_builder.py
    ```

    ```text
    ok tests.yaml: orders_packed_in_10_hours
    ok tests.yaml: packer_busy_three_quarters
    ```

=== "Low-level"

    ```bash
    desflow test drafted_shop_low_level.py
    ```

    ```text
    ok tests.yaml: orders_packed_in_10_hours
    ok tests.yaml: packer_busy_three_quarters
    ```

With the arrival rate 10% higher, both tests fail and name what they measured, 19,937 orders and 83% busy, so the tests check the rate they are about.

**Check the reply:** read where each expected value came from. A value copied from a run of the model passes whatever the model does. Ask the assistant to show a test failing on a small change to the number it covers.

---

## A Study

A study answers a question with a known precision:

```text
Does a second packer cut the mean wait of drafted_shop.yaml, and by how much?
Run a study, and give the difference with its interval.
```

For the drafted shop, the experiment runs one and two packers for an hour, 20 times each:

=== "YAML"

    ```yaml title="docs/snippets/ai/drafted_shop_experiment.yaml:study"
    model: drafted_shop.yaml

    until: 1 h

    replications: 20

    seed: 42

    # Every design runs with the same 20 seeds, so they are compared seed by seed
    pairing: common

    measures: [tasks.pack_order.wait_mean, resources.packers.utilization_avg]

    variants:
      one: {}
      two: {Shop.resources.packers.max_cap: 2, Shop.resources.packers.current_cap: 2}

    compare:
      - {baseline: one, variant: two}
    ```

=== "Builder"

    ```python title="docs/snippets/ai/drafted_shop_experiment_builder.py:study"
    model=shop,
    until="1 h",
    replications=20,
    seed=42,
    # Every design runs with the same 20 seeds, so they are compared seed by seed
    pairing="common",
    measures=["tasks.pack_order.wait_mean", "resources.packers.utilization_avg"],
    variants={
        "one": {},
        "two": {
            "Shop.resources.packers.max_cap": 2,
            "Shop.resources.packers.current_cap": 2,
        },
    },
    compare=[Compare(baseline="one", variant="two")],
    ```

=== "Low-level"

    ```python title="docs/snippets/ai/drafted_shop_experiment_low_level.py:study"
    model=LowLevelModel(model, sim_id="Shop"),
    until=3600,
    replications=20,
    seed=42,
    # Every design runs with the same 20 seeds, so they are compared seed by seed
    pairing="common",
    measures=["tasks.pack_order.wait_mean", "resources.packers.utilization_avg"],
    variants={
        "one": {},
        "two": {
            "Shop.resources.packers.max_cap": 2,
            "Shop.resources.packers.current_cap": 2,
        },
    },
    compare=[Compare(baseline="one", variant="two")],
    ```

Run it:

=== "YAML"

    ```bash
    desflow experiment drafted_shop_experiment.yaml
    ```

=== "Builder"

    ```bash
    python drafted_shop_experiment_builder.py
    ```

=== "Low-level"

    ```bash
    python drafted_shop_experiment_low_level.py
    ```

The Comparisons table of `report.md` gives each difference, two packers minus one, seed by seed:

```report title="report.md"
| Baseline | Variant | Measure | Difference | Half-width | Interval | Random streams |
|---|---|---|---|---|---|---|
| one | two | `tasks.pack_order.wait_mean` | -2.043 | 0.1261 | -2.169 to -1.917 | 1 shared |
| one | two | `resources.packers.utilization_avg` | -37.26 | 0.4302 | -37.69 to -36.83 | 1 shared |
```

A second packer cuts the mean wait by 2.04 ± 0.13 seconds, from 2.18 to 0.13. The packers' utilisation halves, from 75% to 37%. The interval of the difference does not hold 0, so the cut is not chance.

**Check the reply:** the answer is an interval, not one number, and both designs ran with the same seeds. The section Missing Inputs of the report names each input whose source the experiment does not state. [Trusting Results](../learn/studies/trusting-results.md) explains how many replications and how long a warm-up a study needs.

---

## A Fitted Distribution

With measured times, the model can draw from a distribution that matches them:

```text
packing_times.csv holds 40 packing times measured at the bench, in seconds, in the
column packing_seconds. Fit a distribution to them, and use it for packing in
drafted_shop.yaml.
```

The assistant fits the times with `fit_column` in Python, which needs the extra `desflow[fit]`, and puts the result into the model. When you have an event log instead, it runs [`desflow fit`](../cli/fit.md), which writes a model of one step. [Fitting the Inputs](../learn/inputs/fit-the-inputs.md) shows the result for these 40 times.

**Check the reply:** ask which families came close to the best fit, and whether the choice changes the answer. For these times, the triangular and the gamma are too close to tell apart, and only the gamma keeps the mean of the data.

---

## Another Form

A blueprint needs a Builder or Low-level form when the model needs Python or SimPy itself:

```text
Write the Builder and Low-level forms of drafted_shop.yaml.
They must give the same records as the YAML at the same seed.
```

The assistant compares the records of the forms at three seeds, with a script of the skill:

```bash
python <skill folder>/scripts/check_model.py drafted_shop.yaml drafted_shop_builder.py drafted_shop_low_level.py
```

```text
ok desflow check
ok imports
ok runs of the Python files
ok seed and start time
ok records of the forms
ok desflow test
```

**Check the reply:** every line reads `ok`.

---

## A Port of a SimPy Program

```text
Port shop.py, a SimPy program, to desflow.
Keep its behaviour, and compare its mean wait with the desflow model's.
```

The assistant looks for the [Differences from SimPy](../reference/simpy/coming-from-simpy.md#differences-from-simpy) in the program, writes the model, and compares its records or its statistics with those of the program. [SimPy Examples](../examples/simpy-examples/index.md) shows seven ported programs.

**Check the reply:** it names each difference that applies to the program, and what the model has for it. The records are the same at the same times, or the intervals of the statistics overlap.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/ai/drafted_shop.yaml"
        # Drafted from a description of the packing shop. Each value says where it came from:
        # "said" means the description gives it, and "assumed" means the user has not confirmed
        # it.
        # Run it with: desflow run drafted_shop.yaml
        simulation:
          sim_id: Shop
          factor: 0  # no pacing: the run ends as soon as it is done
          random_seed: 42
          # a fixed date, so two runs give the same records
          logical_start_time: '2026-01-05T09:00:00Z'

        resources:
          packers: {current_cap: 1, max_cap: 1}  # said: one packer

        services:
          # said: 1.5 seconds; assumed: every order takes the same time
          packing: {dist: constant, value: 1.5}

        arrivals:
          # said: an order every 2 seconds on average; assumed: orders arrive at random
          orders: {dist: exponential, rate: 0.5, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload: {event_type: order_packed}

        egress:
          - {type: Console}

        run: {until: 1 hour}  # assumed: one hour answers the question

        tests:
          # From the request: an order every 2 seconds is 18,000 orders in 10 hours. The
          # count varies by about 134 between seeds (the square root of 18,000), so 540 is
          # four standard deviations, and an arrival rate 10% higher, 19,800, fails
          - name: orders_packed_in_10_hours
            until: 10 hours  # long enough that a 10% change is more than the spread
            expect:
              tasks.pack_order.finished: {value: 18000, within: 540}
          # From the request: 1.5 seconds of packing for every 2 seconds is 75% of the
          # packer's time. Over 10 hours it varies by about 0.5 between seeds, so 2 is four
          # standard deviations, and the same 10% higher rate, 82.5%, fails
          - name: packer_busy_three_quarters
            until: 10 hours
            expect:
              resources.packers.utilization_avg: {value: 75, within: 2}
        ```

        ```yaml title="docs/snippets/ai/drafted_shop_experiment.yaml"
        # Does a second packer cut the mean wait of the drafted shop, and by how much?
        # Run it with: desflow experiment drafted_shop_experiment.yaml
        experiment: second-packer

        question: Does a second packer cut the mean wait of an order, and by how much?

        model: drafted_shop.yaml

        until: 1 h

        replications: 20

        seed: 42

        # Every design runs with the same 20 seeds, so they are compared seed by seed
        pairing: common

        measures: [tasks.pack_order.wait_mean, resources.packers.utilization_avg]

        variants:
          one: {}
          two: {Shop.resources.packers.max_cap: 2, Shop.resources.packers.current_cap: 2}

        compare:
          - {baseline: one, variant: two}

        assumptions:
          - Orders arrive at random, at a steady one every 2 seconds.
          - Every order takes 1.5 seconds to pack.

        limits: [Each run starts with an empty shop and has no warm-up.]

        output: results/second-packer
        ```

        ```text title="docs/snippets/yaml/packing_times.csv"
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

        ```python title="docs/snippets/ai/drafted_shop_builder.py"
        """The drafted packing shop with the SimulationContext builder.

        The Builder form of drafted_shop.yaml: it gives the same records at the same seed.
        Run it with: python drafted_shop_builder.py
        """

        from datetime import datetime, timezone

        from desflow import ConsoleEgress, SimulationContext

        app = (
            SimulationContext(
                sim_id="Shop",
                factor=0,  # no pacing: the run ends as soon as it is done
                random_seed=42,
                # a fixed date, so two runs give the same records
                logical_start_time=datetime(2026, 1, 5, 9, 0, tzinfo=timezone.utc),
            )
            .add_resource("packers", current_cap=1, max_cap=1)  # said: one packer
            # said: 1.5 seconds; assumed: every order takes the same time
            .add_service("packing", dist="constant", value=1.5)
            # said: an order every 2 seconds on average; assumed: orders arrive at random
            .add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")
        )


        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id: int):
            return {"event_type": "order_packed"}


        app.add_egress(ConsoleEgress(format="json"))

        if __name__ == "__main__":
            app.run(until="1 hour")  # assumed: one hour answers the question
        ```

        ```yaml title="docs/snippets/ai/tests.yaml"
        # The tests of drafted_shop_builder.py and of drafted_shop_low_level.py, which desflow
        # test reads beside them
        tests:
          # From the request: an order every 2 seconds is 18,000 orders in 10 hours. The
          # count varies by about 134 between seeds (the square root of 18,000), so 540 is
          # four standard deviations, and an arrival rate 10% higher, 19,800, fails
          - name: orders_packed_in_10_hours
            until: 10 hours  # long enough that a 10% change is more than the spread
            expect:
              tasks.pack_order.finished: {value: 18000, within: 540}
          # From the request: 1.5 seconds of packing for every 2 seconds is 75% of the
          # packer's time. Over 10 hours it varies by about 0.5 between seeds, so 2 is four
          # standard deviations, and the same 10% higher rate, 82.5%, fails
          - name: packer_busy_three_quarters
            until: 10 hours
            expect:
              resources.packers.utilization_avg: {value: 75, within: 2}
        ```

        ```python title="docs/snippets/ai/drafted_shop_experiment_builder.py"
        """Does a second packer cut the mean wait of the drafted shop, and by how much?

        The Builder form of drafted_shop_experiment.yaml: it gives the same comparison. Keep it
        beside drafted_shop_builder.py. Run it with: python drafted_shop_experiment_builder.py
        """

        import logging
        from pathlib import Path

        from desflow import (
            Compare,
            ExperimentSpec,
            SimulationContext,
            load_context,
            run_experiment,
        )

        # The model logs at INFO; an experiment logs only its warnings
        logging.getLogger("desflow").setLevel(logging.WARNING)

        HERE = Path(__file__).resolve().parent


        def shop() -> SimulationContext:
            """A new drafted shop for each run, built from the builder file."""
            return load_context(HERE, "drafted_shop_builder.py")


        EXPERIMENT = ExperimentSpec(
            experiment="second-packer",
            question="Does a second packer cut the mean wait of an order, and by how much?",
            model=shop,
            until="1 h",
            replications=20,
            seed=42,
            # Every design runs with the same 20 seeds, so they are compared seed by seed
            pairing="common",
            measures=["tasks.pack_order.wait_mean", "resources.packers.utilization_avg"],
            variants={
                "one": {},
                "two": {
                    "Shop.resources.packers.max_cap": 2,
                    "Shop.resources.packers.current_cap": 2,
                },
            },
            compare=[Compare(baseline="one", variant="two")],
            assumptions=[
                "Orders arrive at random, at a steady one every 2 seconds.",
                "Every order takes 1.5 seconds to pack.",
            ],
            limits=["Each run starts with an empty shop and has no warm-up."],
            output="results/second-packer",
        )

        if __name__ == "__main__":
            result = run_experiment(EXPERIMENT)
            for row in result.comparisons:
                print(f"{row['measure']}: {row['difference']:.3f} ± {row['half_width']:.4f}")
        ```

        ```text title="docs/snippets/yaml/packing_times.csv"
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

        ```python title="docs/snippets/ai/drafted_shop_low_level.py"
        """The drafted packing shop on the low-level API.

        The Low-level form of drafted_shop.yaml: it gives the same records at the same seed.
        Times are in seconds. Run it with: python drafted_shop_low_level.py
        """

        from datetime import datetime, timezone

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicResource,
            SimParameter,
            SimulationContext,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            # said: an order every 2 seconds on average; assumed: orders arrive at random
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
            # said: 1.5 seconds; assumed: every order takes the same time
            service={"packing": DistributionConfig(dist="constant", value=1.5)},
            resources={"packers": CapacityConfig(current_cap=1, max_cap=1)},  # said: one packer
        )
        SEED = 42
        # a fixed date, so two runs give the same records
        START = datetime(2026, 1, 5, 9, 0, tzinfo=timezone.utc)


        def pack_order(env, sampler, packers, key, task_id):
            """One order: wait for a packer, pack it, release the packer."""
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


        def order_generator(env, sampler, packers):
            """Starts one pack_order for every arrival, keyed orders-1, orders-2, ..."""
            arrival = env.registry.get_config("Shop.arrival.orders")
            task_id = 0
            while True:
                yield env.timeout(sampler.sample(arrival))
                env.process(pack_order(env, sampler, packers, f"orders-{task_id + 1}", task_id))
                task_id += 1


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            packers = DynamicResource(env, "Shop", "packers")
            return [env.process(order_generator(env, sampler, packers))]


        # The desflow commands read this context
        app = SimulationContext(
            sim_id="Shop", factor=0, random_seed=SEED, logical_start_time=START
        ).add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="1 h")  # assumed: one hour answers the question
        ```

        ```yaml title="docs/snippets/ai/tests.yaml"
        # The tests of drafted_shop_builder.py and of drafted_shop_low_level.py, which desflow
        # test reads beside them
        tests:
          # From the request: an order every 2 seconds is 18,000 orders in 10 hours. The
          # count varies by about 134 between seeds (the square root of 18,000), so 540 is
          # four standard deviations, and an arrival rate 10% higher, 19,800, fails
          - name: orders_packed_in_10_hours
            until: 10 hours  # long enough that a 10% change is more than the spread
            expect:
              tasks.pack_order.finished: {value: 18000, within: 540}
          # From the request: 1.5 seconds of packing for every 2 seconds is 75% of the
          # packer's time. Over 10 hours it varies by about 0.5 between seeds, so 2 is four
          # standard deviations, and the same 10% higher rate, 82.5%, fails
          - name: packer_busy_three_quarters
            until: 10 hours
            expect:
              resources.packers.utilization_avg: {value: 75, within: 2}
        ```

        ```python title="docs/snippets/ai/drafted_shop_experiment_low_level.py"
        """Does a second packer cut the mean wait of the drafted shop, and by how much?

        The Low-level form of drafted_shop_experiment.yaml: it gives the same comparison. Keep
        it beside drafted_shop_low_level.py. Times are in seconds. Run it with:
        python drafted_shop_experiment_low_level.py
        """

        import logging

        from drafted_shop_low_level import PARAMS, order_generator

        from desflow import (
            Compare,
            DynamicResource,
            ExperimentSpec,
            LowLevelModel,
            run_experiment,
        )

        # The model logs at INFO; an experiment logs only its warnings
        logging.getLogger("desflow").setLevel(logging.WARNING)


        def model(env, sampler):
            """The drafted shop in a given environment: the experiment sets the statistics."""
            env.registry.register_sim_parameter(PARAMS)
            packers = DynamicResource(env, "Shop", "packers")
            env.process(order_generator(env, sampler, packers))


        EXPERIMENT = ExperimentSpec(
            experiment="second-packer",
            question="Does a second packer cut the mean wait of an order, and by how much?",
            model=LowLevelModel(model, sim_id="Shop"),
            until=3600,
            replications=20,
            seed=42,
            # Every design runs with the same 20 seeds, so they are compared seed by seed
            pairing="common",
            measures=["tasks.pack_order.wait_mean", "resources.packers.utilization_avg"],
            variants={
                "one": {},
                "two": {
                    "Shop.resources.packers.max_cap": 2,
                    "Shop.resources.packers.current_cap": 2,
                },
            },
            compare=[Compare(baseline="one", variant="two")],
            assumptions=[
                "Orders arrive at random, at a steady one every 2 seconds.",
                "Every order takes 1.5 seconds to pack.",
            ],
            limits=["Each run starts with an empty shop and has no warm-up."],
            output="results/second-packer",
        )

        if __name__ == "__main__":
            result = run_experiment(EXPERIMENT)
            for row in result.comparisons:
                print(f"{row['measure']}: {row['difference']:.3f} ± {row['half_width']:.4f}")
        ```

        ```text title="docs/snippets/yaml/packing_times.csv"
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
