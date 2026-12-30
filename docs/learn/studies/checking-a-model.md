# Checking a Model

The model says that a fourth packer shortens the wait. Before a decision rests on that result, check the model.

Two things can be wrong, and they need different checks:

- **Verification** asks whether the program does what you meant. A wrong unit or a missing step is found here, and it needs only the model.
- **Validation** asks whether the real shop works that way. It needs data from the shop, or people who know it.

![Verification checks the program (SimulationContext) against the model on paper; validation checks the program's results against the real packing shop](../../assets/diagrams/verify-and-validate.png)

This page makes the checks on the busy hour of [Trusting Results](trusting-results.md), the cheap ones first.

---

## Trace Fixed Inputs

Take away all chance, and you can work out the answer on paper. Three packers, an order every second, 4 seconds to pack each, for 10 seconds:

=== "YAML"

    ```yaml title="docs/snippets/yaml/checking_a_model.yaml:fixed"
    # Three packers; an order arrives every second and takes 4 seconds to pack
    resources:
      packers: {current_cap: 3, max_cap: 10}

    arrivals:
      orders: {dist: constant, value: 1, spawn: pack_order}

    services:
      packing: {dist: constant, value: 4}
    ```

    `desflow run checking_a_model.yaml` prints the 20 records of the run, which are its trace, then the statistics at 10 seconds.

=== "Builder"

    ```python title="docs/snippets/tutorials/checking_a_model.py:fixed"
    def fixed_shop() -> SimulationContext:
        """Three packers, an order every second and 4 seconds to pack each, for 10 s."""
        app = (
            SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            .add_resource("packers", current_cap=3, max_cap=10)
            .add_arrival("orders", dist="constant", value=1)
            .add_service("packing", dist="constant", value=4)
            .with_stats("typical", interval=3600)
        )
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/checking_a_model_low_level.py:fixed"
    # Three packers; an order arrives every second and takes 4 seconds to pack
    FIXED = SimParameter(
        sim_id="Shop",
        arrival={"orders": DistributionConfig(dist="constant", value=1)},
        service={"packing": DistributionConfig(dist="constant", value=4)},
        resources={"packers": CapacityConfig(current_cap=3, max_cap=10)},
    )
    ```

On paper it goes like this. The first three orders find a free packer. Every later order waits for the packer who is free first:

| Order | Arrives | Starts | Waits | Finishes |
|---|---|---|---|---|
| 1, 2, 3 | 1, 2, 3 | 1, 2, 3 | 0 | 5, 6, 7 |
| 4 | 4 | 5 | 1 | 9 |
| 5 | 5 | 6 | 1 | 10, as the run ends |
| 6 | 6 | 7 | 1 | after 10 |
| 7 | 7 | 9 | 2 | after 10 |
| 8, 9 | 8, 9 | not by 10 | | |

A run ends just before the things that are due at its end time, so order 5 is not counted as finished. So 4 orders are finished, 5 are still in the shop, and the seven orders that were started waited 5 seconds in all, 5 ÷ 7 = 0.714 on average. Save the files from [Full Files](#full-files) in one folder and run `desflow run checking_a_model.yaml`, or one of the scripts. It must give the same three numbers, and it does.

If it did not, you would have found a mistake in ten seconds of simulated time, where every step can be followed. In a run of an hour the same mistake stays hidden.

---

## Test Extreme Values

Choose settings where you know the answer without a model. With 1.5 seconds for each order and one hour:

| Setting | What must happen |
|---|---|
| one packer, an order every 3 seconds | nobody waits, and the packer is busy half the time |
| one packer, an order every second | the queue grows without end: 3,599 arrive and 2,399 are finished |
| one packer, no orders | nothing happens |
| 100 packers, an order every second | nobody waits |

Now take the real busy hour. With one packer, that packer must be busy all the time. With ten, almost nobody should wait. An [experiment](comparing-designs.md) runs both beside the normal shop:

=== "YAML"

    ```yaml title="docs/snippets/yaml/checking_a_model_experiment.yaml:model"
    # The busy hour of Trusting Results, with its 2-minute warm-up
    model: trusting_results.yaml

    until: 1 h

    replications: 20

    seed: 42

    measures: [tasks.pack_order.wait_mean, resources.packers.utilization_avg,
               resources.packers.queue_length_avg]
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/checking_a_model.py:model"
    # The busy hour of Trusting Results, with its 2-minute warm-up
    model=shop,
    until="1 h",
    replications=20,
    seed=42,
    measures=[
        "tasks.pack_order.wait_mean",
        "resources.packers.utilization_avg",
        "resources.packers.queue_length_avg",
    ],
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/checking_a_model_low_level.py:model"
    # The function that builds the busy hour, and its 2-minute warm-up
    model=LowLevelModel(model, sim_id="Shop"),
    warmup=WARMUP,
    until=3600,
    replications=20,
    seed=42,
    measures=[
        "tasks.pack_order.wait_mean",
        "resources.packers.utilization_avg",
        "resources.packers.queue_length_avg",
    ],
    ```

Then name the shops to run, the normal one and the two extremes:

=== "YAML"

    ```yaml title="docs/snippets/yaml/checking_a_model_experiment.yaml:extremes"
    # One packer cannot keep up, and ten are mostly idle
    three: {}
    one: {Shop.resources.packers.current_cap: 1}
    ten: {Shop.resources.packers.current_cap: 10}
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/checking_a_model.py:extremes"
    # One packer cannot keep up, and ten are mostly idle
    variants={
        "three": {},
        "one": {"Shop.resources.packers.current_cap": 1},
        "ten": {"Shop.resources.packers.current_cap": 10},
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/checking_a_model_low_level.py:extremes"
    # One packer cannot keep up, and ten are mostly idle
    variants={
        "three": {},
        "one": {"Shop.resources.packers.current_cap": 1},
        "ten": {"Shop.resources.packers.current_cap": 10},
    ```

Before you run it, write down what you expect:

- **One packer** needs 1.5 seconds an order, so in the 3,480 seconds after the warm-up at most 3,480 ÷ 1.5 = 2,320 orders can be packed.
- **Ten packers** get 1.8 orders a second and need 1.5 seconds for each, so 1.8 × 1.5 ÷ 10 = 27% of their time is used.

`desflow experiment checking_a_model_experiment.yaml` writes the results to `results/checking-a-model/report.md`:

| | Orders packed | Packers busy | Mean wait |
|---|---|---|---|
| One packer | 2,318 | 100% | 1,170 seconds |
| Ten packers | 6,270 | 27.00% | 0.00 seconds |

Both are as expected. Keep them as checks, so that a later change that breaks them is noticed:

=== "YAML"

    ```yaml title="docs/snippets/yaml/checking_a_model_experiment.yaml:extreme-checks"
    checks:
      # One packer is busy all the time: the lower end of the interval is 99.9% or more
      - {measure: resources.packers.utilization_avg, variant: one, min: 99.9}
      # With ten packers almost no order waits
      - {measure: tasks.pack_order.wait_mean, variant: ten, max: 0.01}
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/checking_a_model.py:extreme-checks"
    checks=[
        # One packer is busy all the time: the lower end of the interval is 99.9% or more
        Check(
            measure="resources.packers.utilization_avg",
            variant="one",
            min=99.9,
        ),
        # With ten packers almost no order waits
        Check(measure="tasks.pack_order.wait_mean", variant="ten", max=0.01),
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/checking_a_model_low_level.py:extreme-checks"
    checks=[
        # One packer is busy all the time: the lower end of the interval is 99.9% or more
        Check(
            measure="resources.packers.utilization_avg",
            variant="one",
            min=99.9,
        ),
        # With ten packers almost no order waits
        Check(measure="tasks.pack_order.wait_mean", variant="ten", max=0.01),
    ```

---

## Check Against Theory

Two results from queueing theory need no simulation.

**Little's law** says that the average queue is the number of orders that arrive each second times the average wait. It holds for every shop that keeps up with its orders. The model measures all three separately, so they can disagree. With three packers the report gives 1.8016 orders a second and a wait of 2.151 seconds, which makes a queue of 3.875. The measured queue is 3.882. That fits. [Queueing Basics](../concepts/queueing-basics.md#littles-law) explains the law. If the numbers do not fit, a task probably goes wrong somewhere, for example one that never gives its packer back.

**`desflow explain --verify`** works out what the formulas say about your model and compares it with real runs:

=== "YAML"

    ```bash
    desflow explain trusting_results.yaml --verify --replications 10
    ```

=== "Builder"

    ```bash
    desflow explain trusting_results.py --verify --replications 10 --until 3600
    ```

    It prints the same report.

=== "Low-level"

    `desflow explain` cannot read a low-level model. Write the few lines of the YAML or the Builder shop, which have the same numbers, or compare the results of `replicate` with the formulas of [Queueing Basics](../concepts/queueing-basics.md).

<!-- records: checking-explain -->
```text
Not estimated:
  wait at packers: no closed formula for c > 1 with non-exponential times
Hints for utilisation 0.85:
  packers with 4 units: utilisation 0.675, at most 0.85
  packers with 3 units: utilisation 0.85 at 1.7 requests a second
Verify: 10 runs to 3600 s, seed 42
+--------------------------------------------------------------------------+
| node       | measure      | analysis | measured |       ± | result       |
|------------+--------------+----------+----------+---------+--------------|
| packers    | utilization  |      0.9 |      0.9 | 0.01084 | agrees       |
| packers    | queue_length |        - |    3.879 |  0.5873 | not compared |
| pack_order | wait         |        - |    2.147 |  0.3011 | not compared |
| orders     | throughput   |      1.8 |    1.803 | 0.02181 | agrees       |
+--------------------------------------------------------------------------+
Not compared:
  packers queue_length: no closed formula for c > 1 with non-exponential times
  pack_order wait: no closed formula for c > 1 with non-exponential times
--verify checks the implementation against the queueing analysis where it applies; it does not show that the model is close enough to the real system
```

`agrees` is what you want to see. `not compared` is not a fault: there is no formula for the wait of three packers with these packing times, and that is why you need a simulation. The command reads a blueprint, or a Python file that defines `app` and names the task of each arrival with `spawn=`. If your model is too complicated for a formula, make a simple version of it, with one task, no priorities and no breakdowns, and check that. [Check Against Theory](../../run-a-study/check-the-model/check-against-theory.md) shows a shop where every number can be compared.

---

## Compare with Observed Data

So far you know that the program does what you meant. Whether the model matches the real shop needs data from the real shop.

Suppose that one busy hour was measured: a mean wait of 2.6 seconds, and packers who were busy 91% of the time. These two numbers are made up for the tutorial. Put yours in a small CSV file and name it in the experiment:

=== "YAML"

    ```yaml title="docs/snippets/yaml/checking_a_model_experiment.yaml:observed"
    # Illustrative values for the real shop, which has three packers;
    # a real check reads the shop's own records
    observed: {file: checking_a_model_observed.csv, variant: three}
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/checking_a_model.py:observed"
    # Illustrative values for the real shop, which has three packers;
    # a real check reads the shop's own records
    observed=Observed(
        file=str(HERE / "checking_a_model_observed.csv"),
        variant="three",
    ),
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/checking_a_model_low_level.py:observed"
    # Illustrative values for the real shop, which has three packers;
    # a real check reads the shop's own records
    observed=Observed(
        file=str(HERE / "checking_a_model_observed.csv"),
        variant="three",
    ),
    ```

The model's average over 20 runs is 2.15 seconds, with a range of 2.00 to 2.30. The shop's 2.6 is outside, and the report says `no` under `Inside`. That does not make the model wrong.

**Compare one real hour with single runs, and not with their average.** An average over 20 hours moves very little. A single hour can be much better or worse. Print the lowest and the highest mean wait of the 20 runs:

```bash
grep '^three,.*wait_mean' results/checking-a-model/results.csv | cut -d, -f9 | sort -n | sed -n '1p;$p'
```

```text
1.6221028977437681
3.0549331881245436
```

An hour of 2.6 seconds is one that the model could well have produced. The picture shows each run as a dot:

![Two panels for three packers, each with 20 blue dots for the single runs and an orange line for the real shop. On the left, the mean waits of the runs lie between 1.62 and 3.05 seconds, and the real shop's 2.6 is among them. On the right, the packers were busy between 87.9 and 92.4% of the time, and the real shop's 91% is among them](../../assets/charts/checking-observed.png)

If the real hour lay far away from all the dots, you would have to find out why before you use the model. Often the reason is an input: packing times from a quiet day, or a rate that was only guessed. Do not turn a number until the result fits, because then the model is right for the wrong reason.

For a finer rule, use the **standard deviation**, which says how far a typical run lies from the average. Multiply the ± by the square root of the number of runs and divide by 2: 0.15 × √20 ÷ 2 = 0.34 seconds. Look for a reason when the real number is more than two of these away. The shop's 2.6 is 0.45 seconds away, not much more than one.

One hour cannot prove the model either, so compare several if you can. If you know when each order came, [replay them](../inputs/local-replay.md), so that less of the difference is luck. If the shop does not exist yet, let somebody who knows such shops check the assumptions, and say so in the report.

---

## Test the Sensitivity

Some of your numbers are guesses. **Sensitivity analysis** asks: if this guess is a bit wrong, do I still make the same decision?

[Parameter Sweeps](parameter-sweeps.md) does it for the number of orders. With three packers, 6% more orders take the wait from 2.15 to 4.52 seconds. With four, the wait is 0.34 seconds at most, at every rate tried. So if you plan with three, measure the orders carefully. If you plan with four, the guess is good enough.

---

## Automate the Checks

A model changes, and each change can break it. So keep the checks and run them again every time. Add the decision itself to them: four packers must keep the wait under half a second, even with 6% more orders than expected:

=== "YAML"

    ```yaml title="docs/snippets/yaml/checking_a_model_experiment.yaml:sensitivity"
    # Four packers, at a rate 6% above the estimate
    four-busier: {Shop.resources.packers.current_cap: 4, Shop.arrival.orders.rate: 1.9}
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/checking_a_model.py:sensitivity"
    # Four packers, at a rate 6% above the estimate
    "four-busier": {
        "Shop.resources.packers.current_cap": 4,
        "Shop.arrival.orders.rate": 1.9,
    },
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/checking_a_model_low_level.py:sensitivity"
    # Four packers, at a rate 6% above the estimate
    "four-busier": {
        "Shop.resources.packers.current_cap": 4,
        "Shop.arrival.orders.rate": 1.9,
    },
    ```

The check itself is one more line:

=== "YAML"

    ```yaml title="docs/snippets/yaml/checking_a_model_experiment.yaml:sensitivity-check"
    # Four packers keep the mean wait under half a second at the higher rate
    - {measure: tasks.pack_order.wait_mean, variant: four-busier, max: 0.5}
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/checking_a_model.py:sensitivity-check"
    # Four packers keep the mean wait under half a second at the higher rate
    Check(
        measure="tasks.pack_order.wait_mean",
        variant="four-busier",
        max=0.5,
    ),
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/checking_a_model_low_level.py:sensitivity-check"
    # Four packers keep the mean wait under half a second at the higher rate
    Check(
        measure="tasks.pack_order.wait_mean",
        variant="four-busier",
        max=0.5,
    ),
    ```

It holds, with 0.34 ± 0.02 seconds. Then run everything together. The two scripts use [pytest](https://docs.pytest.org/), which you install yourself, for example with `pip install pytest`:

=== "YAML"

    ```bash
    desflow experiment checking_a_model_experiment.yaml
    ```

    The command writes the results and the report, then exits with status 1 when a check fails, so a CI job that runs it fails too. After a change to the model's logic, also run `desflow run checking_a_model.yaml` and compare its statistics with the hand-worked figures in [Trace Fixed Inputs](#trace-fixed-inputs).

=== "Builder"

    ```python title="docs/snippets/tutorials/checking_a_model.py:tests"
    def test_fixed_inputs_match_the_hand_trace():
        readings = fixed_run()
        assert readings["tasks.pack_order.finished"] == 4
        assert readings["tasks.pack_order.in_progress"] == 5
        assert readings["tasks.pack_order.wait_mean"] == 5 / 7
        assert readings["tasks.pack_order.wait_max"] == 2


    def test_extremes_sensitivity_and_littles_law(tmp_path):
        result = experiment(output=tmp_path)  # a failed check raises CheckFailed
        queue, rate, wait = littles_law(result, "three")
        assert abs(queue - rate * wait) < 0.05 * queue
    ```

    ```bash
    pytest checking_a_model.py
    ```

    pytest collects the `test_` functions of a file named on its command line. `run_experiment` raises `CheckFailed` when a check fails, and the exception fails the second test.

=== "Low-level"

    The same two tests, in the full file:

    ```bash
    pytest checking_a_model_low_level.py
    ```

---

## Key Takeaways

- Work out a small run on paper, and the extremes in your head. If the model disagrees with you, find out who is right.
- Theory and paper test the program. Only data from the real system tests the model.
- Compare one real day with the spread of single runs, not with the narrow range of their average.
- Find out which of your guesses the decision depends on.
- Keep every check and run it after each change.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/yaml/checking_a_model.yaml"
        # The Checking a Model tutorial: the shop with fixed inputs, to compare with a trace
        # worked by hand. Run it with: desflow run checking_a_model.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        # Three packers; an order arrives every second and takes 4 seconds to pack
        resources:
          packers: {current_cap: 3, max_cap: 10}

        arrivals:
          orders: {dist: constant, value: 1, spawn: pack_order}

        services:
          packing: {dist: constant, value: 4}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload: {event_type: order_packed}

        # Every record is the trace; the statistics are published once, at the end
        stats: {level: typical, interval: 1 h}

        egress:
          - {type: Console}

        run: {until: 10}
        ```

        ```yaml title="docs/snippets/yaml/checking_a_model_experiment.yaml"
        # The Checking a Model tutorial: extremes, sensitivity and the real shop, as checks.
        # Run it with: desflow experiment checking_a_model_experiment.yaml
        # It exits 1 when a check fails, after writing every file.
        experiment: checking-a-model

        question: Is the busy hour model adequate for choosing the number of packers?

        # The busy hour of Trusting Results, with its 2-minute warm-up
        model: trusting_results.yaml

        until: 1 h

        replications: 20

        seed: 42

        measures: [tasks.pack_order.wait_mean, resources.packers.utilization_avg,
                   resources.packers.queue_length_avg]

        variants:
          # One packer cannot keep up, and ten are mostly idle
          three: {}
          one: {Shop.resources.packers.current_cap: 1}
          ten: {Shop.resources.packers.current_cap: 10}
          # Four packers, at a rate 6% above the estimate
          four-busier: {Shop.resources.packers.current_cap: 4, Shop.arrival.orders.rate: 1.9}

        checks:
          # One packer is busy all the time: the lower end of the interval is 99.9% or more
          - {measure: resources.packers.utilization_avg, variant: one, min: 99.9}
          # With ten packers almost no order waits
          - {measure: tasks.pack_order.wait_mean, variant: ten, max: 0.01}
          # Four packers keep the mean wait under half a second at the higher rate
          - {measure: tasks.pack_order.wait_mean, variant: four-busier, max: 0.5}

        # Illustrative values for the real shop, which has three packers;
        # a real check reads the shop's own records
        observed: {file: checking_a_model_observed.csv, variant: three}

        output: results/checking-a-model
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

        ```python title="docs/snippets/tutorials/checking_a_model.py"
        """The Checking a Model tutorial: checks of the busy hour, written as tests, builder.

        A run of the shop with fixed inputs is compared with a trace worked by hand. An
        experiment then runs the busy hour of Trusting Results with one, three and ten packers
        and with four packers at a higher rate, checks each against a bound, and places the
        three-packer design beside the values observed in the real shop. Run the checks with:
        pytest checking_a_model.py
        """

        import logging
        import statistics
        from pathlib import Path

        from desflow import Check, ExperimentSpec, Observed, SimulationContext, run_experiment
        from trusting_results import shop

        # The imported model logs at INFO; the checks log only their warnings
        logging.getLogger("desflow").setLevel(logging.WARNING)

        HERE = Path(__file__).resolve().parent


        def fixed_shop() -> SimulationContext:
            """Three packers, an order every second and 4 seconds to pack each, for 10 s."""
            app = (
                SimulationContext(sim_id="Shop", factor=0, random_seed=42)
                .add_resource("packers", current_cap=3, max_cap=10)
                .add_arrival("orders", dist="constant", value=1)
                .add_service("packing", dist="constant", value=4)
                .with_stats("typical", interval=3600)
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


        def fixed_run() -> dict:
            """The statistics of the fixed shop after 10 seconds, without the Shop.stats. prefix."""
            app = fixed_shop()
            app.run(until=10)
            readings = app.env.stats.readings()
            return {key.removeprefix("Shop.stats."): value for key, value in readings.items()}


        EXPERIMENT = ExperimentSpec(
            experiment="checking-a-model",
            question="Is the busy hour model adequate for choosing the number of packers?",
            # The busy hour of Trusting Results, with its 2-minute warm-up
            model=shop,
            until="1 h",
            replications=20,
            seed=42,
            measures=[
                "tasks.pack_order.wait_mean",
                "resources.packers.utilization_avg",
                "resources.packers.queue_length_avg",
            ],
            # One packer cannot keep up, and ten are mostly idle
            variants={
                "three": {},
                "one": {"Shop.resources.packers.current_cap": 1},
                "ten": {"Shop.resources.packers.current_cap": 10},
                # Four packers, at a rate 6% above the estimate
                "four-busier": {
                    "Shop.resources.packers.current_cap": 4,
                    "Shop.arrival.orders.rate": 1.9,
                },
            },
            checks=[
                # One packer is busy all the time: the lower end of the interval is 99.9% or more
                Check(
                    measure="resources.packers.utilization_avg",
                    variant="one",
                    min=99.9,
                ),
                # With ten packers almost no order waits
                Check(measure="tasks.pack_order.wait_mean", variant="ten", max=0.01),
                # Four packers keep the mean wait under half a second at the higher rate
                Check(
                    measure="tasks.pack_order.wait_mean",
                    variant="four-busier",
                    max=0.5,
                ),
            ],
            # Illustrative values for the real shop, which has three packers;
            # a real check reads the shop's own records
            observed=Observed(
                file=str(HERE / "checking_a_model_observed.csv"),
                variant="three",
            ),
            output="results/checking-a-model",
        )


        def experiment(output=None):
            """Runs the checks; raises CheckFailed when one fails, after writing every file."""
            return run_experiment(EXPERIMENT, output=output)


        HORIZON = 3600 - 120  # the measured part of the hour, after the warm-up, in seconds


        def littles_law(result, design):
            """The mean queue, and the arrival rate and mean wait whose product it should be."""
            means = {r["statistic"]: r["mean"] for r in result.summary if r["design"] == design}
            rate = means["flows.orders.started"] / HORIZON
            return (
                means["resources.packers.queue_length_avg"],
                rate,
                means["tasks.pack_order.wait_mean"],
            )


        def agreement(result, design="three"):
            """For each observed value: the model's mean, the standard deviation of one run,
            the distance in standard deviations, and how many of the runs lie inside the
            interval for the mean."""
            rows = []
            for row in result.observed:
                runs = [
                    r["value"]
                    for r in result.results
                    if r["design"] == design and r["statistic"] == row["measure"]
                ]
                mean, sd = statistics.mean(runs), statistics.stdev(runs)
                inside = sum(row["low"] <= value <= row["high"] for value in runs)
                rows.append(
                    (row["measure"], mean, sd, abs(row["value"] - mean) / sd, inside, len(runs))
                )
            return rows


        def test_fixed_inputs_match_the_hand_trace():
            readings = fixed_run()
            assert readings["tasks.pack_order.finished"] == 4
            assert readings["tasks.pack_order.in_progress"] == 5
            assert readings["tasks.pack_order.wait_mean"] == 5 / 7
            assert readings["tasks.pack_order.wait_max"] == 2


        def test_extremes_sensitivity_and_littles_law(tmp_path):
            result = experiment(output=tmp_path)  # a failed check raises CheckFailed
            queue, rate, wait = littles_law(result, "three")
            assert abs(queue - rate * wait) < 0.05 * queue


        if __name__ == "__main__":
            print(fixed_run())
            result = experiment()
            means = {(r["design"], r["statistic"]): r["mean"] for r in result.summary}
            for design in ("one", "ten"):
                print(
                    f"{design}: {means[design, 'tasks.pack_order.finished']:.0f} finished, "
                    f"utilisation {means[design, 'resources.packers.utilization_avg']:.2f}%, "
                    f"mean wait {means[design, 'tasks.pack_order.wait_mean']:.2f} s"
                )
            for design in ("three", "one"):
                queue, rate, wait = littles_law(result, design)
                print(
                    f"{design}: queue {queue:.3f}, {rate:.4f} x {wait:.3f} = {rate * wait:.3f}"
                )
            for row in result.observed:
                print(f"observed {row['measure']}: {row['value']} inside={row['inside']}")
            for measure, mean, sd, distance, inside, runs in agreement(result):
                print(
                    f"{measure}: mean {mean:.2f}, sd {sd:.2f}, distance {distance:.2f} sd, "
                    f"{inside} of {runs} runs inside"
                )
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

        ```csv title="docs/snippets/tutorials/checking_a_model_observed.csv"
        measure,value,unit,population,horizon
        tasks.pack_order.wait_mean,2.6,s,started instances,58 min
        resources.packers.utilization_avg,91.0,percent,time average,58 min
        ```

    === "Low-level"

        ```python title="docs/snippets/tutorials/checking_a_model_low_level.py"
        """The Checking a Model tutorial: checks of the busy hour, written as tests, low-level.

        A run of the shop with fixed inputs is compared with a trace worked by hand. An
        experiment then runs the busy hour of Trusting Results with one, three and ten packers
        and with four packers at a higher rate, checks each against a bound, and places the
        three-packer design beside the values observed in the real shop. Run the checks with:
        pytest checking_a_model_low_level.py
        """

        import logging
        import statistics
        from pathlib import Path

        from desflow import (
            CapacityConfig,
            Check,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            ExperimentSpec,
            LowLevelModel,
            Observed,
            Sampler,
            SimParameter,
            run_experiment,
        )
        from trusting_results_low_level import WARMUP, model, order_generator

        # The imported model logs at INFO; the checks log only their warnings
        logging.getLogger("desflow").setLevel(logging.WARNING)

        HERE = Path(__file__).resolve().parent

        # Three packers; an order arrives every second and takes 4 seconds to pack
        FIXED = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="constant", value=1)},
            service={"packing": DistributionConfig(dist="constant", value=4)},
            resources={"packers": CapacityConfig(current_cap=3, max_cap=10)},
        )


        def fixed_run() -> dict:
            """The statistics of the fixed shop after 10 seconds, without the Shop.stats. prefix."""
            env = DynamicRealtimeEnvironment(factor=0.0)
            env.registry.register_sim_parameter(FIXED)
            env.setup_stats("Shop", "typical", interval=3600)
            packers = DynamicResource(env, "Shop", "packers")
            env.process(order_generator(env, Sampler(seed=42), packers))
            try:
                env.run(until=10)
            finally:
                env.teardown()
            readings = env.stats.readings()
            return {key.removeprefix("Shop.stats."): value for key, value in readings.items()}


        EXPERIMENT = ExperimentSpec(
            experiment="checking-a-model",
            question="Is the busy hour model adequate for choosing the number of packers?",
            # The function that builds the busy hour, and its 2-minute warm-up
            model=LowLevelModel(model, sim_id="Shop"),
            warmup=WARMUP,
            until=3600,
            replications=20,
            seed=42,
            measures=[
                "tasks.pack_order.wait_mean",
                "resources.packers.utilization_avg",
                "resources.packers.queue_length_avg",
            ],
            # One packer cannot keep up, and ten are mostly idle
            variants={
                "three": {},
                "one": {"Shop.resources.packers.current_cap": 1},
                "ten": {"Shop.resources.packers.current_cap": 10},
                # Four packers, at a rate 6% above the estimate
                "four-busier": {
                    "Shop.resources.packers.current_cap": 4,
                    "Shop.arrival.orders.rate": 1.9,
                },
            },
            checks=[
                # One packer is busy all the time: the lower end of the interval is 99.9% or more
                Check(
                    measure="resources.packers.utilization_avg",
                    variant="one",
                    min=99.9,
                ),
                # With ten packers almost no order waits
                Check(measure="tasks.pack_order.wait_mean", variant="ten", max=0.01),
                # Four packers keep the mean wait under half a second at the higher rate
                Check(
                    measure="tasks.pack_order.wait_mean",
                    variant="four-busier",
                    max=0.5,
                ),
            ],
            # Illustrative values for the real shop, which has three packers;
            # a real check reads the shop's own records
            observed=Observed(
                file=str(HERE / "checking_a_model_observed.csv"),
                variant="three",
            ),
            output="results/checking-a-model",
        )


        def experiment(output=None):
            """Runs the checks; raises CheckFailed when one fails, after writing every file."""
            return run_experiment(EXPERIMENT, output=output)


        HORIZON = 3600 - WARMUP  # the measured part of the hour, in seconds


        def littles_law(result, design):
            """The mean queue, and the arrival rate and mean wait whose product it should be."""
            means = {r["statistic"]: r["mean"] for r in result.summary if r["design"] == design}
            rate = means["flows.orders.started"] / HORIZON
            return (
                means["resources.packers.queue_length_avg"],
                rate,
                means["tasks.pack_order.wait_mean"],
            )


        def agreement(result, design="three"):
            """For each observed value: the model's mean, the standard deviation of one run,
            the distance in standard deviations, and how many of the runs lie inside the
            interval for the mean."""
            rows = []
            for row in result.observed:
                runs = [
                    r["value"]
                    for r in result.results
                    if r["design"] == design and r["statistic"] == row["measure"]
                ]
                mean, sd = statistics.mean(runs), statistics.stdev(runs)
                inside = sum(row["low"] <= value <= row["high"] for value in runs)
                rows.append(
                    (row["measure"], mean, sd, abs(row["value"] - mean) / sd, inside, len(runs))
                )
            return rows


        def test_fixed_inputs_match_the_hand_trace():
            readings = fixed_run()
            assert readings["tasks.pack_order.finished"] == 4
            assert readings["tasks.pack_order.in_progress"] == 5
            assert readings["tasks.pack_order.wait_mean"] == 5 / 7
            assert readings["tasks.pack_order.wait_max"] == 2


        def test_extremes_sensitivity_and_littles_law(tmp_path):
            result = experiment(output=tmp_path)  # a failed check raises CheckFailed
            queue, rate, wait = littles_law(result, "three")
            assert abs(queue - rate * wait) < 0.05 * queue


        if __name__ == "__main__":
            print(fixed_run())
            result = experiment()
            means = {(r["design"], r["statistic"]): r["mean"] for r in result.summary}
            for design in ("one", "ten"):
                print(
                    f"{design}: {means[design, 'tasks.pack_order.finished']:.0f} finished, "
                    f"utilisation {means[design, 'resources.packers.utilization_avg']:.2f}%, "
                    f"mean wait {means[design, 'tasks.pack_order.wait_mean']:.2f} s"
                )
            for design in ("three", "one"):
                queue, rate, wait = littles_law(result, design)
                print(
                    f"{design}: queue {queue:.3f}, {rate:.4f} x {wait:.3f} = {rate * wait:.3f}"
                )
            for row in result.observed:
                print(f"observed {row['measure']}: {row['value']} inside={row['inside']}")
            for measure, mean, sd, distance, inside, runs in agreement(result):
                print(
                    f"{measure}: mean {mean:.2f}, sd {sd:.2f}, distance {distance:.2f} sd, "
                    f"{inside} of {runs} runs inside"
                )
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

        ```csv title="docs/snippets/tutorials/checking_a_model_observed.csv"
        measure,value,unit,population,horizon
        tasks.pack_order.wait_mean,2.6,s,started instances,58 min
        resources.packers.utilization_avg,91.0,percent,time average,58 min
        ```
