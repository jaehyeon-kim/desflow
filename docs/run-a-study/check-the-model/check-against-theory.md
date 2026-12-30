# Check Against Theory

Queueing theory has exact formulas for simple queues. A model that is first built as a simple queue can be compared with them. When the two agree, the model computes what it describes. When they differ, look for a mistake in the model.

---

## Before You Start

- [Queueing Basics](../../learn/concepts/queueing-basics.md) explains the formulas.
- `desflow explain` reads a blueprint or a builder file. It cannot read a low-level model, so measure that one with [`desflow run --replications`](../../cli/run.md) and compare the results with the formulas.

---

## Steps

### Build a Queue the Formulas Describe

The formulas need a plain queue: gaps and packing times are exponential, all orders wait in one queue until served, and nothing changes during the run. This shop is one, called [M/M/1](../../learn/concepts/queueing-basics.md#kendalls-notation). An order comes every 1.33 seconds on average (`rate: 0.75`), and packing takes 1 second on average. So the packer is busy 75% of the time:

=== "YAML"

    ```yaml title="docs/snippets/yaml/check_against_theory.yaml:shop" hl_lines="5 12 16 20"
    simulation:
      sim_id: Shop
      factor: 0
      random_seed: 42
      warmup: 2000  # seconds left out of every measure, while the queue fills

    arrivals:
      # An order every 1.33 s on average (rate 0.75) with one packer; RATE=1.5 with
      # PACKERS=2
      orders:
        dist: exponential
        rate: ${RATE:-0.75}
        spawn: pack_order

    services:
      packing: {dist: exponential, rate: 1}  # 1 second on average

    resources:
      packers:
        current_cap: ${PACKERS:-1}
        max_cap: 4

    tasks:
      pack_order:
        service: packing
        resource: packers
        payload: {event_type: order_packed}

    run: {until: 20000}
    ```

=== "Builder"

    ```python title="docs/snippets/guides/check_against_theory_shop.py:shop"
    # An order every 1.33 s on average (rate 0.75) with one packer; RATE=1.5 with PACKERS=2
    rate = float(os.environ.get("RATE", "0.75"))
    packers = int(os.environ.get("PACKERS", "1"))

    app = (
        # warmup: seconds left out of every measure, while the queue fills
        SimulationContext(sim_id="Shop", factor=0, random_seed=42, warmup=2000)
        .add_arrival("orders", dist="exponential", rate=rate, spawn="pack_order")
        .add_service("packing", dist="exponential", rate=1)  # 1 second on average
        .add_resource("packers", current_cap=packers, max_cap=4)
    )


    @app.task(service_id="packing", resource_id="packers")
    def pack_order(task_id):
        return {"event_type": "order_packed"}
    ```

=== "Low-level"

    ```python title="docs/snippets/guides/check_against_theory_low_level.py:shop"
    # An order every 1.33 s on average (rate 0.75) with one packer; RATE=1.5 with PACKERS=2
    RATE = float(os.environ.get("RATE", "0.75"))
    PACKERS = int(os.environ.get("PACKERS", "1"))
    PARAMS = SimParameter(
        sim_id="Shop",
        arrival={"orders": DistributionConfig(dist="exponential", rate=RATE)},
        # 1 second on average
        service={"packing": DistributionConfig(dist="exponential", rate=1)},
        resources={"packers": CapacityConfig(current_cap=PACKERS, max_cap=4)},
    )


    def pack_order(env, sampler, packers, number):
        """One order: wait for a packer, then hold the packer while packing."""
        env.stats.task_queued("pack_order", number)
        with packers.request() as request:
            yield request
            env.stats.task_started("pack_order", number)
            packing = env.registry.get_config("Shop.service.packing")
            yield env.timeout(sampler.sample(packing))
        env.stats.task_finished("pack_order", number)


    def orders(env, sampler, packers):
        """Starts one pack_order after each gap."""
        gaps = env.registry.get_config("Shop.arrival.orders")
        number = 0
        while True:
            yield env.timeout(sampler.sample(gaps))
            env.process(pack_order(env, sampler, packers, number))
            number += 1


    def model(env, sampler):
        """Builds the shop in the environment it is given, and returns its arrivals."""
        env.registry.register_sim_parameter(PARAMS)
        packers = DynamicResource(env, "Shop", "packers")
        return [env.process(orders(env, sampler, packers))]


    # warmup: seconds left out of every measure, while the queue fills
    app = SimulationContext(sim_id="Shop", factor=0, random_seed=42, warmup=2000)
    app.add_low_level(model)
    ```

The formulas need only three numbers: the arrival rate, the packing rate and the number of packers. The warm-up leaves out the first 2,000 seconds, while the queue is still filling. `RATE` and `PACKERS` change the shop from outside.

First work out the mean wait by hand. For one packer it is ρ ÷ (1 − ρ) × the mean packing time, where ρ is how busy the packer is. For more packers there is a longer formula, [Erlang C](../../learn/concepts/queueing-basics.md#several-packers):

```python title="docs/snippets/guides/check_against_theory.py:by-hand"
load = rate * service  # packers' worth of work arriving each second
utilisation = load / packers
if packers == 1:
    return utilisation / (1 - utilisation) * service  # M/M/1
# M/M/c: Erlang C, the chance that every packer is busy, over (c / service - rate)
last = load**packers / math.factorial(packers) / (1 - utilisation)
busy = last / (sum(load**k / math.factorial(k) for k in range(packers)) + last)
return busy / (packers / service - rate)
```

One packer: 0.75 ÷ 0.25 × 1 = 3 seconds. Two packers with twice the orders: 1.286 seconds.

### Verify the Model

`desflow explain` works out the same numbers from your file. With `--verify` it also runs the model, here ten times, and compares. A number differs when it is outside the [95% interval](../../learn/concepts/output-analysis.md#interval-and-half-width) of the runs and more than 1% off. With one run, it differs when it is more than 10% off:

=== "YAML"

    ```bash
    desflow explain check_against_theory.yaml --verify --replications 10
    ```

=== "Builder"

    For a builder file, also say when each run ends:

    ```bash
    desflow explain check_against_theory_shop.py --verify --replications 10 --until 20000
    ```

=== "Low-level"

    `explain` cannot read a low-level model, so measure it, and compare the results with the values worked out by hand:

    ```bash
    desflow run check_against_theory_low_level.py --replications 10 --until 20000
    ```

    `resources.packers.utilization_avg` is 75.02 ± 0.76 percent, `resources.packers.queue_length_avg` is 2.267 ± 0.177, and `tasks.pack_order.wait_mean` is 3.02 ± 0.217.

The YAML and the Builder file are the same model with the same seed, so `explain` prints the same tables for both:

<!-- records: theory-one -->
```text
Shop
`-- orders (arrival, rate 0.75/s)
    `-- spawn -> pack_order (task, rate 0.75/s)
        +-- uses packers (resource)
        `-- next (share 1) -> exit
Resources
+--------------------------------------------------+
| resource |    λ | μ | c |    ρ | Wq | L | status |
|----------+------+---+---+------+----+---+--------|
| packers  | 0.75 | 1 | 1 | 0.75 |  3 | 3 | OK     |
+--------------------------------------------------+
packers by units
+---------------------+
| c |      ρ | status |
|---+--------+--------|
| 1 |   0.75 | OK     |
| 2 |  0.375 | OK     |
| 3 |   0.25 | OK     |
| 4 | 0.1875 | OK     |
+---------------------+
Bottleneck: packers
Hints for utilisation 0.85:
  packers with 1 unit: utilisation 0.75, at most 0.85
  packers with 1 unit: utilisation 0.85 at a request every 1.18 seconds (51 a minute, 0.85 a second)
Verify: 10 runs to 20000 s, seed 42
+---------------------------------------------------------------------+
| node       | measure      | analysis | measured |        ± | result |
|------------+--------------+----------+----------+----------+--------|
| packers    | utilization  |     0.75 |   0.7502 | 0.007597 | agrees |
| packers    | queue_length |     2.25 |    2.267 |   0.1765 | agrees |
| pack_order | wait         |        3 |     3.02 |   0.2166 | agrees |
| orders     | throughput   |     0.75 |   0.7501 | 0.005283 | agrees |
+---------------------------------------------------------------------+
--verify checks the implementation against the queueing analysis where it applies; it does not show that the model is close enough to the real system
```

All four agree: how busy the packer is, the length of the queue, the mean wait of 3 seconds, and the number of orders. Now two packers and twice the orders. `desflow explain` has no `--var`, so the values stand in front of the command:

=== "YAML"

    ```bash
    PACKERS=2 RATE=1.5 desflow explain check_against_theory.yaml --verify --replications 10
    ```

=== "Builder"

    ```bash
    PACKERS=2 RATE=1.5 desflow explain check_against_theory_shop.py --verify --replications 10 --until 20000
    ```

=== "Low-level"

    ```bash
    PACKERS=2 RATE=1.5 desflow run check_against_theory_low_level.py --replications 10 --until 20000
    ```

<!-- records: theory-two -->
```text
Verify: 10 runs to 20000 s, seed 42
+---------------------------------------------------------------------+
| node       | measure      | analysis | measured |        ± | result |
|------------+--------------+----------+----------+----------+--------|
| packers    | utilization  |     0.75 |   0.7488 | 0.005598 | agrees |
| packers    | queue_length |    1.929 |    1.912 |   0.1241 | agrees |
| pack_order | wait         |    1.286 |    1.274 |   0.0761 | agrees |
| orders     | throughput   |      1.5 |      1.5 | 0.008894 | agrees |
+---------------------------------------------------------------------+
--verify checks the implementation against the queueing analysis where it applies; it does not show that the model is close enough to the real system
```

You can do this from Python too, with `analyze(verify=True)`. This function prints each comparison:

```python title="docs/snippets/guides/check_against_theory.py:show"
def show(explanation):
    """Prints each pair of the verification: the formula's value and the runs'."""
    for c in explanation.verification.comparisons:
        result = "differs" if c.differs else "agrees"
        print(
            f"{c.node} {c.measure}: analysis {c.analytical:.3f}, "
            f"runs {c.measured:.3f} ± {c.half_width:.3f}, {result}"
        )
```

Load the model from its file, and pass the result to `show`. It must be a file, because each run needs a new copy of the model:

=== "YAML"

    ```python title="docs/snippets/guides/check_against_theory.py:verify"
    app = SimulationContext.from_yaml(BLUEPRINT)
    explanation = app.analyze(verify=True, replications=10)  # until from run.until
    show(explanation)
    ```

=== "Builder"

    ```python title="docs/snippets/guides/check_against_theory.py:verify-builder"
    app = load_context(HERE, "check_against_theory_shop.py")
    explanation = app.analyze(verify=True, until=20000, replications=10)
    show(explanation)
    ```

=== "Low-level"

    `analyze` cannot read a low-level model. [`replicate`](../repeat-the-run/number-of-runs-and-warm-up.md) measures it from Python.

<!-- records: theory-python -->
```text
packers utilization: analysis 0.750, runs 0.750 ± 0.008, agrees
packers queue_length: analysis 2.250, runs 2.267 ± 0.177, agrees
pack_order wait: analysis 3.000, runs 3.020 ± 0.217, agrees
orders throughput: analysis 0.750, runs 0.750 ± 0.005, agrees
```

**For a CI job**, `--json` gives the result as JSON. This command prints `true` and exits with 0 when everything agrees, and with 1 when something differs:

=== "YAML"

    ```bash
    # Exit with an error when any reading differs from its formula
    desflow explain check_against_theory.yaml --verify --replications 10 --json | jq -e '[.verification.comparisons[] | select(.differs)] | length == 0'
    ```

=== "Builder"

    ```bash
    # Exit with an error when any reading differs from its formula
    desflow explain check_against_theory_shop.py --verify --replications 10 --until 20000 --json | jq -e '[.verification.comparisons[] | select(.differs)] | length == 0'
    ```

=== "Low-level"

    Write the comparison as a test for pytest, as [Test a Model](test-a-model.md) does.

To find the bottleneck of a model with several tasks or with opening hours, read [desflow explain](../../cli/explain.md#read-a-network-of-tasks).

### Limits of the Formulas

`explain` gives a wait only where a formula exists, and otherwise says why not. Two packers who always need exactly 1 second are an example without a formula:

=== "YAML"

    ```yaml title="docs/snippets/yaml/check_against_theory_constant.yaml:unsupported"
    simulation: {sim_id: Shop, factor: 0}

    arrivals:
      orders: {dist: exponential, rate: 1.5, spawn: pack_order}

    services:
      packing: {dist: constant, value: 1 s}

    resources:
      packers: {current_cap: 2, max_cap: 4}

    tasks:
      pack_order:
        service: packing
        resource: packers
        payload: {event_type: order_packed}
    ```

    `desflow explain check_against_theory_constant.yaml` prints the reason under `Not estimated`.

=== "Builder"

    ```python title="docs/snippets/guides/check_against_theory.py:unsupported"
    app = SimulationContext(sim_id="Shop", factor=0)
    app.add_arrival("orders", dist="exponential", rate=1.5, spawn="pack_order")
    app.add_service("packing", dist="constant", value=1)
    app.add_resource("packers", current_cap=2, max_cap=4)
    app.task("packing", "packers", name="pack_order")(lambda task_id: {})
    packers = app.analyze().resources[0]
    print(f"utilisation {packers.utilization}, status {packers.status}")
    print(f"wait: {packers.wait_reason}")
    ```

=== "Low-level"

    `explain` cannot read a low-level model.

<!-- records: theory-unsupported -->
```text
utilisation 0.75, status OK
wait: no closed formula for c > 1 with non-exponential times; run --verify to measure it
```

How busy the packers are is still known, because that needs only the rates.

[Models Without Formulas](../../cli/explain.md#models-without-formulas) lists everything that leaves a value out, such as patience, breakdowns and priorities.

A task without a rate leaves its resources without a utilisation, and they cannot be the bottleneck. With one packer and gaps that are not exponential, `explain` gives the wait as an estimate, from [Kingman's formula](../../learn/concepts/queueing-basics.md#variation-lengthens-waits). `--verify` does not compare it, because a correct model may differ from an estimate.

**Without a formula,** `--verify` still runs the model and prints what it measures, with `not compared` where there is no formula. Use replications and look at the interval, as [Checking a Model](../../learn/studies/checking-a-model.md) does.

---

## Check the Result

Every line says `agrees` for the shop above. To run the script, save its files from [Full Files](#full-files) in one folder and run `python check_against_theory.py`.

**If a line says `differs`,** look at the model first: a wrong rate or unit, a task that keeps its resource too long, or a route that leads elsewhere.

It can also be chance. The interval misses a correct value about 1 time in 20. So before you search, run it again with more [replications](../../learn/concepts/output-analysis.md#replications), a longer `until` or another seed.

**If all agree,** the program computes what you wrote down. It does not show that the model is close to the real system, for which you need measured data. See [Checking a Model](../../learn/studies/checking-a-model.md).

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/yaml/check_against_theory.yaml"
        # Check Against Theory: a shop the queueing formulas describe exactly. Gaps and
        # packing times are exponential, one queue, no limits, nothing changes during the run.
        # Check it with: desflow explain check_against_theory.yaml --verify --replications 10
        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          warmup: 2000  # seconds left out of every measure, while the queue fills

        arrivals:
          # An order every 1.33 s on average (rate 0.75) with one packer; RATE=1.5 with
          # PACKERS=2
          orders:
            dist: exponential
            rate: ${RATE:-0.75}
            spawn: pack_order

        services:
          packing: {dist: exponential, rate: 1}  # 1 second on average

        resources:
          packers:
            current_cap: ${PACKERS:-1}
            max_cap: 4

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload: {event_type: order_packed}

        run: {until: 20000}

        egress:
          - {type: Console}
        ```

        ```yaml title="docs/snippets/yaml/check_against_theory_constant.yaml"
        # Check Against Theory: two packers whose packing always takes 1 second, which no
        # closed formula describes.
        # Check it with: desflow explain check_against_theory_constant.yaml
        simulation: {sim_id: Shop, factor: 0}

        arrivals:
          orders: {dist: exponential, rate: 1.5, spawn: pack_order}

        services:
          packing: {dist: constant, value: 1 s}

        resources:
          packers: {current_cap: 2, max_cap: 4}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload: {event_type: order_packed}
        ```

        The script works out the waits by hand and verifies both the blueprint and the builder file:

        ```python title="docs/snippets/guides/check_against_theory.py"
        """Check Against Theory: a shop the queueing formulas describe, checked against them.

        check_against_theory.yaml, and check_against_theory_shop.py in the builder, are one
        packer with exponential gaps and packing times. The script works out the wait by hand,
        verifies each form against `explain`'s analysis from Python, and shows a shop the
        formulas do not cover, with the reason.
        """

        import math
        from pathlib import Path

        from desflow import SimulationContext, load_context

        HERE = Path(__file__).resolve().parent
        BLUEPRINT = HERE / "check_against_theory.yaml"


        def by_hand(packers: int, rate: float, service: float = 1.0) -> float:
            """The mean wait in the queue from the M/M/1 and M/M/c formulas."""
            load = rate * service  # packers' worth of work arriving each second
            utilisation = load / packers
            if packers == 1:
                return utilisation / (1 - utilisation) * service  # M/M/1
            # M/M/c: Erlang C, the chance that every packer is busy, over (c / service - rate)
            last = load**packers / math.factorial(packers) / (1 - utilisation)
            busy = last / (sum(load**k / math.factorial(k) for k in range(packers)) + last)
            return busy / (packers / service - rate)


        def show(explanation):
            """Prints each pair of the verification: the formula's value and the runs'."""
            for c in explanation.verification.comparisons:
                result = "differs" if c.differs else "agrees"
                print(
                    f"{c.node} {c.measure}: analysis {c.analytical:.3f}, "
                    f"runs {c.measured:.3f} ± {c.half_width:.3f}, {result}"
                )


        def verify():
            """The blueprint's one packer, verified with 10 runs from Python."""
            app = SimulationContext.from_yaml(BLUEPRINT)
            explanation = app.analyze(verify=True, replications=10)  # until from run.until
            show(explanation)
            return explanation


        def verify_builder():
            """The builder file's one packer, verified with 10 runs from Python."""
            app = load_context(HERE, "check_against_theory_shop.py")
            explanation = app.analyze(verify=True, until=20000, replications=10)
            show(explanation)
            return explanation


        def unsupported():
            """Two packers whose packing always takes 1 second: no formula for the wait."""
            app = SimulationContext(sim_id="Shop", factor=0)
            app.add_arrival("orders", dist="exponential", rate=1.5, spawn="pack_order")
            app.add_service("packing", dist="constant", value=1)
            app.add_resource("packers", current_cap=2, max_cap=4)
            app.task("packing", "packers", name="pack_order")(lambda task_id: {})
            packers = app.analyze().resources[0]
            print(f"utilisation {packers.utilization}, status {packers.status}")
            print(f"wait: {packers.wait_reason}")
            return packers


        if __name__ == "__main__":
            print(f"one packer, an order every 1.33 s (rate 0.75): {by_hand(1, 0.75):.3f} s")
            print(f"two packers at 1.5 orders a second: {by_hand(2, 1.5):.3f} s")
            verify()
            verify_builder()
            unsupported()
        ```

    === "Builder"

        ```python title="docs/snippets/guides/check_against_theory_shop.py"
        """Check Against Theory: the shop of check_against_theory.yaml as a builder file.

        Check it with:
        desflow explain check_against_theory_shop.py --verify --replications 10 --until 20000
        """

        import os

        from desflow import SimulationContext

        # An order every 1.33 s on average (rate 0.75) with one packer; RATE=1.5 with PACKERS=2
        rate = float(os.environ.get("RATE", "0.75"))
        packers = int(os.environ.get("PACKERS", "1"))

        app = (
            # warmup: seconds left out of every measure, while the queue fills
            SimulationContext(sim_id="Shop", factor=0, random_seed=42, warmup=2000)
            .add_arrival("orders", dist="exponential", rate=rate, spawn="pack_order")
            .add_service("packing", dist="exponential", rate=1)  # 1 second on average
            .add_resource("packers", current_cap=packers, max_cap=4)
        )


        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id):
            return {"event_type": "order_packed"}


        if __name__ == "__main__":
            app.run(until=20000)
        ```

        `check_against_theory.py`, in the YAML tab, verifies this file too, with `verify_builder`.

    === "Low-level"

        ```python title="docs/snippets/guides/check_against_theory_low_level.py"
        """Check Against Theory: the shop of check_against_theory.yaml on the low-level API.

        Measure it with:
        desflow run check_against_theory_low_level.py --replications 10 --until 20000
        """

        import os

        from desflow import (
            CapacityConfig,
            DistributionConfig,
            DynamicResource,
            SimParameter,
            SimulationContext,
        )

        # An order every 1.33 s on average (rate 0.75) with one packer; RATE=1.5 with PACKERS=2
        RATE = float(os.environ.get("RATE", "0.75"))
        PACKERS = int(os.environ.get("PACKERS", "1"))
        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=RATE)},
            # 1 second on average
            service={"packing": DistributionConfig(dist="exponential", rate=1)},
            resources={"packers": CapacityConfig(current_cap=PACKERS, max_cap=4)},
        )


        def pack_order(env, sampler, packers, number):
            """One order: wait for a packer, then hold the packer while packing."""
            env.stats.task_queued("pack_order", number)
            with packers.request() as request:
                yield request
                env.stats.task_started("pack_order", number)
                packing = env.registry.get_config("Shop.service.packing")
                yield env.timeout(sampler.sample(packing))
            env.stats.task_finished("pack_order", number)


        def orders(env, sampler, packers):
            """Starts one pack_order after each gap."""
            gaps = env.registry.get_config("Shop.arrival.orders")
            number = 0
            while True:
                yield env.timeout(sampler.sample(gaps))
                env.process(pack_order(env, sampler, packers, number))
                number += 1


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            packers = DynamicResource(env, "Shop", "packers")
            return [env.process(orders(env, sampler, packers))]


        # warmup: seconds left out of every measure, while the queue fills
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42, warmup=2000)
        app.add_low_level(model)

        if __name__ == "__main__":
            app.run(until=20000)
        ```
