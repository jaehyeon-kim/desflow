# Choosing Inputs

Packing takes 1.5 seconds on average. Until now most pages gave every order exactly that time. Real orders differ: one is a single book, the next is ten glasses. How the times are spread changes the waits, even when the average is right, and this page shows by how much.

A rule that says which times are likely is a **distribution**. This page runs the busy hour with 3 packers, and tries four distributions for the packing time. All four have the same average of 1.5 seconds:

| Distribution | Where it comes from |
|---|---|
| `constant` | the average alone |
| `triangular` | an expert estimate of the shortest, usual and longest time |
| `empirical` | times measured at the bench |
| `exponential` | often used for the gaps between arrivals, tried here for packing |

---

## Expert Estimates

Without measurements, use an estimate of three values: the shortest time, the usual time and the longest time. A `triangular` distribution takes exactly these:

=== "YAML"

    ```yaml title="docs/snippets/yaml/choosing_inputs.yaml:triangular"
    # An expert's estimate: at least 1 s, usually 1.25 s, at most 2.25 s
    triangular: {dist: triangular, low: 1 s, mode: 1.25 s, high: 2.25 s}
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/choosing_inputs.py:triangular"
    # An expert's estimate: at least 1 s, usually 1.25 s, at most 2.25 s
    app.add_service("triangular", dist="triangular", low=1, mode=1.25, high=2.25)
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/choosing_inputs_low_level.py:triangular"
    # An expert's estimate: at least 1 s, usually 1.25 s, at most 2.25 s
    TRIANGULAR = DistributionConfig(dist="triangular", low=1, mode=1.25, high=2.25)
    ```

Check the average before you use it. It is the sum of the three divided by 3, here (1 + 1.25 + 2.25) ÷ 3 = 1.5 seconds.

**Do not trust the longest time.** People seldom know it, and the longest times cause the longest waits. So run the model again with a longer one. In [Example: Number of Workers](../../run-a-study/compare-designs/number-of-workers.md#check-the-result), 25 minutes in place of 20 raises the mean wait from 5.5 to 9.9 minutes, and three packers may no longer be enough.

---

## Measured Times

Measured times are better than an estimate. An `empirical` distribution takes the list as it is, and each order gets one of the times at random. These 40 are made up for the tutorial and stand for times taken at a bench:

=== "YAML"

    ```yaml title="docs/snippets/yaml/choosing_inputs.yaml:empirical"
    # 40 packing times measured at the bench, in seconds
    empirical:
      dist: empirical
      values: [1.5, 2.5, 2.4, 1.2, 1.3, 1.2, 1.8, 1.4, 2.0, 0.7, 2.7, 1.4, 1.9, 1.4, 1.3,
               1.8, 2.0, 1.4, 1.4, 1.9, 1.1, 0.8, 1.7, 1.1, 0.7, 1.1, 1.2, 0.9, 0.8, 1.5,
               2.1, 1.3, 1.1, 1.7, 1.9, 1.3, 1.8, 2.2, 1.4, 1.1]
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/choosing_inputs.py:empirical"
    # 40 packing times measured at the bench, in seconds
    measured = [
        1.5, 2.5, 2.4, 1.2, 1.3, 1.2, 1.8, 1.4, 2.0, 0.7,
        2.7, 1.4, 1.9, 1.4, 1.3, 1.8, 2.0, 1.4, 1.4, 1.9,
        1.1, 0.8, 1.7, 1.1, 0.7, 1.1, 1.2, 0.9, 0.8, 1.5,
        2.1, 1.3, 1.1, 1.7, 1.9, 1.3, 1.8, 2.2, 1.4, 1.1,
    ]  # fmt: skip
    app.add_service("empirical", dist="empirical", values=measured)
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/choosing_inputs_low_level.py:empirical"
    # 40 packing times measured at the bench, in seconds
    MEASURED = [
        1.5, 2.5, 2.4, 1.2, 1.3, 1.2, 1.8, 1.4, 2.0, 0.7,
        2.7, 1.4, 1.9, 1.4, 1.3, 1.8, 2.0, 1.4, 1.4, 1.9,
        1.1, 0.8, 1.7, 1.1, 0.7, 1.1, 1.2, 0.9, 0.8, 1.5,
        2.1, 1.3, 1.1, 1.7, 1.9, 1.3, 1.8, 2.2, 1.4, 1.1,
    ]  # fmt: skip
    EMPIRICAL = DistributionConfig(dist="empirical", values=MEASURED)
    ```

---

## Compare the Waits

Run the busy hour once with each. Save the files from [Full Files](#full-files) in one folder first:

=== "YAML"

    ```yaml title="docs/snippets/yaml/choosing_inputs.yaml:compare"
    tasks:
      pack_order:
        # The candidate comes from the PACKING variable, empirical when it is not set
        service: ${PACKING:-empirical}
        resource: packers
        payload: {event_type: order_packed}

    # The mean wait of pack_order, published at the end
    stats: {level: typical, interval: 1 h}
    ```

    ```bash
    # The mean wait with each packing-time distribution
    for packing in constant triangular empirical exponential; do
      PACKING=$packing desflow run choosing_inputs.yaml --stdout | grep -E 'pack_order\.wait_mean"' | tail -1
    done
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/choosing_inputs.py:compare"
    # The task packs with the candidate; the mean wait is read at the end
    @app.task(service_id=packing, resource_id="packers")
    def pack_order(task_id):
        return {"event_type": "order_packed"}

    app.with_stats("typical", interval=3600)
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/choosing_inputs_low_level.py:compare"
    def pack_order(env, sampler, packers, packing, task_id):
        """One order, packed with the candidate called `packing`."""
        env.stats.task_queued("pack_order", task_id)
        with packers.request() as request:
            yield request
            env.stats.task_started("pack_order", task_id)
            service = env.registry.get_config(f"Shop.service.{packing}")
            yield env.timeout(sampler.sample(service))
        env.stats.task_finished("pack_order", task_id)
    ```

The mean waits come out in the order constant, triangular, empirical and exponential:

=== "YAML"

    <!-- records: choosing-yaml -->
    ```text
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.wait_mean","value":1.8791946460820799}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.wait_mean","value":1.9465363475526438}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.wait_mean","value":1.8059063505648683}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.wait_mean","value":3.461835405008601}
    ```

=== "Builder"

    ```bash
    python choosing_inputs.py 2>/dev/null
    ```

    <!-- records: choosing-table -->
    ```text
    constant     mean wait  1.88 s
    triangular   mean wait  1.95 s
    empirical    mean wait  1.81 s
    exponential  mean wait  3.46 s
    ```

=== "Low-level"

    ```bash
    python choosing_inputs_low_level.py 2>/dev/null
    ```

    <!-- records: choosing-table -->
    ```text
    constant     mean wait  1.88 s
    triangular   mean wait  1.95 s
    empirical    mean wait  1.81 s
    exponential  mean wait  3.46 s
    ```

![On the left, the four packing distributions: exponential spread from 0 to over 6 seconds, empirical and triangular between 0.5 and 2.75 seconds, constant a line at 1.5; on the right, the mean waits: constant 1.88, triangular 1.95, empirical 1.81 and exponential 3.46 seconds](../../assets/charts/choosing-inputs.png)

The `exponential` stands out: the wait almost doubles, although the packers are exactly as busy as before. Most of its times are short, but a few orders take 5 seconds or more, and everybody behind them waits.

The other three are too close to tell apart from one run. The measured times even seem to give shorter waits than the constant, which would mean that variation helps. To see whether that is luck, run each hour 40 times with other seeds and take the average. [Trusting Results](../studies/trusting-results.md) explains such repeated runs:

=== "YAML"

    ```bash
    desflow run choosing_inputs.yaml --var PACKING=constant --replications 40 --measure tasks.pack_order.wait_mean
    ```

=== "Builder"

    ```python title="docs/snippets/full/choosing-inputs/forty_hours.py:question"
    from choosing_inputs import shop

    from desflow import replicate

    WAIT = ["tasks.pack_order.wait_mean"]
    result = replicate(lambda: shop("constant"), 40, seed=42, until="1 h", measures=WAIT)
    print(result.summary_text())
    ```

=== "Low-level"

    ```python title="docs/snippets/full/choosing-inputs/forty_hours_low_level.py:question"
    from choosing_inputs_low_level import order_generator, params

    from desflow import DynamicResource, LowLevelModel, replicate


    def model(env, sampler):
        env.registry.register_sim_parameter(params())
        packers = DynamicResource(env, "Shop", "packers")
        env.process(order_generator(env, sampler, packers, "constant"))


    shop = LowLevelModel(model, sim_id="Shop")
    WAIT = ["tasks.pack_order.wait_mean"]
    result = replicate(shop, 40, seed=42, until=3600, measures=WAIT)
    print(result.summary_text())
    ```

| Packing time | Spread of the times | One run | Average of 40 runs |
|---|---|---|---|
| constant | none | 1.88 s | 1.91 s |
| triangular | small | 1.95 s | 1.99 s |
| empirical | larger | 1.81 s | 2.10 s |
| exponential | very large | 3.46 s | 3.79 s |

It was luck. Over 40 runs the waits follow the spread: **the more the times vary, the longer orders wait**, with the same average and the same number of packers. [Trusting Results](../studies/trusting-results.md) shows how many runs you need.

---

## Choose the Input

- **You have measured times:** use them, as `empirical`, or fit a distribution to them as the [next page](fit-the-inputs.md) does.
- **You have only an estimate:** use `triangular`, and measure when you can.
- **You have only an average:** do not use it as a `constant` without saying so. It leaves out the variation, so your model promises shorter waits than the shop will have.

---

## Key Takeaways

- Two inputs with the same average can give very different waits. The one that varies more gives longer waits.
- Measured times are best, an expert's three numbers are next, and an average alone makes the result look too good.
- One run cannot separate inputs that are close.

[Queueing Basics](../concepts/queueing-basics.md#variation-lengthens-waits) has the formula behind this, and [Arrivals and Services](../../build-a-model/when-things-happen/arrivals-and-services.md) lists every distribution you can use. If you know a mean and a standard deviation, [`desflow dist`](../../cli/dist.md) turns them into the settings of a distribution.

---

## Full Files

??? example "Compare the Waits"

    === "YAML"

        ```yaml title="docs/snippets/yaml/choosing_inputs.yaml"
        # The Choosing Inputs tutorial: the busy hour with four candidate packing times.
        # Run it once per candidate, and read the mean wait from the last lines:
        #   PACKING=empirical desflow run choosing_inputs.yaml 2>&1 | grep wait_mean
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        resources:
          packers: {current_cap: 3, max_cap: 10}

        arrivals:
          orders: {dist: exponential, rate: 1.8, spawn: pack_order}

        services:
          # Four candidates for packing, each with a mean of 1.5 seconds
          constant: {dist: constant, value: 1.5 s}
          exponential: {dist: exponential, rate: 0.6667}  # 1 / 1.5 s
          # An expert's estimate: at least 1 s, usually 1.25 s, at most 2.25 s
          triangular: {dist: triangular, low: 1 s, mode: 1.25 s, high: 2.25 s}
          # 40 packing times measured at the bench, in seconds
          empirical:
            dist: empirical
            values: [1.5, 2.5, 2.4, 1.2, 1.3, 1.2, 1.8, 1.4, 2.0, 0.7, 2.7, 1.4, 1.9, 1.4, 1.3,
                     1.8, 2.0, 1.4, 1.4, 1.9, 1.1, 0.8, 1.7, 1.1, 0.7, 1.1, 1.2, 0.9, 0.8, 1.5,
                     2.1, 1.3, 1.1, 1.7, 1.9, 1.3, 1.8, 2.2, 1.4, 1.1]

        tasks:
          pack_order:
            # The candidate comes from the PACKING variable, empirical when it is not set
            service: ${PACKING:-empirical}
            resource: packers
            payload: {event_type: order_packed}

        # The mean wait of pack_order, published at the end
        stats: {level: typical, interval: 1 h}

        egress:
          - {type: Console}

        run: {until: 1 h}
        ```

    === "Builder"

        ```python title="docs/snippets/tutorials/choosing_inputs.py"
        """The Choosing Inputs tutorial: the busy hour with four candidate packing times.

        Each candidate has a mean of 1.5 seconds. The script runs the busy hour once per
        candidate, unpaced, and prints the mean wait of each run.
        """

        from desflow import SimulationContext

        CANDIDATES = ["constant", "triangular", "empirical", "exponential"]


        def shop(packing: str) -> SimulationContext:
            """The busy hour with 3 packers, packing with the service called `packing`."""
            app = (
                SimulationContext(sim_id="Shop", factor=0, random_seed=42)
                .add_resource("packers", current_cap=3, max_cap=10)
                # Each order starts the task pack_order
                .add_arrival("orders", dist="exponential", rate=1.8, spawn="pack_order")
                # Four candidates for packing, each with a mean of 1.5 seconds
                .add_service("constant", dist="constant", value=1.5)
                .add_service("exponential", dist="exponential", rate=0.6667)  # 1 / 1.5 s
            )
            # An expert's estimate: at least 1 s, usually 1.25 s, at most 2.25 s
            app.add_service("triangular", dist="triangular", low=1, mode=1.25, high=2.25)
            # 40 packing times measured at the bench, in seconds
            measured = [
                1.5, 2.5, 2.4, 1.2, 1.3, 1.2, 1.8, 1.4, 2.0, 0.7,
                2.7, 1.4, 1.9, 1.4, 1.3, 1.8, 2.0, 1.4, 1.4, 1.9,
                1.1, 0.8, 1.7, 1.1, 0.7, 1.1, 1.2, 0.9, 0.8, 1.5,
                2.1, 1.3, 1.1, 1.7, 1.9, 1.3, 1.8, 2.2, 1.4, 1.1,
            ]  # fmt: skip
            app.add_service("empirical", dist="empirical", values=measured)

            # The task packs with the candidate; the mean wait is read at the end
            @app.task(service_id=packing, resource_id="packers")
            def pack_order(task_id):
                return {"event_type": "order_packed"}

            app.with_stats("typical", interval=3600)

            return app


        def mean_wait(packing: str) -> float:
            """Runs the busy hour with one candidate and returns the mean wait."""
            app = shop(packing)
            app.run(until="1 h")
            return app.env.stats.readings()["Shop.stats.tasks.pack_order.wait_mean"]


        if __name__ == "__main__":
            for packing in CANDIDATES:
                print(f"{packing:<12} mean wait {mean_wait(packing):5.2f} s")
        ```

    === "Low-level"

        ```python title="docs/snippets/tutorials/choosing_inputs_low_level.py"
        """The Choosing Inputs tutorial: the busy hour with four candidate packing times.

        Each candidate has a mean of 1.5 seconds. The script runs the busy hour once per
        candidate, unpaced, and prints the mean wait of each run.
        """

        from desflow import (
            CapacityConfig,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            Sampler,
            SimParameter,
        )

        CANDIDATES = ["constant", "triangular", "empirical", "exponential"]
        # An expert's estimate: at least 1 s, usually 1.25 s, at most 2.25 s
        TRIANGULAR = DistributionConfig(dist="triangular", low=1, mode=1.25, high=2.25)
        # 40 packing times measured at the bench, in seconds
        MEASURED = [
            1.5, 2.5, 2.4, 1.2, 1.3, 1.2, 1.8, 1.4, 2.0, 0.7,
            2.7, 1.4, 1.9, 1.4, 1.3, 1.8, 2.0, 1.4, 1.4, 1.9,
            1.1, 0.8, 1.7, 1.1, 0.7, 1.1, 1.2, 0.9, 0.8, 1.5,
            2.1, 1.3, 1.1, 1.7, 1.9, 1.3, 1.8, 2.2, 1.4, 1.1,
        ]  # fmt: skip
        EMPIRICAL = DistributionConfig(dist="empirical", values=MEASURED)


        def params() -> SimParameter:
            """The busy hour with 3 packers and the four candidates."""
            return SimParameter(
                sim_id="Shop",
                arrival={"orders": DistributionConfig(dist="exponential", rate=1.8)},
                # Four candidates for packing, each with a mean of 1.5 seconds
                service={
                    "constant": DistributionConfig(dist="constant", value=1.5),
                    "exponential": DistributionConfig(dist="exponential", rate=0.6667),
                    "triangular": TRIANGULAR,
                    "empirical": EMPIRICAL,
                },
                resources={"packers": CapacityConfig(current_cap=3, max_cap=10)},
            )


        def pack_order(env, sampler, packers, packing, task_id):
            """One order, packed with the candidate called `packing`."""
            env.stats.task_queued("pack_order", task_id)
            with packers.request() as request:
                yield request
                env.stats.task_started("pack_order", task_id)
                service = env.registry.get_config(f"Shop.service.{packing}")
                yield env.timeout(sampler.sample(service))
            env.stats.task_finished("pack_order", task_id)


        def order_generator(env, sampler, packers, packing):
            arrival = env.registry.get_config("Shop.arrival.orders")
            task_id = 0
            while True:
                yield env.timeout(sampler.sample(arrival))
                env.process(pack_order(env, sampler, packers, packing, task_id))
                task_id += 1


        def mean_wait(packing: str) -> float:
            """Runs the busy hour with one candidate and returns the mean wait."""
            env = DynamicRealtimeEnvironment(factor=0)
            env.registry.register_sim_parameter(params())
            env.setup_stats("Shop", "typical", interval=3600)
            packers = DynamicResource(env, "Shop", "packers")
            env.process(order_generator(env, Sampler(seed=42), packers, packing))
            try:
                env.run(until=3600)
            finally:
                env.teardown()
            return env.stats.readings()["Shop.stats.tasks.pack_order.wait_mean"]


        if __name__ == "__main__":
            for packing in CANDIDATES:
                print(f"{packing:<12} mean wait {mean_wait(packing):5.2f} s")
        ```

??? example "Compare the Waits: 40 Runs"

    === "YAML"

        The command on the page needs only the model above.

    === "Builder"

        ```python title="docs/snippets/full/choosing-inputs/forty_hours.py"
        """Run the hour with constant packing times 40 times, each with another seed.

        Run it with: python forty_hours.py
        """

        from choosing_inputs import shop

        from desflow import replicate

        WAIT = ["tasks.pack_order.wait_mean"]
        result = replicate(lambda: shop("constant"), 40, seed=42, until="1 h", measures=WAIT)
        print(result.summary_text())
        ```

    === "Low-level"

        ```python title="docs/snippets/full/choosing-inputs/forty_hours_low_level.py"
        """Run the hour with constant packing times 40 times, each with another seed.

        Run it with: python forty_hours_low_level.py
        """

        from choosing_inputs_low_level import order_generator, params

        from desflow import DynamicResource, LowLevelModel, replicate


        def model(env, sampler):
            env.registry.register_sim_parameter(params())
            packers = DynamicResource(env, "Shop", "packers")
            env.process(order_generator(env, sampler, packers, "constant"))


        shop = LowLevelModel(model, sim_id="Shop")
        WAIT = ["tasks.pack_order.wait_mean"]
        result = replicate(shop, 40, seed=42, until=3600, measures=WAIT)
        print(result.summary_text())
        ```
