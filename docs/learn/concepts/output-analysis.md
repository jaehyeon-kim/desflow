# Output Analysis

Output analysis turns the results of random runs into an estimate with a known uncertainty. Each run gives a different number, because each seed gives different random times. This page explains the methods, with the busy hour of the shop. [Trusting Results](../studies/trusting-results.md) and [Comparing Designs](../studies/comparing-designs.md) show how to do each step.

---

## Terminating or Steady State

A run stands for one of two cases, and they need different treatment:

- **A period with a real start and end**, such as a shop that opens empty at nine and closes at five. This is called **terminating**. The quiet first hour is part of the day, so keep it.
- **A shop that is simply running**, such as the middle of a busy afternoon. This is called **steady state**. The empty start is there only because every simulation has to start somewhere, so leave it out.

The question decides the case, not the model. One model can serve both.

---

## One Run Starts Empty

At the start of a run every packer is free, so the first orders hardly wait. In a steady-state study that makes the average too low. This is called **initialisation bias**. The remedy is a **warm-up**: a time at the start that you leave out of the statistics.

![One run from an empty shop: a warm-up (left out of the statistics), then the measured period, then the end of the run at until](../../assets/diagrams/run-phases.png)

The warm-up must be long enough that the start no longer shows, and not much longer, because the data left out is lost. [`desflow warmup`](../../user-guide/results/replications.md#find-the-warm-up) runs the model with several seeds, averages the runs and finds the time when the average has settled. This is known as Welch's method. For the busy hour it suggests 108 seconds, and the tutorial uses 2 minutes. [Remove the Warm-up](../studies/trusting-results.md#remove-the-warm-up) shows the command and the setting.

Two limits:

- **A long run needs it less.** In a whole hour, two minutes change the mean wait of one run only from 2.01 to 2.05 seconds.
- **It does not help an overloaded model.** When [utilisation](queueing-basics.md#utilisation) is 1 or more, the queue never settles, and no warm-up is long enough.

---

## How Long to Run

- **A period with an end** gives you the length: the day, the shift, the morning. Choose only how many runs.
- **A steady state** has no end, so you choose one. Take a length beside which the warm-up is small, such as ten times the warm-up or more. Rare events need more: if a machine fails once a week, a run of one day says nothing about it.

A longer run and more runs both make the answer more exact. When in doubt, keep the length and add runs, because runs also show how much one period differs from the next.

---

## Replications

One busy hour is one sample, even if it holds 6,000 orders. When the queue is long, many orders in a row wait long. Their waits depend on each other, so they are not independent samples.

Independent samples need several separate hours. A **replication** is the same model run again with other random numbers:

![Four runs, each with its own stream, combine into one mean wait with a 95% interval](../../assets/diagrams/replication-interval.png)

[Trusting Results](../studies/trusting-results.md) runs the busy hour 40 times. The single runs give between 1.52 and 3.05 seconds, and their average is 2.10. A single run could have given 3.05 seconds, with no sign that this hour was unusual.

You choose one seed and desflow makes the others from it, so the same 40 runs come back every time.

---

## Interval and Half-width

The average of 40 runs is closer to the true value than one run, but it still has an error. The interval states how large that error can be.

desflow writes the answer as 2.10 ± 0.10. The 0.10 is the **half-width**, and the range from 2.00 to 2.20 is the **95% interval**. The 95% means this: if you did the whole study many times, with other seeds, about 95 of 100 such ranges would hold the true value.

Two things make the range narrower: runs that are more alike, and more runs. The half-width is t × s ÷ √n, where s is the standard deviation of the runs, which says how far a typical run lies from the average, n is how many runs there are, and t is about 2 (the **Student t quantile**, a little larger when there are few runs). s ÷ √n alone is called the **standard error**.

**Do not count on many intervals at once.** Each is wrong in 1 study of 20. With ten of them, one is quite likely to be wrong. If your decision rests on several, ask for a higher level, such as 99% with `--level 0.99`, or decide before the runs which one counts. A simple rule, the **Bonferroni inequality**, says that five intervals at 99% are all right together in at least 95 of 100 studies.

---

## How Many Replications

The decision sets the number of runs. No fixed number, such as 30, suits every study.

- Decide first how exact the answer must be. If you choose between 2 seconds and half a second, ± 0.3 is plenty.
- Start with 10 runs and look at the ±.
- To make it half as wide, you need about four times as many runs.

Or say what you need and let desflow find the number: [`--precision 0.1`](../../user-guide/results/replications.md#stop-at-a-precision) adds runs until the half-width is 10% of the mean. For the busy hour that takes 20 runs.

Some numbers need more runs than others. After 5 runs you know how busy the packers are to within 2%, and the mean wait only to within 21%. Go by the least certain number that your decision uses.

---

## Which Orders a Reading Covers

When a run stops at a set time, some orders are still in the shop. Whether they are counted changes the average.

[End Conditions](../first-model/end-conditions.md) shows it. Stopped at the hour, 2,386 orders are finished and 175 are left. With a drain, the run goes on until all 2,561 are done. The 175 waited longest of all, so leaving them out makes the mean wait too low.

**Always give the number of orders beside the average.** [Built-in Statistics](../../user-guide/results/statistics.md) lists exactly which orders each number counts, also around the end of a warm-up.

---

## Comparing Designs

To compare two shops, give both the same customers. Otherwise the difference contains the difference between the customers.

So run both designs with the same seeds. Then each pair of runs has the same arrivals. The first packing that starts takes the same time in both, and so does the second, and so on. You look at the difference within each pair. Most of the random variation is the same on both sides and cancels. This is called **common random numbers**, or a paired comparison.

For example, compare packers who need 1.5 seconds and packers who need 1.45. With the same seeds, 20 runs of each show a gain of 0.56 ± 0.05 seconds. If you ignore the pairs, the same runs give only ± 0.14.

??? example "How the two ranges were worked out"

    === "YAML"

        ```yaml title="docs/snippets/yaml/packing_times_experiment.yaml"
        # The Output Analysis page: how much shorter is the wait when each order takes 1.45
        # seconds to pack, and not 1.5?
        # Run it with: desflow experiment packing_times_experiment.yaml
        experiment: packing-times

        question: How much shorter is the mean wait when packing takes 1.45 seconds and not 1.5?

        model: queues_and_capacity.yaml

        until: 1 h

        replications: 20

        seed: 42

        measures: [tasks.pack_order.wait_mean]

        variants:
          slow: {Shop.resources.packers.current_cap: 3}
          fast: {Shop.resources.packers.current_cap: 3, Shop.service.packing.value: 1.45}

        compare:
          - {baseline: slow, variant: fast}
        ```

        The model is the one of [Queues and Capacity](../first-model/queues-and-capacity.md#full-files). Save both files in one folder:

        ```bash
        desflow experiment packing_times_experiment.yaml
        ```

        The experiment runs every design with the same seeds and reports each difference paired by seed. It does not build the unpaired interval, which the Builder tab computes for the comparison.

    === "Builder"

        ```python title="docs/snippets/pages/output_analysis.py:paired"
        def waits(service: float, n: int = 20) -> list[float]:
            """The mean wait of each replication; the same seed gives the same seeds to every design."""
            runs = replicate(lambda: shop(service), n, seed=42, until=3600, measures=[WAIT])
            return runs.values[WAIT]


        def paired_and_unpaired(slow: list[float], fast: list[float]):
            """Half-widths of the difference of the means: paired by seed, and as if independent."""
            n = len(slow)
            paired = interval([a - b for a, b in zip(slow, fast)])
            # Welch's interval: the two designs' variances add, and the degrees of freedom shrink
            va, vb = statistics.variance(slow) / n, statistics.variance(fast) / n
            df = (va + vb) ** 2 / (va**2 / (n - 1) + vb**2 / (n - 1))
            unpaired = t_quantile(0.975, df) * math.sqrt(va + vb)
            return paired, unpaired
        ```

    === "Low-level"

        `replicate` takes a `LowLevelModel` in place of the builder function:

        ```python title="docs/snippets/pages/output_analysis.py:low-level"
        def low_level_shop(service: float) -> LowLevelModel:
            """The same shop, as processes."""

            def pack_order(env, sampler, packers, task_id):
                env.stats.task_queued("pack_order", task_id)
                with packers.request() as request:
                    yield request
                    env.stats.task_started("pack_order", task_id)
                    yield env.timeout(
                        sampler.sample(env.registry.get_config("Shop.service.packing"))
                    )
                env.stats.task_finished("pack_order", task_id)

            def orders(env, sampler, packers):
                gap = env.registry.get_config("Shop.arrival.orders")
                for task_id in itertools.count():
                    yield env.timeout(sampler.sample(gap))
                    env.process(pack_order(env, sampler, packers, task_id))

            def model(env, sampler):
                env.registry.register_sim_parameter(
                    SimParameter(
                        sim_id="Shop",
                        arrival={"orders": DistributionConfig(dist="exponential", rate=1.8)},
                        service={"packing": DistributionConfig(dist="constant", value=service)},
                        resources={"packers": CapacityConfig(current_cap=3, max_cap=10)},
                    )
                )
                env.process(orders(env, sampler, DynamicResource(env, "Shop", "packers")))

            return LowLevelModel(model, sim_id="Shop")


        def low_level_waits(service: float, n: int = 20) -> list[float]:
            """The mean wait of each replication, for paired_and_unpaired of the Builder tab."""
            runs = replicate(low_level_shop(service), n, seed=42, until=3600, measures=[WAIT])
            return runs.values[WAIT]
        ```

It works only while both designs use the random numbers for the same things. desflow helps with that: each arrival and each service has [numbers of its own](../first-model/randomness-and-seeds.md), so an extra step in one design does not disturb the rest. The file `comparisons.csv` of an [experiment](../../user-guide/results/experiments.md) names anything that only one design used.

Read the range of the difference. If it does not hold zero, one design is better: chance alone would rarely give such a range.

---

## Busy Hour Figures

The pages of this section give several numbers for the mean wait of the busy hour with three packers. They differ in the packing times, in the number of runs and in the warm-up:

??? note "Each figure, its pages and how it was run"

    | Mean wait (s) | Pages | How it was run |
    |---|---|---|
    | 1.88 | [Queues and Capacity](../first-model/queues-and-capacity.md), [Choosing Inputs](../inputs/choosing-inputs.md), [Queueing Basics](queueing-basics.md) | one run, constant packing |
    | 1.95 | [Choosing Inputs](../inputs/choosing-inputs.md) | one run, the expert's estimate |
    | 1.81 | [Choosing Inputs](../inputs/choosing-inputs.md) | one run, the measured times |
    | 3.46 | [Choosing Inputs](../inputs/choosing-inputs.md) | one run, exponential packing |
    | 2.01 | [Measuring a Run](../first-model/measuring-a-run.md), [Trusting Results](../studies/trusting-results.md), [Output Analysis](output-analysis.md) | one run, the same times. The service has another name there, so its [random numbers](../first-model/randomness-and-seeds.md#add-returns) differ. The mean of the 5 runs on Trusting Results is 2.01 too |
    | 2.05 | [Trusting Results](../studies/trusting-results.md), [Output Analysis](output-analysis.md) | the same run, with a 2-minute warm-up |
    | 1.91 | [Choosing Inputs](../inputs/choosing-inputs.md), [Queueing Basics](queueing-basics.md) | 40 runs, constant packing |
    | 1.99 | [Choosing Inputs](../inputs/choosing-inputs.md), [Queueing Basics](queueing-basics.md) | 40 runs, the expert's estimate |
    | 3.79 | [Choosing Inputs](../inputs/choosing-inputs.md), [Queueing Basics](queueing-basics.md) | 40 runs, exponential packing |
    | 1.93 | [Common Mistakes](common-mistakes.md) | 10 runs, constant packing |
    | 2.06 | [Queueing Basics](queueing-basics.md) | 10 runs of 20,000 seconds, constant packing, without the first 2,000 seconds |
    | 2.15 | [Trusting Results](../studies/trusting-results.md), [Comparing Designs](../studies/comparing-designs.md), [Parameter Sweeps](../studies/parameter-sweeps.md), [Checking a Model](../studies/checking-a-model.md), [Checking and Validating](checking-and-validating.md), [Queueing Basics](queueing-basics.md) | 10 or 20 runs, the measured times, 2-minute warm-up |
    | 2.10 | [Trusting Results](../studies/trusting-results.md), [Choosing Inputs](../inputs/choosing-inputs.md), [Fitting the Inputs](../inputs/fit-the-inputs.md), [Queueing Basics](queueing-basics.md), [Output Analysis](output-analysis.md), [A Simulation Study](a-simulation-study.md) | 40 runs, the measured times, with or without the warm-up |
    | 2.11 | [Fitting the Inputs](../inputs/fit-the-inputs.md) | 40 runs, the fitted gamma, 2-minute warm-up |
    | 2.58 | [Fitting the Inputs](../inputs/fit-the-inputs.md) | 40 runs, the fitted triangular, 2-minute warm-up |

Every run is one hour with 1.8 orders a second and the seed 42, or seeds made from 42, unless the row says something else.

---

## Key Takeaways

- Decide whether the empty start belongs to your question. If not, leave it out with a warm-up.
- One run is one sample. Run many, and give the average with its ±.
- Let the decision set the number of runs.
- Give the number of orders beside every average.
- Compare designs with the same seeds, and read the range of the difference.

[Readiness and Reporting](readiness-and-reporting.md) lists what to tell others about your result.

---

## Full Files

??? example "Queues and Capacity"

    === "YAML"

        ```yaml title="docs/snippets/yaml/queues_and_capacity.yaml"
        # The Queues and Capacity tutorial: the shop in its busy hour, as a blueprint.
        # Run it once per number of packers, and read the mean wait from the last lines:
        #   PACKERS=3 desflow run queues_and_capacity.yaml --stdout | grep wait_mean
        simulation:
          sim_id: Shop
          factor: 0  # unpaced: the hour runs in about a second
          random_seed: 42

        services:
          packing: {dist: constant, value: 1.5 s}

        arrivals:
          # The busy hour: 1.8 orders a second, more than one packer can pack
          orders: {dist: exponential, rate: 1.8, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload: {event_type: order_packed}

        egress:
          - {type: Console}

        run: {until: 1 h}

        resources:
          # The number of packers comes from the PACKERS variable, 1 when it is not set
          packers:
            current_cap: ${PACKERS:-1}
            max_cap: 10

        # The mean wait of pack_order, published once an hour and at the end
        stats: {level: typical, interval: 1 h}
        ```

    === "Builder"

        ```python title="docs/snippets/tutorials/queues_and_capacity.py"
        """The Queues and Capacity tutorial: the shop's busy hour, with the builder.

        Orders arrive at 1.8 a second and each takes 1.5 seconds to pack. `explain` prints
        what `desflow explain` prints for the shop. The script runs the hour once for each
        number of packers, unpaced, and prints the mean wait of each run. `network` is the
        shop with a checker and rework.
        """

        from desflow import Next, SimulationContext
        from desflow.explain import render_terminal

        UNTIL = "1 h"  # the busy hour


        def shop(packers: int) -> SimulationContext:
            """The shop in its busy hour, with `packers` packers."""
            app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)  # unpaced
            app.add_service("packing", dist="constant", value=1.5)
            # The busy hour: 1.8 orders a second, more than one packer can pack. Each
            # order starts the task pack_order.
            app.add_arrival("orders", dist="exponential", rate=1.8, spawn="pack_order")
            app.add_resource("packers", current_cap=packers, max_cap=10)
            # The mean wait of pack_order, kept by the run and read at the end
            app.with_stats("typical", interval=3600)

            @app.task(service_id="packing", resource_id="packers")
            def pack_order(task_id):
                return {"event_type": "order_packed"}

            return app


        app = shop(1)  # desflow explain and desflow check read this one


        def explain(packers: int) -> str:
            """The busy hour with `packers` packers, as `desflow explain` prints it."""
            return render_terminal(shop(packers).analyze())


        def network() -> SimulationContext:
            """The busy shop as a network: packed orders are checked, one in ten packed again."""
            app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            app.add_arrival("orders", dist="exponential", rate=1.6, spawn="pack_order")
            app.add_service("packing", dist="constant", value=1.5)
            app.add_service("checking", dist="exponential", rate=2.5)  # 0.4 s on average
            app.add_resource("packers", current_cap=4, max_cap=10)
            app.add_resource("checkers", current_cap=1, max_cap=4)

            @app.task(service_id="packing", resource_id="packers", next="check_order")
            def pack_order(task_id):
                return {"event_type": "order_packed"}

            # Nine in ten pass; the tenth is packed again
            @app.task(
                service_id="checking",
                resource_id="checkers",
                next=Next(weights={"ship_order": 9, "pack_order": 1}),
            )
            def check_order(task_id):
                return {"event_type": "order_checked"}

            @app.task()
            def ship_order(task_id):
                return {"event_type": "order_shipped"}

            # print(render_terminal(app.analyze())) prints what desflow explain prints
            return app


        def mean_wait(packers: int) -> float:
            """Runs the busy hour with `packers` packers and returns the mean wait."""
            app = shop(packers)
            app.run(until=UNTIL)
            return app.env.stats.readings()["Shop.stats.tasks.pack_order.wait_mean"]


        if __name__ == "__main__":
            for packers in range(1, 5):
                print(f"packers {packers}: mean wait {mean_wait(packers):8.2f} s")
        ```

    === "Low-level"

        ```python title="docs/snippets/tutorials/queues_and_capacity_low_level.py"
        """The Queues and Capacity tutorial: the shop's busy hour, on the low-level API.

        Orders arrive at 1.8 a second and each takes 1.5 seconds to pack. The script runs the
        hour once for each number of packers, unpaced, and prints the mean wait of each run.
        `run_network` is the shop with a checker and rework.
        """

        import itertools

        from desflow import (
            CapacityConfig,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            Next,
            Router,
            Sampler,
            SimParameter,
            Upstream,
        )

        UNTIL = 3600  # the busy hour, in seconds


        def params(packers: int) -> SimParameter:
            """The shop in its busy hour, with `packers` packers."""
            return SimParameter(
                sim_id="Shop",
                service={"packing": DistributionConfig(dist="constant", value=1.5)},
                # The busy hour: 1.8 orders a second, more than one packer can pack
                arrival={"orders": DistributionConfig(dist="exponential", rate=1.8)},
                resources={"packers": CapacityConfig(current_cap=packers, max_cap=10)},
            )


        def pack_order(env, sampler, packers, task_id):
            """One order, which reports each step to the statistics."""
            path_id = "Shop.service.packing"
            env.stats.task_queued("pack_order", task_id)
            with packers.request() as request:
                yield request
                env.stats.task_started("pack_order", task_id)
                yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
            env.stats.task_finished("pack_order", task_id)


        def order_generator(env, sampler, packers):
            arrival = env.registry.get_config("Shop.arrival.orders")
            task_id = 0
            while True:
                yield env.timeout(sampler.sample(arrival))
                env.process(pack_order(env, sampler, packers, task_id))
                task_id += 1


        def run(packers: int, until=UNTIL, factor=0.0):
            """Runs the busy hour with `packers` packers, unpaced, and returns the environment."""
            env = DynamicRealtimeEnvironment(factor=factor)
            env.registry.register_sim_parameter(params(packers))
            # The mean wait of pack_order, kept by the environment and read at the end
            env.setup_stats("Shop", "typical", interval=3600)
            packers_resource = DynamicResource(env, "Shop", "packers")
            sampler = Sampler(seed=42)
            env.process(order_generator(env, sampler, packers_resource))
            try:
                env.run(until=until)
            finally:
                env.teardown()
            return env


        NETWORK = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=1.6)},
            service={
                "packing": DistributionConfig(dist="constant", value=1.5),
                # One check takes 0.4 s on average
                "checking": DistributionConfig(dist="exponential", rate=2.5),
            },
            resources={
                "packers": CapacityConfig(current_cap=4, max_cap=10),
                "checkers": CapacityConfig(current_cap=1, max_cap=4),
            },
        )
        # Each task's service and resource, and the task after it
        STEPS = {
            "pack_order": ("packing", "packers", Router("check_order")),
            # Nine in ten pass; the tenth is packed again
            "check_order": (
                "checking",
                "checkers",
                Router(Next(weights={"ship_order": 9, "pack_order": 1})),
            ),
            "ship_order": (None, None, Router(None)),
        }


        def step(env, sampler, shop, name, entity, counters):
            """One task of an order, then the task its router chooses."""
            service, resource, router = STEPS[name]
            task_id = next(counters[name])
            if resource is None:
                env.stats.task_finished(name, task_id)
            else:
                env.stats.task_queued(name, task_id)
                with shop[resource].request() as request:
                    yield request
                    env.stats.task_started(name, task_id)
                    config = env.registry.get_config(f"Shop.service.{service}")
                    yield env.timeout(sampler.sample(config))
                env.stats.task_finished(name, task_id)
            following = router.choose(Upstream(task_id, entity, {}, {}), env)
            if following is None:
                env.stats.flow_finished("orders")
            else:
                yield from step(env, sampler, shop, following, entity, counters)


        def network_orders(env, sampler, shop, counters):
            arrival = env.registry.get_config("Shop.arrival.orders")
            for number in itertools.count(1):
                yield env.timeout(sampler.sample(arrival))
                env.stats.flow_started("orders")
                env.process(
                    step(env, sampler, shop, "pack_order", f"orders-{number}", counters)
                )


        def run_network(until=UNTIL):
            """Runs the network for the hour, unpaced, and returns the environment."""
            env = DynamicRealtimeEnvironment(factor=0.0)
            env.registry.register_sim_parameter(NETWORK)
            env.setup_stats("Shop", "typical", interval=3600)
            shop = {
                name: DynamicResource(env, "Shop", name) for name in ("packers", "checkers")
            }
            sampler = Sampler(seed=42)
            # Weights draw from the routing task's own sequence, as the builder's do
            STEPS["check_order"][2].rng = sampler.generator("route.check_order")
            counters = {name: itertools.count() for name in STEPS}
            env.process(network_orders(env, sampler, shop, counters))
            try:
                env.run(until=until)
            finally:
                env.teardown()
            return env


        def mean_wait(packers: int) -> float:
            """Runs the busy hour with `packers` packers and returns the mean wait."""
            env = run(packers)
            return env.stats.readings()["Shop.stats.tasks.pack_order.wait_mean"]


        if __name__ == "__main__":
            for packers in range(1, 5):
                print(f"packers {packers}: mean wait {mean_wait(packers):8.2f} s")
        ```

??? example "Comparing Designs"

    ```yaml title="docs/snippets/yaml/packing_times_experiment.yaml"
    # The Output Analysis page: how much shorter is the wait when each order takes 1.45
    # seconds to pack, and not 1.5?
    # Run it with: desflow experiment packing_times_experiment.yaml
    experiment: packing-times

    question: How much shorter is the mean wait when packing takes 1.45 seconds and not 1.5?

    model: queues_and_capacity.yaml

    until: 1 h

    replications: 20

    seed: 42

    measures: [tasks.pack_order.wait_mean]

    variants:
      slow: {Shop.resources.packers.current_cap: 3}
      fast: {Shop.resources.packers.current_cap: 3, Shop.service.packing.value: 1.45}

    compare:
      - {baseline: slow, variant: fast}
    ```

??? example "output_analysis.py"

    ```python title="docs/snippets/pages/output_analysis.py"
    """The runnable check of the Output Analysis page.

    The busy hour with three packers, packing in 1.5 s and in 1.45 s, 20 replications each,
    run with the same seeds. The same 40 runs give two intervals for the difference of the mean waits:
    one that pairs the runs by seed, and one that treats the two designs as independent. The
    `__main__` block prints both and asserts that the paired one is less than half as wide, and
    the difference 0.69 s and the half-widths 0.12 s and 0.29 s that the page quotes. Every run is unpaced, and the file takes a few seconds.
    """

    import itertools
    import math
    import statistics

    from desflow import (
        CapacityConfig,
        DistributionConfig,
        DynamicResource,
        LowLevelModel,
        SimParameter,
        SimulationContext,
        replicate,
    )
    from desflow.analysis import interval, t_quantile

    WAIT = "tasks.pack_order.wait_mean"


    def shop(service: float) -> SimulationContext:
        """The busy hour: an order every 1/1.8 s on average, `service` s to pack, 3 packers."""
        app = SimulationContext(sim_id="Shop", factor=0)
        app.add_arrival("orders", dist="exponential", rate=1.8)
        app.add_service("packing", dist="constant", value=service)
        app.add_resource("packers", current_cap=3, max_cap=10)
        app.with_stats("typical", interval=3600)

        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id):
            return {"event_type": "order_packed"}

        @app.arrival_loop("orders")
        def order_generator(context):
            task_id = 0
            while True:
                order = yield context.wait_for_arrival("orders")
                context.spawn(pack_order(task_id, entity=order))
                task_id += 1

        return app


    def waits(service: float, n: int = 20) -> list[float]:
        """The mean wait of each replication; the same seed gives the same seeds to every design."""
        runs = replicate(lambda: shop(service), n, seed=42, until=3600, measures=[WAIT])
        return runs.values[WAIT]


    def paired_and_unpaired(slow: list[float], fast: list[float]):
        """Half-widths of the difference of the means: paired by seed, and as if independent."""
        n = len(slow)
        paired = interval([a - b for a, b in zip(slow, fast)])
        # Welch's interval: the two designs' variances add, and the degrees of freedom shrink
        va, vb = statistics.variance(slow) / n, statistics.variance(fast) / n
        df = (va + vb) ** 2 / (va**2 / (n - 1) + vb**2 / (n - 1))
        unpaired = t_quantile(0.975, df) * math.sqrt(va + vb)
        return paired, unpaired


    def low_level_shop(service: float) -> LowLevelModel:
        """The same shop, as processes."""

        def pack_order(env, sampler, packers, task_id):
            env.stats.task_queued("pack_order", task_id)
            with packers.request() as request:
                yield request
                env.stats.task_started("pack_order", task_id)
                yield env.timeout(
                    sampler.sample(env.registry.get_config("Shop.service.packing"))
                )
            env.stats.task_finished("pack_order", task_id)

        def orders(env, sampler, packers):
            gap = env.registry.get_config("Shop.arrival.orders")
            for task_id in itertools.count():
                yield env.timeout(sampler.sample(gap))
                env.process(pack_order(env, sampler, packers, task_id))

        def model(env, sampler):
            env.registry.register_sim_parameter(
                SimParameter(
                    sim_id="Shop",
                    arrival={"orders": DistributionConfig(dist="exponential", rate=1.8)},
                    service={"packing": DistributionConfig(dist="constant", value=service)},
                    resources={"packers": CapacityConfig(current_cap=3, max_cap=10)},
                )
            )
            env.process(orders(env, sampler, DynamicResource(env, "Shop", "packers")))

        return LowLevelModel(model, sim_id="Shop")


    def low_level_waits(service: float, n: int = 20) -> list[float]:
        """The mean wait of each replication, for paired_and_unpaired of the Builder tab."""
        runs = replicate(low_level_shop(service), n, seed=42, until=3600, measures=[WAIT])
        return runs.values[WAIT]


    if __name__ == "__main__":
        slow, fast = waits(1.5), waits(1.45)
        assert low_level_waits(1.5) == slow and low_level_waits(1.45) == fast
        paired, unpaired = paired_and_unpaired(slow, fast)
        print(f"difference {paired.mean:.2f} s")
        print(f"paired by seed: ± {paired.half_width:.2f} s")
        print(f"as if independent: ± {unpaired:.2f} s")
        assert paired.half_width < unpaired / 2
        assert abs(paired.mean - 0.56) < 0.005
        assert abs(paired.half_width - 0.05) < 0.005
        assert abs(unpaired - 0.14) < 0.005
    ```

---

## Sources

- Banks et al., *Discrete-Event System Simulation*, chapter 11, on output analysis for a single model, read through [lecture notes on it](https://courses.grainger.illinois.edu/ece541/fa2016/OutputAnalysis.pdf). The notes give the interval across replications the same form as the one above.
- Law, "Twenty-Three Critical Pitfalls in Simulation Modeling and How to Avoid Them" (Winter Simulation Conference, 2024), read through [its published text](https://informs-sim.org/wsc24papers/inv198.pdf): the output-analysis pitfalls and Welch's method.
- Law, *Simulation Modeling and Analysis*, 5th edition (McGraw-Hill, 2015): sections 9.4.1, 9.5.1 and 9.7, on the number of replications, the warm-up and several measures at once.
- The explanations are our own.
