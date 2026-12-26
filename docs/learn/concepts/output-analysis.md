# Output Analysis

A run gives you a number. With another seed it gives another number. So how do you get from runs to an answer that you can act on? This page explains the ideas, with the busy hour of the shop. [Trusting Results](../studies/trusting-results.md) and [Comparing Designs](../studies/comparing-designs.md) show how to do each step.

---

## Terminating or Steady State

Ask first what the run stands for. There are two cases, and they need different treatment:

- **A period with a real start and end**, such as a shop that opens empty at nine and closes at five. This is called **terminating**. The quiet first hour is part of the day, so keep it.
- **A shop that is simply running**, such as the middle of a busy afternoon. This is called **steady state**. The empty start is there only because every simulation has to start somewhere, so leave it out.

It depends on your question and not on the model. The same shop can be one today and the other tomorrow.

---

## One Run Starts Empty

At the start of a run every packer is free, so the first orders hardly wait. In a steady-state study that makes the average too low. This is called **initialisation bias**. The cure is a **warm-up**: a time at the start that you leave out of the statistics.

![One run from an empty shop: a warm-up (left out of the statistics), then the measured period, then the end of the run at until](../../assets/diagrams/run-phases.png)

How long should it be? Long enough that the start no longer shows, and not much longer, because what you leave out is lost. [`desflow warmup`](../../user-guide/results/replications.md#find-the-warm-up) runs the model with several seeds, averages the runs and finds the time when the average has settled. This is known as Welch's method. For the busy hour it suggests 108 seconds, and the tutorial uses 2 minutes. [Leave Out the Start](../studies/trusting-results.md#leave-out-the-start) shows the command and the setting.

Two warnings:

- **A long run needs it less.** In a whole hour, two minutes change the mean wait of one run only from 2.01 to 2.05 seconds.
- **It does not help a shop that is too busy.** When [utilisation](queueing-basics.md#utilisation) is 1 or more, the queue never settles, and no warm-up is long enough.

---

## How Long to Run

- **A period with an end** gives you the length: the day, the shift, the morning. Choose only how many runs.
- **A steady state** has no end, so you choose one. Take a length beside which the warm-up is small, such as ten times the warm-up or more. Rare events need more: if a machine fails once a week, a run of one day says nothing about it.

A longer run and more runs both make the answer more exact. When in doubt, keep the length and add runs, because runs also show how much one period differs from the next.

---

## Replications

One busy hour is one sample, even if it holds 6,000 orders. After a rush, many orders in a row wait long. So their waits are not separate pieces of evidence, and you cannot treat them as if they were.

What you need is several hours that know nothing of each other. A **replication** is the same model run again with other random numbers:

![Four runs, each with its own stream, combine into one mean wait with a 95% interval](../../assets/diagrams/replication-interval.png)

[Trusting Results](../studies/trusting-results.md) runs the busy hour 40 times. The single runs give between 1.52 and 3.05 seconds, and their average is 2.10. So with one run you could have reported 3.05 seconds and never known that this was an unusually bad hour.

You choose one seed and desflow makes the others from it, so the same 40 runs come back every time.

---

## Interval and Half-width

The average of 40 runs is better than one run, and it is still not the exact truth. How far off can it be?

desflow writes the answer as 2.10 ± 0.10. The 0.10 is the **half-width**, and the range from 2.00 to 2.20 is the **95% interval**. The 95% means this: if you did the whole study many times, with other seeds, about 95 of 100 such ranges would hold the true value.

Two things make the range narrower: runs that are more alike, and more runs. The half-width is t × s ÷ √n, where s is the standard deviation of the runs, which says how far a typical run lies from the average, n is how many runs there are, and t is about 2 (the **Student t quantile**, a little larger when there are few runs). s ÷ √n alone is called the **standard error**.

**Do not count on many intervals at once.** Each is wrong in 1 study of 20. With ten of them, one is quite likely to be wrong. If your decision rests on several, ask for a higher level, such as 99% with `--level 0.99`, or decide before the runs which one counts. A simple rule, the **Bonferroni inequality**, says that five intervals at 99% are all right together in at least 95 of 100 studies.

---

## How Many Replications

Enough for your decision. There is no magic number such as 30.

- Decide first how exact the answer must be. If you choose between 2 seconds and half a second, ± 0.3 is plenty.
- Start with 10 runs and look at the ±.
- To make it half as wide, you need about four times as many runs.

Or say what you need and let desflow find the number: [`--precision 0.1`](../../user-guide/results/replications.md#stop-at-a-precision) adds runs until the half-width is 10% of the mean. For the busy hour that takes 20 runs.

Some numbers need more runs than others. After 5 runs you know how busy the packers are to within 2%, and the mean wait only to within 21%. Go by the least certain number that your decision uses.

---

## Which Orders a Reading Covers

When a run stops at a set time, some orders are still in the shop. Do they count? Two runs of the same hour can give different averages only because they answer this differently.

[End Conditions](../first-model/end-conditions.md) shows it. Stopped at the hour, 2,386 orders are finished and 175 are left. With a drain, the run goes on until all 2,561 are done. The 175 waited longest of all, so leaving them out makes the shop look better.

**Always give the number of orders beside the average.** [Built-in Statistics](../../user-guide/results/statistics.md) lists exactly which orders each number counts, also around the end of a warm-up.

---

## Comparing Designs

To compare two shops, give both the same customers. If one runs on a quiet day and the other on a busy day, you compare the days.

So run both designs with the same seeds. Then each pair of runs has the same arrivals. The first packing that starts takes the same time in both, and so does the second, and so on. You look at the difference within each pair. Most of the luck is the same on both sides and cancels. This is called **common random numbers**, or a paired comparison.

It makes a real difference. Take packers who need 1.5 seconds and packers who need 1.45. With the same seeds, 20 runs of each show a gain of 0.56 ± 0.05 seconds. If you ignore the pairs, the same runs give only ± 0.14.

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

Read the range of the difference. If it does not hold zero, take it that one design is better: luck alone would rarely give such a range.

---

## Busy Hour Figures

You will meet several numbers for the mean wait of the busy hour with three packers. All are right. They differ in the packing times, in the number of runs and in the warm-up:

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

## Sources

- Banks et al., *Discrete-Event System Simulation*, chapter 11, on output analysis for a single model, read through [lecture notes on it](https://courses.grainger.illinois.edu/ece541/fa2016/OutputAnalysis.pdf). The notes give the interval across replications the same form as the one above.
- Law, "Twenty-Three Critical Pitfalls in Simulation Modeling and How to Avoid Them" (Winter Simulation Conference, 2024), read through [its published text](https://informs-sim.org/wsc24papers/inv198.pdf): the output-analysis pitfalls and Welch's method.
- Law, *Simulation Modeling and Analysis*, 5th edition (McGraw-Hill, 2015): sections 9.4.1, 9.5.1 and 9.7, on the number of replications, the warm-up and several measures at once.
- The explanations are our own.
