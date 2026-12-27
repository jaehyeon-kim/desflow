# Queueing Basics

Why does an order wait at all, when the packers have time to spare? This page explains the few ideas about queues that help you to read a simulation, and to see when its answer cannot be right. The [tutorial](../first-model/first-simulation.md) shows each of them at work.

---

## Utilisation

**Utilisation** is the share of time that a server is busy. A server is anything that does the work: here, a packer.

In the busy hour 1.8 orders arrive each second and each takes 1.5 seconds to pack. That is 1.8 × 1.5 = 2.7 seconds of work for every second that passes. Three packers share it, so each is busy 2.7 ÷ 3 = 0.9, or 90%, of the time.

This number tells you first of all whether the shop can work:

- **Below 1**, the packers have time to spare. The queue grows and shrinks, and stays about the same over the day.
- **Above 1**, more work arrives than they can do. The queue grows for as long as the shop is open. A longer run only gives a longer wait, so the shop has no usual wait to find. You can still ask about a day that ends, such as how long the last customer waits.
- **Exactly 1** also grows, because time lost in a quiet minute never comes back. Only a shop where every order comes and is packed like clockwork can stand it.

[Queues and Capacity](../first-model/queues-and-capacity.md) shows all of this: with two packers, a utilisation of 1.35, an order waits 485 seconds on average. With three, at 0.9, it waits 1.88.

Work it out before every run. `desflow explain` does it for you. In PowerShell, type `$env:PACKERS = 3` first and leave it out of the line:

=== "YAML"

    ```bash
    PACKERS=3 desflow explain queues_and_capacity.yaml
    ```

    <!-- records: queueing-explain -->
    ```text
    Resources
    +--------------------------------------------------------+
    | resource |   λ |      μ | c |   ρ | Wq | L | status    |
    |----------+-----+--------+---+-----+----+---+-----------|
    | packers  | 1.8 | 0.6667 | 3 | 0.9 |  - | - | CONGESTED |
    +--------------------------------------------------------+
    ```

=== "Builder"

    ```python title="docs/snippets/pages/queueing_basics.py:analyze"
    def utilisation_before_the_run():
        """The packers of the Queues and Capacity shop, as `desflow explain` works them out."""
        from queues_and_capacity import shop

        packers = shop(3).analyze().resources[0]  # the busy hour with three packers
        return packers.rate, packers.service_mean, packers.servers, packers.utilization
    ```

    <!-- records: queueing-utilisation -->
    ```text
    packers: rate 1.8, mean service 1.5 s, units 3, utilisation 0.9
    ```

=== "Low-level"

    `desflow explain` and `analyze()` do not support low-level models, because a low-level model makes its links between arrivals, tasks and resources in SimPy code as it runs. Work out ρ by hand, or explain the [YAML or builder form](../first-model/queues-and-capacity.md#check-the-load-before-a-run) of the model.

The status is `OK` below 0.85, `CONGESTED` from there and `UNSTABLE` from 1. In formulas the arrival rate is written λ, the number of orders that one packer can do in a second μ, the number of packers c, and utilisation ρ. Wq is the mean wait in the queue and L the mean number of orders in the shop. They show `-` where no formula gives them.

---

## Waits Near Full Use

A shop below 1 works, and its customers can still wait a long time. **The wait does not grow evenly with the work. It rises faster and faster near the limit.** This is one packer, with packing times that are always the same (constant) and with times that vary a lot (exponential: many short ones and a few very long ones):

![Mean wait in the queue for one packer with mean service 1.5 s, from the formulas: at utilisation 0.5, 1.5 s with exponential service and 0.75 s with constant service; at 0.75, 4.5 and 2.25 s; at 0.9, 13.5 and 6.75 s; at 0.95, 28.5 and 14.25 s](../../assets/diagrams/wait-vs-utilization.png)

With exponential times, the wait grows by 3 seconds from 50% to 75% busy. From 90% to 95%, it doubles, from 13.5 to 28.5 seconds.

The reason is the time to spare. Orders do not come evenly, so now and then a queue forms, and only spare time can clear it. At 90% a packer has 10% of the time for that, and at 95% only half as much.

You see the same in [Parameter Sweeps](../studies/parameter-sweeps.md) with three packers: 6% more orders, from 1.8 to 1.9 a second, take the wait from 2.15 to 4.52 seconds. So when a resource is very busy, be careful with every input. A small mistake in a rate becomes a large mistake in the wait.

For one server with exponential times and random arrivals, the formula is utilisation ÷ (1 - utilisation) × the mean service time.

---

## Variation Lengthens Waits

If an order came every 2 seconds exactly, and took 1.5 seconds exactly, nobody would ever wait. Queues come from **variation**: orders that arrive together, and orders that take long.

[Choosing Inputs](../inputs/choosing-inputs.md) runs the busy hour with four kinds of packing times. All have the same average, so the packers are equally busy:

| Packing times | Mean wait over 40 runs |
|---|---|
| always the same | 1.91 seconds |
| a small spread | 1.99 seconds |
| the measured times | 2.10 seconds |
| a very large spread (exponential) | 3.79 seconds |

This is why a model that uses averages in place of real times is too optimistic. You can shorten waits by making the work more regular, without making it any faster.

**Kingman's formula** puts numbers on it, for one server. The wait is about the product of three things:

- utilisation ÷ (1 - utilisation), from the section before;
- the variation, (arrival variation² + service variation²) ÷ 2;
- the mean service time.

Arrival variation is about the gaps between orders and service variation about the packing times. Each is the standard deviation, which says how far a typical value lies from the average, divided by that average. It is 0 for times that are always the same and 1 for exponential times. When arrivals are random (exponential gaps), the formula is exact and is called the **Pollaczek-Khinchine formula**.

---

## Several Packers

Three packers who share one queue are much better than three packers with a queue each. With separate queues, one packer can stand idle while orders wait for another. With one queue that never happens:

<!-- records: queueing-packers -->
```text
one packer at utilisation 0.8: mean wait 6.0 s
three packers at utilisation 0.8: mean wait 1.62 s
```

Both shops are equally busy, at 80%. The wait is 6 seconds in one and 1.6 in the other. So before you hire, look for queues that you can join.

The formula for several servers, with exponential times, is named **Erlang C**. It gives the share of orders that find everybody busy, and from that the wait. You do not have to work it out: `desflow explain` prints it as `Wq`. For other times there is no formula, so run the model.

---

## Little's Law

**The average number of orders in a queue is the number that arrive each second times the average wait.** Written short: Lq = λ × Wq. The same holds for the whole shop, with the orders that are being packed: L = λ × W, where W is the wait and the packing together. `desflow explain` prints Wq for the queue and L for the shop, so do not mix the two.

It holds for every shop that keeps up with its orders, whatever the times look like. The reason is that both sides count the same thing. Add up all the seconds that all orders waited. You can count them by the clock, as the number waiting at each moment, or by the order, as the wait of each one. The sum is the same.

It is useful in two ways:

- **Work out what you cannot see.** If 1.8 orders a second arrive and 3.6 stand in the queue, each waits about 2 seconds.
- **Check a model.** desflow measures the queue, the arrivals and the wait separately. If they do not fit together, something in the model is wrong.

In the busy hour of [Measuring a Run](../first-model/measuring-a-run.md) they fit: 1.802 orders a second × 2.0065 seconds = 3.616, and the measured queue is 3.618.

??? example "Check Little's law on your own run"

    ```python title="docs/snippets/pages/queueing_basics.py:littles-law"
    def littles_law(readings: dict, seconds: float):
        """The arrival rate, then L and lambda x W for the queue and for the whole shop."""
        rate = readings["Shop.stats.flows.orders.finished"] / seconds
        in_queue = readings["Shop.stats.resources.packers.queue_length_avg"]
        packers = readings["Shop.stats.resources.packers.capacity"]
        in_service = (
            packers * readings["Shop.stats.resources.packers.utilization_avg"] / 100
        )
        wait = readings["Shop.stats.tasks.pack_order.wait_mean"]
        service = readings["Shop.stats.tasks.pack_order.service_mean"]
        return (
            rate,
            (in_queue, rate * wait),
            (in_queue + in_service, rate * (wait + service)),
        )
    ```

    Each tab runs the Measuring a Run hour and reads its statistics:

    === "YAML"

        ```bash
        # Utilisation, queue length, mean wait and packing time, and orders finished
        desflow run measuring_a_run.yaml --stdout | grep -E 'utilization_avg"|queue_length_avg"|(wait|service)_mean"|orders\.finished"' | tail -5
        ```

        <!-- records: littles-yaml -->
        ```text
        {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.resources.packers.utilization_avg","value":89.98409865705875}
        {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.resources.packers.queue_length_avg","value":3.617867825881605}
        {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.wait_mean","value":2.0065204395584315}
        {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.service_mean","value":1.4977034525277377}
        {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.flows.orders.finished","value":6488}
        ```

        Put these five values into the arithmetic of `littles_law`, with 3 packers and 3,600 seconds.

    === "Builder"

        ```python title="docs/snippets/pages/queueing_basics.py:builder"
        from measuring_a_run import app

        app.run(until="1 h")
        readings = app.env.stats.readings()
        ```

        Then `littles_law(readings, 3600)`.

    === "Low-level"

        ```python title="docs/snippets/pages/queueing_basics.py:low-level"
        from measuring_a_run_low_level import run

        env = run()
        readings = env.stats.readings()
        ```

        Then `littles_law(readings, 3600)`.

    All three give the same figures:

    <!-- records: queueing-little -->
    ```text
    arrival rate 1.802 orders a second
    queue: L 3.618, lambda x W 3.616
    shop: L 6.317, lambda x W 6.315
    ```

---

## Flow Balance and the Bottleneck

In a shop with several tasks, each task gets the orders that the tasks before it send. Work that is sent back counts twice. **Flow balance** means that you add this up for every task.

Take a shop where 1.6 orders a second arrive and a checker sends one in ten back to be packed again. The packers then get the new orders and a tenth of their own work once more: 1.6 ÷ (1 - 0.1) = 1.78 orders a second, and the checker gets the same.

With that rate you can work out how busy each one is. Four packers with 1.5 seconds an order: 1.78 × 1.5 ÷ 4 = 67%. One checker with 0.4 seconds an order: 1.78 × 0.4 = 71%. The busiest is the **bottleneck**, and it sets the most that the shop can do. A fifth packer would change nothing about that, and a second checker would.

So add people at the bottleneck first, then work the numbers out again, because another place is now the busiest. [Complete Model](../studies/complete-model.md) shows how help in the wrong place even makes waits longer. `desflow explain` does the sum for any model, as [Check Against Theory](../../how-to/analysis/check-against-theory.md#read-a-network-of-tasks) shows.

??? example "The same sum in Python"

    ```python title="docs/snippets/pages/queueing_basics.py:flow"
    # Orders arrive at 1.6 a second, and a tenth of the checked orders go back to packing,
    # so the rate into packing solves: rate = 1.6 + 0.1 x rate.
    flow_rate = 1.6 / (1 - 0.1)
    packers = flow_rate * 1.5 / 4  # four packers, 1.5 seconds an order
    checker = flow_rate * 0.4  # one checker, 0.4 seconds an order on average
    print(f"rate into packing and into checking: {flow_rate:.3f} orders a second")
    print(f"utilisation: packers {packers:.3f}, checker {checker:.3f}")
    ```

    <!-- records: queueing-flow -->
    ```text
    rate into packing and into checking: 1.778 orders a second
    utilisation: packers 0.667, checker 0.711
    desflow explain names the bottleneck: checkers
    ```

---

## Kendall's Notation

Books and `desflow explain` name a queue by three things, such as M/D/3:

![The parts of a queueing model: orders arrive with gaps between them, wait in a queue, and are served by c packers, here three; M/D/3 means exponential gaps, constant service times and three packers](../../assets/diagrams/queue-parts.png)

- The first letter is the gaps between arrivals.
- The second is the service time.
- The number is how many servers there are.

`M` means exponential, which is what you get when customers do not know of each other. Such arrivals are also called a **Poisson** flow. `D` means always the same. `G` means any distribution. So the busy hour is M/D/3 with constant packing, and M/G/3 with the measured times.

You need this when you look for a formula, because each holds for some of these names only:

| Queue | Is there a formula for the wait? |
|---|---|
| M/M/1, M/D/1, M/G/1 | yes, exact |
| M/M/c, several servers with exponential times | yes, exact (Erlang C) |
| G/G/1, one server with any times | an estimate (Kingman) |
| M/D/c, M/G/c, several servers with other times | no simple one |

The last row is an ordinary shop. Priorities, breakdowns, stock and customers who give up have no simple formula either. That is what a simulation is for.

---

## Check a Formula Against the Shop

Where a formula exists, use it to test your model: both should give the same wait. `desflow explain --verify` does that, and [Check Against Theory](../../how-to/analysis/check-against-theory.md) takes you through it.

For example, one packer needs 1 second for an order on average, with exponential times, and 0.8 orders arrive each second, at random:

- The packer is busy 0.8 × 1 = 80% of the time.
- An order waits 0.8 ÷ (1 - 0.8) × 1 = 4 seconds.
- By Little's law, 0.8 × 4 = 3.2 orders stand in the queue.

The model of [Check Against Theory](../../how-to/analysis/check-against-theory.md) gives the same with ten runs. In PowerShell, set `$env:PACKERS = 1` and `$env:RATE = 0.8` first, leave them out of the line, and take them away afterwards with `Remove-Item Env:PACKERS, Env:RATE`:

=== "YAML"

    ```bash
    PACKERS=1 RATE=0.8 desflow explain check_against_theory.yaml --verify --replications 10
    ```

=== "Builder"

    ```bash
    PACKERS=1 RATE=0.8 desflow explain check_against_theory_shop.py --verify --replications 10 --until 20000
    ```

=== "Low-level"

    `desflow explain` cannot read a low-level model. Run it with [`replicate`](../../user-guide/results/replications.md) and compare the mean wait with the 4 seconds above.

The formulas on this page were tested in the same way, each against ten runs of a shop. The exact ones agree. The busy hour with constant packing (M/D/3) has none, but there is a good guess: half of what Erlang C gives for exponential times, 4.08 ÷ 2 = 2.04 seconds. The runs give 2.06 ± 0.17. Kingman's formula is only a rough guide when arrivals are very regular: it says 2.25 seconds where the runs give 1.76.

??? example "The formulas and their tests"

    ```python title="docs/snippets/pages/queueing_basics.py:theory"
    def mm1_wait(utilisation: float) -> float:
        """Mean wait in the queue of an M/M/1 queue: utilisation / (1 - utilisation) x service."""
        return utilisation / (1 - utilisation) * SERVICE


    def erlang_c(units: int, load: float) -> float:
        """The share of arrivals that find all `units` busy, for a load in packers' worth of work."""
        last = load**units / math.factorial(units) / (1 - load / units)
        return last / (sum(load**k / math.factorial(k) for k in range(units)) + last)


    def mmc_wait(units: int, arrival_rate: float) -> float:
        """Mean wait in the queue of an M/M/c queue: Erlang C divided by (c / service - lambda)."""
        return erlang_c(units, arrival_rate * SERVICE) / (units / SERVICE - arrival_rate)


    def kingman_wait(utilisation: float, arrival_cv: float, service_cv: float) -> float:
        """Kingman's formula for the mean wait in a one-server queue."""
        variability = (arrival_cv**2 + service_cv**2) / 2
        return utilisation / (1 - utilisation) * variability * SERVICE
    ```

    <!-- records: queueing-formulas -->
    ```text
    utilisation 0.5: mean wait M/M/1  1.50 s, M/D/1  0.75 s
    utilisation 0.75: mean wait M/M/1  4.50 s, M/D/1  2.25 s
    utilisation 0.9: mean wait M/M/1 13.50 s, M/D/1  6.75 s
    utilisation 0.95: mean wait M/M/1 28.50 s, M/D/1 14.25 s
    ```

    The packers' share of busy time, measured in a run and worked out:

    <!-- records: queueing-busy -->
    ```text
    utilisation 0.900 measured, 0.900 from the run's rate and service
    ```

    === "YAML"

        `desflow explain --verify` runs the model and compares each measure with the analysis. [Check Against Theory](../../how-to/analysis/check-against-theory.md) runs it step by step on this shop with exponential packing times, where the Erlang C wait is 4.083 seconds and ten one-hour runs measure 4.784 ± 1.301 seconds.

    === "Builder"

        This shop takes the gaps and the packing times as exponential or constant by choice:

        ```python title="docs/snippets/pages/queueing_basics.py:shop"
        def shop(
            arrival: DistributionConfig, service: DistributionConfig, packers: int
        ) -> SimulationContext:
            """The shop with the given arrival gaps and packing times, and `packers` packers."""
            app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            app.add_arrival("orders", arrival)
            app.add_service("packing", service)
            app.add_resource("packers", current_cap=packers, max_cap=10)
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


        # Exponential gaps and times are the M of Kendall's notation, constant ones the D
        def exponential(mean: float) -> DistributionConfig:
            return DistributionConfig("exponential", rate=1 / mean)


        def constant(mean: float) -> DistributionConfig:
            return DistributionConfig("constant", value=mean)
        ```

        This function runs ten [replications](output-analysis.md#replications), each leaving out its first 2,000 seconds, and returns the mean wait with its 95% [half-width](output-analysis.md#interval-and-half-width):

        ```python title="docs/snippets/pages/queueing_basics.py:measure"
        def measured_wait(
            arrival: DistributionConfig, service: DistributionConfig, packers: int, until: int
        ):
            """Mean wait over 10 runs, with its 95% half-width; each run leaves out its first 2,000 s."""
            result = replicate(
                lambda: shop(arrival, service, packers),
                10,
                seed=42,
                until=until,
                warmup=2000,
                measures=["tasks.pack_order.wait_mean"],
            )
            row = result.summary[0]
            return row["mean"], row["half_width"]
        ```

    === "Low-level"

        `--verify` does not support low-level models. `replicate` runs a `LowLevelModel` the same way, as [Number of Runs and Warm-up](../../user-guide/results/replications.md) shows, and its mean and half-width compare with a formula as in the Builder tab.

    The Builder tab's checks compare each formula with the runs, and pass when the formula lies within the interval:

    ```python title="docs/snippets/pages/queueing_basics.py:checks"
    for rho, figures in ((0.5, (1.50, 1.50, 0.06)), (0.75, (4.50, 4.39, 0.31))):
        arrival = exponential(SERVICE / rho)
        check(
            f"M/M/1 at utilisation {rho}",
            mm1_wait(rho),
            measured_wait(arrival, exponential(SERVICE), 1, 20_000),
            figures,
        )
    check(
        "M/M/3 at utilisation 0.8",
        mmc_wait(3, 1.6),
        measured_wait(exponential(1 / 1.6), exponential(SERVICE), 3, 30_000),
        (1.62, 1.57, 0.09),
    )
    arrival = exponential(SERVICE / 0.75)
    check(
        "M/D/1 at utilisation 0.75, Kingman",
        kingman_wait(0.75, 1, 0),
        measured_wait(arrival, constant(SERVICE), 1, 20_000),
        (2.25, 2.23, 0.13),
    )
    ```

    <!-- records: queueing-checks -->
    ```text
    M/M/1 at utilisation 0.5: formula 1.50 s, mean of 10 runs 1.50 ± 0.06 s
    M/M/1 at utilisation 0.75: formula 4.50 s, mean of 10 runs 4.39 ± 0.31 s
    M/M/3 at utilisation 0.8: formula 1.62 s, mean of 10 runs 1.57 ± 0.09 s
    M/D/1 at utilisation 0.75, Kingman: formula 2.25 s, mean of 10 runs 2.23 ± 0.13 s
    ```

    The busy hour itself is M/D/3, which has no closed formula. For one packer, constant service halves the M/M/1 wait. This check compares the M/D/3 runs with half the M/M/3 wait, as an approximation:

    ```python title="docs/snippets/pages/queueing_basics.py:kendall"
    # The busy hour is M/D/3: exponential gaps (M), constant service (D), three packers.
    # The runs are compared with half the M/M/3 wait at this load.
    check(
        "M/D/3 at utilisation 0.9, half the M/M/3 wait",
        mmc_wait(3, 1.8) / 2,
        measured_wait(exponential(1 / 1.8), constant(SERVICE), 3, 20_000),
        (2.04, 2.06, 0.17),
    )
    ```

    <!-- records: queueing-kendall -->
    ```text
    M/D/3 at utilisation 0.9, half the M/M/3 wait: formula 2.04 s, mean of 10 runs 2.06 ± 0.17 s
    ```

    These are [10 runs of 20,000 seconds](output-analysis.md#busy-hour-figures), each without its first 2,000 seconds, not one-hour runs.

    Kingman's formula is an approximation, and this check shows where it is not exact. Constant gaps of 2 seconds with exponential service (D/M/1) at utilisation 0.75:

    ```python title="docs/snippets/pages/queueing_basics.py:dm1"
    mean, half_width = measured_wait(
        constant(SERVICE / 0.75), exponential(SERVICE), 1, 20_000
    )
    kingman = kingman_wait(0.75, 0, 1)
    print(
        f"D/M/1 at utilisation 0.75: Kingman {kingman:.2f} s, mean of 10 runs {mean:.2f} ± {half_width:.2f} s"
    )
    ```

    <!-- records: queueing-dm1 -->
    ```text
    D/M/1 at utilisation 0.75: Kingman 2.25 s, mean of 10 runs 1.76 ± 0.08 s
    ```

---

## Key Takeaways

- Work out utilisation first. At 1 or above the queue never settles, so there is no usual wait, only the wait of a day that ends.
- Near full use, waits grow very fast. Be careful with inputs there.
- Waits come from variation, so averages alone make a model too optimistic.
- One shared queue is better than several.
- Little's law connects the queue, the arrivals and the wait. Use it to check every model.
- Help the bottleneck, then look for the next one.

---

## Sources

- Wikipedia: [Kendall's notation](https://en.wikipedia.org/wiki/Kendall%27s_notation), [Little's law](https://en.wikipedia.org/wiki/Little%27s_law), [Kingman's formula](https://en.wikipedia.org/wiki/Kingman%27s_formula), the [Erlang C formula](https://en.wikipedia.org/wiki/Erlang_(unit)#Erlang_C_formula) and the [Jackson network](https://en.wikipedia.org/wiki/Jackson_network).
- The explanations and the checks are our own.
