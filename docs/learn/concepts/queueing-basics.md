# Queueing Basics

An order can wait even when the packers have time to spare. This page explains why, with the few ideas about queues that help you to read a simulation, and to see when its answer cannot be right. The [tutorial](../first-model/first-simulation.md) shows each of them at work.

---

## Utilisation

**Utilisation** is the share of time that a server is busy. A server is anything that does the work: here, a packer. desflow counts a packer as busy while an order holds them, also when both only wait for something else, as in [Competing Resources](../shop-logic/competing-resources.md).

In the busy hour 1.8 orders arrive each second and each takes 1.5 seconds to pack. That is 1.8 × 1.5 = 2.7 seconds of work for every second that passes. Three packers share it, so each is busy 2.7 ÷ 3 = 0.9, or 90%, of the time.

This number tells you first of all whether the shop can work:

- **Below 1**, the packers have time to spare. The queue grows and shrinks, and stays about the same over the day.
- **Above 1**, more work arrives than they can do. The queue grows for as long as the shop is open. A longer run only gives a longer wait, so the shop has no usual wait to find. You can still ask about a day that ends, such as how long the last customer waits.
- **Exactly 1** also grows, because time lost in a quiet minute never comes back. Only a shop where every order comes and is packed like clockwork can stand it.

[Queues and Capacity](../first-model/queues-and-capacity.md) shows all of this: with two packers, a utilisation of 1.35, an order waits 485 seconds on average. With three, at 0.9, it waits 1.88.

Work it out before every run. `desflow explain` does it for you. With three packers:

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

    ```python title="docs/snippets/tutorials/queues_and_capacity.py:explain"
    def explain(packers: int) -> str:
        """The busy hour with `packers` packers, as `desflow explain` prints it."""
        return render_terminal(shop(packers).analyze())
    ```

    `explain(3)` gives the same table.

=== "Low-level"

    `desflow explain` does not read low-level models. Work out ρ by hand, as above.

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

Three packers who share one queue are much better than three packers with a queue each. With separate queues, one packer can stand idle while orders wait for another. With one queue that never happens.

When the packers of both shops are 80% busy, an order waits 6 seconds with separate queues and 1.6 with one queue. So before you add packers, combine separate queues into one.

The formula for several servers, with exponential times, is named **Erlang C**. It gives the share of orders that find everybody busy, and from that the wait. You do not have to work it out: `desflow explain` prints it as `Wq`. For other times there is no formula, so run the model.

---

## Little's Law

**The average number of orders in a queue is the number that arrive each second times the average wait.** Written short: Lq = λ × Wq. The same holds for the whole shop, with the orders that are being packed: L = λ × W, where W is the wait and the packing together. `desflow explain` prints Wq for the queue and L for the shop, so do not mix the two.

It holds for every shop that keeps up with its orders, whatever the times look like. The reason is that both sides count the same thing. Add up all the seconds that all orders waited. You can count them by the clock, as the number waiting at each moment, or by the order, as the wait of each one. The sum is the same.

It is useful in two ways:

- **Work out what you cannot see.** If 1.8 orders a second arrive and 3.6 stand in the queue, each waits about 2 seconds.
- **Check a model.** desflow measures the queue, the arrivals and the wait separately. If they do not fit together, something in the model is wrong.

In the busy hour of [Measuring a Run](../first-model/measuring-a-run.md) they fit: 1.802 orders a second × 2.0065 seconds = 3.616, and the measured queue is 3.618.

---

## Flow Balance and the Bottleneck

In a shop with several tasks, each task gets the orders that the tasks before it send. Work that is sent back counts twice. **Flow balance** means that you add this up for every task.

Take a shop where 1.6 orders a second arrive and a checker sends one in ten back to be packed again. The packers then get the new orders and a tenth of their own work once more: 1.6 ÷ (1 - 0.1) = 1.78 orders a second, and the checker gets the same.

With that rate you can work out how busy each one is. Four packers with 1.5 seconds an order: 1.78 × 1.5 ÷ 4 = 67%. One checker with 0.4 seconds an order: 1.78 × 0.4 = 71%. The busiest is the **bottleneck**, and it sets the most that the shop can do. A fifth packer would change nothing about that, and a second checker would.

So add people at the bottleneck first, then work the numbers out again, because another place is now the busiest. [Complete Model](../studies/complete-model.md) shows how help in the wrong place even makes waits longer. `desflow explain` does the sum for any model, as [desflow explain](../../cli/explain.md#read-a-network-of-tasks) shows.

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

Where a formula exists, use it to test your model: both should give the same wait. `desflow explain --verify` does that, and [Check Against Theory](../../run-a-study/check-the-model/check-against-theory.md) takes you through it.

For example, one packer needs 1 second for an order on average, with exponential times, and 0.8 orders arrive each second, at random:

- The packer is busy 0.8 × 1 = 80% of the time.
- An order waits 0.8 ÷ (1 - 0.8) × 1 = 4 seconds.
- By Little's law, 0.8 × 4 = 3.2 orders stand in the queue.

The model of [Check Against Theory](../../run-a-study/check-the-model/check-against-theory.md) gives the same with ten runs:

=== "YAML"

    ```bash
    PACKERS=1 RATE=0.8 desflow explain check_against_theory.yaml --verify --replications 10
    ```

=== "Builder"

    ```bash
    PACKERS=1 RATE=0.8 desflow explain check_against_theory_shop.py --verify --replications 10 --until 20000
    ```

=== "Low-level"

    `desflow explain` cannot read a low-level model. Run it with [`replicate`](../../run-a-study/repeat-the-run/number-of-runs-and-warm-up.md) and compare the mean wait with the 4 seconds above.

---

## Key Takeaways

- Work out utilisation first. At 1 or above the queue never settles, so there is no usual wait, only the wait of a day that ends.
- Near full use, waits grow very fast. Be careful with inputs there.
- Waits come from variation, so averages alone make a model too optimistic.
- One shared queue is better than several.
- Little's law connects the queue, the arrivals and the wait. Use it to check every model.
- Help the bottleneck, then look for the next one.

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

??? example "Check a Formula Against the Shop"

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
