# Queues and Capacity

At noon the shop gets busy: 1.8 orders a second, and packing still takes 1.5 seconds. This page finds how many packers keep the average wait under 10 seconds. It gets a first answer from one line of arithmetic, lets desflow check it, then runs the hour to measure the wait.

---

## Calculate the Load

Each second brings 1.8 orders, and each order needs 1.5 seconds of packing. So each second brings 1.8 × 1.5 = 2.7 seconds of work. That is work for 2.7 packers, so 1 or 2 packers can never keep up, and 3 can.

Divide the work by the number of packers, and you have the share of time each packer is busy, the **[utilisation](../concepts/queueing-basics.md#utilisation)**:

| Packers | Utilisation | What happens |
|---|---|---|
| 1 | 2.7 ÷ 1 = 270% | impossible: the queue grows all day |
| 2 | 2.7 ÷ 2 = 135% | impossible: the queue grows all day |
| 3 | 2.7 ÷ 3 = 90% | the queue rises and falls |
| 4 | 2.7 ÷ 4 = 67.5% | the queue is short |

Below 100% a model is **stable**, which means that its queue clears again. At 100% or above it is unstable: the longer the day, the longer the orders wait.

So the shop needs at least 3 packers. The table does not say how long an order waits with 3, and that is what the rest of the page finds.

---

## Set Up the Busy Hour

This is the shop from [First Simulation](first-simulation.md) with more orders. `factor: 0` runs it at full speed, so the hour takes about a second:

=== "YAML"

    ```yaml title="docs/snippets/yaml/queues_and_capacity.yaml:load" hl_lines="11 22"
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
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/queues_and_capacity.py:load"
    app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)  # unpaced
    app.add_service("packing", dist="constant", value=1.5)
    # The busy hour: 1.8 orders a second, more than one packer can pack. Each
    # order starts the task pack_order.
    app.add_arrival("orders", dist="exponential", rate=1.8, spawn="pack_order")
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/queues_and_capacity_low_level.py:load"
    service={"packing": DistributionConfig(dist="constant", value=1.5)},
    # The busy hour: 1.8 orders a second, more than one packer can pack
    arrival={"orders": DistributionConfig(dist="exponential", rate=1.8)},
    ```

You can write a time with its unit, such as `1.5 s` or `1 h`. A plain number is in seconds, and so are all results. A `rate` takes no unit: it is always how many per second. For a customer every 4 minutes, write `mean: 4 min` in its place.

**For a model of your own,** set `until` to the whole time that you are open, such as `4 h`. A queue that grows slowly looks harmless after one hour. [Choose the Number of Workers](../../how-to/analysis/how-many-people.md) has a finished model and study to copy.

The number of packers changes from run to run, so it is a setting and not a fixed number:

=== "YAML"

    ```yaml title="docs/snippets/yaml/queues_and_capacity.yaml:packers"
    resources:
      # The number of packers comes from the PACKERS variable, 1 when it is not set
      packers:
        current_cap: ${PACKERS:-1}
        max_cap: 10
    ```

    `${PACKERS:-1}` reads the environment variable `PACKERS`, a value that you give in front of the command or with `--var`, and uses 1 when it is not set. Inside `{ }` it needs quotes: `{current_cap: "${PACKERS:-1}", max_cap: 10}`.

=== "Builder"

    ```python title="docs/snippets/tutorials/queues_and_capacity.py:packers"
    app.add_resource("packers", current_cap=packers, max_cap=10)
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/queues_and_capacity_low_level.py:packers"
    resources={"packers": CapacityConfig(current_cap=packers, max_cap=10)},
    ```

    A `DynamicResource` with a `current_cap` of 3 behaves like a SimPy resource with three units: a request is granted as soon as any unit is free, so up to three orders are packed at once. [Resources](../../user-guide/resources/index.md) describes how it is built and why.

    `env.run(until=...)` runs [SimPy's event loop](../../simpy/index.md#environment-and-the-event-list) until that time. `DynamicRealtimeEnvironment` is desflow's form of [SimPy's `RealtimeEnvironment`](../../simpy/index.md#real-time-environment). A resource's capacity is its [number of units](../../simpy/index.md#resources).

---

## Check the Load Before a Run

`desflow explain` does the arithmetic of the table for you. It reads the model and does not run it, so it is quick even for a model that runs for hours. In what it prints, `c` is the number of packers and `ρ` is how busy they are, where 0.9 means 90%. The list below it explains the rest. Save the files from [Full Files](#full-files) in one folder first, and go there in the terminal, as [First Simulation](first-simulation.md#run-the-model) shows:

=== "YAML"

    ```bash
    desflow explain queues_and_capacity.yaml
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/queues_and_capacity.py:explain"
    def explain(packers: int) -> str:
        """The busy hour with `packers` packers, as `desflow explain` prints it."""
        return render_terminal(shop(packers).analyze())
    ```

=== "Low-level"

    `desflow explain` does not read low-level models, because their SimPy code decides only during the run which task uses which resource.

<!-- records: queues-explain -->
```text
Shop
`-- orders (arrival, rate 1.8/s)
    `-- spawn -> pack_order (task, rate 1.8/s)
        +-- uses packers (resource)
        `-- next (share 1) -> exit
Resources
+-------------------------------------------------------+
| resource |   λ |      μ | c |   ρ | Wq | L | status   |
|----------+-----+--------+---+-----+----+---+----------|
| packers  | 1.8 | 0.6667 | 1 | 2.7 |  - | - | UNSTABLE |
+-------------------------------------------------------+
packers by units
+-------------------------+
|  c |      ρ | status    |
|----+--------+-----------|
|  1 |    2.7 | UNSTABLE  |
|  2 |   1.35 | UNSTABLE  |
|  3 |    0.9 | CONGESTED |
|  4 |  0.675 | OK        |
|  5 |   0.54 | OK        |
|  6 |   0.45 | OK        |
|  7 | 0.3857 | OK        |
|  8 | 0.3375 | OK        |
|  9 |    0.3 | OK        |
| 10 |   0.27 | OK        |
+-------------------------+
Bottleneck: packers
Not estimated:
  wait at packers: unstable: the queue grows for as long as the run lasts
Hints for utilisation 0.85:
  packers with 4 units: utilisation 0.675, at most 0.85
  packers with 1 unit: utilisation 0.85 at a request every 1.76 seconds (34 a minute, 0.5667 a second)
```

Read it from the bottom:

- **Hints** suggests a careful choice: 4 packers are the fewest that stay at or below 85% busy, a common limit that leaves some time to spare. It looks only at the load and knows nothing of your 10 seconds. So 3 may still be enough, and in a small shop with long services even an `OK` can be too few. Only a run tells you the wait. The last line keeps the one packer you have, and says how slowly the orders would have to come for that: one every 1.76 seconds.
- **Bottleneck** names the resource with the highest utilisation, the one that slows everything else down. This shop has only one resource. [Check Against Theory](../../how-to/analysis/check-against-theory.md#read-a-network-of-tasks) shows a shop with two.
- **packers by units** is the table above, with utilisation as ρ. `CONGESTED` starts at 0.85 and `UNSTABLE` at 1.
- **Resources** shows the shop as it is, with 1 packer. λ is the orders per second, μ the orders one packer can pack per second, and c the number of packers. Wq is the mean wait in the queue and L the mean number of orders in the shop. They show `-` where no formula gives them, as here.

---

## Measure the Wait

`explain` says 4 packers to be safe, and the arithmetic says that 3 can keep up. To see whether the wait with 3 is already under 10 seconds, run the hour and measure it. The `stats` setting makes the run keep the mean wait of every task, and [Measuring a Run](measuring-a-run.md) shows what else it measures:

=== "YAML"

    ```yaml title="docs/snippets/yaml/queues_and_capacity.yaml:stats"
    # The mean wait of pack_order, published once an hour and at the end
    stats: {level: typical, interval: 1 h}
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/queues_and_capacity.py:stats"
    # The mean wait of pack_order, kept by the run and read at the end
    app.with_stats("typical", interval=3600)
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/queues_and_capacity_low_level.py:stats"
    # The mean wait of pack_order, kept by the environment and read at the end
    env.setup_stats("Shop", "typical", interval=3600)
    ```

    A low-level process has no task for desflow to watch, so on this page it reports to `env.stats` itself instead of publishing events: it calls `task_queued`, `task_started` and `task_finished` with the task's name and instance id. [Measuring a Run](measuring-a-run.md) explains these calls.

Now run the hour with different numbers of packers:

=== "YAML"

    Start with three. `--var` fills in `PACKERS`:

    ```bash
    desflow run queues_and_capacity.yaml --var PACKERS=3
    ```

    The run prints a line for each record, nearly 20,000 in all, and its statistics at the end. The mean wait is in the line with `wait_mean`:

    ```text
    [TEL] {'sim_ts': 3600.0, 'timestamp': '...', 'path_id': 'Shop.stats.tasks.pack_order.wait_mean', 'value': 1.8791946460820799}
    ```

    So with three packers an order waits 1.88 seconds on average. Run it again with 1, 2 and 4, or let the terminal do all four. In PowerShell, add `--summary result.json --log-level error` to each run instead: the file then holds the mean wait, and no records go by. `--stdout` prints the records as JSON lines, `grep` keeps the mean wait, and `tail -1` keeps its last reading:

    ```bash
    # The mean wait with one to four packers
    for n in 1 2 3 4; do
      PACKERS=$n desflow run queues_and_capacity.yaml --stdout | grep -E 'pack_order\.wait_mean"' | tail -1
    done
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/queues_and_capacity.py:table"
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

    ```python title="docs/snippets/tutorials/queues_and_capacity_low_level.py:table"
    def mean_wait(packers: int) -> float:
        """Runs the busy hour with `packers` packers and returns the mean wait."""
        env = run(packers)
        return env.stats.readings()["Shop.stats.tasks.pack_order.wait_mean"]


    if __name__ == "__main__":
        for packers in range(1, 5):
            print(f"packers {packers}: mean wait {mean_wait(packers):8.2f} s")
    ```

The mean wait is the `value` at the end of each line, in seconds:

=== "YAML"

    <!-- records: queues-yaml -->
    ```text
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.wait_mean","value":1139.8758548010155}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.wait_mean","value":484.65045270890204}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.wait_mean","value":1.8791946460820799}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.wait_mean","value":0.24164977417889455}
    ```

=== "Builder"

    ```bash
    python queues_and_capacity.py 2>/dev/null
    ```

    <!-- records: queues-table -->
    ```text
    packers 1: mean wait  1139.88 s
    packers 2: mean wait   484.65 s
    packers 3: mean wait     1.88 s
    packers 4: mean wait     0.24 s
    ```

=== "Low-level"

    ```bash
    python queues_and_capacity_low_level.py 2>/dev/null
    ```

    <!-- records: queues-table -->
    ```text
    packers 1: mean wait  1139.88 s
    packers 2: mean wait   484.65 s
    packers 3: mean wait     1.88 s
    packers 4: mean wait     0.24 s
    ```

---

## Compare with Three Packers

**With 3 packers an order waits 1.88 seconds on average**, well under 10. With 2 it waits 485 seconds, and the queue is still growing when the hour ends. The mean counts the orders whose packing has begun, so those still in the queue would make it worse:

![Mean wait in the busy hour for 1 to 4 packers on a log scale: 1140 seconds with 1, 485 with 2, 1.88 with 3 and 0.24 with 4; the 10-second line separates 2 from 3](../../assets/charts/queues-wait.png)

Two things in this chart come back in every model:

- **Going from 2 to 3 packers changes everything.** It takes the shop from unstable to stable. With 2 packers the mean wait has no fixed value at all: a longer run gives a longer one.
- **Going from 3 to 4 changes little.** The wait falls from 1.88 to 0.24 seconds, and each packer is idle for a third of the time. The model gives the wait, and not the cost of a packer.

Be careful near 100%. Here 90% busy still gives short waits, because every order takes exactly the same time to pack. When packing times vary, the same 90% gives longer waits: a little longer when they vary a little, twice as long when they vary a lot, as [Choosing Inputs](../inputs/choosing-inputs.md) measures. [Queueing Basics](../concepts/queueing-basics.md#waits-near-full-use) explains why.

This is one run with one seed, so another hour would give a slightly different wait. [Trusting Results](../studies/trusting-results.md) shows how to say how sure you are. When there is more than one setting to choose, desflow can also [search for the best one](../../user-guide/results/search-and-calibrate.md#search-for-the-best-setting).

---

## Key Takeaways

- Utilisation is the arrival rate times the mean service time, divided by the number of units. Below 100% the queue clears; at 100% or above it grows for as long as the run lasts.
- Check it with `desflow explain` before a run, because it shows a shop that cannot work without running it.
- The arithmetic says whether a shop can keep up. A run says how long orders wait.

---

## Full Files

??? example "Full files"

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
