# End Conditions

A shop closes at the end of the hour with orders still waiting. **Does your result count them?** It depends on how the run ends, and it can change the answer without any warning. This page ends the same hour in two ways and compares them.

The shop has one packer who takes 1.5 seconds an order, so at most 40 orders a minute. This time 42 arrive each minute. The packer falls slowly behind, and orders are left over when the hour ends.

---

## Two Ways to End a Run

- **Stop the clock.** At one hour the run ends, whatever is still going on. The orders in the queue stay there. This is what `until` does.
- **Close the doors, then finish.** At one hour no new orders come in, and the packer goes on until the shop is empty. This is a **drain**.

---

## Close the Doors, Then Finish

One key chooses between them:

=== "YAML"

    ```yaml title="docs/snippets/yaml/end_conditions.yaml:run"
    run:
      # No new orders after one hour
      until: 1 h
      # true: pack every order already in the shop before the run ends
      drain: ${DRAIN:-false}
    ```

    `${DRAIN:-false}` reads the environment variable `DRAIN`, so `DRAIN=true desflow run end_conditions.yaml` runs the drain, as `desflow run end_conditions.yaml --drain` does.

=== "Builder"

    ```python title="docs/snippets/tutorials/end_conditions.py:run"
    # No new orders after one hour; with drain, pack every order already in the shop
    app.run(until="1 h", drain=drain or None)
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/end_conditions_low_level.py:run"
    env.run(until=3600)  # no new orders after one hour
    if drain:
        # Stop the source, then run until every admitted order has ended
        source.interrupt()
        env.run(until=env.all_of([o for o in orders if o.is_alive]))
    ```

    `env.all_of(...)` is SimPy's `AllOf`: it happens when every order process has ended. [SimPy and desflow](../../simpy/index.md#waiting-for-one-or-all) explains waiting for all events.

    `source.interrupt()` raises an `Interrupt` inside the source process, which ends its loop. [SimPy and desflow](../../simpy/index.md#interrupts) explains interrupts.

    [`o.is_alive`](https://simpy.readthedocs.io/en/4.1.2/api_reference/simpy.events.html#simpy.events.Process.is_alive) is true while a process has not ended.

    `env.now` is the clock, which the script reads to report the end time. [SimPy and desflow](../../simpy/index.md#environment-and-the-event-list) explains the clock.

If the shop might never empty, give the drain a limit, such as `drain: {limit: 10 min}`. [Start, End and Warm-up](../../user-guide/time-and-pacing/run-length.md#stop-early) shows other ways to end, such as after a set number of orders or when something happens.

---

## Count Who Is Left

These statistics tell you which orders a result covers:

=== "YAML"

    ```yaml title="docs/snippets/yaml/end_conditions.yaml:watch"
    # Orders started, finished and still in the shop, and the mean wait, at the end
    stats: {level: typical, interval: 2 h}
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/end_conditions.py:watch"
    # Orders started, finished and still in the shop, and the mean wait, at the end
    .with_stats("typical", interval=7200)
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/end_conditions_low_level.py:watch"
    # Orders started, finished and still in the shop, and the mean wait, at the end
    env.setup_stats("Shop", "typical", interval=7200)
    ```

    A low-level process reports its entities with `env.stats.flow_started(arrival)` and `env.stats.flow_finished(arrival)`, as the full file below does.

- `started` counts the orders that entered the shop.
- `finished` counts the orders that left it.
- `in_system` counts the orders still inside. Here it is `started` minus `finished`.

---

## Compare the Two

Save the files from [Full Files](#full-files) in one folder and run both:

=== "YAML"

    ```bash
    # Stop at the end time: orders started, finished and still in the shop, and the mean wait
    desflow run end_conditions.yaml --stdout | grep -E 'orders\.(started|finished|in_system)"|pack_order\.wait_mean"' | tail -4
    # Finish the orders in the shop first
    DRAIN=true desflow run end_conditions.yaml --stdout | grep -E 'orders\.(started|finished|in_system)"|pack_order\.wait_mean"' | tail -4
    ```

    <!-- records: end-yaml -->
    ```text
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.wait_mean","value":122.8142837353294}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.flows.orders.finished","value":2386}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.flows.orders.started","value":2561}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.flows.orders.in_system","value":175}
    {"stream_type":"telemetry","sim_ts":3861.806114353957,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.wait_mean","value":131.26839079806425}
    {"stream_type":"telemetry","sim_ts":3861.806114353957,"timestamp":"...","path_id":"Shop.stats.flows.orders.finished","value":2561}
    {"stream_type":"telemetry","sim_ts":3861.806114353957,"timestamp":"...","path_id":"Shop.stats.flows.orders.started","value":2561}
    {"stream_type":"telemetry","sim_ts":3861.806114353957,"timestamp":"...","path_id":"Shop.stats.flows.orders.in_system","value":0}
    ```

=== "Builder"

    ```bash
    python end_conditions.py 2>/dev/null
    ```

    ```text
    horizon: ends at  3600.0 s, 2561 started, 2386 finished, 175 left, mean wait 122.81 s
    drain  : ends at  3861.8 s, 2561 started, 2561 finished, 0 left, mean wait 131.27 s
    ```

=== "Low-level"

    ```bash
    python end_conditions_low_level.py 2>/dev/null
    ```

    ```text
    horizon: ends at  3600.0 s, 2561 started, 2386 finished, 175 left, mean wait 122.81 s
    drain  : ends at  3861.8 s, 2561 started, 2561 finished, 0 left, mean wait 131.27 s
    ```

**Without `grep`, such as in PowerShell,** run `desflow run end_conditions.yaml --summary stop.json --log-level error`, then the same with `--var DRAIN=true --summary drain.json`. The two files hold these numbers.

In the YAML output, `sim_ts` is the time when the run ended. Side by side:

| | Stop the clock | Close the doors, then finish |
|---|---|---|
| Run ends at | 3,600 seconds | 3,862 seconds |
| Orders started | 2,561 | 2,561 |
| Orders finished | 2,386 | 2,561 |
| Orders left in the shop | 175 | 0 |
| Mean wait | 122.8 seconds | 131.3 seconds |

![Fixed horizon: 2386 orders finished and 175 left; drain: 2561 finished and 0 left](../../assets/charts/end-counts.png)

The same shop, the same orders, and the mean wait differs by more than 8 seconds. Stopping the clock leaves out the orders at the end of the queue, and those are the ones that wait longest. So the result looks better than the shop is.

Neither way is wrong. Choose the one that fits your question:

- **"How many orders do we pack in an hour?"** Stop the clock.
- **"How long do today's customers wait?"** Drain, so that every customer counts.

Whichever you choose, give the number of orders left over beside the mean. A reader can then see what the mean does not cover.

---

## See It Coming

Orders were left over because the shop gets more work than it can do. `desflow explain` says so before any run:

=== "YAML"

    ```bash
    desflow explain end_conditions.yaml
    ```

=== "Builder"

    ```bash
    desflow explain end_conditions.py
    ```

=== "Low-level"

    `desflow explain` cannot read a low-level model. Work out the load by hand: 0.7 orders a second × 1.5 seconds = 1.05 packers' worth of work, and there is one packer.

<!-- records: end-explain -->
```text
Resources
+--------------------------------------------------------+
| resource |   λ |      μ | c |    ρ | Wq | L | status   |
|----------+-----+--------+---+------+----+---+----------|
| packers  | 0.7 | 0.6667 | 1 | 1.05 |  - | - | UNSTABLE |
+--------------------------------------------------------+
Not estimated:
  wait at packers: unstable: the queue grows for as long as the run lasts
```

A utilisation (ρ) of 1.05 means 1.05 seconds of work for every second, so the queue grows as long as orders arrive. A longer day leaves more orders over, and a drain then takes longer.

---

## Key Takeaways

- Stopping the clock leaves out the orders still in the shop, and those are often the ones that wait longest.
- A drain takes no new orders and finishes the ones inside, so every order counts.
- Give the number of orders left over beside any mean.

[Output Analysis](../concepts/output-analysis.md#terminating-or-steady-state) explains when a day with an end is the right thing to simulate at all.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/yaml/end_conditions.yaml"
        # The End Conditions tutorial: a fixed horizon against a drain.
        # Run it with: desflow run end_conditions.yaml
        # With a drain after the hour: DRAIN=true desflow run end_conditions.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        resources:
          packers: {current_cap: 1, max_cap: 4}

        services:
          packing: {dist: constant, value: 1.5 s}

        arrivals:
          orders: {dist: exponential, rate: 0.7, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload: {event_type: order_packed}

        # Orders started, finished and still in the shop, and the mean wait, at the end
        stats: {level: typical, interval: 2 h}

        egress:
          - {type: Console}

        run:
          # No new orders after one hour
          until: 1 h
          # true: pack every order already in the shop before the run ends
          drain: ${DRAIN:-false}
        ```

    === "Builder"

        ```python title="docs/snippets/tutorials/end_conditions.py"
        """The End Conditions tutorial: a fixed horizon against a drain.

        One packer, an order every 1.43 seconds on average (rate 0.7) and 1.5 seconds of
        packing, for an hour. Every record is printed to the terminal, and the script prints the
        counts and the mean wait with a fixed horizon and with a drain at the end. To see only
        those lines, run:
        python end_conditions.py 2>/dev/null
        """

        import logging

        from desflow import ConsoleEgress, SimulationContext

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )


        def shop() -> SimulationContext:
            """The shop of First Simulation, busier: more orders than one packer can pack."""
            app = (
                SimulationContext(sim_id="Shop", factor=0, random_seed=42)
                .add_resource("packers", current_cap=1, max_cap=4)
                .add_service("packing", dist="constant", value=1.5)
                .add_arrival("orders", dist="exponential", rate=0.7, spawn="pack_order")
                # Orders started, finished and still in the shop, and the mean wait, at the end
                .with_stats("typical", interval=7200)
                .add_egress(ConsoleEgress())
            )

            @app.task(service_id="packing", resource_id="packers")
            def pack_order(task_id: int):
                return {"event_type": "order_packed"}

            return app


        app = shop()  # desflow explain and desflow check read this one


        def outcomes(drain: bool) -> dict:
            """Runs the hour, with or without a drain, and returns the counts and the wait."""
            app = shop()
            # No new orders after one hour; with drain, pack every order already in the shop
            app.run(until="1 h", drain=drain or None)
            r = app.env.stats.readings()
            name = "Shop.stats.{}".format
            return {
                "started": r[name("flows.orders.started")],
                "finished": r[name("flows.orders.finished")],
                "in_system": r[name("flows.orders.in_system")],
                "wait_mean": r[name("tasks.pack_order.wait_mean")],
                "end": app.env.now,
            }


        if __name__ == "__main__":
            for drain in (False, True):
                r = outcomes(drain)
                label = "drain  " if drain else "horizon"
                print(
                    f"{label}: ends at {r['end']:7.1f} s, {r['started']} started, "
                    f"{r['finished']} finished, {r['in_system']} left, "
                    f"mean wait {r['wait_mean']:5.2f} s"
                )
        ```

    === "Low-level"

        ```python title="docs/snippets/tutorials/end_conditions_low_level.py"
        """The End Conditions tutorial: a fixed horizon against a drain.

        One packer, an order every 1.43 seconds on average (rate 0.7) and 1.5 seconds of
        packing, for an hour. Every record is printed to the terminal, and the script prints the
        counts and the mean wait with a fixed horizon and with a drain at the end. To see only
        those lines, run:
        python end_conditions_low_level.py 2>/dev/null
        """

        import itertools
        import logging

        import simpy

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            Sampler,
            SimParameter,
        )

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.7)},
            service={"packing": DistributionConfig(dist="constant", value=1.5)},
            resources={"packers": CapacityConfig(current_cap=1, max_cap=4)},
        )


        def pack_order(env, sampler, packers, key, task_id):
            path_id = "Shop.service.packing"

            def publish(value):
                env.publish_event(key, value, task="pack_order", instance=task_id)

            env.stats.flow_started("orders")  # the order enters the shop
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
            env.stats.flow_finished("orders")


        def order_generator(env, sampler, packers, orders):
            arrival = env.registry.get_config("Shop.arrival.orders")
            try:
                for task_id in itertools.count():
                    yield env.timeout(sampler.sample(arrival))
                    key = f"orders-{task_id + 1}"
                    orders.append(env.process(pack_order(env, sampler, packers, key, task_id)))
            except simpy.Interrupt:
                pass  # no new orders after the hour


        def run(drain=False, factor=0.0):
            env = DynamicRealtimeEnvironment(factor=factor)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress([ConsoleEgress()])
            # Orders started, finished and still in the shop, and the mean wait, at the end
            env.setup_stats("Shop", "typical", interval=7200)
            packers = DynamicResource(env, "Shop", "packers")
            orders = []
            source = env.process(order_generator(env, Sampler(seed=42), packers, orders))
            try:
                env.run(until=3600)  # no new orders after one hour
                if drain:
                    # Stop the source, then run until every admitted order has ended
                    source.interrupt()
                    env.run(until=env.all_of([o for o in orders if o.is_alive]))
            finally:
                env.teardown()
            return env


        def outcomes(drain: bool) -> dict:
            """Runs the hour, with or without a drain, and returns the counts and the wait."""
            env = run(drain)
            r = env.stats.readings()
            name = "Shop.stats.{}".format
            return {
                "started": r[name("flows.orders.started")],
                "finished": r[name("flows.orders.finished")],
                "in_system": r[name("flows.orders.in_system")],
                "wait_mean": r[name("tasks.pack_order.wait_mean")],
                "end": env.now,
            }


        if __name__ == "__main__":
            for drain in (False, True):
                r = outcomes(drain)
                label = "drain  " if drain else "horizon"
                print(
                    f"{label}: ends at {r['end']:7.1f} s, {r['started']} started, "
                    f"{r['finished']} finished, {r['in_system']} left, "
                    f"mean wait {r['wait_mean']:5.2f} s"
                )
        ```
