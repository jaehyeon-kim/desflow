# Changing Demand

A shop is rarely steady. On most of the day an order arrives every 2.5 seconds, and one packer copes easily. From 20 to 40 minutes a promotion more than doubles that. **What does a 20-minute rush do to the waits, and does a second packer for the rush help?**

One packer packs at most 40 orders a minute. Outside the rush 24 arrive, and during it 54.

---

## Write the Schedule

A **scenario** is a list of changes, each with its time. The rush needs four: at 20 minutes more orders and more packers, at 40 minutes both back to normal. Each step names the value it changes by its path:

=== "YAML"

    ```yaml title="docs/snippets/yaml/changing_demand.yaml:schedule"
    # The rush from 20 to 40 minutes: an order every 1.11 s on average (rate 0.9),
    # and RUSH_PACKERS packers
    scenario:
      - {at: 20 min, path: Shop.arrival.orders.rate, value: 0.9}
      - {at: 20 min, path: Shop.resources.packers.current_cap, value: "${RUSH_PACKERS:-1}"}
      - {at: 40 min, path: Shop.arrival.orders.rate, value: 0.4}
      - {at: 40 min, path: Shop.resources.packers.current_cap, value: 1}
    ```

    `${RUSH_PACKERS:-1}` reads the environment variable `RUSH_PACKERS`, so `RUSH_PACKERS=2 desflow run changing_demand.yaml` runs the second plan.

=== "Builder"

    ```python title="docs/snippets/tutorials/changing_demand.py:schedule"
    # The rush from 20 to 40 minutes: an order every 1.11 s on average (rate 0.9),
    # and rush_packers packers
    .add_scenario(
        [
            {"at": "20 min", "path": "Shop.arrival.orders.rate", "value": 0.9},
            {
                "at": "20 min",
                "path": "Shop.resources.packers.current_cap",
                "value": rush_packers,
            },
            {"at": "40 min", "path": "Shop.arrival.orders.rate", "value": 0.4},
            {
                "at": "40 min",
                "path": "Shop.resources.packers.current_cap",
                "value": 1,
            },
        ]
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/changing_demand_low_level.py:schedule"
    def schedule(rush_packers):
        """The rush from 20 to 40 minutes, with rush_packers packers.

        During the rush an order arrives every 1.11 s on average (rate 0.9).
        """
        return [
            {"at": 1200, "path": "Shop.arrival.orders.rate", "value": 0.9},
            {
                "at": 1200,
                "path": "Shop.resources.packers.current_cap",
                "value": rush_packers,
            },
            {"at": 2400, "path": "Shop.arrival.orders.rate", "value": 0.4},
            {"at": 2400, "path": "Shop.resources.packers.current_cap", "value": 1},
        ]
    ```

    `run_scenario` is the SimPy process that applies the steps:

    ```python title="docs/snippets/tutorials/changing_demand_low_level.py:run"
    # Each step applies before every other event at its time
    env.process(run_scenario(env, schedule(rush_packers), until=3600))
    ```

The times are in simulated minutes, so the rush comes at the same moment on every run.

---

## Compare the Two Plans

Save the files from [Full Files](#full-files) in one folder. Run the hour with one packer in the rush, then with two:

=== "YAML"

    ```bash
    # One packer in the rush: orders packed, mean wait and longest wait
    desflow run changing_demand.yaml --stdout | grep -E 'pack_order\.(finished|wait_mean|wait_max)"' | tail -3
    # Two packers in the rush
    RUSH_PACKERS=2 desflow run changing_demand.yaml --stdout | grep -E 'pack_order\.(finished|wait_mean|wait_max)"' | tail -3
    ```

    <!-- records: rush-yaml -->
    ```text
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.finished","value":2054}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.wait_mean","value":177.806243989145}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.wait_max","value":453.38095500451755}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.finished","value":2054}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.wait_mean","value":0.9256089466996981}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.wait_max","value":11.477742012224326}
    ```

=== "Builder"

    ```bash
    python changing_demand.py 2>/dev/null
    ```

    ```text
    1 in the rush: 2054 packed, mean wait 177.81 s, longest 453.38 s
    2 in the rush: 2054 packed, mean wait  0.93 s, longest  11.48 s
    ```

=== "Low-level"

    ```bash
    python changing_demand_low_level.py 2>/dev/null
    ```

    ```text
    1 in the rush: 2054 packed, mean wait 177.81 s, longest 453.38 s
    2 in the rush: 2054 packed, mean wait  0.93 s, longest  11.48 s
    ```

| In the rush | Orders packed | Mean wait | Longest wait |
|---|---|---|---|
| one packer | 2,054 | 178 seconds | 453 seconds |
| two packers | 2,054 | 0.93 seconds | 11 seconds |

**A second packer for 20 minutes removes a wait of more than seven minutes.** Both plans pack the same number of orders. A report that counts only packed orders would call them equal.

---

## A Rush Lasts Longer Than the Rush

Look at when the orders waited:

![Waits by the time packing started: with one packer they climb from 20 minutes to 453 s at 48 minutes and are back to near 0 by 59 minutes; with two packers in the rush they stay near 0](../../assets/charts/rush-waits.png)

The rush ends at 40 minutes, and the longest wait comes at 48. During the rush 54 orders a minute arrive and 40 are packed, so the queue grows by 14 a minute. When the rush ends, a long queue is still there, and the orders that join it wait behind it. The packer needs until about 59 minutes to clear it.

This is different from a shop that is always too busy, where the queue never clears. [Queues and Capacity](../first-model/queues-and-capacity.md) shows that case.

It also means that an average over the hour hides the problem: it mixes quiet minutes with the rush. For a day with a rush, report the longest wait too, or the average of the rush alone.

---

## Key Takeaways

- A scenario changes any value of the model at set times.
- A queue built in a rush outlasts the rush, so the worst waits come after it.
- Report the longest wait beside the average when demand changes during the day.

[Opening Hours and Rush Times](../../how-to/modelling/time-varying-arrivals.md) shows shifts and a pattern that repeats every day. [Queueing Basics](../concepts/queueing-basics.md#utilisation) explains when a queue clears.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/yaml/changing_demand.yaml"
        # The Changing Demand tutorial: a 20-minute rush, with one packer or two.
        # Run it with: desflow run changing_demand.yaml
        # With a second packer for the rush: RUSH_PACKERS=2 desflow run changing_demand.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        resources:
          packers: {current_cap: 1, max_cap: 2}

        services:
          packing: {dist: constant, value: 1.5 s}

        arrivals:
          orders: {dist: exponential, rate: 0.4, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload: {event_type: order_packed}

        # The rush from 20 to 40 minutes: an order every 1.11 s on average (rate 0.9),
        # and RUSH_PACKERS packers
        scenario:
          - {at: 20 min, path: Shop.arrival.orders.rate, value: 0.9}
          - {at: 20 min, path: Shop.resources.packers.current_cap, value: "${RUSH_PACKERS:-1}"}
          - {at: 40 min, path: Shop.arrival.orders.rate, value: 0.4}
          - {at: 40 min, path: Shop.resources.packers.current_cap, value: 1}

        # Orders packed, and the mean and longest wait, at the end
        stats: {level: typical, interval: 2 h}

        egress:
          - {type: Console}

        run: {until: 1 h}
        ```

    === "Builder"

        ```python title="docs/snippets/tutorials/changing_demand.py"
        """The Changing Demand tutorial: a 20-minute rush, with one packer or two.

        One packer and 1.5 seconds of packing. An order arrives every 2.5 seconds on average
        (rate 0.4), and every 1.11 seconds (rate 0.9) from 20 to 40 minutes. Every record is
        printed to the terminal, and the script prints the waits with one packer through the
        rush and with a second packer for it. To see only those lines, run:
        python changing_demand.py 2>/dev/null
        """

        import logging

        from desflow import ConsoleEgress, SimulationContext

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )


        def shop(rush_packers: int) -> SimulationContext:
            """The shop of First Simulation, with a rush from 20 to 40 minutes."""
            app = (
                SimulationContext(sim_id="Shop", factor=0, random_seed=42)
                .add_resource("packers", current_cap=1, max_cap=2)
                .add_service("packing", dist="constant", value=1.5)
                .add_arrival("orders", dist="exponential", rate=0.4)
                # The rush from 20 to 40 minutes: an order every 1.11 s on average (rate 0.9),
                # and rush_packers packers
                .add_scenario(
                    [
                        {"at": "20 min", "path": "Shop.arrival.orders.rate", "value": 0.9},
                        {
                            "at": "20 min",
                            "path": "Shop.resources.packers.current_cap",
                            "value": rush_packers,
                        },
                        {"at": "40 min", "path": "Shop.arrival.orders.rate", "value": 0.4},
                        {
                            "at": "40 min",
                            "path": "Shop.resources.packers.current_cap",
                            "value": 1,
                        },
                    ]
                )
                # Orders packed, and the mean and longest wait, at the end
                .with_stats("typical", interval=7200)
                .add_egress(ConsoleEgress())
            )

            @app.task(service_id="packing", resource_id="packers")
            def pack_order(task_id: int):
                return {"event_type": "order_packed"}

            @app.arrival_loop("orders")
            def order_generator(context: SimulationContext):
                task_id = 0
                while True:
                    # The gap is drawn from the rate in force now
                    order = yield context.wait_for_arrival("orders")
                    context.spawn(pack_order(task_id, entity=order))
                    task_id += 1

            return app


        def outcomes(rush_packers: int) -> dict:
            """Runs the hour and returns the orders packed and their waits."""
            app = shop(rush_packers)
            app.run(until="1 h")
            r = app.env.stats.readings()
            name = "Shop.stats.tasks.pack_order.{}".format
            return {
                "finished": r[name("finished")],
                "wait_mean": r[name("wait_mean")],
                "wait_max": r[name("wait_max")],
            }


        if __name__ == "__main__":
            for packers in (1, 2):
                r = outcomes(packers)
                print(
                    f"{packers} in the rush: {r['finished']} packed, "
                    f"mean wait {r['wait_mean']:5.2f} s, longest {r['wait_max']:6.2f} s"
                )
        ```

    === "Low-level"

        ```python title="docs/snippets/tutorials/changing_demand_low_level.py"
        """The Changing Demand tutorial: a 20-minute rush, with one packer or two.

        One packer and 1.5 seconds of packing. An order arrives every 2.5 seconds on average
        (rate 0.4), and every 1.11 seconds (rate 0.9) from 20 to 40 minutes. Every record is
        printed to the terminal, and the script prints the waits with one packer through the
        rush and with a second packer for it. To see only those lines, run:
        python changing_demand_low_level.py 2>/dev/null
        """

        import itertools
        import logging

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            Sampler,
            SimParameter,
            run_scenario,
        )

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.4)},
            service={"packing": DistributionConfig(dist="constant", value=1.5)},
            resources={"packers": CapacityConfig(current_cap=1, max_cap=2)},
        )


        def schedule(rush_packers):
            """The rush from 20 to 40 minutes, with rush_packers packers.

            During the rush an order arrives every 1.11 s on average (rate 0.9).
            """
            return [
                {"at": 1200, "path": "Shop.arrival.orders.rate", "value": 0.9},
                {
                    "at": 1200,
                    "path": "Shop.resources.packers.current_cap",
                    "value": rush_packers,
                },
                {"at": 2400, "path": "Shop.arrival.orders.rate", "value": 0.4},
                {"at": 2400, "path": "Shop.resources.packers.current_cap", "value": 1},
            ]


        def pack_order(env, sampler, packers, key, task_id):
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
            arrival = env.registry.get_config("Shop.arrival.orders")
            for task_id in itertools.count():
                # The gap is drawn from the rate in force now
                yield env.timeout(sampler.sample(arrival))
                key = f"orders-{task_id + 1}"
                env.process(pack_order(env, sampler, packers, key, task_id))


        def run(rush_packers=1, factor=0.0):
            env = DynamicRealtimeEnvironment(factor=factor)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress([ConsoleEgress()])
            # Orders packed, and the mean and longest wait, at the end
            env.setup_stats("Shop", "typical", interval=7200)
            packers = DynamicResource(env, "Shop", "packers")
            # Each step applies before every other event at its time
            env.process(run_scenario(env, schedule(rush_packers), until=3600))
            env.process(order_generator(env, Sampler(seed=42), packers))
            try:
                env.run(until=3600)
            finally:
                env.teardown()
            return env


        def outcomes(rush_packers: int) -> dict:
            """Runs the hour and returns the orders packed and their waits."""
            r = run(rush_packers).stats.readings()
            name = "Shop.stats.tasks.pack_order.{}".format
            return {
                "finished": r[name("finished")],
                "wait_mean": r[name("wait_mean")],
                "wait_max": r[name("wait_max")],
            }


        if __name__ == "__main__":
            for packers in (1, 2):
                r = outcomes(packers)
                print(
                    f"{packers} in the rush: {r['finished']} packed, "
                    f"mean wait {r['wait_mean']:5.2f} s, longest {r['wait_max']:6.2f} s"
                )
        ```
