# Switch a Task On Mid-run

From one day to the next, a shop offers gift wrapping, and some orders take a new way. This page adds such a step in the middle of a run: write the task from the start, send no orders to it, and open the way later.

It needs no Python. To add a whole new resource instead, see [Add Resources Mid-run](dynamic-topology.md).

---

## Before You Start

- [Task Flow, Routing and Rework](../../user-guide/model-parts/task-flow.md#choose-at-random) explains `weights`, which send a share of the orders one way.
- [Change Values During a Run](../../user-guide/live-runs-and-connectors/live-parameters.md#find-the-path) explains paths such as `Shop.variables.wrap_weight`.
- [Script an Experiment](../../user-guide/live-runs-and-connectors/scenarios.md#script-an-experiment) explains scenario steps.

---

## Steps

### Declare the Switch and the New Task

The switch is a variable, `wrap_weight`, and it starts at 0. Write the new task, its workers and its service as for any other task. The wrappers have nothing to do until the switch.

=== "YAML"

    ```yaml title="docs/snippets/yaml/switch_a_task_on.yaml:declare" hl_lines="2"
    # The switch: a weight of 0 sends no order to wrap_gift
    variables: {wrap_weight: 0}

    resources:
      packers: {current_cap: 1, max_cap: 1}
      # The new task's resource exists from the start, unused until the switch
      wrappers: {current_cap: 1, max_cap: 1}

    services:
      packing: {dist: constant, value: 2 s}
      wrapping: {dist: constant, value: 3 s}
    ```

=== "Builder"

    ```python title="docs/snippets/guides/switch_a_task_on_builder.py:declare" hl_lines="2"
    # The switch: a weight of 0 sends no order to wrap_gift
    .add_variable("wrap_weight", 0)
    .add_resource("packers", current_cap=1, max_cap=1)
    # The new task's resource exists from the start, unused until the switch
    .add_resource("wrappers", current_cap=1, max_cap=1)
    .add_service("packing", dist="constant", value="2 s")
    .add_service("wrapping", dist="constant", value="3 s")
    ```

=== "Low-level"

    ```python title="docs/snippets/guides/switch_a_task_on_low_level.py:declare" hl_lines="14"
    PARAMS = SimParameter(
        sim_id="Shop",
        arrival={"orders": DistributionConfig(dist="constant", value=5.0)},
        service={
            "packing": DistributionConfig(dist="constant", value=2.0),
            "wrapping": DistributionConfig(dist="constant", value=3.0),
        },
        resources={
            "packers": CapacityConfig(current_cap=1, max_cap=1),
            # The new task's resource exists from the start, unused until the switch
            "wrappers": CapacityConfig(current_cap=1, max_cap=1),
        },
        # The switch: a weight of 0 sends no order to wrap_gift
        variables={"wrap_weight": 0},
    )
    ```

### Route to the Task by the Switch

The task before it, `pack_order`, reads the variable as a weight: `registry["Shop.variables.wrap_weight"]`. Now the weights are 3 for shipping and 0 for wrapping, so every order ships. When the variable becomes 1, they are 3 to 1, and one order in four is wrapped. The value is read again for each order. In the low-level API, a `Router` takes the same rules.

=== "YAML"

    ```yaml title="docs/snippets/yaml/switch_a_task_on.yaml:route" hl_lines="7"
    pack_order:
      service: packing
      resource: packers
      payload: {event_type: order_packed}
      next:
        # Read when each order is packed: 3 to 0 before the switch, 3 to 1 after it
        weights: {ship_order: 3, wrap_gift: 'registry["Shop.variables.wrap_weight"]'}
    wrap_gift:
      service: wrapping
      resource: wrappers
      payload: {event_type: gift_wrapped}
      next: ship_order
    ```

=== "Builder"

    ```python title="docs/snippets/guides/switch_a_task_on_builder.py:route" hl_lines="8"
    @app.task(
        service_id="packing",
        resource_id="packers",
        # Read when each order is packed: 3 to 0 before the switch, 3 to 1 after it
        next={
            "weights": {
                "ship_order": 3,
                "wrap_gift": 'registry["Shop.variables.wrap_weight"]',
            }
        },
    )
    def pack_order(task_id: int):
        return {"event_type": "order_packed"}

    @app.task(service_id="wrapping", resource_id="wrappers", next="ship_order")
    def wrap_gift(task_id: int):
        return {"event_type": "gift_wrapped"}
    ```

=== "Low-level"

    ```python title="docs/snippets/guides/switch_a_task_on_low_level.py:route"
    # Read when each order is packed: 3 to 0 before the switch, 3 to 1 after it
    ROUTE = {
        "weights": {"ship_order": 3, "wrap_gift": 'registry["Shop.variables.wrap_weight"]'}
    }
    ```

### Turn It On With a Scenario Step

A step sets the variable to 1 after one minute. Its `record` writes down when that was. If the old way should end, give it a variable too, and set that one to 0.

=== "YAML"

    ```yaml title="docs/snippets/yaml/switch_a_task_on.yaml:scenario"
    # At 1 minute wrapping starts, and the step records what it did
    scenario:
      - at: 1 min
        path: Shop.variables.wrap_weight
        value: 1
        record: {intervention: gift_wrapping_on}
    ```

=== "Builder"

    ```python title="docs/snippets/guides/switch_a_task_on_builder.py:scenario"
    # At 1 minute wrapping starts, and the step records what it did
    app.add_scenario(
        [
            {
                "at": "1 min",
                "path": "Shop.variables.wrap_weight",
                "value": 1,
                "record": {"intervention": "gift_wrapping_on"},
            }
        ]
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/guides/switch_a_task_on_low_level.py:scenario"
    # At 1 minute wrapping starts, and the step records what it did
    SCHEDULE = [
        {
            "at": 60,
            "path": "Shop.variables.wrap_weight",
            "value": 1,
            "record": {"intervention": "gift_wrapping_on"},
        }
    ]
    ```

---

## Check the Result

Run `desflow run switch_a_task_on.yaml`, `python switch_a_task_on_builder.py` or `python switch_a_task_on_low_level.py`. An order comes every 5 seconds for 5 minutes:

- Before 1 minute, no `gift_wrapped` record appears.
- After it, 48 orders are packed and 9 of them are wrapped, the first at 65 seconds. One in four would be 12. With so few orders, chance makes a difference of that size.
- All three forms wrap the same orders, because they use the same seed.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/yaml/switch_a_task_on.yaml"
        # The Switch a Task On Mid-run guide: from 1 minute, one order in four is gift wrapped.
        # Run it with: desflow run switch_a_task_on.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        # The switch: a weight of 0 sends no order to wrap_gift
        variables: {wrap_weight: 0}

        resources:
          packers: {current_cap: 1, max_cap: 1}
          # The new task's resource exists from the start, unused until the switch
          wrappers: {current_cap: 1, max_cap: 1}

        services:
          packing: {dist: constant, value: 2 s}
          wrapping: {dist: constant, value: 3 s}

        arrivals:
          orders: {dist: constant, value: 5 s, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload: {event_type: order_packed}
            next:
              # Read when each order is packed: 3 to 0 before the switch, 3 to 1 after it
              weights: {ship_order: 3, wrap_gift: 'registry["Shop.variables.wrap_weight"]'}
          wrap_gift:
            service: wrapping
            resource: wrappers
            payload: {event_type: gift_wrapped}
            next: ship_order
          ship_order:
            payload: {event_type: order_shipped}

        # At 1 minute wrapping starts, and the step records what it did
        scenario:
          - at: 1 min
            path: Shop.variables.wrap_weight
            value: 1
            record: {intervention: gift_wrapping_on}

        run: {until: 5 min}
        ```

    === "Builder"

        ```python title="docs/snippets/guides/switch_a_task_on_builder.py"
        """The Switch a Task On Mid-run guide, Builder API: from 1 minute, one order in four
        is gift wrapped after packing.

        `build()` returns the app. Run it with: python switch_a_task_on_builder.py, which runs
        the shop for 5 simulated minutes and prints its events, as switch_a_task_on.yaml does.
        """

        import logging

        from desflow import ConsoleEgress, SimulationContext

        logging.basicConfig(level=logging.INFO)


        def build() -> SimulationContext:
            """The shop, with gift wrapping declared from the start and switched on at 1 min."""
            app = (
                SimulationContext(sim_id="Shop", factor=0, random_seed=42)
                .add_egress(ConsoleEgress())
                # The switch: a weight of 0 sends no order to wrap_gift
                .add_variable("wrap_weight", 0)
                .add_resource("packers", current_cap=1, max_cap=1)
                # The new task's resource exists from the start, unused until the switch
                .add_resource("wrappers", current_cap=1, max_cap=1)
                .add_service("packing", dist="constant", value="2 s")
                .add_service("wrapping", dist="constant", value="3 s")
                .add_arrival("orders", dist="constant", value="5 s", spawn="pack_order")
            )

            @app.task(
                service_id="packing",
                resource_id="packers",
                # Read when each order is packed: 3 to 0 before the switch, 3 to 1 after it
                next={
                    "weights": {
                        "ship_order": 3,
                        "wrap_gift": 'registry["Shop.variables.wrap_weight"]',
                    }
                },
            )
            def pack_order(task_id: int):
                return {"event_type": "order_packed"}

            @app.task(service_id="wrapping", resource_id="wrappers", next="ship_order")
            def wrap_gift(task_id: int):
                return {"event_type": "gift_wrapped"}

            @app.task()
            def ship_order(task_id: int):
                return {"event_type": "order_shipped"}

            # At 1 minute wrapping starts, and the step records what it did
            app.add_scenario(
                [
                    {
                        "at": "1 min",
                        "path": "Shop.variables.wrap_weight",
                        "value": 1,
                        "record": {"intervention": "gift_wrapping_on"},
                    }
                ]
            )
            return app


        if __name__ == "__main__":
            build().run(until=300)
        ```

    === "Low-level"

        ```python title="docs/snippets/guides/switch_a_task_on_low_level.py"
        """The Switch a Task On Mid-run guide, low-level API: from 1 minute, one order in four
        is gift wrapped after packing.

        The low-level version of switch_a_task_on_builder.py: a Router reads the weight from
        the registry each time an order is packed, and `run_scenario` changes it at 1 minute.
        python switch_a_task_on_low_level.py runs 5 simulated minutes at once.
        """

        import itertools
        import logging

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            Router,
            Sampler,
            SimParameter,
            Upstream,
            run_scenario,
        )

        logging.basicConfig(level=logging.INFO)

        UNTIL = 300
        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="constant", value=5.0)},
            service={
                "packing": DistributionConfig(dist="constant", value=2.0),
                "wrapping": DistributionConfig(dist="constant", value=3.0),
            },
            resources={
                "packers": CapacityConfig(current_cap=1, max_cap=1),
                # The new task's resource exists from the start, unused until the switch
                "wrappers": CapacityConfig(current_cap=1, max_cap=1),
            },
            # The switch: a weight of 0 sends no order to wrap_gift
            variables={"wrap_weight": 0},
        )
        # Read when each order is packed: 3 to 0 before the switch, 3 to 1 after it
        ROUTE = {
            "weights": {"ship_order": 3, "wrap_gift": 'registry["Shop.variables.wrap_weight"]'}
        }
        # At 1 minute wrapping starts, and the step records what it did
        SCHEDULE = [
            {
                "at": 60,
                "path": "Shop.variables.wrap_weight",
                "value": 1,
                "record": {"intervention": "gift_wrapping_on"},
            }
        ]


        def build(env: DynamicRealtimeEnvironment) -> None:
            """Starts the orders and the scenario on an environment that has PARAMS."""
            sampler = Sampler(seed=42)
            route = Router(ROUTE)
            # The routing task's own stream, as the blueprint and the builder draw from
            route.rng = sampler.generator("route.pack_order")
            shop = {
                "packers": DynamicResource(env, "Shop", "packers"),
                "wrappers": DynamicResource(env, "Shop", "wrappers"),
            }
            ids = {
                name: itertools.count() for name in ("pack_order", "wrap_gift", "ship_order")
            }

            def serve(key, task, service, resource, payload):
                task_id = next(ids[task])
                env.publish_event(key, {"status": "queued"}, task, task_id)
                with shop[resource].request() as request:
                    yield request
                    env.publish_event(key, {"status": "started"}, task, task_id)
                    path = f"Shop.service.{service}"
                    yield env.timeout(sampler.sample(env.registry.get_config(path)))
                    env.publish_event(key, payload, task, task_id)
                return task_id

            def order(key):
                task_id = yield from serve(
                    key, "pack_order", "packing", "packers", {"event_type": "order_packed"}
                )
                packed = Upstream(task_id, key, {}, {"event_type": "order_packed"})
                if route.choose(packed, env=env) == "wrap_gift":
                    yield from serve(
                        key, "wrap_gift", "wrapping", "wrappers", {"event_type": "gift_wrapped"}
                    )
                env.publish_event(
                    key, {"event_type": "order_shipped"}, "ship_order", next(ids["ship_order"])
                )

            def orders():
                gap = env.registry.get_config("Shop.arrival.orders")
                for number in itertools.count(1):
                    yield env.timeout(sampler.sample(gap))
                    env.process(order(f"orders-{number}"))

            env.process(orders())
            env.process(run_scenario(env, SCHEDULE, until=UNTIL))


        def run(egress=None):
            env = DynamicRealtimeEnvironment(factor=0)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress(egress or [ConsoleEgress()])
            build(env)
            try:
                env.run(until=UNTIL)
            finally:
                env.teardown()


        if __name__ == "__main__":
            run()
        ```
