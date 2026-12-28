# Opening Hours and Rush Times

Arrival rates change over the day, and a model with one constant rate leaves out the rush times. This page changes the arrival rate and the number of packers at set times, and gives a shop its opening hours.

---

## Before You Start

- [Changing Demand](../../learn/inputs/changing-demand.md) shows what a rush does to the waits.
- [Change Values Live](../../run-live/change-values-live.md) explains the paths that name a parameter.

---

## Steps

### Set the Opening Hours

For hours that are the same each day, write `daily` with a time of day in place of `at`. This shop takes orders from 9 to 5 on weekdays. `deactivate` stops the orders, and `activate` lets them come again:

=== "YAML"

    ```yaml title="docs/snippets/yaml/shop_hours.yaml:hours"
    scenario:
      - {at: 0, deactivate: orders}  # closed at midnight, when the run starts
      - {daily: "09:00", days: mon-fri, activate: orders}
      - {daily: "17:00", days: mon-fri, deactivate: orders}
    ```

=== "Builder"

    ```python title="docs/snippets/full/time-varying-arrivals/shop_hours.py:hours"
    app.add_step(0, deactivate="orders")  # closed at midnight, when the run starts
    app.add_step(daily="09:00", days="mon-fri", activate="orders")
    app.add_step(daily="17:00", days="mon-fri", deactivate="orders")
    ```

=== "Low-level"

    Your own process makes the arrivals, so it has to check whether the shop is open. `run_scenario(env, HOURS, until=WEEK, switch=switch)`, which you start with `env.process`, calls your `switch` with the names and `True` or `False`:

    ```python title="docs/snippets/full/time-varying-arrivals/shop_hours_low_level.py:hours"
    is_open = set()  # the arrivals that are on; empty at midnight, when the run starts


    def switch(names, on):
        """What an `activate` or `deactivate` step calls."""
        if on:
            is_open.update(names)
        else:
            is_open.difference_update(names)


    def orders(env, sampler, packers):
        gap = env.registry.get_config("Shop.arrival.orders")
        for number in itertools.count(1):
            yield env.timeout(sampler.sample(gap))
            if "orders" in is_open:
                env.process(pack_order(env, packers, f"orders-{number}"))


    HOURS = [
        Step(daily="09:00", days="mon-fri", activate="orders"),
        Step(daily="17:00", days="mon-fri", deactivate="orders"),
    ]
    ```

- The run needs a [`logical_start_time`](../time-and-run-control/index.md#logical-start-time), so that it knows the day and the hour.
- Orders that came before 5 are still packed.
- When orders come at night too, and only the staff is absent, leave the arrival on and set the number of packers to 0, as [Repeat a Step Every Day](scenarios-and-incidents.md#repeat-a-step-every-day) does.
- The closed hours count in averages over time, such as `utilization_avg`. Over one whole day, a packer who is busy from 9 to 5 without a break shows 33%, not 100%.

### Change Demand and Staff for a Rush

This shop runs for 5 minutes. From 120 to 180 seconds orders come twice as fast, and a second packer helps. A step does not end by itself, so two more steps set both values back. [Write a Scenario](scenarios-and-incidents.md#write-a-scenario) explains the parts of a step:

=== "YAML"

    ```yaml title="examples/yaml/changing_demand.yaml:schedule"
    scenario:
      # The rush: twice the orders, and a second packer, from 120 to 180 seconds
      - {at: 120, path: Shop.arrival.orders.rate, value: 0.8}
      - {at: 120, path: Shop.resources.packers.current_cap, value: 2}
      - {at: 180, path: Shop.arrival.orders.rate, value: 0.4}
      - {at: 180, path: Shop.resources.packers.current_cap, value: 1}
    ```

=== "Builder"

    ```python title="examples/builder/changing_demand_example.py:schedule"
    # The rush: twice the orders, and a second packer, from 120 to 180 seconds
    app.add_step(at=120, path="Shop.arrival.orders.rate", value=0.8)
    app.add_step(at=120, path="Shop.resources.packers.current_cap", value=2)
    app.add_step(at=180, path="Shop.arrival.orders.rate", value=0.4)
    app.add_step(at=180, path="Shop.resources.packers.current_cap", value=1)
    ```

=== "Low-level"

    ```python title="examples/low-level/changing_demand_example.py:schedule"
    # The rush: twice the orders, and a second packer, from 120 to 180 seconds
    SCHEDULE = [
        Step(at=120, path="Shop.arrival.orders.rate", value=0.8),
        Step(at=120, path="Shop.resources.packers.current_cap", value=2),
        Step(at=180, path="Shop.arrival.orders.rate", value=0.4),
        Step(at=180, path="Shop.resources.packers.current_cap", value=1),
    ]
    ```

    `run_scenario(env, SCHEDULE, until=300)` is the SimPy process that applies the steps. Start it with `env.process`, beside the arrivals.

### Effect of a Step

The next order already has its time, and keeps it. The new rate counts from the gap after that one. When the capacity is lowered, a busy packer finishes the order first, as [Units and Queues](../resources-and-queues/units-and-queues.md#change-the-capacity-during-a-run) explains.

---

## Check the Result

Run the example below and look at `Shop.stats.resources.packers.capacity`, which is published every 60 seconds. It is 1 at 120 seconds, 2 at 180 and 1 again at 240. So the second packer worked from 120 to 180 seconds.

At 120 it still shows 1, because the value is read just before the change arrives at the packers.

---

## Example

The `changing_demand` example is the model above: one packer, an order every 2.5 seconds on average (`rate: 0.4`), and a rush with a second packer from 120 to 180 seconds. It needs no Docker service and ends on its own after 300 simulation seconds.

=== "YAML"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get changing-demand --api yaml
        cd changing-demand/yaml

        # 3. Run it
        desflow run changing_demand.yaml
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get changing-demand --api yaml
        cd changing-demand/yaml

        # 3. Run it
        desflow run changing_demand.yaml
        ```

=== "Builder"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get changing-demand --api builder
        cd changing-demand/builder

        # 3. Run it
        uv run --no-project --with desflow changing_demand_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get changing-demand --api builder
        cd changing-demand/builder

        # 3. Run it
        python changing_demand_example.py
        ```

=== "Low-level"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get changing-demand --api low-level
        cd changing-demand/low-level

        # 3. Run it
        uv run --no-project --with desflow changing_demand_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get changing-demand --api low-level
        cd changing-demand/low-level

        # 3. Run it
        python changing_demand_example.py
        ```

---

## Full Files

??? example "Set the Opening Hours"

    === "YAML"

        ```yaml title="docs/snippets/yaml/shop_hours.yaml"
        # A shop with opening hours: orders come from 09:00 to 17:00 on weekdays, and at no
        # other time.
        #
        # Run it with: desflow run shop_hours.yaml --stdout

        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 4
          logical_start_time: "2026-03-02T00:00:00"  # a Monday

        resources:
          packers: {current_cap: 2}

        arrivals:
          orders: {dist: exponential, mean: 4 min, spawn: pack_order}

        tasks:
          pack_order:
            resource: packers
            service_time: 6 min
            payload: {event_type: order_packed}

        scenario:
          - {at: 0, deactivate: orders}  # closed at midnight, when the run starts
          - {daily: "09:00", days: mon-fri, activate: orders}
          - {daily: "17:00", days: mon-fri, deactivate: orders}

        run: {until: 7 days}
        ```

    === "Builder"

        ```python title="docs/snippets/full/time-varying-arrivals/shop_hours.py"
        """A shop with opening hours: orders come from 09:00 to 17:00 on weekdays, and at no other
        time. The builder form of shop_hours.yaml. Run it with: python shop_hours.py
        """

        from datetime import datetime

        from desflow import ConsoleEgress, SimulationContext

        app = SimulationContext(
            sim_id="Shop",
            factor=0,
            random_seed=4,
            logical_start_time=datetime(2026, 3, 2),  # a Monday
        )
        app.add_resource("packers", current_cap=2)
        app.add_arrival("orders", dist="exponential", mean="4 min", spawn="pack_order")


        @app.task(resource_id="packers", service_time="6 min")
        def pack_order(task_id):
            return {"event_type": "order_packed"}


        app.add_step(0, deactivate="orders")  # closed at midnight, when the run starts
        app.add_step(daily="09:00", days="mon-fri", activate="orders")
        app.add_step(daily="17:00", days="mon-fri", deactivate="orders")

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="7 days")
        ```

    === "Low-level"

        ```python title="docs/snippets/full/time-varying-arrivals/shop_hours_low_level.py"
        """A shop with opening hours: orders come from 09:00 to 17:00 on weekdays, and at no other
        time. The low-level form of shop_hours.yaml. Run it with: python shop_hours_low_level.py
        """

        import itertools
        from datetime import datetime, timezone

        import simpy

        from desflow import (
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            Sampler,
            SimParameter,
            Step,
            run_scenario,
        )

        WEEK = 7 * 24 * 3600
        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", mean=240)},
        )


        def pack_order(env, packers, key):
            with packers.request() as request:
                yield request
                yield env.timeout(360)
            env.publish_event(key, {"event_type": "order_packed"}, task="pack_order")


        is_open = set()  # the arrivals that are on; empty at midnight, when the run starts


        def switch(names, on):
            """What an `activate` or `deactivate` step calls."""
            if on:
                is_open.update(names)
            else:
                is_open.difference_update(names)


        def orders(env, sampler, packers):
            gap = env.registry.get_config("Shop.arrival.orders")
            for number in itertools.count(1):
                yield env.timeout(sampler.sample(gap))
                if "orders" in is_open:
                    env.process(pack_order(env, packers, f"orders-{number}"))


        HOURS = [
            Step(daily="09:00", days="mon-fri", activate="orders"),
            Step(daily="17:00", days="mon-fri", deactivate="orders"),
        ]


        def main():
            monday = datetime(2026, 3, 2, tzinfo=timezone.utc)
            env = DynamicRealtimeEnvironment(factor=0, logical_start_time=monday)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress([ConsoleEgress(format="json")])
            env.process(run_scenario(env, HOURS, until=WEEK, switch=switch))
            env.process(orders(env, Sampler(seed=4), simpy.Resource(env, capacity=2)))
            env.run(until=WEEK)
            env.teardown()


        if __name__ == "__main__":
            main()
        ```

??? example "Change Demand and Staff for a Rush"

    === "YAML"

        ```yaml title="examples/yaml/changing_demand.yaml"
        # Changing demand: a rush of orders and a second packer for it, on a schedule, in YAML.
        #
        # The YAML version of changing_demand_example.py, which --api builder downloads. An
        # order arrives every 2.5 seconds on average (rate 0.4), and every 1.25 seconds (rate
        # 0.8) during a rush from 120 to 180 seconds. A second packer works during the rush.
        # Each change applies before every other event at its time, so the arrival gap drawn at
        # 120 already uses the rush rate.
        #
        # Needs no containers. Runs unpaced and ends after 300 simulation seconds.
        # Run it from its folder with: desflow run changing_demand.yaml

        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        resources:
          packers: {current_cap: 1, max_cap: 2}

        services:
          packing: {dist: triangular, low: 1 s, mode: 2 s, high: 3 s}

        arrivals:
          orders: {dist: exponential, rate: 0.4, spawn: pack}

        tasks:
          pack:
            service: packing
            resource: packers
            payload: {event_type: order_packed}

        scenario:
          # The rush: twice the orders, and a second packer, from 120 to 180 seconds
          - {at: 120, path: Shop.arrival.orders.rate, value: 0.8}
          - {at: 120, path: Shop.resources.packers.current_cap, value: 2}
          - {at: 180, path: Shop.arrival.orders.rate, value: 0.4}
          - {at: 180, path: Shop.resources.packers.current_cap, value: 1}

        # Every 60 seconds: the packers' readings and the mean wait so far.
        stats: {level: typical, interval: 60}

        run: {until: 300}
        ```

    === "Builder"

        ```python title="examples/builder/changing_demand_example.py"
        """Changing demand: a rush of orders and a second packer for it, on a schedule, builder API.

        An order arrives every 2.5 seconds on average (rate 0.4), and every 1.25 seconds
        (rate 0.8) during a rush from 120 to 180 seconds. A second packer works during the
        rush. Each change applies before every other event at its time, so the arrival gap
        drawn at 120 already uses the rush rate.

        Needs no containers. Runs unpaced and ends after 300 simulation seconds.
        """

        import logging

        from desflow import ConsoleEgress, SimulationContext

        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
            datefmt="%H:%M:%S",
        )

        app = (
            SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            .add_egress(ConsoleEgress())
            .add_resource("packers", current_cap=1, max_cap=2)
            .add_service("packing", dist="triangular", low=1, mode=2, high=3)
            .add_arrival("orders", dist="exponential", rate=0.4)
            # Every 60 seconds: the packers' readings and the mean wait so far
            .with_stats("typical", interval=60.0)
        )


        @app.task(service_id="packing", resource_id="packers")
        def pack(task_id, context):
            return {"event_type": "order_packed"}


        @app.arrival_loop("orders")
        def order_loop(context):
            while True:
                entity = yield context.wait_for_arrival("orders")
                context.spawn(pack(context.next_instance("pack"), context, entity=entity))


        # The rush: twice the orders, and a second packer, from 120 to 180 seconds
        app.add_step(at=120, path="Shop.arrival.orders.rate", value=0.8)
        app.add_step(at=120, path="Shop.resources.packers.current_cap", value=2)
        app.add_step(at=180, path="Shop.arrival.orders.rate", value=0.4)
        app.add_step(at=180, path="Shop.resources.packers.current_cap", value=1)


        def run():
            """Runs 300 simulation seconds."""
            app.run(until=300)


        if __name__ == "__main__":
            run()
        ```

    === "Low-level"

        ```python title="examples/low-level/changing_demand_example.py"
        """Changing demand: a rush of orders and a second packer for it, on a schedule, low-level API.

        The low-level version of `builder/changing_demand_example.py`. An order arrives every
        2.5 seconds on average (rate 0.4), and every 1.25 seconds (rate 0.8) during a rush
        from 120 to 180 seconds. A second packer works during the rush. `run_scenario`
        applies each change before every other event at its time, so the arrival gap drawn
        at 120 already uses the rush rate.

        Needs no containers. Runs unpaced and ends after 300 simulation seconds.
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
            Step,
            run_scenario,
        )

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.4)},
            service={"packing": DistributionConfig(dist="triangular", low=1, mode=2, high=3)},
            resources={"packers": CapacityConfig(current_cap=1, max_cap=2)},
        )

        # The rush: twice the orders, and a second packer, from 120 to 180 seconds
        SCHEDULE = [
            Step(at=120, path="Shop.arrival.orders.rate", value=0.8),
            Step(at=120, path="Shop.resources.packers.current_cap", value=2),
            Step(at=180, path="Shop.arrival.orders.rate", value=0.4),
            Step(at=180, path="Shop.resources.packers.current_cap", value=1),
        ]


        def pack(env, sampler, packers, key, task_id):
            path_id = "Shop.service.packing"

            def publish(value):
                env.publish_event(key, value, task="pack", instance=task_id)

            env.stats.flow_started("orders")
            publish(
                {"path_id": path_id, "sim_id": "Shop", "service": "packing", "status": "queued"}
            )
            env.stats.task_queued("pack", task_id)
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
                env.stats.task_started("pack", task_id)
                yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
                publish({"event_type": "order_packed"})
                env.stats.task_finished("pack", task_id)
            env.stats.flow_finished("orders")


        def order_generator(env, sampler, packers):
            gap = env.registry.get_config("Shop.arrival.orders")
            for number in itertools.count(1):
                # The gap is drawn from the rate in force now
                yield env.timeout(sampler.sample(gap))
                env.process(pack(env, sampler, packers, f"orders-{number}", number - 1))


        def build(env):
            return DynamicResource(env, "Shop", "packers")


        def processes(env, sampler, packers):
            """The arrivals and the schedule, in the builder's order."""
            return [
                order_generator(env, sampler, packers),
                run_scenario(env, SCHEDULE, until=300),
            ]


        def run():
            env = DynamicRealtimeEnvironment(factor=0)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress([ConsoleEgress()])
            # Every 60 seconds: the packers' readings and the mean wait so far
            env.setup_stats("Shop", "typical", interval=60.0)
            sampler = Sampler(seed=42)
            packers = build(env)
            for process in processes(env, sampler, packers):
                env.process(process)
            try:
                env.run(until=300)
            finally:
                env.teardown()


        if __name__ == "__main__":
            run()
        ```
