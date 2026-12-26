# Opening Hours and Rush Times

Orders pour in at lunch, and few come at three. A model with one constant rate misses the rush, and the rush is what the staff has to be planned for. This page changes the arrival rate and the number of packers at set times, and gives a shop its opening hours.

---

## Before You Start

- [Changing Demand](../../learn/inputs/changing-demand.md) shows what a rush does to the waits.
- [Change Values During a Run](../../user-guide/live-runs-and-connectors/live-parameters.md) explains the paths that name a parameter.

---

## Steps

### Find the Path of Each Parameter

Each value that changes has a path. The arrival rate is `Shop.arrival.orders.rate`, and the number of packers is `Shop.resources.packers.current_cap`.

### Write One Step for Each Change

A step says when (`at`), what (`path`) and the new value. This shop runs for 5 minutes. From 120 to 180 seconds orders come twice as fast, and a second packer helps:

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

    `add_step(at, path=..., value=...)` adds one step. A step can also carry a `record`, a ground-truth label, an `interrupt`, or an `activate` or `deactivate` that turns an arrival on or off.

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

### Return Each Parameter to Its Usual Value

A step does not end by itself. Write a second one that sets the value back, as the example does at 180 seconds.

### Give the Shop Opening Hours

For hours that are the same each day, write `daily` with a time of day in place of `at`. This shop takes orders from 9 to 5 on weekdays. `deactivate` stops the orders, and `activate` lets them come again:

=== "YAML"

    ```yaml title="docs/snippets/yaml/shop_hours.yaml:hours"
    scenario:
      - {at: 0, deactivate: orders}  # closed at midnight, when the run starts
      - {daily: "09:00", days: mon-fri, activate: orders}
      - {daily: "17:00", days: mon-fri, deactivate: orders}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/hours_and_reorder.py:hours"
    app.add_step(0, deactivate="orders")  # closed at midnight, when the run starts
    app.add_step(daily="09:00", days="mon-fri", activate="orders")
    app.add_step(daily="17:00", days="mon-fri", deactivate="orders")
    ```

=== "Low-level"

    Your own process makes the arrivals, so it has to look whether the shop is open. `run_scenario` calls your `switch` with the names and `True` or `False`:

    ```python title="docs/snippets/pages/shop_forms_low_level.py:hours"
    is_open = set()  # the arrivals that are on; empty at midnight, when the run starts


    def switch(names, on):
        """What an `activate` or `deactivate` step calls."""
        if on:
            is_open.update(names)
        else:
            is_open.difference_update(names)


    def orders(env):
        gap = env.registry.get_config("Shop.arrival.orders")
        while True:
            yield env.timeout(sampler.sample(gap))
            if "orders" in is_open:
                placed.append(env.now)  # start the work of the order here


    HOURS = [
        Step(daily="09:00", days="mon-fri", activate="orders"),
        Step(daily="17:00", days="mon-fri", deactivate="orders"),
    ]
    WEEK = 7 * 24 * 3600
    env.process(run_scenario(env, HOURS, until=WEEK, switch=switch))
    env.process(orders(env))
    ```

- The run needs a [`logical_start_time`](../../user-guide/time-and-pacing/clocks-and-pacing.md#logical-start-time), so that it knows the day and the hour.
- Orders that came before 5 are still packed.
- Do orders come at night too, and only the staff goes home? Then leave the arrival on and set the number of packers to 0, as [Repeat a Step Every Day](../../user-guide/live-runs-and-connectors/scenarios.md#repeat-a-step-every-day) does.
- The closed hours count in averages over time, such as `utilization_avg`. Over one whole day, a packer who is busy from 9 to 5 without a break shows 33%, not 100%.

### Know What a Step Reaches

The next order already has its time, and keeps it. The new rate counts from the gap after that one. When you take a packer away, the one who is packing finishes first, as [Units and Queues](../../user-guide/resources/units-and-queues.md#change-the-capacity-during-a-run) explains.

### Boundaries

What if a step and an order come at the same second?

- **A step goes first.** The order that arrives then draws its next gap from the new value.
- **Steps at the same time** apply in the order written.
- **A step at the end of the run**, or later, never applies.

In this shop an order comes every 10 seconds. A step at 30 seconds makes that 5:

=== "YAML"

    ```yaml title="docs/snippets/yaml/time_varying_arrivals.yaml:boundary"
    simulation: {sim_id: Shop, factor: 0}

    egress:
      - {type: Console}

    arrivals:
      orders: {dist: constant, value: 10 s, spawn: arrive}

    tasks:
      # No service and no resource: it publishes its payload as the order arrives
      arrive:
        payload: {event_type: order_arrived}

    scenario:
      - {at: 30 s, path: Shop.arrival.orders.value, value: 5}

    run: {until: 50 s}
    ```

=== "Builder"

    ```python title="docs/snippets/guides/time_varying_arrivals.py:boundary"
    def arrivals(until: float) -> tuple:
        """Orders every 10 s, every 5 s from 30 s: the arrival times, and the gap in
        force at the end."""
        app = (
            SimulationContext("Shop", factor=0)
            .add_arrival("orders", dist="constant", value=10)
            .add_step(30, path="Shop.arrival.orders.value", value=5)
        )
        times = []

        @app.arrival_loop("orders")
        def order_loop(context):
            while True:
                yield context.wait_for_arrival("orders")
                times.append(context.env.now)

        app.run(until=until)
        return times, app.env.registry.get("Shop.arrival.orders.value").value
    ```

=== "Low-level"

    ```python title="docs/snippets/guides/time_varying_arrivals_low_level.py:boundary"
    def arrivals(until: float) -> tuple:
        """Orders every 10 s, every 5 s from 30 s: the arrival times, and the gap in
        force at the end."""
        env = DynamicRealtimeEnvironment(factor=0)
        env.registry.register_sim_parameter(
            SimParameter(
                sim_id="Shop",
                arrival={"orders": DistributionConfig(dist="constant", value=10)},
            )
        )
        sampler, times = Sampler(seed=1), []

        def orders():
            gap = env.registry.get_config("Shop.arrival.orders")
            while True:
                yield env.timeout(sampler.sample(gap))
                times.append(env.now)

        steps = [Step(at=30, path="Shop.arrival.orders.value", value=5)]
        env.process(run_scenario(env, steps, until=until))
        env.process(orders())
        env.run(until=until)
        env.teardown()
        return times, env.registry.get("Shop.arrival.orders.value").value
    ```

Orders arrive at 10, 20, **30, 35**, 40 and 45 seconds. The order at 30 already uses the new gap. If you stop at 30 seconds, with `desflow run time_varying_arrivals.yaml --until 30`, only 10 and 20 arrive, and the step never applies.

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
