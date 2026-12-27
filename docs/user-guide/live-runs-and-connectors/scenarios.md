# Scenarios and Random Incidents

A scenario changes parameters at set times, and an incident changes them at random times. Both are part of the model, so every run with the same seed repeats them exactly. Use them in experiments, in demos and in tests of a monitoring system.

---

## Write a Scenario

A **scenario** is a list of changes, each with its time and the [path](live-parameters.md#find-the-path) it changes:

=== "YAML"

    ```yaml title="docs/snippets/yaml/scenario.yaml"
    # The first blueprint with a scripted experiment: a second packer starts at 30 s.
    # From 1 min, orders arrive twice as fast: the average gap falls from 5 s to 2.5 s
    # (rate 0.2 to 0.4). The extra packer leaves at 2 min. Every change lands at
    # exactly that simulation time, on every run.
    simulation: {sim_id: Shop, factor: 0, random_seed: 1}

    egress:
      - {type: Console}

    resources:
      packers: {current_cap: 1, max_cap: 3}

    services:
      packing: {dist: normal, mean: 4 s, std: 1 s}

    arrivals:
      # An order every 5 s on average (rate 0.2), 2.5 s from 1 min
      orders: {dist: exponential, rate: 0.2, spawn: pack_order}

    tasks:
      pack_order:
        service: packing
        resource: packers
        payload: {event_type: order_packed}

    # The packers' capacity and queue every 10 seconds, to see each change land
    stats: minimal

    scenario:
      - {at: 30, path: Shop.resources.packers.current_cap, value: 2}
      - {at: 1 min, path: Shop.arrival.orders.rate, value: 0.4}
      - {at: 2 min, path: Shop.resources.packers.current_cap, value: 1}

    run: {until: 3 min}
    ```

=== "Builder"

    ```python title="docs/snippets/full/scenarios/scenario.py:steps"
    app.add_step(at=30, path="Shop.resources.packers.current_cap", value=2)
    app.add_step(at="1 min", path="Shop.arrival.orders.rate", value=0.4)
    app.add_step(at="2 min", path="Shop.resources.packers.current_cap", value=1)
    ```

=== "Low-level"

    ```python title="docs/snippets/full/scenarios/scenario_low_level.py:steps"
    STEPS = [
        Step(at=30, path="Shop.resources.packers.current_cap", value=2),
        Step(at="1 min", path="Shop.arrival.orders.rate", value=0.4),
        Step(at="2 min", path="Shop.resources.packers.current_cap", value=1),
    ]
    env.process(run_scenario(env, STEPS, until=180))
    ```

The second packer comes at 30 seconds. From one minute, orders come twice as fast. At two minutes the packer leaves again.

A step comes before everything else that happens at the same time. [Boundaries](../../how-to/modelling/time-varying-arrivals.md#boundaries) shows what that means for an order at that very second, and for a step at the end of the run.

**Mistakes show early.** All paths and values are checked when the file loads, and the message has the line. A builder model is checked at the start of the run. In the low-level API, a wrong step stops the run when its time comes.

You can use a scenario and an [ingress connector](ingress.md) together. If both change the same path, the later one wins.

---

## Stop and Resume an Arrival

A step can stop one arrival while the others go on. Here phone orders stop for a minute:

=== "YAML"

    ```yaml title="docs/snippets/yaml/scenario_switch.yaml" hl_lines="20 21"
    # A scenario step that turns an arrival off and on: the phone line closes at 1 min
    # and opens again at 2 min, while web orders keep arriving.
    #
    # Run it with: desflow run docs/snippets/yaml/scenario_switch.yaml

    simulation: {sim_id: Shop, factor: 0, random_seed: 3}

    egress:
      - {type: Console}

    arrivals:
      web_orders: {dist: exponential, mean: 20 s, spawn: place_order}
      phone_orders: {dist: exponential, mean: 20 s, spawn: place_order}

    tasks:
      place_order:
        payload: {event_type: order_placed}

    scenario:
      - {at: 1 min, deactivate: phone_orders}
      - {at: 2 min, activate: phone_orders}

    run: {until: 3 min}
    ```

=== "Builder"

    ```python title="docs/snippets/full/scenarios/scenario_switch.py:switch"
    shop.add_step("1 min", deactivate="phone_orders")
    shop.add_step("2 min", activate="phone_orders")
    ```

=== "Low-level"

    Your own process makes the arrivals, so it has to look whether it is closed. `run_scenario` calls your `switch` with the names and `True` or `False`:

    ```python title="docs/snippets/full/scenarios/scenario_switch_low_level.py:switch"
    closed: set[str] = set()  # the names of the arrivals that are off

    def switch(names, on):
        """What an `activate` or `deactivate` step calls."""
        if on:
            closed.difference_update(names)
        else:
            closed.update(names)

    def phone_orders(env):
        gap = env.registry.get_config("Shop.arrival.phone_orders")
        number = 0
        while True:
            yield env.timeout(sampler.sample(gap))
            if "phone_orders" not in closed:
                number += 1
                place_order(env, f"phone_orders-{number}")

    STEPS = [
        Step(at="1 min", deactivate="phone_orders"),
        Step(at="2 min", activate="phone_orders"),
    ]
    env.process(run_scenario(env, STEPS, until=180, switch=switch))
    ```

No phone order comes between 60 and 120 seconds:

<!-- records: scenario-switch -->
```text
[EVT] {'sim_ts': 18.264006173899638, 'timestamp': '...', 'key': 'phone_orders-1', 'task': 'place_order', 'instance': 1, 'value': {'event_type': 'order_placed'}}
[EVT] {'sim_ts': 19.85578493577281, 'timestamp': '...', 'key': 'phone_orders-2', 'task': 'place_order', 'instance': 2, 'value': {'event_type': 'order_placed'}}
[EVT] {'sim_ts': 139.70428939404243, 'timestamp': '...', 'key': 'phone_orders-3', 'task': 'place_order', 'instance': 12, 'value': {'event_type': 'order_placed'}}
[EVT] {'sim_ts': 160.45539863386455, 'timestamp': '...', 'key': 'phone_orders-4', 'task': 'place_order', 'instance': 13, 'value': {'event_type': 'order_placed'}}
[EVT] {'sim_ts': 162.24733156198488, 'timestamp': '...', 'key': 'phone_orders-5', 'task': 'place_order', 'instance': 15, 'value': {'event_type': 'order_placed'}}
[EVT] {'sim_ts': 175.39337133463846, 'timestamp': '...', 'key': 'phone_orders-6', 'task': 'place_order', 'instance': 16, 'value': {'event_type': 'order_placed'}}
```

---

## Repeat a Step Every Day

Working hours are the same every day. Write `daily` with a time of day in place of `at`, and `days` if it is not for the whole week:

=== "YAML"

    ```yaml title="docs/snippets/yaml/opening_hours.yaml:daily"
    scenario:
      - {daily: "09:00", days: mon-fri, path: Shop.resources.packers.current_cap, value: 2}
      - {daily: "17:00", days: mon-fri, path: Shop.resources.packers.current_cap, value: 0}
      - {daily: "09:00", days: [sat], path: Shop.resources.packers.current_cap, value: 1}
      - {daily: "12:00", days: [sat], path: Shop.resources.packers.current_cap, value: 0}
    ```

=== "Builder"

    ```python title="docs/snippets/full/scenarios/opening_hours.py:daily"
    PACKERS = "Shop.resources.packers.current_cap"
    week = SimulationContext(
        sim_id="Shop",
        factor=0,
        random_seed=4,
        logical_start_time=datetime(2026, 3, 2),  # a Monday
        timezone="Australia/Sydney",
    )
    week.add_resource("packers", current_cap=0, max_cap=2)
    week.add_step(daily="09:00", days="mon-fri", path=PACKERS, value=2)
    week.add_step(daily="17:00", days="mon-fri", path=PACKERS, value=0)
    week.add_step(daily="09:00", days=["sat"], path=PACKERS, value=1)
    week.add_step(daily="12:00", days=["sat"], path=PACKERS, value=0)
    ```

=== "Low-level"

    ```python title="docs/snippets/full/scenarios/opening_hours_low_level.py:daily"
    steps = [
        Step(daily="09:00", days="mon-fri", path=PACKERS, value=2),
        Step(daily="17:00", days="mon-fri", path=PACKERS, value=0),
        Step(daily="09:00", days=["sat"], path=PACKERS, value=1),
        Step(daily="12:00", days=["sat"], path=PACKERS, value=0),
    ]
    env.process(run_scenario(env, steps, until=14 * DAY))
    ```

    The context sets the calendar:

    ```python title="docs/snippets/full/scenarios/opening_hours_low_level.py:calendar"
    app = SimulationContext(
        sim_id="Shop",
        factor=0,
        random_seed=4,
        logical_start_time=datetime(2026, 3, 2),  # a Monday
        timezone="Australia/Sydney",
    )
    app.add_low_level(model)
    ```

This shop has two packers on weekdays, one on Saturday morning, and nobody otherwise. You need a [`logical_start_time`](../time-and-pacing/clocks-and-pacing.md#logical-start-time), so that the run knows which day it is, and an `until`. 09:00 stays 09:00 when summer time begins.

Here orders go on arriving at night and wait for the morning. For a shop where nobody comes when it is closed, switch the arrival off too, as [Give the Shop Opening Hours](../../how-to/modelling/time-varying-arrivals.md#set-the-opening-hours) shows.

With a [`drain`](../time-and-pacing/run-length.md#drain), the packers come again on the next days until the last order is packed.

---

## Random Incidents

A scenario has fixed times. An **incident** starts at a random time and lasts for a random time. This shop has two packing halls, north and south, and two kinds of incidents: a slow label printer, and a bench that is out of order:

=== "YAML"

    ```yaml title="docs/snippets/yaml/incidents.yaml:incidents"
    incidents:
      slow_packing:
        targets: [Shop.service.packing]
        # from the end of one to the start of the next
        every: {dist: exponential, mean: 3 h}
        lasts: {dist: lognormal, mean: 20 min, std: 10 min}
        factor: 5  # each order takes five times as long
        record: {cause: label printer}
      bench_down:
        targets: [Shop.resources.north.current_cap, Shop.resources.south.current_cap]
        hits: 1  # one of the two, drawn each time
        active: true  # the default; false starts the run with it off
        every: {dist: exponential, mean: 4 h}
        lasts: {dist: uniform, low: 15 min, high: 45 min}
        value: 1
    ```

=== "Builder"

    ```python title="docs/snippets/full/scenarios/incidents.py:incidents"
    shop = SimulationContext(sim_id="Shop", factor=0, random_seed=2)
    shop.add_resource("north", current_cap=2, max_cap=2)
    shop.add_resource("south", current_cap=2, max_cap=2)
    shop.add_service("packing", dist="exponential", mean="40 s")
    shop.add_incident(
        "slow_packing",
        targets=["Shop.service.packing"],
        every=DistributionConfig(dist="exponential", mean="3 h"),
        lasts=DistributionConfig(dist="lognormal", mean="20 min", std="10 min"),
        factor=5,  # each order takes five times as long
        record={"cause": "label printer"},
    )
    shop.add_incident(
        "bench_down",
        targets=["Shop.resources.north.current_cap", "Shop.resources.south.current_cap"],
        hits=1,  # one of the two, drawn each time
        every=DistributionConfig(dist="exponential", mean="4 h"),
        lasts=DistributionConfig(dist="uniform", low="15 min", high="45 min"),
        value=1,
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/full/scenarios/incidents_low_level.py:incidents"
    slow = IncidentConfig(
        targets=["Shop.service.packing"],
        every=DistributionConfig(dist="exponential", mean=10800),
        lasts=DistributionConfig(dist="lognormal", mean=1200, std=600),
        factor=5,  # each order takes five times as long
        record={"cause": "label printer"},
    )
    bench_down = IncidentConfig(
        targets=["Shop.resources.north.current_cap", "Shop.resources.south.current_cap"],
        hits=1,  # one of the two, drawn each time
        every=DistributionConfig(dist="exponential", mean=14400),
        lasts=DistributionConfig(dist="uniform", low=900, high=2700),
        value=1,
    )
    PARAMS = SimParameter(
        sim_id="Shop",
        arrival={
            "north_orders": DistributionConfig(dist="exponential", mean=60),
            "south_orders": DistributionConfig(dist="exponential", mean=60),
        },
        service={"packing": DistributionConfig(dist="exponential", mean=40)},
        resources={
            "north": CapacityConfig(current_cap=2, max_cap=2),
            "south": CapacityConfig(current_cap=2, max_cap=2),
        },
        incidents={"slow_packing": slow, "bench_down": bench_down},
    )


    def start_incidents(env, sampler):
        for name, incident in PARAMS.incidents.items():
            # Its timer alone does not keep a run going
            env.start_internal(run_incident(env, "Shop", name, incident, sampler))
    ```

| Setting | What it says |
|---|---|
| `every` | the time from the end of one to the start of the next |
| `lasts` | how long it stays |
| `targets` | what it hits |
| `factor` | how many times longer the drawn times are, for services and arrivals |
| `value` | or: the value that the paths get. Afterwards the old one comes back |
| `hits` | how many of the targets are hit, chosen at random. Without it, all |
| `active` | `false` keeps it off until something sets `Shop.incidents.<name>.active` to true |

The same seed gives the same incidents. For a machine that fails and is repaired, use a [breakdown](../../how-to/modelling/breakdowns.md), because it also interrupts the work.

---

## Labels of a Change

To test whether a monitor finds a problem, you need a record of what changed and when. Add a `record` to a step, and the run publishes a **label**:

=== "YAML"

    ```yaml title="docs/snippets/yaml/ground_truth.yaml:record"
    scenario:
      # Changes the rate and publishes a ground-truth record of the change
      - at: 30
        path: Shop.arrival.orders.rate
        value: 1.5
        record: {fault: order_surge, cause: flash sale}
      # A record with no change, such as a fault planted outside the model
      - at: 45
        record: {fault: label_printer_offline}
    ```

=== "Builder"

    ```python title="docs/snippets/full/scenarios/ground_truth.py:record"
    # Changes the rate and publishes a ground-truth record of the change
    app.add_step(
        30,
        path="Shop.arrival.orders.rate",
        value=1.5,
        record={"fault": "order_surge", "cause": "flash sale"},
    )
    # A record with no change, such as a fault planted outside the model
    app.add_step(45, record={"fault": "label_printer_offline"})
    ```

    A process publishes a label itself with `context.env.publish_label(label, path=..., old=..., new=...)`.

=== "Low-level"

    ```python title="docs/snippets/full/scenarios/ground_truth_low_level.py:record"
    STEPS = [
        # Changes the rate and publishes a ground-truth record of the change
        Step(
            at=30,
            path="Shop.arrival.orders.rate",
            value=1.5,
            record={"fault": "order_surge", "cause": "flash sale"},
        ),
        # A record with no change, such as a fault planted outside the model
        Step(at=45, record={"fault": "label_printer_offline"}),
    ]
    env.process(run_scenario(env, STEPS, until=60))
    ```

    A process publishes a label itself with `env.publish_label(label, path=..., old=..., new=...)`.

**A label must not reach the system that you test**, or the test is worthless. So it goes only to a sink with `when: labels`, and this sink gets nothing else:

![A scenario step at 30 seconds updates the registry, which raises the order rate the data sink sees, and publishes a label with path, old, new and label to the when: labels sink only](../../assets/diagrams/ground-truth.png)

The labels of this scenario, as a file sink writes them:

<!-- records: label-records -->
```text
{"stream_type":"label","sim_ts":30.0,"timestamp":"...","path":"Shop.arrival.orders.rate","old":0.5,"new":1.5,"label":{"fault":"order_surge","cause":"flash sale"}}
{"stream_type":"label","sim_ts":45.0,"timestamp":"...","path":null,"old":null,"new":null,"label":{"fault":"label_printer_offline"}}
```

`old` and `new` are the values before and after. The second step changes nothing in the model. It only notes that something happened outside.

An incident publishes a label at its start and at its end, with the `phase`. For a test, see [Test an Alert](../../how-to/analysis/test-a-pipeline.md).

---

## Full Files

??? example "Write a Scenario"

    === "YAML"

        ```yaml title="docs/snippets/yaml/scenario.yaml"
        # The first blueprint with a scripted experiment: a second packer starts at 30 s.
        # From 1 min, orders arrive twice as fast: the average gap falls from 5 s to 2.5 s
        # (rate 0.2 to 0.4). The extra packer leaves at 2 min. Every change lands at
        # exactly that simulation time, on every run.
        simulation: {sim_id: Shop, factor: 0, random_seed: 1}

        egress:
          - {type: Console}

        resources:
          packers: {current_cap: 1, max_cap: 3}

        services:
          packing: {dist: normal, mean: 4 s, std: 1 s}

        arrivals:
          # An order every 5 s on average (rate 0.2), 2.5 s from 1 min
          orders: {dist: exponential, rate: 0.2, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload: {event_type: order_packed}

        # The packers' capacity and queue every 10 seconds, to see each change land
        stats: minimal

        scenario:
          - {at: 30, path: Shop.resources.packers.current_cap, value: 2}
          - {at: 1 min, path: Shop.arrival.orders.rate, value: 0.4}
          - {at: 2 min, path: Shop.resources.packers.current_cap, value: 1}

        run: {until: 3 min}
        ```

    === "Builder"

        ```python title="docs/snippets/full/scenarios/scenario.py"
        """A shop with a scripted experiment, builder API: a second packer comes and goes.

        Run it with: python scenario.py
        """

        from desflow import ConsoleEgress, SimulationContext

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=1)
        app.add_resource("packers", current_cap=1, max_cap=3)
        app.add_service("packing", dist="normal", mean=4, std=1)
        # An order every 5 s on average (rate 0.2), 2.5 s from 1 min
        app.add_arrival("orders", dist="exponential", rate=0.2, spawn="pack_order")
        # The packers' capacity and queue every 10 seconds, to see each change land
        app.with_stats("minimal")

        app.add_step(at=30, path="Shop.resources.packers.current_cap", value=2)
        app.add_step(at="1 min", path="Shop.arrival.orders.rate", value=0.4)
        app.add_step(at="2 min", path="Shop.resources.packers.current_cap", value=1)


        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id):
            return {"event_type": "order_packed"}


        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="3 min")
        ```

    === "Low-level"

        ```python title="docs/snippets/full/scenarios/scenario_low_level.py"
        """A shop with a scripted experiment, low-level API: a second packer comes and goes.

        Run it with: python scenario_low_level.py
        """

        import itertools

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicResource,
            SimParameter,
            SimulationContext,
            Step,
            run_scenario,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            # An order every 5 s on average (rate 0.2), 2.5 s from 1 min
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.2)},
            service={"packing": DistributionConfig(dist="normal", mean=4, std=1)},
            resources={"packers": CapacityConfig(current_cap=1, max_cap=3)},
        )


        def pack_order(env, sampler, packers, key, task_id):
            """One order: it waits for a packer, is packed, and reports each step."""
            path = "Shop.service.packing"

            def publish(value):
                env.publish_event(key, value, task="pack_order", instance=task_id)

            step = {"path_id": path, "sim_id": "Shop", "service": "packing"}
            publish({**step, "status": "queued"})
            env.stats.task_queued("pack_order", task_id)
            with packers.request() as request:
                yield request
                publish({**step, "status": "started"})
                env.stats.task_started("pack_order", task_id)
                yield env.timeout(sampler.sample(env.registry.get_config(path)))
                publish({"event_type": "order_packed"})
                env.stats.task_finished("pack_order", task_id)


        def orders(env, sampler, packers):
            gap = env.registry.get_config("Shop.arrival.orders")
            for task_id in itertools.count():
                yield env.timeout(sampler.sample(gap))
                env.process(pack_order(env, sampler, packers, f"orders-{task_id + 1}", task_id))


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            packers = DynamicResource(env, "Shop", "packers")
            STEPS = [
                Step(at=30, path="Shop.resources.packers.current_cap", value=2),
                Step(at="1 min", path="Shop.arrival.orders.rate", value=0.4),
                Step(at="2 min", path="Shop.resources.packers.current_cap", value=1),
            ]
            env.process(run_scenario(env, STEPS, until=180))
            return [env.process(orders(env, sampler, packers))]


        app = SimulationContext(sim_id="Shop", factor=0, random_seed=1)
        app.add_low_level(model)
        # The packers' capacity and queue every 10 seconds, to see each change land
        app.with_stats("minimal")

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="3 min")
        ```

??? example "Stop and Resume an Arrival"

    === "YAML"

        ```yaml title="docs/snippets/yaml/scenario_switch.yaml"
        # A scenario step that turns an arrival off and on: the phone line closes at 1 min
        # and opens again at 2 min, while web orders keep arriving.
        #
        # Run it with: desflow run docs/snippets/yaml/scenario_switch.yaml

        simulation: {sim_id: Shop, factor: 0, random_seed: 3}

        egress:
          - {type: Console}

        arrivals:
          web_orders: {dist: exponential, mean: 20 s, spawn: place_order}
          phone_orders: {dist: exponential, mean: 20 s, spawn: place_order}

        tasks:
          place_order:
            payload: {event_type: order_placed}

        scenario:
          - {at: 1 min, deactivate: phone_orders}
          - {at: 2 min, activate: phone_orders}

        run: {until: 3 min}
        ```

    === "Builder"

        ```python title="docs/snippets/full/scenarios/scenario_switch.py"
        """An arrival that a scenario turns off and on, builder API: the phone line closes.

        Run it with: python scenario_switch.py
        """

        from desflow import ConsoleEgress, SimulationContext

        shop = SimulationContext(sim_id="Shop", factor=0, random_seed=3)
        shop.add_arrival("web_orders", dist="exponential", mean=20, spawn="place_order")
        shop.add_arrival("phone_orders", dist="exponential", mean=20, spawn="place_order")

        shop.add_step("1 min", deactivate="phone_orders")
        shop.add_step("2 min", activate="phone_orders")


        @shop.task()
        def place_order(task_id):
            return {"event_type": "order_placed"}


        if __name__ == "__main__":
            shop.add_egress(ConsoleEgress(format="json"))
            shop.run(until="3 min")
        ```

    === "Low-level"

        ```python title="docs/snippets/full/scenarios/scenario_switch_low_level.py"
        """An arrival that a scenario turns off and on, low-level API: the phone line closes.

        Run it with: python scenario_switch_low_level.py
        """

        import itertools

        from desflow import (
            ConsoleEgress,
            DistributionConfig,
            SimParameter,
            SimulationContext,
            Step,
            run_scenario,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={
                "web_orders": DistributionConfig(dist="exponential", mean=20),
                "phone_orders": DistributionConfig(dist="exponential", mean=20),
            },
        )


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            task_ids = itertools.count()  # one count for the orders of both arrivals

            def place_order(env, key):
                task_id = next(task_ids)
                value = {"event_type": "order_placed"}
                env.publish_event(key, value, task="place_order", instance=task_id)
                env.stats.task_finished("place_order", task_id)

            def web_orders(env):
                gap = env.registry.get_config("Shop.arrival.web_orders")
                for number in itertools.count(1):
                    yield env.timeout(sampler.sample(gap))
                    place_order(env, f"web_orders-{number}")

            closed: set[str] = set()  # the names of the arrivals that are off

            def switch(names, on):
                """What an `activate` or `deactivate` step calls."""
                if on:
                    closed.difference_update(names)
                else:
                    closed.update(names)

            def phone_orders(env):
                gap = env.registry.get_config("Shop.arrival.phone_orders")
                number = 0
                while True:
                    yield env.timeout(sampler.sample(gap))
                    if "phone_orders" not in closed:
                        number += 1
                        place_order(env, f"phone_orders-{number}")

            STEPS = [
                Step(at="1 min", deactivate="phone_orders"),
                Step(at="2 min", activate="phone_orders"),
            ]
            env.process(run_scenario(env, STEPS, until=180, switch=switch))
            return [env.process(web_orders(env)), env.process(phone_orders(env))]


        app = SimulationContext(sim_id="Shop", factor=0, random_seed=3)
        app.add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="3 min")
        ```

??? example "Repeat a Step Every Day"

    === "YAML"

        ```yaml title="docs/snippets/yaml/opening_hours.yaml"
        # Working hours: two packers work from 09:00 to 17:00 on weekdays, and one on Saturday
        # morning. Orders arrive day and night, and wait until the packers come.
        #
        # Run it with: desflow run docs/snippets/yaml/opening_hours.yaml

        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 4
          logical_start_time: "2026-03-02T00:00:00"  # a Monday
          timezone: Australia/Sydney

        resources:
          packers: {current_cap: 0, max_cap: 2}  # nobody at midnight, when the run starts

        arrivals:
          orders: {dist: exponential, mean: 30 min, spawn: pack_order}

        tasks:
          pack_order:
            resource: packers
            service_time: 10 min
            payload: {event_type: order_packed}

        scenario:
          - {daily: "09:00", days: mon-fri, path: Shop.resources.packers.current_cap, value: 2}
          - {daily: "17:00", days: mon-fri, path: Shop.resources.packers.current_cap, value: 0}
          - {daily: "09:00", days: [sat], path: Shop.resources.packers.current_cap, value: 1}
          - {daily: "12:00", days: [sat], path: Shop.resources.packers.current_cap, value: 0}

        run: {until: 14 days}
        ```

    === "Builder"

        ```python title="docs/snippets/full/scenarios/opening_hours.py"
        """Working hours, builder API: two packers on weekdays, one on Saturday morning.

        Orders arrive day and night, and wait until the packers come.
        Run it with: python opening_hours.py
        """

        from datetime import datetime

        from desflow import ConsoleEgress, SimulationContext

        PACKERS = "Shop.resources.packers.current_cap"
        week = SimulationContext(
            sim_id="Shop",
            factor=0,
            random_seed=4,
            logical_start_time=datetime(2026, 3, 2),  # a Monday
            timezone="Australia/Sydney",
        )
        week.add_resource("packers", current_cap=0, max_cap=2)
        week.add_step(daily="09:00", days="mon-fri", path=PACKERS, value=2)
        week.add_step(daily="17:00", days="mon-fri", path=PACKERS, value=0)
        week.add_step(daily="09:00", days=["sat"], path=PACKERS, value=1)
        week.add_step(daily="12:00", days=["sat"], path=PACKERS, value=0)
        week.add_arrival("orders", dist="exponential", mean="30 min", spawn="pack_order")


        @week.task(resource_id="packers", service_time="10 min")
        def pack_order(task_id):
            return {"event_type": "order_packed"}


        if __name__ == "__main__":
            week.add_egress(ConsoleEgress(format="json"))
            week.run(until="14 days")
        ```

    === "Low-level"

        ```python title="docs/snippets/full/scenarios/opening_hours_low_level.py"
        """Working hours, low-level API: two packers on weekdays, one on Saturday morning.

        Orders arrive day and night, and wait until the packers come.
        Run it with: python opening_hours_low_level.py
        """

        import itertools
        from datetime import datetime

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicResource,
            SimParameter,
            SimulationContext,
            Step,
            run_scenario,
        )

        DAY = 24 * 3600
        PACKERS = "Shop.resources.packers.current_cap"
        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", mean=1800)},
            # Nobody at midnight, when the run starts
            resources={"packers": CapacityConfig(current_cap=0, max_cap=2)},
        )


        def pack_order(env, packers, key, task_id):
            """One order: it waits for a packer, and is packed in 10 minutes."""

            def publish(value):
                env.publish_event(key, value, task="pack_order", instance=task_id)

            publish({"status": "queued"})
            env.stats.task_queued("pack_order", task_id)
            with packers.request() as request:
                yield request
                publish({"status": "started"})
                env.stats.task_started("pack_order", task_id)
                yield env.timeout(600)
                publish({"event_type": "order_packed"})
                env.stats.task_finished("pack_order", task_id)


        def orders(env, sampler, packers):
            gap = env.registry.get_config("Shop.arrival.orders")
            for task_id in itertools.count():
                yield env.timeout(sampler.sample(gap))
                env.process(pack_order(env, packers, f"orders-{task_id + 1}", task_id))


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            packers = DynamicResource(env, "Shop", "packers")
            steps = [
                Step(daily="09:00", days="mon-fri", path=PACKERS, value=2),
                Step(daily="17:00", days="mon-fri", path=PACKERS, value=0),
                Step(daily="09:00", days=["sat"], path=PACKERS, value=1),
                Step(daily="12:00", days=["sat"], path=PACKERS, value=0),
            ]
            env.process(run_scenario(env, steps, until=14 * DAY))
            return [env.process(orders(env, sampler, packers))]


        app = SimulationContext(
            sim_id="Shop",
            factor=0,
            random_seed=4,
            logical_start_time=datetime(2026, 3, 2),  # a Monday
            timezone="Australia/Sydney",
        )
        app.add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="14 days")
        ```

??? example "Random Incidents"

    === "YAML"

        ```yaml title="docs/snippets/yaml/incidents.yaml"
        # Random incidents: now and then a slow label printer makes the packing five times as
        # slow, and one of the two packing halls has a bench out of order.
        #
        # Run it with: desflow run docs/snippets/yaml/incidents.yaml

        simulation: {sim_id: Shop, factor: 0, random_seed: 2}

        resources:
          north: {current_cap: 2, max_cap: 2}
          south: {current_cap: 2, max_cap: 2}

        services:
          packing: {dist: exponential, mean: 40 s}

        arrivals:
          north_orders: {dist: exponential, mean: 60 s, spawn: pack_north}
          south_orders: {dist: exponential, mean: 60 s, spawn: pack_south}

        tasks:
          pack_north:
            resource: north
            service: packing
            payload: {event_type: order_packed, hall: north}
          pack_south:
            resource: south
            service: packing
            payload: {event_type: order_packed, hall: south}

        incidents:
          slow_packing:
            targets: [Shop.service.packing]
            # from the end of one to the start of the next
            every: {dist: exponential, mean: 3 h}
            lasts: {dist: lognormal, mean: 20 min, std: 10 min}
            factor: 5  # each order takes five times as long
            record: {cause: label printer}
          bench_down:
            targets: [Shop.resources.north.current_cap, Shop.resources.south.current_cap]
            hits: 1  # one of the two, drawn each time
            active: true  # the default; false starts the run with it off
            every: {dist: exponential, mean: 4 h}
            lasts: {dist: uniform, low: 15 min, high: 45 min}
            value: 1

        run: {until: 24 h}
        ```

    === "Builder"

        ```python title="docs/snippets/full/scenarios/incidents.py"
        """Random incidents, builder API: a slow label printer, and a bench out of order.

        Run it with: python incidents.py
        """

        from desflow import ConsoleEgress, DistributionConfig, SimulationContext

        shop = SimulationContext(sim_id="Shop", factor=0, random_seed=2)
        shop.add_resource("north", current_cap=2, max_cap=2)
        shop.add_resource("south", current_cap=2, max_cap=2)
        shop.add_service("packing", dist="exponential", mean="40 s")
        shop.add_incident(
            "slow_packing",
            targets=["Shop.service.packing"],
            every=DistributionConfig(dist="exponential", mean="3 h"),
            lasts=DistributionConfig(dist="lognormal", mean="20 min", std="10 min"),
            factor=5,  # each order takes five times as long
            record={"cause": "label printer"},
        )
        shop.add_incident(
            "bench_down",
            targets=["Shop.resources.north.current_cap", "Shop.resources.south.current_cap"],
            hits=1,  # one of the two, drawn each time
            every=DistributionConfig(dist="exponential", mean="4 h"),
            lasts=DistributionConfig(dist="uniform", low="15 min", high="45 min"),
            value=1,
        )
        shop.add_arrival("north_orders", dist="exponential", mean="60 s", spawn="pack_north")
        shop.add_arrival("south_orders", dist="exponential", mean="60 s", spawn="pack_south")


        @shop.task(service_id="packing", resource_id="north")
        def pack_north(task_id):
            return {"event_type": "order_packed", "hall": "north"}


        @shop.task(service_id="packing", resource_id="south")
        def pack_south(task_id):
            return {"event_type": "order_packed", "hall": "south"}


        if __name__ == "__main__":
            # The labels only: the start and the end of each incident with a record
            shop.add_egress(ConsoleEgress(format="json"), when="labels")
            shop.run(until="24 h")
        ```

    === "Low-level"

        ```python title="docs/snippets/full/scenarios/incidents_low_level.py"
        """Random incidents, low-level API: a slow label printer, and a bench out of order.

        Run it with: python incidents_low_level.py
        """

        import itertools

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicResource,
            IncidentConfig,
            SimParameter,
            SimulationContext,
            run_incident,
        )

        slow = IncidentConfig(
            targets=["Shop.service.packing"],
            every=DistributionConfig(dist="exponential", mean=10800),
            lasts=DistributionConfig(dist="lognormal", mean=1200, std=600),
            factor=5,  # each order takes five times as long
            record={"cause": "label printer"},
        )
        bench_down = IncidentConfig(
            targets=["Shop.resources.north.current_cap", "Shop.resources.south.current_cap"],
            hits=1,  # one of the two, drawn each time
            every=DistributionConfig(dist="exponential", mean=14400),
            lasts=DistributionConfig(dist="uniform", low=900, high=2700),
            value=1,
        )
        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={
                "north_orders": DistributionConfig(dist="exponential", mean=60),
                "south_orders": DistributionConfig(dist="exponential", mean=60),
            },
            service={"packing": DistributionConfig(dist="exponential", mean=40)},
            resources={
                "north": CapacityConfig(current_cap=2, max_cap=2),
                "south": CapacityConfig(current_cap=2, max_cap=2),
            },
            incidents={"slow_packing": slow, "bench_down": bench_down},
        )


        def start_incidents(env, sampler):
            for name, incident in PARAMS.incidents.items():
                # Its timer alone does not keep a run going
                env.start_internal(run_incident(env, "Shop", name, incident, sampler))


        def pack(env, sampler, packers, hall, key, task_id):
            """One order: it waits for a packer of its hall, and is packed."""
            path = "Shop.service.packing"
            task = f"pack_{hall}"

            def publish(value):
                env.publish_event(key, value, task=task, instance=task_id)

            step = {"path_id": path, "sim_id": "Shop", "service": "packing"}
            publish({**step, "status": "queued"})
            env.stats.task_queued(task, task_id)
            with packers.request() as request:
                yield request
                publish({**step, "status": "started"})
                env.stats.task_started(task, task_id)
                yield env.timeout(sampler.sample(env.registry.get_config(path)))
                publish({"event_type": "order_packed", "hall": hall})
                env.stats.task_finished(task, task_id)


        def orders(env, sampler, hall):
            packers = DynamicResource(env, "Shop", hall)
            gap = env.registry.get_config(f"Shop.arrival.{hall}_orders")
            for task_id in itertools.count():
                yield env.timeout(sampler.sample(gap))
                key = f"{hall}_orders-{task_id + 1}"
                env.process(pack(env, sampler, packers, hall, key, task_id))


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            start_incidents(env, sampler)
            return [env.process(orders(env, sampler, hall)) for hall in ("north", "south")]


        app = SimulationContext(sim_id="Shop", factor=0, random_seed=2)
        app.add_low_level(model)

        if __name__ == "__main__":
            # The labels only: the start and the end of each incident with a record
            app.add_egress(ConsoleEgress(format="json"), when="labels")
            app.run(until="24 h")
        ```

??? example "Labels of a Change"

    === "YAML"

        ```yaml title="docs/snippets/yaml/ground_truth.yaml"
        # Ground-truth records of the Live Parameters page: what a scenario changed, and why.
        # Run it with: desflow run ground_truth.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          # The data under test: events and telemetry, and no label
          - {type: Console}
          # The labels only, for a scorer that checks what a detector found
          - type: Jsonl
            config: {default_path: labels/labels.jsonl}
            when: labels

        resources:
          packers: {current_cap: 2, max_cap: 5}

        services:
          packing: {dist: constant, value: 1.5 s}

        arrivals:
          orders: {dist: exponential, rate: 0.5, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload: {event_type: order_packed}

        scenario:
          # Changes the rate and publishes a ground-truth record of the change
          - at: 30
            path: Shop.arrival.orders.rate
            value: 1.5
            record: {fault: order_surge, cause: flash sale}
          # A record with no change, such as a fault planted outside the model
          - at: 45
            record: {fault: label_printer_offline}

        run: {until: 1 min}
        ```

    === "Builder"

        ```python title="docs/snippets/full/scenarios/ground_truth.py"
        """Labels, builder API: what a scenario changed, and why, in a file of their own.

        Needs the parquet extra, which holds the file writers.
        Run it with: python ground_truth.py
        """

        from desflow import ConsoleEgress, JsonlStorageEgress, SimulationContext

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_resource("packers", current_cap=2, max_cap=5)
        app.add_service("packing", dist="constant", value=1.5)
        app.add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")

        # Changes the rate and publishes a ground-truth record of the change
        app.add_step(
            30,
            path="Shop.arrival.orders.rate",
            value=1.5,
            record={"fault": "order_surge", "cause": "flash sale"},
        )
        # A record with no change, such as a fault planted outside the model
        app.add_step(45, record={"fault": "label_printer_offline"})


        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id):
            return {"event_type": "order_packed"}


        if __name__ == "__main__":
            # The data under test: events and telemetry, and no label
            app.add_egress(ConsoleEgress(format="json"))
            # The labels only, for a scorer that checks what a detector found
            app.add_egress(
                JsonlStorageEgress(default_path="labels/labels.jsonl"), when="labels"
            )
            app.run(until="1 min")
        ```

    === "Low-level"

        ```python title="docs/snippets/full/scenarios/ground_truth_low_level.py"
        """Labels, low-level API: what a scenario changed, and why, in a file of their own.

        Needs the parquet extra, which holds the file writers.
        Run it with: python ground_truth_low_level.py
        """

        import itertools

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            JsonlStorageEgress,
            Sampler,
            SimParameter,
            SimulationContext,
            Step,
            run_scenario,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
            service={"packing": DistributionConfig(dist="constant", value=1.5)},
            resources={"packers": CapacityConfig(current_cap=2, max_cap=5)},
        )


        def pack_order(env, sampler, packers, key, task_id):
            """One order: it waits for a packer, is packed, and reports each step."""
            path = "Shop.service.packing"

            def publish(value):
                env.publish_event(key, value, task="pack_order", instance=task_id)

            step = {"path_id": path, "sim_id": "Shop", "service": "packing"}
            publish({**step, "status": "queued"})
            env.stats.task_queued("pack_order", task_id)
            with packers.request() as request:
                yield request
                publish({**step, "status": "started"})
                env.stats.task_started("pack_order", task_id)
                yield env.timeout(sampler.sample(env.registry.get_config(path)))
                publish({"event_type": "order_packed"})
                env.stats.task_finished("pack_order", task_id)


        def orders(env, sampler, packers):
            gap = env.registry.get_config("Shop.arrival.orders")
            for task_id in itertools.count():
                yield env.timeout(sampler.sample(gap))
                env.process(pack_order(env, sampler, packers, f"orders-{task_id + 1}", task_id))


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            packers = DynamicResource(env, "Shop", "packers")
            STEPS = [
                # Changes the rate and publishes a ground-truth record of the change
                Step(
                    at=30,
                    path="Shop.arrival.orders.rate",
                    value=1.5,
                    record={"fault": "order_surge", "cause": "flash sale"},
                ),
                # A record with no change, such as a fault planted outside the model
                Step(at=45, record={"fault": "label_printer_offline"}),
            ]
            env.process(run_scenario(env, STEPS, until=60))
            return [env.process(orders(env, sampler, packers))]


        # The desflow commands run this context, which has no sink of its own
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            env = DynamicRealtimeEnvironment(factor=0)
            env.setup_egress(
                [
                    # The data under test: events and telemetry, and no label
                    ConsoleEgress(format="json"),
                    # The labels only, for a scorer that checks what a detector found
                    JsonlStorageEgress(default_path="labels/labels.jsonl"),
                ],
                labels=[False, True],
            )
            model(env, Sampler(seed=42))
            try:
                env.run(until=60)
            finally:
                env.teardown()
        ```
