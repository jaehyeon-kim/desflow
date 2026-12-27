# Scenarios and Random Incidents

At noon the price goes up. At two, a packer goes home. Now and then the payment service is slow. You write such events into the model, and they happen again in exactly the same way in every run. That makes them good for experiments, for demos, and for testing whether a monitoring system notices.

---

## Script an Experiment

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

    ```python title="docs/snippets/pages/scenario_forms.py:builder"
    app.add_step(at=30, path="Shop.resources.packers.current_cap", value=2)
    app.add_step(at="1 min", path="Shop.arrival.orders.rate", value=0.4)
    app.add_step(at="2 min", path="Shop.resources.packers.current_cap", value=1)
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/scenario_forms.py:low-level"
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

## Close an Arrival and Open It Again

The phone line closes for a minute, and web orders go on:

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

    ```python title="docs/snippets/pages/scenario_forms.py:switch-builder"
    shop.add_step("1 min", deactivate="phone_orders")
    shop.add_step("2 min", activate="phone_orders")
    ```

=== "Low-level"

    Your own process makes the arrivals, so it has to look whether it is closed. `run_scenario` calls your `switch` with the names and `True` or `False`:

    ```python title="docs/snippets/pages/scenario_forms.py:switch-low-level"
    closed: set[str] = set()  # the names of the arrivals that are off


    def switch(names, on):
        """What an `activate` or `deactivate` step calls."""
        if on:
            closed.difference_update(names)
        else:
            closed.update(names)


    def phone_orders(env):
        gap = env.registry.get_config("Shop.arrival.phone_orders")
        while True:
            yield env.timeout(sampler.sample(gap))
            if "phone_orders" not in closed:
                calls.append(env.now)  # place the order here


    STEPS = [
        Step(at="1 min", deactivate="phone_orders"),
        Step(at="2 min", activate="phone_orders"),
    ]
    env.process(run_scenario(env, STEPS, until=180, switch=switch))
    env.process(phone_orders(env))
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

    ```python title="docs/snippets/pages/hours_incidents_skills.py:daily-builder"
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

    ```python title="docs/snippets/pages/hours_incidents_skills.py:daily-low-level"
    env = DynamicRealtimeEnvironment(
        factor=0, logical_start_time=datetime(2026, 3, 2), timezone="Australia/Sydney"
    )
    env.registry.register_sim_parameter(
        SimParameter(
            sim_id="Shop", resources={"packers": CapacityConfig(current_cap=0, max_cap=2)}
        )
    )
    packers = DynamicResource(env, "Shop", "packers")
    steps = [
        Step(daily="09:00", days="mon-fri", path=PACKERS, value=2),
        Step(daily="17:00", days="mon-fri", path=PACKERS, value=0),
    ]
    env.process(run_scenario(env, steps, until=14 * DAY))
    env.run(until=14 * DAY)
    ```

This shop has two packers on weekdays, one on Saturday morning, and nobody otherwise. You need a [`logical_start_time`](../time-and-pacing/clocks-and-pacing.md#logical-start-time), so that the run knows which day it is, and an `until`. 09:00 stays 09:00 when summer time begins.

Here orders go on arriving at night and wait for the morning. For a shop where nobody comes when it is closed, switch the arrival off too, as [Give the Shop Opening Hours](../../how-to/modelling/time-varying-arrivals.md#give-the-shop-opening-hours) shows.

With a [`drain`](../time-and-pacing/run-length.md#drain), the packers come again on the next days until the last order is packed.

---

## Random Incidents

In a scenario you choose the time. An **incident** comes when it wants, stays for a while, and goes. This shop has two packing halls, north and south, and two kinds of incidents: a slow label printer, and a bench that is out of order:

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

    ```python title="docs/snippets/pages/hours_incidents_skills.py:incident-builder"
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

    ```python title="docs/snippets/pages/hours_incidents_skills.py:incident-low-level"
    env = DynamicRealtimeEnvironment(factor=0)
    slow = IncidentConfig(
        targets=["Shop.service.packing"],
        every=DistributionConfig(dist="exponential", rate=1 / 10800),
        lasts=DistributionConfig(dist="lognormal", mean=1200, std=600),
        factor=5,  # each order takes five times as long
    )
    env.registry.register_sim_parameter(
        SimParameter(
            sim_id="Shop",
            service={"packing": DistributionConfig(dist="exponential", rate=1 / 40)},
            incidents={"slow_packing": slow},
        )
    )
    # Its timer alone does not keep a run going
    env.start_internal(run_incident(env, "Shop", "slow_packing", slow, Sampler(seed=2)))
    env.run(until=DAY)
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

## Record What a Change Was For

You want to test whether a monitor notices a problem. Then you need the truth: what really happened, and when. Add a `record` to a step, and the run publishes a **label**:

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

    ```python title="docs/snippets/pages/shop_forms.py:record"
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

    ```python title="docs/snippets/pages/shop_parts_low_level.py:record"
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
