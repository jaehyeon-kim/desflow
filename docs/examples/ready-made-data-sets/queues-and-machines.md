# Queues and Machines

Processes in which orders, calls or tickets wait for something busy. The waiting is not drawn from a distribution. It follows from the arrivals, the service times and the number of units, as it does in a real shop.

---

## Before You Start

[Install desflow](../../get-started/installation.md). Each entry shows the lines of its model that matter most, and the command that runs it. Copy the whole file from [Full Files](#full-files) and save it under the name in its title. `--stdout` prints the records, so the YAML form needs no service.

Each block of records shows only the ones that make the point, with their `timestamp` shortened to `...`.

---

## Entries

### Orders Wait for Busy Packers

A shop has 3 packers. Orders arrive about once a minute, and packing takes about 240 seconds, with a standard deviation of 60. When all three packers are busy, an order waits. The statistics publish the queue length and the units in use. The run lasts 2 hours. The packers get 20% more work than they can do, so the queue grows until the end. A fourth packer would stop that.

The first order that has to wait, and the order it waits for:

<!-- records: gallery-orders_wait_for_busy_packers -->
```text
{"stream_type":"event","sim_ts":208.33085946232845,"timestamp":"...","key":"orders-4","task":"order","instance":3,"value":{"path_id":"Shop.service.pack","sim_id":"Shop","service":"pack","status":"queued"}}
{"stream_type":"event","sim_ts":261.37834460894067,"timestamp":"...","key":"orders-1","task":"order","instance":0,"value":{"event_type":"packed","order_id":0}}
{"stream_type":"event","sim_ts":261.37834460894067,"timestamp":"...","key":"orders-4","task":"order","instance":3,"value":{"path_id":"Shop.service.pack","sim_id":"Shop","service":"pack","status":"started"}}
{"stream_type":"event","sim_ts":515.3594096315726,"timestamp":"...","key":"orders-4","task":"order","instance":3,"value":{"event_type":"packed","order_id":3}}
```

`orders-4` is queued at 208 seconds, while the first three orders hold the three packers. It starts at 261 seconds, the moment `orders-1` is packed.

=== "YAML"

    ```yaml title="examples/gallery/orders_wait_for_busy_packers.yaml:key"
    tasks:
      order:
        resource: packers
        service: pack
        id_field: order_id
        payload: {event_type: packed}
    ```

    ```bash
    desflow run orders_wait_for_busy_packers.yaml --stdout
    ```

=== "Builder"

    ```python title="examples/gallery/orders_wait_for_busy_packers_builder.py:key"
    @app.task(name="order", resource_id="packers", service_id="pack")
    def order(task_id):
        """Packs one order."""
        return {"event_type": "packed", "order_id": task_id}
    ```

    ```bash
    python orders_wait_for_busy_packers_builder.py
    ```

=== "Low-level"

    ```python title="examples/gallery/orders_wait_for_busy_packers_low_level.py:key"
    def order(key, task_id):
        path_id = "Shop.service.pack"
        env.stats.flow_started("orders")
        env.publish_event(
            key,
            {
                "path_id": path_id,
                "sim_id": "Shop",
                "service": "pack",
                "status": "queued",
            },
            task="order",
            instance=task_id,
        )
        env.stats.task_queued("order", task_id)
        with packers.request() as request:
            yield request
            env.publish_event(
                key,
                {
                    "path_id": path_id,
                    "sim_id": "Shop",
                    "service": "pack",
                    "status": "started",
                },
                task="order",
                instance=task_id,
            )
            env.stats.task_started("order", task_id)
            yield env.timeout(sampler.sample(service))
            env.publish_event(
                key,
                {"event_type": "packed", "order_id": task_id},
                task="order",
                instance=task_id,
            )
            env.stats.task_finished("order", task_id)
        env.stats.flow_finished("orders")
    ```

    ```bash
    python orders_wait_for_busy_packers_low_level.py
    ```

### A Machine Slows as It Wears

A press stamps one blank at a time, in about 10 seconds. Wear raises that to 12, 14 and 16 seconds after 1, 2 and 3 hours, and a repair at 4 hours sets it back to 10. The wear is written as the steps of a scenario.

One blank when the press is new, one after 3 hours and one after the repair:

<!-- records: gallery-machine_slows_as_it_wears -->
```text
{"stream_type":"event","sim_ts":21.79090305473576,"timestamp":"...","key":"blanks-1","task":"blank","instance":0,"value":{"path_id":"Press.service.stamp","sim_id":"Press","service":"stamp","status":"started"}}
{"stream_type":"event","sim_ts":31.148971588708257,"timestamp":"...","key":"blanks-1","task":"blank","instance":0,"value":{"event_type":"stamped"}}
{"stream_type":"event","sim_ts":11018.515693061196,"timestamp":"...","key":"blanks-560","task":"blank","instance":559,"value":{"path_id":"Press.service.stamp","sim_id":"Press","service":"stamp","status":"started"}}
{"stream_type":"event","sim_ts":11034.728434909382,"timestamp":"...","key":"blanks-560","task":"blank","instance":559,"value":{"event_type":"stamped"}}
{"stream_type":"event","sim_ts":14471.309426881942,"timestamp":"...","key":"blanks-749","task":"blank","instance":748,"value":{"path_id":"Press.service.stamp","sim_id":"Press","service":"stamp","status":"started"}}
{"stream_type":"event","sim_ts":14481.982346301284,"timestamp":"...","key":"blanks-749","task":"blank","instance":748,"value":{"event_type":"stamped"}}
```

Stamping takes 9.4 seconds, then 16.2 seconds, then 10.7 seconds. To test a detector with it, give each step a `record`, which writes down [when the wear changed](../../build-a-model/when-things-happen/scenarios-and-incidents.md#labels-of-a-change).

=== "YAML"

    ```yaml title="examples/gallery/machine_slows_as_it_wears.yaml:key"
    scenario:
      - {at: 1 hour, path: Press.service.stamp.mean, value: 12}
      - {at: 2 hours, path: Press.service.stamp.mean, value: 14}
      - {at: 3 hours, path: Press.service.stamp.mean, value: 16}
      - {at: 4 hours, path: Press.service.stamp.mean, value: 10}
    ```

    ```bash
    desflow run machine_slows_as_it_wears.yaml --stdout
    ```

=== "Builder"

    ```python title="examples/gallery/machine_slows_as_it_wears_builder.py:key"
    app.add_step(at="1 hour", path="Press.service.stamp.mean", value=12)
    app.add_step(at="2 hours", path="Press.service.stamp.mean", value=14)
    app.add_step(at="3 hours", path="Press.service.stamp.mean", value=16)
    app.add_step(at="4 hours", path="Press.service.stamp.mean", value=10)
    ```

    ```bash
    python machine_slows_as_it_wears_builder.py
    ```

=== "Low-level"

    ```python title="examples/gallery/machine_slows_as_it_wears_low_level.py:key"
    SCHEDULE = [
        Step(at=3600, path="Press.service.stamp.mean", value=12),
        Step(at=7200, path="Press.service.stamp.mean", value=14),
        Step(at=10800, path="Press.service.stamp.mean", value=16),
        Step(at=14400, path="Press.service.stamp.mean", value=10),
    ]
    ```

    ```bash
    python machine_slows_as_it_wears_low_level.py
    ```

### Capacity Drops, the Queue Grows

A shop has 3 packers. An order arrives about every second, and packing takes about 2.5 seconds. At 20 seconds a scenario step leaves one packer. The statistics publish the capacity and the queue length every second.

The capacity and the queue at 20, 30, 40 and 60 seconds:

<!-- records: gallery-capacity_drops_and_queue_grows -->
```text
{"stream_type":"telemetry","sim_ts":20.0,"timestamp":"...","path_id":"Shop.stats.resources.packers.capacity","value":3}
{"stream_type":"telemetry","sim_ts":20.0,"timestamp":"...","path_id":"Shop.stats.resources.packers.queue_length","value":0}
{"stream_type":"telemetry","sim_ts":30.0,"timestamp":"...","path_id":"Shop.stats.resources.packers.capacity","value":1}
{"stream_type":"telemetry","sim_ts":30.0,"timestamp":"...","path_id":"Shop.stats.resources.packers.queue_length","value":1}
{"stream_type":"telemetry","sim_ts":40.0,"timestamp":"...","path_id":"Shop.stats.resources.packers.capacity","value":1}
{"stream_type":"telemetry","sim_ts":40.0,"timestamp":"...","path_id":"Shop.stats.resources.packers.queue_length","value":6}
{"stream_type":"telemetry","sim_ts":60.0,"timestamp":"...","path_id":"Shop.stats.resources.packers.capacity","value":1}
{"stream_type":"telemetry","sim_ts":60.0,"timestamp":"...","path_id":"Shop.stats.resources.packers.queue_length","value":15}
```

Three packers keep the queue empty. One packer cannot keep up, so the queue grows from 0 to 15 orders in 40 seconds.

=== "YAML"

    ```yaml title="examples/gallery/capacity_drops_and_queue_grows.yaml:key"
    scenario:
      - {at: 20, path: Shop.resources.packers.current_cap, value: 1}
    ```

    ```bash
    desflow run capacity_drops_and_queue_grows.yaml --stdout
    ```

=== "Builder"

    ```python title="examples/gallery/capacity_drops_and_queue_grows_builder.py:key"
    app.add_step(at=20, path="Shop.resources.packers.current_cap", value=1)
    ```

    ```bash
    python capacity_drops_and_queue_grows_builder.py
    ```

=== "Low-level"

    ```python title="examples/gallery/capacity_drops_and_queue_grows_low_level.py:key"
    SCHEDULE = [Step(at=20, path="Shop.resources.packers.current_cap", value=1)]
    ```

    ```bash
    python capacity_drops_and_queue_grows_low_level.py
    ```

### Callers Hang Up

Calls arrive at 54 an hour and two agents answer about 30 an hour, so a queue builds. A caller waits 1 to 5 minutes at most and then hangs up. After half an hour a scenario step adds two agents, so fewer callers hang up.

A caller who is answered and a caller who hangs up:

<!-- records: gallery-callers_hang_up_after_waiting_too_long -->
```text
{"stream_type":"event","sim_ts":312.58292688735503,"timestamp":"...","key":"calls-3","task":"answer_call","instance":2,"value":{"path_id":"Centre.service.talk","sim_id":"Centre","service":"talk","status":"queued"}}
{"stream_type":"event","sim_ts":321.95666832534397,"timestamp":"...","key":"calls-3","task":"answer_call","instance":2,"value":{"path_id":"Centre.service.talk","sim_id":"Centre","service":"talk","status":"started"}}
{"stream_type":"event","sim_ts":348.9507594583513,"timestamp":"...","key":"calls-4","task":"answer_call","instance":3,"value":{"path_id":"Centre.service.talk","sim_id":"Centre","service":"talk","status":"queued"}}
{"stream_type":"event","sim_ts":470.9575499648089,"timestamp":"...","key":"calls-4","task":"answer_call","instance":3,"value":{"path_id":"Centre.service.talk","sim_id":"Centre","service":"talk","status":"reneged"}}
{"stream_type":"event","sim_ts":470.9575499648089,"timestamp":"...","key":"calls-4","task":"hang_up","instance":0,"value":{"event_type":"hung_up"}}
{"stream_type":"event","sim_ts":626.5693890806959,"timestamp":"...","key":"calls-3","task":"answer_call","instance":2,"value":{"event_type":"answered","call_id":2}}
```

`calls-3` waits 9 seconds and is answered. `calls-4` runs out of patience after 2 minutes: its status is `reneged`, desflow's word for leaving a queue, and the `hang_up` task follows.

=== "YAML"

    ```yaml title="examples/gallery/callers_hang_up_after_waiting_too_long.yaml:key"
    answer_call:
      service: talk
      resource: agents
      patience: {gen: uniform, low: 60, high: 300}
      on_renege: hang_up
      id_field: call_id
      payload: {event_type: answered}
    hang_up:
      payload: {event_type: hung_up}
    ```

    ```bash
    desflow run callers_hang_up_after_waiting_too_long.yaml --stdout
    ```

=== "Builder"

    ```python title="examples/gallery/callers_hang_up_after_waiting_too_long_builder.py:key"
    @app.task(
        name="answer_call",
        service_id="talk",
        resource_id="agents",
        patience=generator({"gen": "uniform", "low": 60, "high": 300}),
        on_renege="hang_up",
    )
    def answer_call(task_id):
        return {"event_type": "answered", "call_id": task_id}

    @app.task(name="hang_up")
    def hang_up(task_id):
        return {"event_type": "hung_up"}
    ```

    ```bash
    python callers_hang_up_after_waiting_too_long_builder.py
    ```

=== "Low-level"

    ```python title="examples/gallery/callers_hang_up_after_waiting_too_long_low_level.py:key"
    def call(key):
        instance = next(instances["answer_call"])

        def publish(value):
            env.publish_event(key, value, task="answer_call", instance=instance)

        waits = 60 + (300 - 60) * patience.random()
        publish(
            {
                "path_id": path_id,
                "sim_id": "Centre",
                "service": "talk",
                "status": "queued",
            }
        )
        with agents.request() as request:
            got = yield request | env.timeout(waits)
            if request not in got:
                publish(
                    {
                        "path_id": path_id,
                        "sim_id": "Centre",
                        "service": "talk",
                        "status": "reneged",
                    }
                )
                env.publish_event(
                    key,
                    {"event_type": "hung_up"},
                    task="hang_up",
                    instance=next(instances["hang_up"]),
                )
                return
            publish(
                {
                    "path_id": path_id,
                    "sim_id": "Centre",
                    "service": "talk",
                    "status": "started",
                }
            )
            yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
            publish({"event_type": "answered", "call_id": instance})
    ```

    ```bash
    python callers_hang_up_after_waiting_too_long_low_level.py
    ```

### Urgent Tickets First

One agent solves a ticket in about 50 seconds, and a ticket arrives about every 55 seconds, so tickets wait. The queue is ordered by priority: a ticket of priority 1 (10 percent of them) goes before one of priority 3 (60 percent).

Two tickets that arrive within a second of each other:

<!-- records: gallery-urgent_tickets_are_served_first -->
```text
{"stream_type":"event","sim_ts":1679.6107083399659,"timestamp":"...","key":"tickets-28","task":"solve_ticket","instance":27,"value":{"path_id":"Support.service.solve","sim_id":"Support","service":"solve","status":"queued"}}
{"stream_type":"event","sim_ts":1679.8623329877616,"timestamp":"...","key":"tickets-29","task":"solve_ticket","instance":28,"value":{"path_id":"Support.service.solve","sim_id":"Support","service":"solve","status":"queued"}}
{"stream_type":"event","sim_ts":1723.320721800442,"timestamp":"...","key":"tickets-29","task":"solve_ticket","instance":28,"value":{"path_id":"Support.service.solve","sim_id":"Support","service":"solve","status":"started"}}
{"stream_type":"event","sim_ts":1777.1324001800274,"timestamp":"...","key":"tickets-29","task":"solve_ticket","instance":28,"value":{"event_type":"solved","priority":2}}
{"stream_type":"event","sim_ts":1959.9068264213208,"timestamp":"...","key":"tickets-28","task":"solve_ticket","instance":27,"value":{"path_id":"Support.service.solve","sim_id":"Support","service":"solve","status":"started"}}
{"stream_type":"event","sim_ts":1996.3009565759085,"timestamp":"...","key":"tickets-28","task":"solve_ticket","instance":27,"value":{"event_type":"solved","priority":3}}
```

`tickets-28` arrives first, but has priority 3 and waits 280 seconds. `tickets-29` has priority 2 and waits 43 seconds.

=== "YAML"

    ```yaml title="examples/gallery/urgent_tickets_are_served_first.yaml:key"
    solve_ticket:
      service: solve
      resource: agents
      priority: attr.priority
      payload:
        event_type: solved
        priority: {gen: attr, name: priority}
    ```

    ```bash
    desflow run urgent_tickets_are_served_first.yaml --stdout
    ```

=== "Builder"

    ```python title="examples/gallery/urgent_tickets_are_served_first_builder.py:key"
    @app.task(
        name="solve_ticket",
        service_id="solve",
        resource_id="agents",
        priority=lambda task_id, attributes: attributes["priority"],
    )
    def solve_ticket(task_id):
        return solved_payload
    ```

    ```bash
    python urgent_tickets_are_served_first_builder.py
    ```

=== "Low-level"

    ```python title="examples/gallery/urgent_tickets_are_served_first_low_level.py:key"
    def ticket(key, priority, instance):
        def publish(value):
            env.publish_event(key, value, task="solve_ticket", instance=instance)

        publish(
            {
                "path_id": path_id,
                "sim_id": "Support",
                "service": "solve",
                "status": "queued",
            }
        )
        # The lowest priority number is served first
        with agents.request(priority=priority) as request:
            yield request
            publish(
                {
                    "path_id": path_id,
                    "sim_id": "Support",
                    "service": "solve",
                    "status": "started",
                }
            )
            yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
            publish({"event_type": "solved", "priority": priority})
    ```

    ```bash
    python urgent_tickets_are_served_first_low_level.py
    ```

### Audits and Follow-Ups

An audit of one of 150 merchants is due about every 3 hours and takes an auditor about 4 hours. 15 percent find an issue. The follow-up takes about an hour and goes to the back of the same queue, so audits and follow-ups compete for the two auditors.

An audit that finds an issue, and its follow-up:

<!-- records: gallery-audits_with_findings_need_a_follow_up -->
```text
{"stream_type":"event","sim_ts":55876.075412114886,"timestamp":"...","key":"audits_due-4","task":"audit","instance":3,"value":{"path_id":"Compliance.service.audit","sim_id":"Compliance","service":"audit","status":"queued"}}
{"stream_type":"event","sim_ts":55876.075412114886,"timestamp":"...","key":"audits_due-4","task":"audit","instance":3,"value":{"path_id":"Compliance.service.audit","sim_id":"Compliance","service":"audit","status":"started"}}
{"stream_type":"event","sim_ts":71699.43138372776,"timestamp":"...","key":"audits_due-4","task":"audit","instance":3,"value":{"merchant":132,"finding":"issue"}}
{"stream_type":"event","sim_ts":71699.43138372776,"timestamp":"...","key":"audits_due-4","task":"follow_up","instance":0,"value":{"path_id":"Compliance.service.follow_up","sim_id":"Compliance","service":"follow_up","status":"queued"}}
{"stream_type":"event","sim_ts":100838.79972257343,"timestamp":"...","key":"audits_due-4","task":"follow_up","instance":0,"value":{"path_id":"Compliance.service.follow_up","sim_id":"Compliance","service":"follow_up","status":"started"}}
{"stream_type":"event","sim_ts":106194.55968646346,"timestamp":"...","key":"audits_due-4","task":"follow_up","instance":0,"value":{"merchant":132,"event_type":"follow_up_done"}}
```

The audit of merchant 132 finds an issue at 71,699 seconds. Both auditors are busy, so the follow-up waits 8 hours before it starts.

=== "YAML"

    ```yaml title="examples/gallery/audits_with_findings_need_a_follow_up.yaml:key"
    audit:
      service: audit
      resource: auditors
      payload:
        merchant: {gen: integer, bounds: [1, 150]}
        finding:
          gen: weighted
          options: {clean: 85, issue: 15}
      next:
        when:
          - {condition: "payload.finding == 'issue'", task: follow_up}
    follow_up:
      service: follow_up
      resource: auditors
      payload:
        merchant: {gen: upstream, path: merchant}
        event_type: follow_up_done
    ```

    ```bash
    desflow run audits_with_findings_need_a_follow_up.yaml --stdout
    ```

=== "Builder"

    ```python title="examples/gallery/audits_with_findings_need_a_follow_up_builder.py:key"
    @app.task(
        name="audit",
        service_id="audit",
        resource_id="auditors",
        next=Next(
            when=[Rule(condition="payload.finding == 'issue'", task="follow_up")]
        ),
    )
    def audit(task_id):
        return audit_payload

    @app.task(name="follow_up", service_id="follow_up", resource_id="auditors")
    def follow_up(task_id):
        return follow_up_payload
    ```

    ```bash
    python audits_with_findings_need_a_follow_up_builder.py
    ```

=== "Low-level"

    ```python title="examples/gallery/audits_with_findings_need_a_follow_up_low_level.py:key"
    def audit(key):
        made = yield from step(key, "audit", audit_payload)
        if made["finding"] == "issue":
            yield from step(
                key,
                "follow_up",
                lambda: {"merchant": made["merchant"], "event_type": "follow_up_done"},
            )
    ```

    ```bash
    python audits_with_findings_need_a_follow_up_low_level.py
    ```

---

## Full Files

??? example "Orders Wait for Busy Packers"

    === "YAML"

        ```yaml title="examples/gallery/orders_wait_for_busy_packers.yaml"
        # Orders wait in a queue when all packers are busy.
        #
        # A shop has 3 packers. Orders arrive about once a minute, and packing takes a normal
        # time with a mean of 240 s and a standard deviation of 60 s. The run lasts 2 hours.
        # When all three packers are busy an order waits, and the minimal statistics publish
        # the queue length and the units in use.
        #
        # Needs: nothing
        # Run it with: desflow run examples/gallery/orders_wait_for_busy_packers.yaml

        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        egress:
          - {type: Console}

        stats: {level: minimal}

        resources:
          packers: {current_cap: 3}

        services:
          pack: {dist: normal, mean: 240, std: 60}

        arrivals:
          orders: {dist: exponential, rate: 0.015, spawn: order}

        tasks:
          order:
            resource: packers
            service: pack
            id_field: order_id
            payload: {event_type: packed}

        run: {until: 2 hours}
        ```

    === "Builder"

        ```python title="examples/gallery/orders_wait_for_busy_packers_builder.py"
        """Orders wait in a queue when all packers are busy, builder API.

        The builder version of `orders_wait_for_busy_packers.yaml`: a shop with 3 packers,
        orders about once a minute, and a packing time that is normal with a mean of 240 s.

        Needs: nothing
        Run it with: python examples/gallery/orders_wait_for_busy_packers_builder.py
        """

        import logging
        from datetime import datetime, timezone

        from desflow import ConsoleEgress, SimulationContext

        UNTIL = 7200


        def build() -> SimulationContext:
            """Builds the shop."""
            app = SimulationContext(
                sim_id="Shop",
                factor=0,
                random_seed=42,
                logical_start_time=datetime(2026, 1, 1, tzinfo=timezone.utc),
            )
            app.add_egress(ConsoleEgress())
            app.with_stats(level="minimal")
            app.add_resource("packers", current_cap=3)
            app.add_service("pack", dist="normal", mean=240, std=60)
            app.add_arrival("orders", "exponential", rate=0.015, spawn="order")

            @app.task(name="order", resource_id="packers", service_id="pack")
            def order(task_id):
                """Packs one order."""
                return {"event_type": "packed", "order_id": task_id}


            return app


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            build().run(until=UNTIL)
        ```

    === "Low-level"

        ```python title="examples/gallery/orders_wait_for_busy_packers_low_level.py"
        """Orders wait in a queue when all packers are busy, low-level API.

        The low-level version of `orders_wait_for_busy_packers.yaml`: plain SimPy on a
        `DynamicRealtimeEnvironment`, which publishes each record with `publish_event` and each
        reading with `env.stats`. Each order is one process that queues for a packer, packs and
        publishes.

        Needs: nothing
        Run it with: python examples/gallery/orders_wait_for_busy_packers_low_level.py
        """

        import itertools
        import logging
        from datetime import datetime, timezone

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            Sampler,
            SimParameter,
        )

        UNTIL = 7200
        START = datetime(2026, 1, 1, tzinfo=timezone.utc)
        ENVIRONMENT = {"logical_start_time": START, "timezone": "UTC"}
        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.015)},
            service={"pack": DistributionConfig(dist="normal", mean=240, std=60)},
            resources={"packers": CapacityConfig(current_cap=3)},
        )
        STATS = "minimal"


        def build(env: DynamicRealtimeEnvironment) -> None:
            """Starts the arrivals and the orders on `env`."""
            sampler = Sampler(seed=42)
            packers = DynamicResource(env, "Shop", "packers")
            gap = env.registry.get_config("Shop.arrival.orders")
            gap.stream = "arrival.orders"  # the random sequence the blueprint's draw uses
            service = env.registry.get_config("Shop.service.pack")
            service.stream = "service.pack"

            def order(key, task_id):
                path_id = "Shop.service.pack"
                env.stats.flow_started("orders")
                env.publish_event(
                    key,
                    {
                        "path_id": path_id,
                        "sim_id": "Shop",
                        "service": "pack",
                        "status": "queued",
                    },
                    task="order",
                    instance=task_id,
                )
                env.stats.task_queued("order", task_id)
                with packers.request() as request:
                    yield request
                    env.publish_event(
                        key,
                        {
                            "path_id": path_id,
                            "sim_id": "Shop",
                            "service": "pack",
                            "status": "started",
                        },
                        task="order",
                        instance=task_id,
                    )
                    env.stats.task_started("order", task_id)
                    yield env.timeout(sampler.sample(service))
                    env.publish_event(
                        key,
                        {"event_type": "packed", "order_id": task_id},
                        task="order",
                        instance=task_id,
                    )
                    env.stats.task_finished("order", task_id)
                env.stats.flow_finished("orders")


            def source():
                for number in itertools.count(1):
                    yield env.timeout(sampler.sample(gap))
                    env.process(order(f"orders-{number}", number - 1))

            env.process(source())


        def run() -> None:
            """Runs the model unpaced into the console."""
            env = DynamicRealtimeEnvironment(factor=0, **ENVIRONMENT)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress([ConsoleEgress()])
            env.setup_stats("Shop", "minimal")
            build(env)
            try:
                env.run(until=UNTIL)
            finally:
                env.teardown()


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            run()
        ```

??? example "A Machine Slows as It Wears"

    === "YAML"

        ```yaml title="examples/gallery/machine_slows_as_it_wears.yaml"
        # A machine slows down as it wears, then is repaired.
        #
        # A press stamps one blank at a time. Stamping takes a normal time with a mean of 10 s.
        # Wear raises the mean to 12, 14 and 16 s at 1, 2 and 3 hours, and a repair at 4 hours
        # sets it back to 10 s. The wear is written as steps of a scenario.
        #
        # Needs: nothing
        # Run it with: desflow run examples/gallery/machine_slows_as_it_wears.yaml

        simulation:
          sim_id: Press
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        egress:
          - {type: Console}

        resources:
          station: {current_cap: 1}

        services:
          stamp: {dist: normal, mean: 10, std: 1}

        arrivals:
          blanks: {dist: exponential, rate: 0.05, spawn: blank}

        tasks:
          blank:
            resource: station
            service: stamp
            payload: {event_type: stamped}

        scenario:
          - {at: 1 hour, path: Press.service.stamp.mean, value: 12}
          - {at: 2 hours, path: Press.service.stamp.mean, value: 14}
          - {at: 3 hours, path: Press.service.stamp.mean, value: 16}
          - {at: 4 hours, path: Press.service.stamp.mean, value: 10}

        run: {until: 5 hours}
        ```

    === "Builder"

        ```python title="examples/gallery/machine_slows_as_it_wears_builder.py"
        """A machine slows down as it wears, then is repaired, builder API.

        The builder version of `machine_slows_as_it_wears.yaml`: a press with one station,
        whose mean stamping time rises in steps at 1, 2 and 3 hours and returns to 10 s at 4.

        Needs: nothing
        Run it with: python examples/gallery/machine_slows_as_it_wears_builder.py
        """

        import logging
        from datetime import datetime, timezone

        from desflow import ConsoleEgress, SimulationContext

        UNTIL = 18000


        def build() -> SimulationContext:
            """Builds the press, with the wear and the repair as scenario steps."""
            app = SimulationContext(
                sim_id="Press",
                factor=0,
                random_seed=42,
                logical_start_time=datetime(2026, 1, 1, tzinfo=timezone.utc),
            )
            app.add_egress(ConsoleEgress())
            app.add_resource("station", current_cap=1)
            app.add_service("stamp", dist="normal", mean=10, std=1)
            app.add_arrival("blanks", "exponential", rate=0.05, spawn="blank")
            app.add_step(at="1 hour", path="Press.service.stamp.mean", value=12)
            app.add_step(at="2 hours", path="Press.service.stamp.mean", value=14)
            app.add_step(at="3 hours", path="Press.service.stamp.mean", value=16)
            app.add_step(at="4 hours", path="Press.service.stamp.mean", value=10)

            @app.task(name="blank", resource_id="station", service_id="stamp")
            def blank(task_id):
                """Stamps one blank."""
                return {"event_type": "stamped"}

            return app


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            build().run(until=UNTIL)
        ```

    === "Low-level"

        ```python title="examples/gallery/machine_slows_as_it_wears_low_level.py"
        """A machine slows down as it wears, then is repaired, low-level API.

        The low-level version of `machine_slows_as_it_wears.yaml`: plain SimPy on a
        `DynamicRealtimeEnvironment`, which publishes each record with `publish_event`. The wear
        is a process that sets the mean at the times of the steps.

        Needs: nothing
        Run it with: python examples/gallery/machine_slows_as_it_wears_low_level.py
        """

        import itertools
        import logging
        from datetime import datetime, timezone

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

        UNTIL = 18000
        START = datetime(2026, 1, 1, tzinfo=timezone.utc)
        ENVIRONMENT = {"logical_start_time": START, "timezone": "UTC"}
        PARAMS = SimParameter(
            sim_id="Press",
            arrival={"blanks": DistributionConfig(dist="exponential", rate=0.05)},
            service={"stamp": DistributionConfig(dist="normal", mean=10, std=1)},
            resources={"station": CapacityConfig(current_cap=1)},
        )
        SCHEDULE = [
            Step(at=3600, path="Press.service.stamp.mean", value=12),
            Step(at=7200, path="Press.service.stamp.mean", value=14),
            Step(at=10800, path="Press.service.stamp.mean", value=16),
            Step(at=14400, path="Press.service.stamp.mean", value=10),
        ]


        def build(env: DynamicRealtimeEnvironment) -> None:
            """Starts the arrivals and the scenario on `env`."""
            sampler = Sampler(seed=42)
            station = DynamicResource(env, "Press", "station")
            gap = env.registry.get_config("Press.arrival.blanks")
            gap.stream = "arrival.blanks"  # the random sequence the blueprint's draw uses
            service = env.registry.get_config("Press.service.stamp")
            service.stream = "service.stamp"

            def blank(key, task_id):
                path_id = "Press.service.stamp"
                env.publish_event(
                    key,
                    {
                        "path_id": path_id,
                        "sim_id": "Press",
                        "service": "stamp",
                        "status": "queued",
                    },
                    task="blank",
                    instance=task_id,
                )
                with station.request() as request:
                    yield request
                    env.publish_event(
                        key,
                        {
                            "path_id": path_id,
                            "sim_id": "Press",
                            "service": "stamp",
                            "status": "started",
                        },
                        task="blank",
                        instance=task_id,
                    )
                    yield env.timeout(sampler.sample(service))
                    env.publish_event(
                        key,
                        {"event_type": "stamped"},
                        task="blank",
                        instance=task_id,
                    )

            def source():
                for number in itertools.count(1):
                    yield env.timeout(sampler.sample(gap))
                    env.process(blank(f"blanks-{number}", number - 1))

            env.process(source())
            env.process(run_scenario(env, SCHEDULE, until=UNTIL))


        def run() -> None:
            """Runs the model unpaced into the console."""
            env = DynamicRealtimeEnvironment(factor=0, **ENVIRONMENT)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress([ConsoleEgress()])
            build(env)
            try:
                env.run(until=UNTIL)
            finally:
                env.teardown()


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            run()
        ```

??? example "Capacity Drops, the Queue Grows"

    === "YAML"

        ```yaml title="examples/gallery/capacity_drops_and_queue_grows.yaml"
        # Capacity drops to one at 20 seconds, and the queue grows.
        #
        # A shop has 3 packers. An order arrives about every second, and packing takes a
        # normal time with a mean of 2.5 s. A scenario step at 20 s sets the capacity to 1, so
        # the orders queue. The statistics publish the capacity and the queue length every
        # second.
        #
        # Needs: nothing
        # Run it with: desflow run examples/gallery/capacity_drops_and_queue_grows.yaml

        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        egress:
          - {type: Console}

        stats: {level: minimal, interval: 1}

        resources:
          packers: {current_cap: 3}

        services:
          pack: {dist: normal, mean: 2.5, std: 0.3}

        arrivals:
          orders: {dist: exponential, rate: 1, spawn: order}

        tasks:
          order:
            resource: packers
            service: pack
            payload: {event_type: packed}

        scenario:
          - {at: 20, path: Shop.resources.packers.current_cap, value: 1}

        run: {until: 60}
        ```

    === "Builder"

        ```python title="examples/gallery/capacity_drops_and_queue_grows_builder.py"
        """Capacity drops to one at 20 seconds, and the queue grows, builder API.

        The builder version of `capacity_drops_and_queue_grows.yaml`: 3 packers, an order a
        second, and a scenario step at 20 s that sets the capacity to 1.

        Needs: nothing
        Run it with: python examples/gallery/capacity_drops_and_queue_grows_builder.py
        """

        import logging
        from datetime import datetime, timezone

        from desflow import ConsoleEgress, SimulationContext

        UNTIL = 60


        def build() -> SimulationContext:
            """Builds the shop."""
            app = SimulationContext(
                sim_id="Shop",
                factor=0,
                random_seed=42,
                logical_start_time=datetime(2026, 1, 1, tzinfo=timezone.utc),
            )
            app.add_egress(ConsoleEgress())
            app.with_stats(level="minimal", interval=1)
            app.add_resource("packers", current_cap=3)
            app.add_service("pack", dist="normal", mean=2.5, std=0.3)
            app.add_arrival("orders", "exponential", rate=1, spawn="order")
            app.add_step(at=20, path="Shop.resources.packers.current_cap", value=1)

            @app.task(name="order", resource_id="packers", service_id="pack")
            def order(task_id):
                """Packs one order."""
                return {"event_type": "packed"}

            return app


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            build().run(until=UNTIL)
        ```

    === "Low-level"

        ```python title="examples/gallery/capacity_drops_and_queue_grows_low_level.py"
        """Capacity drops to one at 20 seconds, and the queue grows, low-level API.

        The low-level version of `capacity_drops_and_queue_grows.yaml`: plain SimPy on a
        `DynamicRealtimeEnvironment`, which publishes each record with `publish_event` and each
        reading with `env.stats`. A process sets the capacity to 1 at 20 s.

        Needs: nothing
        Run it with: python examples/gallery/capacity_drops_and_queue_grows_low_level.py
        """

        import itertools
        import logging
        from datetime import datetime, timezone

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

        UNTIL = 60
        START = datetime(2026, 1, 1, tzinfo=timezone.utc)
        ENVIRONMENT = {"logical_start_time": START, "timezone": "UTC"}
        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=1)},
            service={"pack": DistributionConfig(dist="normal", mean=2.5, std=0.3)},
            resources={"packers": CapacityConfig(current_cap=3)},
        )
        STATS = ("minimal", 1)  # the level and the interval of the readings
        SCHEDULE = [Step(at=20, path="Shop.resources.packers.current_cap", value=1)]


        def build(env: DynamicRealtimeEnvironment) -> None:
            """Starts the arrivals and the scenario on `env`."""
            sampler = Sampler(seed=42)
            packers = DynamicResource(env, "Shop", "packers")
            gap = env.registry.get_config("Shop.arrival.orders")
            gap.stream = "arrival.orders"  # the random sequence the blueprint's draw uses
            service = env.registry.get_config("Shop.service.pack")
            service.stream = "service.pack"

            def order(key, task_id):
                path_id = "Shop.service.pack"
                env.stats.flow_started("orders")
                env.publish_event(
                    key,
                    {
                        "path_id": path_id,
                        "sim_id": "Shop",
                        "service": "pack",
                        "status": "queued",
                    },
                    task="order",
                    instance=task_id,
                )
                env.stats.task_queued("order", task_id)
                with packers.request() as request:
                    yield request
                    env.publish_event(
                        key,
                        {
                            "path_id": path_id,
                            "sim_id": "Shop",
                            "service": "pack",
                            "status": "started",
                        },
                        task="order",
                        instance=task_id,
                    )
                    env.stats.task_started("order", task_id)
                    yield env.timeout(sampler.sample(service))
                    env.publish_event(
                        key,
                        {"event_type": "packed"},
                        task="order",
                        instance=task_id,
                    )
                    env.stats.task_finished("order", task_id)
                env.stats.flow_finished("orders")

            def source():
                for number in itertools.count(1):
                    yield env.timeout(sampler.sample(gap))
                    env.process(order(f"orders-{number}", number - 1))

            env.process(source())
            env.process(run_scenario(env, SCHEDULE, until=UNTIL))


        def run() -> None:
            """Runs the model unpaced into the console."""
            env = DynamicRealtimeEnvironment(factor=0, **ENVIRONMENT)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress([ConsoleEgress()])
            env.setup_stats("Shop", "minimal", 1)
            build(env)
            try:
                env.run(until=UNTIL)
            finally:
                env.teardown()


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            run()
        ```

??? example "Callers Hang Up"

    === "YAML"

        ```yaml title="examples/gallery/callers_hang_up_after_waiting_too_long.yaml"
        # Callers hang up when they wait for an agent for longer than they will tolerate.
        #
        # Calls arrive at 54 an hour and two agents answer about 30 an hour, so a queue
        # builds. A caller who waits longer than their patience, 1 to 5 minutes, hangs up. A
        # scenario step adds two agents after half an hour, so calls wait less and fewer
        # callers hang up.
        #
        # Needs: nothing
        # Run it with: desflow run examples/gallery/callers_hang_up_after_waiting_too_long.yaml

        simulation:
          sim_id: Centre
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        egress:
          - {type: Console}

        resources:
          agents: {current_cap: 2, max_cap: 4}

        services:
          talk: {dist: normal, mean: 4 min, std: 1 min}

        arrivals:
          calls: {dist: exponential, rate: 0.015, spawn: answer_call}

        tasks:
          answer_call:
            service: talk
            resource: agents
            patience: {gen: uniform, low: 60, high: 300}
            on_renege: hang_up
            id_field: call_id
            payload: {event_type: answered}
          hang_up:
            payload: {event_type: hung_up}

        scenario:
          - {at: 30 min, path: Centre.resources.agents.current_cap, value: 4}

        run: {until: 1 hour}
        ```

    === "Builder"

        ```python title="examples/gallery/callers_hang_up_after_waiting_too_long_builder.py"
        """Callers hang up when they wait for an agent for longer than they will tolerate.

        The Builder form of callers_hang_up_after_waiting_too_long.yaml, with the same records.
        Calls arrive at 54 an hour and two agents answer about 30 an hour, so a queue builds.
        A caller who waits longer than their patience, 1 to 5 minutes, hangs up. A scenario step
        adds two agents after half an hour, so calls wait less and fewer callers hang up.

        Needs: nothing
        Run it with: python examples/gallery/callers_hang_up_after_waiting_too_long_builder.py
        """

        import logging
        from datetime import datetime

        from desflow import ConsoleEgress, SimulationContext
        from desflow.values import generator

        UNTIL = 3600


        def build() -> SimulationContext:
            """Builds the model."""
            app = (
                SimulationContext(
                    sim_id="Centre",
                    factor=0,
                    random_seed=42,
                    logical_start_time=datetime(2026, 1, 1),
                )
                .add_egress(ConsoleEgress())
                .add_resource("agents", current_cap=2, max_cap=4)
                .add_service("talk", dist="normal", mean="4 min", std="1 min")
                .add_arrival("calls", "exponential", rate=0.015, spawn="answer_call")
                .add_step(
                    at="30 min",
                    path="Centre.resources.agents.current_cap",
                    value=4,
                )
            )

            @app.task(
                name="answer_call",
                service_id="talk",
                resource_id="agents",
                patience=generator({"gen": "uniform", "low": 60, "high": 300}),
                on_renege="hang_up",
            )
            def answer_call(task_id):
                return {"event_type": "answered", "call_id": task_id}

            @app.task(name="hang_up")
            def hang_up(task_id):
                return {"event_type": "hung_up"}


            return app


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            build().run(until=UNTIL)
        ```

    === "Low-level"

        ```python title="examples/gallery/callers_hang_up_after_waiting_too_long_low_level.py"
        """Callers hang up when they wait for an agent for longer than they will tolerate.

        The Low-level form of callers_hang_up_after_waiting_too_long.yaml, with the same
        records, built on `DynamicRealtimeEnvironment`. Calls arrive at 54 an hour and two
        agents answer about 30 an hour, so a queue builds. A caller who waits longer than their
        patience, 1 to 5 minutes, hangs up. A scenario step adds two agents after half an hour,
        so calls wait less and fewer callers hang up. A process adds them at 30 minutes,
        through the registry.

        Needs: nothing
        Run it with: python examples/gallery/callers_hang_up_after_waiting_too_long_low_level.py
        """

        import itertools
        import logging
        from datetime import datetime

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            Sampler,
            SimParameter,
        )

        SEED = 42
        UNTIL = 3600
        PARAMS = SimParameter(
            sim_id="Centre",
            arrival={"calls": DistributionConfig(dist="exponential", rate=0.015)},
            # DistributionConfig takes seconds: 4 min (std 1 min) for a call
            service={"talk": DistributionConfig(dist="normal", mean=240, std=60)},
            resources={"agents": CapacityConfig(current_cap=2, max_cap=4)},
        )


        def build(env):
            """Starts the call source and the shift change on `env`."""
            env.registry.register_sim_parameter(PARAMS)
            sampler = Sampler(seed=SEED)
            patience = sampler.generator("tasks.answer_call.patience")
            agents = DynamicResource(env, "Centre", "agents")
            path_id = "Centre.service.talk"
            instances = {"answer_call": itertools.count(), "hang_up": itertools.count()}

            def call(key):
                instance = next(instances["answer_call"])

                def publish(value):
                    env.publish_event(key, value, task="answer_call", instance=instance)

                waits = 60 + (300 - 60) * patience.random()
                publish(
                    {
                        "path_id": path_id,
                        "sim_id": "Centre",
                        "service": "talk",
                        "status": "queued",
                    }
                )
                with agents.request() as request:
                    got = yield request | env.timeout(waits)
                    if request not in got:
                        publish(
                            {
                                "path_id": path_id,
                                "sim_id": "Centre",
                                "service": "talk",
                                "status": "reneged",
                            }
                        )
                        env.publish_event(
                            key,
                            {"event_type": "hung_up"},
                            task="hang_up",
                            instance=next(instances["hang_up"]),
                        )
                        return
                    publish(
                        {
                            "path_id": path_id,
                            "sim_id": "Centre",
                            "service": "talk",
                            "status": "started",
                        }
                    )
                    yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
                    publish({"event_type": "answered", "call_id": instance})


            def calls():
                gap = env.registry.get_config("Centre.arrival.calls")
                for number in itertools.count(1):
                    yield env.timeout(sampler.sample(gap))
                    env.process(call(f"calls-{number}"))

            def shift_change():
                yield env.timeout(1800)
                env.registry.update("Centre.resources.agents.current_cap", 4)

            env.process(calls())
            env.process(shift_change())


        def run():
            """Runs the model for one simulation hour."""
            env = DynamicRealtimeEnvironment(factor=0, logical_start_time=datetime(2026, 1, 1))
            env.setup_egress([ConsoleEgress()])
            build(env)
            try:
                env.run(until=UNTIL)
            finally:
                env.teardown()


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            run()
        ```

??? example "Urgent Tickets First"

    === "YAML"

        ```yaml title="examples/gallery/urgent_tickets_are_served_first.yaml"
        # Urgent support tickets are served before older tickets of lower priority.
        #
        # One agent solves a ticket in about 50 seconds, and a ticket arrives about every 55
        # seconds, so tickets wait. The agent's queue is ordered by priority, so a ticket of
        # priority 1 (10 percent of them) waits less than one of priority 3 (60 percent).
        #
        # Needs: nothing
        # Run it with: desflow run examples/gallery/urgent_tickets_are_served_first.yaml

        simulation:
          sim_id: Support
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        egress:
          - {type: Console}

        resources:
          agents: {current_cap: 1, max_cap: 1, queue: priority}

        services:
          solve: {dist: normal, mean: 50, std: 10}

        arrivals:
          tickets:
            dist: exponential
            rate: 0.018
            attributes:
              priority:
                gen: weighted
                options: {1: 10, 2: 30, 3: 60}
            spawn: solve_ticket

        tasks:
          solve_ticket:
            service: solve
            resource: agents
            priority: attr.priority
            payload:
              event_type: solved
              priority: {gen: attr, name: priority}

        run: {until: 4 hours}
        ```

    === "Builder"

        ```python title="examples/gallery/urgent_tickets_are_served_first_builder.py"
        """Urgent support tickets are served before older tickets of lower priority.

        The Builder form of urgent_tickets_are_served_first.yaml, with the same records. One
        agent solves a ticket in about 50 seconds, and the agent's queue is ordered by the
        priority each ticket arrives with, so a ticket of priority 1 waits less than one of
        priority 3.

        Needs: nothing
        Run it with: python examples/gallery/urgent_tickets_are_served_first_builder.py
        """

        import logging
        from datetime import datetime

        from desflow import ConsoleEgress, SimulationContext
        from desflow.values import Template, generator

        UNTIL = 14400


        def build() -> SimulationContext:
            """Builds the model."""
            app = (
                SimulationContext(
                    sim_id="Support",
                    factor=0,
                    random_seed=42,
                    logical_start_time=datetime(2026, 1, 1),
                )
                .add_egress(ConsoleEgress())
                .add_resource("agents", current_cap=1, max_cap=1, queue="priority")
                .add_service("solve", dist="normal", mean=50, std=10)
                .add_arrival(
                    "tickets",
                    "exponential",
                    rate=0.018,
                    attributes={
                        "priority": generator(
                            {"gen": "weighted", "options": {1: 10, 2: 30, 3: 60}}
                        )
                    },
                    spawn="solve_ticket",
                )
            )

            solved_payload = Template(
                {"event_type": "solved", "priority": {"gen": "attr", "name": "priority"}},
                name="tasks.solve_ticket",
            )

            @app.task(
                name="solve_ticket",
                service_id="solve",
                resource_id="agents",
                priority=lambda task_id, attributes: attributes["priority"],
            )
            def solve_ticket(task_id):
                return solved_payload


            return app


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            build().run(until=UNTIL)
        ```

    === "Low-level"

        ```python title="examples/gallery/urgent_tickets_are_served_first_low_level.py"
        """Urgent support tickets are served before older tickets of lower priority.

        The Low-level form of urgent_tickets_are_served_first.yaml, with the same records,
        built on `DynamicRealtimeEnvironment`. The agent is a `DynamicResource` whose queue
        order is `priority`, and each ticket asks for it with its own priority. The priority is
        drawn with `Sampler`, from the random sequence the blueprint's generator uses.

        Needs: nothing
        Run it with: python examples/gallery/urgent_tickets_are_served_first_low_level.py
        """

        import itertools
        import logging
        from datetime import datetime

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            Sampler,
            SimParameter,
        )

        SEED = 42
        UNTIL = 14400
        PARAMS = SimParameter(
            sim_id="Support",
            arrival={"tickets": DistributionConfig(dist="exponential", rate=0.018)},
            service={"solve": DistributionConfig(dist="normal", mean=50, std=10)},
            resources={"agents": CapacityConfig(current_cap=1, max_cap=1)},
        )


        def weighted(rng, options):
            """One key of `options`, chosen by its weight, as the `weighted` generator does."""
            point = rng.random() * sum(options.values())
            running = 0.0
            for value, weight in options.items():
                running += weight
                if point < running:
                    return value
            return value


        def build(env):
            """Starts the ticket source on `env`."""
            env.registry.register_sim_parameter(PARAMS)
            sampler = Sampler(seed=SEED)
            pick = sampler.generator("arrivals.tickets.attributes.priority")
            agents = DynamicResource(env, "Support", "agents", queue="priority")
            path_id = "Support.service.solve"

            def ticket(key, priority, instance):
                def publish(value):
                    env.publish_event(key, value, task="solve_ticket", instance=instance)

                publish(
                    {
                        "path_id": path_id,
                        "sim_id": "Support",
                        "service": "solve",
                        "status": "queued",
                    }
                )
                # The lowest priority number is served first
                with agents.request(priority=priority) as request:
                    yield request
                    publish(
                        {
                            "path_id": path_id,
                            "sim_id": "Support",
                            "service": "solve",
                            "status": "started",
                        }
                    )
                    yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
                    publish({"event_type": "solved", "priority": priority})


            def tickets():
                gap = env.registry.get_config("Support.arrival.tickets")
                for number in itertools.count(1):
                    yield env.timeout(sampler.sample(gap))
                    priority = weighted(pick, {1: 10, 2: 30, 3: 60})
                    env.process(ticket(f"tickets-{number}", priority, number - 1))

            env.process(tickets())


        def run():
            """Runs the model for four simulation hours."""
            env = DynamicRealtimeEnvironment(factor=0, logical_start_time=datetime(2026, 1, 1))
            env.setup_egress([ConsoleEgress()])
            build(env)
            try:
                env.run(until=UNTIL)
            finally:
                env.teardown()


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            run()
        ```

??? example "Audits and Follow-Ups"

    === "YAML"

        ```yaml title="examples/gallery/audits_with_findings_need_a_follow_up.yaml"
        # An audit that finds an issue needs a follow-up, which waits for the same two auditors.
        #
        # An audit of one of 150 merchants is due about every 3 hours and takes an auditor
        # about 4 hours, and 15 percent find an issue. A follow-up takes about an hour and
        # goes to the back of the same queue, so audits and follow-ups compete for the two
        # auditors.
        #
        # Needs: nothing
        # Run it with: desflow run examples/gallery/audits_with_findings_need_a_follow_up.yaml

        simulation:
          sim_id: Compliance
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        egress:
          - {type: Console}

        resources:
          auditors: {current_cap: 2, max_cap: 2}

        services:
          audit: {dist: normal, mean: 4 hours, std: 1 hour}
          follow_up: {dist: normal, mean: 1 hour, std: 15 min}

        arrivals:
          audits_due: {dist: exponential, rate: 0.0001, spawn: audit}

        tasks:
          audit:
            service: audit
            resource: auditors
            payload:
              merchant: {gen: integer, bounds: [1, 150]}
              finding:
                gen: weighted
                options: {clean: 85, issue: 15}
            next:
              when:
                - {condition: "payload.finding == 'issue'", task: follow_up}
          follow_up:
            service: follow_up
            resource: auditors
            payload:
              merchant: {gen: upstream, path: merchant}
              event_type: follow_up_done

        run: {until: 14 days}
        ```

    === "Builder"

        ```python title="examples/gallery/audits_with_findings_need_a_follow_up_builder.py"
        """An audit that finds an issue needs a follow-up, which waits for the same auditors.

        The Builder form of audits_with_findings_need_a_follow_up.yaml, with the same records.
        An audit of one of 150 merchants is due about every 3 hours and takes an auditor about 4
        hours, and 15 percent find an issue. A follow-up of about an hour goes to the back of
        the same queue.

        Needs: nothing
        Run it with: python examples/gallery/audits_with_findings_need_a_follow_up_builder.py
        """

        import logging
        from datetime import datetime

        from desflow import ConsoleEgress, Next, Rule, SimulationContext
        from desflow.values import Template

        UNTIL = 14 * 24 * 3600


        def build() -> SimulationContext:
            """Builds the model."""
            app = (
                SimulationContext(
                    sim_id="Compliance",
                    factor=0,
                    random_seed=42,
                    logical_start_time=datetime(2026, 1, 1),
                )
                .add_egress(ConsoleEgress())
                .add_resource("auditors", current_cap=2, max_cap=2)
                .add_service("audit", dist="normal", mean="4 hours", std="1 hour")
                .add_service("follow_up", dist="normal", mean="1 hour", std="15 min")
                .add_arrival("audits_due", "exponential", rate=0.0001, spawn="audit")
            )

            audit_payload = Template(
                {
                    "merchant": {"gen": "integer", "bounds": [1, 150]},
                    "finding": {"gen": "weighted", "options": {"clean": 85, "issue": 15}},
                },
                name="tasks.audit",
            )
            follow_up_payload = Template(
                {
                    "merchant": {"gen": "upstream", "path": "merchant"},
                    "event_type": "follow_up_done",
                },
                name="tasks.follow_up",
            )

            @app.task(
                name="audit",
                service_id="audit",
                resource_id="auditors",
                next=Next(
                    when=[Rule(condition="payload.finding == 'issue'", task="follow_up")]
                ),
            )
            def audit(task_id):
                return audit_payload

            @app.task(name="follow_up", service_id="follow_up", resource_id="auditors")
            def follow_up(task_id):
                return follow_up_payload


            return app


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            build().run(until=UNTIL)
        ```

    === "Low-level"

        ```python title="examples/gallery/audits_with_findings_need_a_follow_up_low_level.py"
        """An audit that finds an issue needs a follow-up, which waits for the same auditors.

        The Low-level form of audits_with_findings_need_a_follow_up.yaml, with the same records,
        built on `DynamicRealtimeEnvironment`. An audit of one of 150 merchants is due about
        every 3 hours and takes an auditor about 4 hours, and 15 percent find an issue. A
        follow-up of about an hour goes to the back of the same queue.

        Needs: nothing
        Run it with: python examples/gallery/audits_with_findings_need_a_follow_up_low_level.py
        """

        import itertools
        import logging
        from datetime import datetime

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            Sampler,
            SimParameter,
        )

        SEED = 42
        UNTIL = 14 * 24 * 3600
        PARAMS = SimParameter(
            sim_id="Compliance",
            arrival={"audits_due": DistributionConfig(dist="exponential", rate=0.0001)},
            # DistributionConfig takes seconds: 4 hours (std 1 hour) for an audit,
            # 1 hour (std 15 min) for a follow-up
            service={
                "audit": DistributionConfig(dist="normal", mean=14400, std=3600),
                "follow_up": DistributionConfig(dist="normal", mean=3600, std=900),
            },
            resources={"auditors": CapacityConfig(current_cap=2, max_cap=2)},
        )


        def weighted(rng, options):
            """One key of `options`, chosen by its weight, as the `weighted` generator does."""
            point = rng.random() * sum(options.values())
            running = 0.0
            for value, weight in options.items():
                running += weight
                if point < running:
                    return value
            return value


        def build(env):
            """Starts the audit source on `env`."""
            env.registry.register_sim_parameter(PARAMS)
            sampler = Sampler(seed=SEED)
            merchant = sampler.generator("tasks.audit.payload.merchant")
            finding = sampler.generator("tasks.audit.payload.finding")
            auditors = DynamicResource(env, "Compliance", "auditors")
            instances = {"audit": itertools.count(), "follow_up": itertools.count()}

            def step(key, task, payload):
                """Queues for an auditor, works for the task's service time, then publishes
                what `payload()` gives."""
                path_id = f"Compliance.service.{task}"
                instance = next(instances[task])

                def publish(value):
                    env.publish_event(key, value, task=task, instance=instance)

                publish(
                    {
                        "path_id": path_id,
                        "sim_id": "Compliance",
                        "service": task,
                        "status": "queued",
                    }
                )
                with auditors.request() as request:
                    yield request
                    publish(
                        {
                            "path_id": path_id,
                            "sim_id": "Compliance",
                            "service": task,
                            "status": "started",
                        }
                    )
                    yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
                    made = payload()
                    publish(made)
                return made

            def audit_payload():
                return {
                    "merchant": int(merchant.integers(1, 151)),
                    "finding": weighted(finding, {"clean": 85, "issue": 15}),
                }

            def audit(key):
                made = yield from step(key, "audit", audit_payload)
                if made["finding"] == "issue":
                    yield from step(
                        key,
                        "follow_up",
                        lambda: {"merchant": made["merchant"], "event_type": "follow_up_done"},
                    )


            def audits_due():
                gap = env.registry.get_config("Compliance.arrival.audits_due")
                for number in itertools.count(1):
                    yield env.timeout(sampler.sample(gap))
                    env.process(audit(f"audits_due-{number}"))

            env.process(audits_due())


        def run():
            """Runs the model for 14 simulation days."""
            env = DynamicRealtimeEnvironment(factor=0, logical_start_time=datetime(2026, 1, 1))
            env.setup_egress([ConsoleEgress()])
            build(env)
            try:
                env.run(until=UNTIL)
            finally:
                env.teardown()


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            run()
        ```
