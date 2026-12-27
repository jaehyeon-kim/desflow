# Patience

The shop is too busy: 42 orders a minute arrive, and its one packer packs 40. In the models so far every order waits as long as it takes. Real customers do not. **What happens to the waits when customers give up?**

Two things are new. A customer cancels an order that has not been started after 30 seconds. And the shop takes no new orders in the last five minutes of the hour.

---

## Give Up After a Wait

`patience` on a task says how long an order waits before it leaves the queue. Leaving this way is called **reneging**:

=== "YAML"

    ```yaml title="docs/snippets/yaml/patience.yaml:patience"
    # A customer cancels an order not started within 30 seconds
    patience: ${PATIENCE:-30 s}
    ```

    `${PATIENCE:-30 s}` reads the environment variable `PATIENCE`, 30 seconds when it is not set, so `desflow run patience.yaml --var PATIENCE="1 h"` runs the hour with no limit that matters. `patience` takes seconds, a duration, or an expression such as `attr.patience`, so each order can bring its own.

=== "Builder"

    ```python title="docs/snippets/tutorials/patience.py:patience"
    # A customer cancels an order not started within 30 seconds
    patience=patience,
    ```

    `patience` is 30 here, in seconds. It also takes a duration, as in YAML: `patience="30 s"`. `add_service` and `add_arrival` take a duration too, such as `value="4 min"`, as YAML does. Only the low-level `DistributionConfig` takes seconds.

=== "Low-level"

    ```python title="docs/snippets/tutorials/patience_low_level.py:patience"
    # A customer cancels an order not started within 30 seconds
    result = yield request | env.timeout(patience)
    if request not in result:
        # Leaving the with block takes the request out of the queue
        publish("reneged")
        env.stats.task_reneged("pack_order", task_id)
        return
    ```

    `request | env.timeout(patience)` is SimPy's `AnyOf`: it happens when either event does, and the yield gives back a mapping of the events that had happened by then. `request not in result` is true when the patience ran out first. Reading the result, and not `request.triggered`, matters when the unit is granted at the instant the patience ends: the order then reneges, as it does in a blueprint, where `request.triggered` would be true and serve it. Leaving the `with` block takes a waiting request out of the queue at once, so the packer is never granted to an order that has gone. [SimPy and desflow](../../simpy/index.md#waiting-for-one-or-all) describes events and conditions.

The time counts only while the order waits. Once the packer has started, the order stays.

An order that gives up publishes `reneged` in place of `started`. Save the files from [Full Files](#full-files) in one folder and look for the first two:

=== "YAML"

    ```bash
    desflow run patience.yaml --stdout | grep '"reneged"' | head -2
    ```

=== "Builder"

    ```bash
    python patience.py 2>&1 | grep "'reneged'" | head -2
    ```

    The script logs the same fields as a Python dictionary.

=== "Low-level"

    ```bash
    python patience_low_level.py 2>&1 | grep "'reneged'" | head -2
    ```

    The script logs the same fields as a Python dictionary.

<!-- records: patience-reneged -->
```text
{"stream_type":"event","sim_ts":370.51998198108714,"timestamp":"...","key":"orders-235","task":"pack_order","instance":234,"value":{"path_id":"Shop.service.packing","sim_id":"Shop","service":"packing","status":"reneged"}}
{"stream_type":"event","sim_ts":601.3635869519446,"timestamp":"...","key":"orders-390","task":"pack_order","instance":389,"value":{"path_id":"Shop.service.packing","sim_id":"Shop","service":"packing","status":"reneged"}}
```

Order 235 came at 340.5 seconds and left 30 seconds later.

---

## Turn Orders Away

Some orders should not join the queue at all. `balk` is a condition that is checked before an order joins. When it is true, the order is turned away, which is called **balking**. Here `t` is the time in the run in seconds, and 3,300 is five minutes before the end:

=== "YAML"

    ```yaml title="docs/snippets/yaml/patience.yaml:balk"
    # The courier leaves at the hour, so the last 5 minutes take no new orders
    balk: t >= 3300
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/patience.py:balk"
    # The courier leaves at the hour, so the last 5 minutes take no new orders
    balk="t >= 3300",
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/patience_low_level.py:balk"
    # The courier leaves at the hour, so the last 5 minutes take no new orders
    if env.now >= 3300:
        publish("balked")
        env.stats.task_balked("pack_order", task_id)
        return
    ```

You can also turn orders away when the queue is already long, with a [queue limit](../../user-guide/resources/units-and-queues.md#queue-limit) on the resource.

---

## Compare with and Without Patience

The statistics count the orders that gave up and the ones that were turned away:

=== "YAML"

    ```yaml title="docs/snippets/yaml/patience.yaml:watch"
    # Counts of finished, reneged and balked orders, and the mean wait, at the end
    stats: {level: typical, interval: 1 h}
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/patience.py:watch"
    # Counts of finished, reneged and balked orders, and the mean wait, at the end
    .with_stats("typical", interval=3600)
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/patience_low_level.py:watch"
    # Counts of finished, reneged and balked orders, and the mean wait, at the end
    env.setup_stats("Shop", "typical", interval=3600)
    ```

    A low-level process counts its own outcomes with `env.stats.task_reneged(task, instance)` and `env.stats.task_balked(task, instance)`, as the full file below does.

Run the hour with a patience of 30 seconds, then with customers who never give up:

=== "YAML"

    A patience of an hour is longer than any wait, so no order reneges, and the run publishes no `reneged` count.

    ```bash
    # Orders packed, given up and turned away, and the mean wait
    desflow run patience.yaml --stdout | grep -E 'pack_order\.(finished|reneged|balked|wait_mean)"' | tail -4
    # A patience of an hour
    PATIENCE="1 h" desflow run patience.yaml --stdout | grep -E 'pack_order\.(finished|reneged|balked|wait_mean)"' | tail -4
    ```

    <!-- records: patience-yaml -->
    ```text
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.finished","value":2200}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.balked","value":217}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.reneged","value":144}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.wait_mean","value":19.561415419101984}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.finished","value":2344}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.balked","value":217}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.wait_mean","value":120.75119985855385}
    ```

=== "Builder"

    ```bash
    python patience.py 2>/dev/null
    ```

    ```text
    patience 30 s: 2200 packed, 144 reneged, 217 balked, mean wait 19.56 s
    patience none: 2344 packed, 0 reneged, 217 balked, mean wait 120.75 s
    ```

=== "Low-level"

    ```bash
    python patience_low_level.py 2>/dev/null
    ```

    ```text
    patience 30 s: 2200 packed, 144 reneged, 217 balked, mean wait 19.56 s
    patience none: 2344 packed, 0 reneged, 217 balked, mean wait 120.75 s
    ```

| | Patience of 30 seconds | No limit |
|---|---|---|
| Packed | 2,200 | 2,344 |
| Gave up | 144 | 0 |
| Turned away | 217 | 217 |
| Mean wait of packed orders | **19.6 seconds** | 120.8 seconds |

![Without patience, the wait of packed orders climbs from 0 to about 240 seconds over the hour; with a patience of 30 seconds it stays between 0 and 30 seconds](../../assets/charts/patience-waits.png)

Without a limit the queue grows until the shop stops taking orders at 55 minutes, because [more orders come than one packer can pack](../concepts/queueing-basics.md#utilisation). With patience, the customers who have waited longest leave, and the queue stays short for the rest.

---

## Do Not Report the Wait Alone

A mean wait of 19.6 seconds looks like a shop that works well. It is not: **144 customers left without their order**, and the mean does not include them, because they were never served. The shop is as overloaded as before.

So whenever customers can leave, put the number who left beside the wait. A change that shortens the wait and raises that number has not helped.

---

## Key Takeaways

- `patience` lets an order leave the queue, and `balk` keeps it from joining.
- When customers leave, the waits of the others get shorter, even in a shop that is too busy.
- The mean wait counts only the orders that were served. Always report the ones that left with it.

An order that gives up can go on to another task, such as a refund. [Customers Who Leave a Queue](../../how-to/modelling/reneging-and-balking.md#go-on-after-leaving) shows how.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/yaml/patience.yaml"
        # The Patience tutorial: orders leave after waiting too long, and none join near
        # closing. Run it with: desflow run patience.yaml
        # With no time limit: PATIENCE="1 h" desflow run patience.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        resources:
          packers: {current_cap: 1, max_cap: 4}

        services:
          packing: {dist: constant, value: 1.5 s}

        arrivals:
          # An order every 1.43 s on average (0.7 a second): more than one packer packs
          orders: {dist: exponential, rate: 0.7, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            # A customer cancels an order not started within 30 seconds
            patience: ${PATIENCE:-30 s}
            # The courier leaves at the hour, so the last 5 minutes take no new orders
            balk: t >= 3300
            payload: {event_type: order_packed}

        # Counts of finished, reneged and balked orders, and the mean wait, at the end
        stats: {level: typical, interval: 1 h}

        egress:
          - {type: Console}

        run: {until: 1 h}
        ```

    === "Builder"

        ```python title="docs/snippets/tutorials/patience.py"
        """The Patience tutorial: orders leave after waiting too long, and none join near closing.

        One packer, an order every 1.43 seconds on average (rate 0.7) and 1.5 seconds of
        packing. Every record is printed to the terminal, and the script prints what happened
        to the orders with a patience of 30 seconds and with none at the end. To see only those
        lines, run:
        python patience.py 2>/dev/null
        """

        import logging

        from desflow import ConsoleEgress, SimulationContext

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )


        def shop(patience: float = 30) -> SimulationContext:
            """The shop, where a customer waits at most `patience` seconds."""
            app = (
                SimulationContext(sim_id="Shop", factor=0, random_seed=42)
                .add_resource("packers", current_cap=1, max_cap=4)
                .add_service("packing", dist="constant", value=1.5)
                # An order every 1.43 s on average (0.7 a second): more than one packer packs
                .add_arrival("orders", dist="exponential", rate=0.7)
                # Counts of finished, reneged and balked orders, and the mean wait, at the end
                .with_stats("typical", interval=3600)
                .add_egress(ConsoleEgress())
            )

            @app.task(
                service_id="packing",
                resource_id="packers",
                # A customer cancels an order not started within 30 seconds
                patience=patience,
                # The courier leaves at the hour, so the last 5 minutes take no new orders
                balk="t >= 3300",
            )
            def pack_order(task_id: int):
                return {"event_type": "order_packed"}


            @app.arrival_loop("orders")
            def order_generator(context: SimulationContext):
                task_id = 0
                while True:
                    order = yield context.wait_for_arrival("orders")
                    context.spawn(pack_order(task_id, entity=order))
                    task_id += 1

            return app


        def outcomes(patience: float) -> dict:
            """Runs one hour and returns what happened to the orders, and the mean wait."""
            app = shop(patience)
            app.run(until="1 h")
            readings = app.env.stats.readings()
            name = "Shop.stats.tasks.pack_order.{}".format
            return {
                outcome: readings.get(name(outcome), 0)
                for outcome in ("finished", "reneged", "balked", "wait_mean")
            }


        if __name__ == "__main__":
            for patience, label in ((30, "30 s"), (3600, "none")):
                result = outcomes(patience)
                print(
                    f"patience {label:>4}: {result['finished']} packed, "
                    f"{result['reneged']} reneged, {result['balked']} balked, "
                    f"mean wait {result['wait_mean']:5.2f} s"
                )
        ```

    === "Low-level"

        ```python title="docs/snippets/tutorials/patience_low_level.py"
        """The Patience tutorial: orders leave after waiting too long, and none join near closing.

        One packer, an order every 1.43 seconds on average (rate 0.7) and 1.5 seconds of
        packing. Every record is printed to the terminal, and the script prints what happened
        to the orders with a patience of 30 seconds and with none at the end. To see only those
        lines, run:
        python patience_low_level.py 2>/dev/null
        """

        import logging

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
            # An order every 1.43 s on average (0.7 a second): more than one packer packs
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.7)},
            service={"packing": DistributionConfig(dist="constant", value=1.5)},
            resources={"packers": CapacityConfig(current_cap=1, max_cap=4)},
        )


        def pack_order(env, sampler, packers, key, task_id, patience):
            path_id = "Shop.service.packing"

            def publish(status):
                value = {
                    "path_id": path_id,
                    "sim_id": "Shop",
                    "service": "packing",
                    "status": status,
                }
                env.publish_event(key, value, task="pack_order", instance=task_id)

            # The courier leaves at the hour, so the last 5 minutes take no new orders
            if env.now >= 3300:
                publish("balked")
                env.stats.task_balked("pack_order", task_id)
                return
            publish("queued")
            env.stats.task_queued("pack_order", task_id)
            with packers.request() as request:
                # A customer cancels an order not started within 30 seconds
                result = yield request | env.timeout(patience)
                if request not in result:
                    # Leaving the with block takes the request out of the queue
                    publish("reneged")
                    env.stats.task_reneged("pack_order", task_id)
                    return
                publish("started")
                env.stats.task_started("pack_order", task_id)
                yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
                value = {"event_type": "order_packed"}
                env.publish_event(key, value, task="pack_order", instance=task_id)
            env.stats.task_finished("pack_order", task_id)


        def order_generator(env, sampler, packers, patience):
            arrival = env.registry.get_config("Shop.arrival.orders")
            task_id = 0
            while True:
                yield env.timeout(sampler.sample(arrival))
                key = f"orders-{task_id + 1}"
                env.process(pack_order(env, sampler, packers, key, task_id, patience))
                task_id += 1


        def run(patience=30, until=3600, factor=0.0):
            env = DynamicRealtimeEnvironment(factor=factor)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress([ConsoleEgress()])
            # Counts of finished, reneged and balked orders, and the mean wait, at the end
            env.setup_stats("Shop", "typical", interval=3600)
            packers = DynamicResource(env, "Shop", "packers")
            sampler = Sampler(seed=42)
            env.process(order_generator(env, sampler, packers, patience))
            try:
                env.run(until=until)
            finally:
                env.teardown()
            return env


        def outcomes(patience: float) -> dict:
            """Runs one hour and returns what happened to the orders, and the mean wait."""
            readings = run(patience).stats.readings()
            name = "Shop.stats.tasks.pack_order.{}".format
            return {
                outcome: readings.get(name(outcome), 0)
                for outcome in ("finished", "reneged", "balked", "wait_mean")
            }


        if __name__ == "__main__":
            for patience, label in ((30, "30 s"), (3600, "none")):
                result = outcomes(patience)
                print(
                    f"patience {label:>4}: {result['finished']} packed, "
                    f"{result['reneged']} reneged, {result['balked']} balked, "
                    f"mean wait {result['wait_mean']:5.2f} s"
                )
        ```
