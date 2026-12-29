# Interruptions

With [Priorities](priorities.md) an express order goes to the front of the line, but it still waits until the order on the bench is finished. Now it does not even wait for that: the packer puts the regular order aside and packs the express order at once.

The order that was put aside can be treated in three ways. This page tries each and compares what they cost.

---

## Preempt the Packer

Taking a worker away from work in progress is called **preemption**. The queue already serves by priority. Add `preempt: true`:

=== "YAML"

    ```yaml title="docs/snippets/yaml/interruptions.yaml:packers"
    resources:
      # An express order takes the packer from a regular one being packed
      packers: {current_cap: 1, max_cap: 4, queue: priority, preempt: true}
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/interruptions.py:packers"
    # An express order takes the packer from a regular one being packed
    .add_resource(
        "packers", current_cap=1, max_cap=4, queue="priority", preempt=True
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/interruptions_low_level.py:packers"
    # An express order takes the packer from a regular one being packed
    "packers": DynamicResource(
        env, "Shop", "packers", queue="priority", preempt=True
    ),
    ```

    [`preempt=True`](../../reference/simpy/simpy-compatibility.md#resources) gives the resource SimPy's preemption, and the process that holds a unit [receives an interrupt](../../reference/simpy/simpy-compatibility.md#interrupts) when it is preempted. The code below uses three more SimPy names:

    - [`release(request)`](https://simpy.readthedocs.io/en/4.1.2/api_reference/simpy.resources.html#simpy.resources.resource.Resource.release) gives back the unit a request holds;
    - [`env.active_process`](https://simpy.readthedocs.io/en/4.1.2/api_reference/simpy.core.html#simpy.core.Environment.active_process) is the process that is running now;
    - [`request.cancel()`](https://simpy.readthedocs.io/en/4.1.2/api_reference/simpy.resources.html#simpy.resources.base.Put.cancel) takes a request that has not been granted out of the queue.

Only a more urgent order can take the packer. One express order does not push out another.

---

## Handle the Interrupted Order

`on_interrupt` on the regular task says what an order does when it loses the packer:

- **`resume`**: it waits for the packer again, then finishes the packing time that was left. This is what you get if you say nothing.
- **`restart`**: it waits again and is packed from the beginning, as if the work were spoiled.
- **`abandon`**: it is given up and leaves the shop.

=== "YAML"

    ```yaml title="docs/snippets/yaml/interruptions.yaml:policy"
    pack_order:
      service: packing
      resource: packers
      priority: 1
      # What a regular order does when it loses the packer
      on_interrupt: ${POLICY:-resume}
      payload: {event_type: order_packed}
    ```

    `${POLICY:-resume}` reads the environment variable `POLICY`, so `desflow run interruptions.yaml --var POLICY=restart` runs the second policy.

=== "Builder"

    ```python title="docs/snippets/tutorials/interruptions.py:policy"
    @app.task(
        service_id="packing",
        resource_id="packers",
        priority=1,
        # What a regular order does when it loses the packer
        on_interrupt=policy,
    )
    def pack_order(task_id: int):
        return {"event_type": "order_packed"}
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/interruptions_low_level.py:policy"
    def pack(env, sampler, shop, arrival, key, task_id, policy):
        """Packs one order; when it loses the packer, it follows `policy`."""
        task, priority = TASKS[arrival]
        path_id = "Shop.service.packing"

        def publish(value):
            env.publish_event(key, value, task=task, instance=task_id)

        publish(
            {"path_id": path_id, "sim_id": "Shop", "service": "packing", "status": "queued"}
        )
        env.stats.task_queued(task, task_id)
        shop["running"].setdefault(task, []).append(env.active_process)
        shop["keys"][env.active_process] = key
        remaining, started = None, False
        request = None
        while True:
            if request is None:
                request = shop["packers"].request(priority=priority)
            since = None
            try:
                if not request.processed:
                    yield request
                status = "resumed" if started else "started"
                publish(
                    {
                        "path_id": path_id,
                        "sim_id": "Shop",
                        "service": "packing",
                        "status": status,
                    }
                )
                if started:
                    env.stats.task_resumed(task, task_id)
                else:
                    env.stats.task_started(task, task_id)
                started = True
                if remaining is None:
                    remaining = sampler.sample(env.registry.get_config(path_id))
                since = env.now
                yield env.timeout(remaining)
                publish({"event_type": "order_packed" if priority else "express_packed"})
                env.stats.task_finished(task, task_id)
                shop["packers"].release(request)
                break
            except simpy.Interrupt as interrupt:
                if policy == "abandon" or request not in shop["packers"].users:
                    # Ask again if queued or preempted; abandon gives a held unit back
                    request.cancel()
                    shop["packers"].release(request)
                    request = None
                if since is not None:
                    # resume serves what is left; restart draws a new packing time
                    remaining = (
                        remaining - (env.now - since) if policy == "resume" else None
                    )
                preempted = isinstance(interrupt.cause, Preempted)
                if preempted:
                    value = {
                        "status": "preempted",
                        "resource": "packers",
                        "preempted_by": shop["keys"].get(interrupt.cause.by),
                        "usage_since": interrupt.cause.usage_since,
                    }
                else:
                    value = {"status": "interrupted", "cause": interrupt.cause}
                publish(
                    {"path_id": path_id, "sim_id": "Shop", "service": "packing", **value}
                )
                env.stats.task_interrupted(task, task_id, preempted=preempted)
                if policy == "abandon":
                    env.stats.task_dropped(task, task_id)
                    shop["running"][task].remove(env.active_process)
                    del shop["keys"][env.active_process]
                    return
        shop["running"][task].remove(env.active_process)
        del shop["keys"][env.active_process]
        env.stats.flow_finished(arrival)
    ```

    The process catches `simpy.Interrupt`. For a preemption, its cause is SimPy's `Preempted`. A preempted process, or one whose request still waits, cancels its request and requests the packer again. An interrupted process that holds the packer keeps its request. `on_interrupt` writes that loop for you. SimPy delivers an interrupt as an `URGENT` event, which [SimPy Compatibility](../../reference/simpy/simpy-compatibility.md#interrupts) explains.

---

## Interrupt from Another Task

An express order is not the only thing that can interrupt work. A model can do it at any moment. Here the shop recalls a product after 31 minutes, and every regular order in the shop is interrupted, whether it is waiting or being packed. Each then follows its `on_interrupt`:

=== "YAML"

    ```yaml title="docs/snippets/yaml/interruptions.yaml:interrupt"
    scenario:
      # A recall at 31 minutes: every regular order in the shop,
      # waiting or being packed, is interrupted
      - at: 31 min
        interrupt: {task: pack_order, cause: recalled}
    ```

    A task can carry the same `interrupt`, applied when it finishes.

=== "Builder"

    ```python title="docs/snippets/tutorials/interruptions.py:interrupt"
    def recall_orders(context: SimulationContext):
        """A recall at 31 minutes: every regular order in the shop,
        waiting or being packed, is interrupted."""
        yield context.env.timeout(1860)
        context.interrupt("pack_order", cause="recalled")

    app.add_process(recall_orders)
    ```

    `context.interrupt(task, where=None, cause=None)` returns how many instances it reached. It never reaches the instance that calls it.

=== "Low-level"

    ```python title="docs/snippets/tutorials/interruptions_low_level.py:interrupt"
    def recall_orders(env, shop):
        """A recall at 31 minutes: every regular order in the shop,
        waiting or being packed, is interrupted."""
        yield env.timeout(1860)
        for process in list(shop["running"].get("pack_order", [])):
            process.interrupt("recalled")
    ```

    `process.interrupt(cause)` is SimPy's. The model keeps its own list of the processes it may interrupt.

A `where` condition limits an interrupt to some of the orders. For a packer who falls ill or a machine that stops, use a breakdown instead, as [Model Breakdowns](../../build-a-model/resources-and-queues/model-breakdowns.md) shows.

---

## Compare the Three Rules

The statistics count the interruptions:

=== "YAML"

    ```yaml title="docs/snippets/yaml/interruptions.yaml:watch"
    # Counts of preemptions and resumptions, and the mean wait and service, at the end
    stats: {level: typical, interval: 1 h}
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/interruptions.py:watch"
    # Counts of preemptions and resumptions, and the mean wait and service, at the end
    .with_stats("typical", interval=3600)
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/interruptions_low_level.py:watch"
    # Counts of preemptions and resumptions, and the mean wait and service, at the end
    env.setup_stats("Shop", "typical", interval=3600)
    ```

Save the files from [Full Files](#full-files) in one folder, and run the hour with each answer:

=== "YAML"

    ```bash
    # The resume policy: orders preempted, recalled and packed, mean wait and packing time
    desflow run interruptions.yaml --stdout | grep -E 'pack_order\.(preempted|interrupted|finished|wait_mean|service_mean)"' | tail -5
    # The restart policy
    POLICY=restart desflow run interruptions.yaml --stdout | grep -E 'pack_order\.(preempted|interrupted|finished|wait_mean|service_mean)"' | tail -5
    # The abandon policy
    POLICY=abandon desflow run interruptions.yaml --stdout | grep -E 'pack_order\.(preempted|interrupted|finished|wait_mean|service_mean)"' | tail -5
    ```

    <!-- records: interrupt-yaml -->
    ```text
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.finished","value":1640}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.interrupted","value":3}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.preempted","value":349}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.wait_mean","value":8.167685860665559}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.service_mean","value":1.5}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.finished","value":1640}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.interrupted","value":24}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.preempted","value":389}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.wait_mean","value":44.11194399851226}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.service_mean","value":1.6706232870060977}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.finished","value":1328}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.interrupted","value":2}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.preempted","value":311}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.wait_mean","value":3.643851284875778}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.service_mean","value":1.5000000000000002}
    ```

=== "Builder"

    ```bash
    python interruptions.py 2>/dev/null
    ```

    ```text
    resume : 349 preempted, 3 recalled, 1640 packed, mean wait  8.17 s, mean packing 1.50 s
    restart: 389 preempted, 24 recalled, 1640 packed, mean wait 44.11 s, mean packing 1.67 s
    abandon: 311 preempted, 2 recalled, 1328 packed, mean wait  3.64 s, mean packing 1.50 s
    ```

=== "Low-level"

    ```bash
    python interruptions_low_level.py 2>/dev/null
    ```

    ```text
    resume : 349 preempted, 3 recalled, 1640 packed, mean wait  8.17 s, mean packing 1.50 s
    restart: 389 preempted, 24 recalled, 1640 packed, mean wait 44.11 s, mean packing 1.67 s
    abandon: 311 preempted, 2 recalled, 1328 packed, mean wait  3.64 s, mean packing 1.50 s
    ```

| | Regular orders packed | Lost | Mean wait |
|---|---|---|---|
| `resume` | 1,640 | 0 | **8.17 seconds** |
| `restart` | 1,640 | 0 | 44.11 seconds |
| `abandon` | 1,328 | 313 | 3.64 seconds |

![Mean wait of regular orders: resume 8.17 s with 1640 packed; restart 44.11 s with 1640 packed; abandon 3.64 s with 1328 packed](../../assets/charts/interruption-policies.png)

**`resume` is the best of the three here.** It loses no order and no work, so the wait is only a little longer than with priority alone.

`restart` makes orders wait five times as long. Every interruption throws work away: a regular order now takes 1.67 seconds of packing on average in place of 1.5. That is only 11% more, but this packer was already busy 90% of the time and has almost no time left for it. [Waits Near Full Use](../concepts/queueing-basics.md#waits-near-full-use) shows how fast waits grow then.

`abandon` seems to have the shortest wait. But 313 orders were lost, and the mean leaves them out. As in [Patience](patience.md), compare waits only together with the number of orders lost.

In a real shop you may not be free to choose. A half-packed box can wait, and a parcel that is half sealed perhaps cannot. Ask what truly happens to the work, and model that.

---

## Key Takeaways

- `preempt: true` lets urgent work take a worker at once.
- `on_interrupt` decides what the interrupted work does: go on, start again or give up.
- Work that has to start again is expensive when the resource is busy.

[Priority and Urgent Orders](../../build-a-model/resources-and-queues/priority-and-urgent-orders.md#preemption) has the exact rules, and shows how an interrupted order can go on to another task.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/yaml/interruptions.yaml"
        # The Interruptions tutorial: express orders take the packer from regular ones.
        # Run it with: desflow run interruptions.yaml
        # With restart instead of resume: POLICY=restart desflow run interruptions.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        resources:
          # An express order takes the packer from a regular one being packed
          packers: {current_cap: 1, max_cap: 4, queue: priority, preempt: true}

        services:
          packing: {dist: constant, value: 1.5 s}

        arrivals:
          # An order every 1.67 s on average in all (0.6 a second), one in four express
          orders: {dist: exponential, rate: 0.45, spawn: pack_order}
          express: {dist: exponential, rate: 0.15, spawn: pack_express}

        tasks:
          pack_order:
            service: packing
            resource: packers
            priority: 1
            # What a regular order does when it loses the packer
            on_interrupt: ${POLICY:-resume}
            payload: {event_type: order_packed}
          pack_express:
            service: packing
            resource: packers
            priority: 0
            payload: {event_type: express_packed}

        scenario:
          # A recall at 31 minutes: every regular order in the shop,
          # waiting or being packed, is interrupted
          - at: 31 min
            interrupt: {task: pack_order, cause: recalled}

        # Counts of preemptions and resumptions, and the mean wait and service, at the end
        stats: {level: typical, interval: 1 h}

        egress:
          - {type: Console}

        run: {until: 1 h}
        ```

    === "Builder"

        ```python title="docs/snippets/tutorials/interruptions.py"
        """The Interruptions tutorial: express orders take the packer from regular ones.

        One packer and 1.5 seconds of packing. A regular order arrives every 2.22 seconds on
        average (rate 0.45), and an express order every 6.67 seconds (rate 0.15). Every record
        is printed to the terminal, and the script prints what preemption did to regular orders
        under each policy at the end. To see only those lines, run:
        python interruptions.py 2>/dev/null
        """

        import logging

        from desflow import ConsoleEgress, SimulationContext

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )


        def shop(policy: str = "resume") -> SimulationContext:
            """The shop, where a regular order follows `policy` when it loses the packer."""
            app = (
                SimulationContext(sim_id="Shop", factor=0, random_seed=42)
                # An express order takes the packer from a regular one being packed
                .add_resource(
                    "packers", current_cap=1, max_cap=4, queue="priority", preempt=True
                )
                .add_service("packing", dist="constant", value=1.5)
                # An order every 1.67 s on average in all (0.6 a second), one in four express
                .add_arrival("orders", dist="exponential", rate=0.45)
                .add_arrival("express", dist="exponential", rate=0.15)
                # Counts of preemptions and resumptions, and the mean wait and service, at the end
                .with_stats("typical", interval=3600)
                .add_egress(ConsoleEgress())
            )

            @app.task(
                service_id="packing",
                resource_id="packers",
                priority=1,
                # What a regular order does when it loses the packer
                on_interrupt=policy,
            )
            def pack_order(task_id: int):
                return {"event_type": "order_packed"}


            @app.task(service_id="packing", resource_id="packers", priority=0)
            def pack_express(task_id: int):
                return {"event_type": "express_packed"}

            for arrival, task, name in (
                ("orders", pack_order, "pack_order"),
                ("express", pack_express, "pack_express"),
            ):

                def loop(context: SimulationContext, arrival=arrival, task=task, name=name):
                    while True:
                        entity = yield context.wait_for_arrival(arrival)
                        context.spawn(task(context.next_instance(name), entity=entity))

                app.arrival_loop(arrival)(loop)

            def recall_orders(context: SimulationContext):
                """A recall at 31 minutes: every regular order in the shop,
                waiting or being packed, is interrupted."""
                yield context.env.timeout(1860)
                context.interrupt("pack_order", cause="recalled")

            app.add_process(recall_orders)
            return app


        def outcomes(policy: str) -> dict:
            """Runs one hour and returns what preemption did to regular orders."""
            app = shop(policy)
            app.run(until="1 h")
            readings = app.env.stats.readings()
            name = "Shop.stats.tasks.pack_order.{}".format
            return {
                "preempted": readings[name("preempted")],
                "interrupted": readings.get(name("interrupted"), 0),
                "finished": readings[name("finished")],
                "wait_mean": readings[name("wait_mean")],
                "service_mean": readings[name("service_mean")],
            }


        if __name__ == "__main__":
            for policy in ("resume", "restart", "abandon"):
                r = outcomes(policy)
                print(
                    f"{policy:<7}: {r['preempted']} preempted, {r['interrupted']} recalled, "
                    f"{r['finished']} packed, "
                    f"mean wait {r['wait_mean']:5.2f} s, mean packing {r['service_mean']:4.2f} s"
                )
        ```

    === "Low-level"

        ```python title="docs/snippets/tutorials/interruptions_low_level.py"
        """The Interruptions tutorial: express orders take the packer from regular ones.

        One packer and 1.5 seconds of packing. A regular order arrives every 2.22 seconds on
        average (rate 0.45), and an express order every 6.67 seconds (rate 0.15). Every record
        is printed to the terminal, and the script prints what preemption did to regular orders
        under each policy at the end. To see only those lines, run:
        python interruptions_low_level.py 2>/dev/null
        """

        import itertools
        import logging

        import simpy
        from simpy.resources.resource import Preempted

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
            arrival={
                # An order every 1.67 s on average in all (0.6 a second), one in four express
                "orders": DistributionConfig(dist="exponential", rate=0.45),
                "express": DistributionConfig(dist="exponential", rate=0.15),
            },
            service={"packing": DistributionConfig(dist="constant", value=1.5)},
            resources={"packers": CapacityConfig(current_cap=1, max_cap=4)},
        )
        TASKS = {"orders": ("pack_order", 1), "express": ("pack_express", 0)}


        def pack(env, sampler, shop, arrival, key, task_id, policy):
            """Packs one order; when it loses the packer, it follows `policy`."""
            task, priority = TASKS[arrival]
            path_id = "Shop.service.packing"

            def publish(value):
                env.publish_event(key, value, task=task, instance=task_id)

            publish(
                {"path_id": path_id, "sim_id": "Shop", "service": "packing", "status": "queued"}
            )
            env.stats.task_queued(task, task_id)
            shop["running"].setdefault(task, []).append(env.active_process)
            shop["keys"][env.active_process] = key
            remaining, started = None, False
            request = None
            while True:
                if request is None:
                    request = shop["packers"].request(priority=priority)
                since = None
                try:
                    if not request.processed:
                        yield request
                    status = "resumed" if started else "started"
                    publish(
                        {
                            "path_id": path_id,
                            "sim_id": "Shop",
                            "service": "packing",
                            "status": status,
                        }
                    )
                    if started:
                        env.stats.task_resumed(task, task_id)
                    else:
                        env.stats.task_started(task, task_id)
                    started = True
                    if remaining is None:
                        remaining = sampler.sample(env.registry.get_config(path_id))
                    since = env.now
                    yield env.timeout(remaining)
                    publish({"event_type": "order_packed" if priority else "express_packed"})
                    env.stats.task_finished(task, task_id)
                    shop["packers"].release(request)
                    break
                except simpy.Interrupt as interrupt:
                    if policy == "abandon" or request not in shop["packers"].users:
                        # Ask again if queued or preempted; abandon gives a held unit back
                        request.cancel()
                        shop["packers"].release(request)
                        request = None
                    if since is not None:
                        # resume serves what is left; restart draws a new packing time
                        remaining = (
                            remaining - (env.now - since) if policy == "resume" else None
                        )
                    preempted = isinstance(interrupt.cause, Preempted)
                    if preempted:
                        value = {
                            "status": "preempted",
                            "resource": "packers",
                            "preempted_by": shop["keys"].get(interrupt.cause.by),
                            "usage_since": interrupt.cause.usage_since,
                        }
                    else:
                        value = {"status": "interrupted", "cause": interrupt.cause}
                    publish(
                        {"path_id": path_id, "sim_id": "Shop", "service": "packing", **value}
                    )
                    env.stats.task_interrupted(task, task_id, preempted=preempted)
                    if policy == "abandon":
                        env.stats.task_dropped(task, task_id)
                        shop["running"][task].remove(env.active_process)
                        del shop["keys"][env.active_process]
                        return
            shop["running"][task].remove(env.active_process)
            del shop["keys"][env.active_process]
            env.stats.flow_finished(arrival)


        def order_generator(env, sampler, shop, arrival, policy):
            config = env.registry.get_config(f"Shop.arrival.{arrival}")
            for task_id in itertools.count():
                yield env.timeout(sampler.sample(config))
                key = f"{arrival}-{task_id + 1}"
                env.process(pack(env, sampler, shop, arrival, key, task_id, policy))


        def recall_orders(env, shop):
            """A recall at 31 minutes: every regular order in the shop,
            waiting or being packed, is interrupted."""
            yield env.timeout(1860)
            for process in list(shop["running"].get("pack_order", [])):
                process.interrupt("recalled")


        def run(policy="resume", until=3600, factor=0.0):
            env = DynamicRealtimeEnvironment(factor=factor)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress([ConsoleEgress()])
            # Counts of preemptions and resumptions, and the mean wait and service, at the end
            env.setup_stats("Shop", "typical", interval=3600)
            shop = {
                # An express order takes the packer from a regular one being packed
                "packers": DynamicResource(
                    env, "Shop", "packers", queue="priority", preempt=True
                ),
                "running": {},
                # The key of the order each process packs, for the `preempted_by` of a record
                "keys": {},
            }
            sampler = Sampler(seed=42)
            env.process(order_generator(env, sampler, shop, "orders", policy))
            env.process(order_generator(env, sampler, shop, "express", policy))
            env.process(recall_orders(env, shop))
            try:
                env.run(until=until)
            finally:
                env.teardown()
            return env


        def outcomes(policy: str) -> dict:
            """Runs one hour and returns what preemption did to regular orders."""
            readings = run(policy).stats.readings()
            name = "Shop.stats.tasks.pack_order.{}".format
            return {
                "preempted": readings[name("preempted")],
                "interrupted": readings.get(name("interrupted"), 0),
                "finished": readings[name("finished")],
                "wait_mean": readings[name("wait_mean")],
                "service_mean": readings[name("service_mean")],
            }


        if __name__ == "__main__":
            for policy in ("resume", "restart", "abandon"):
                r = outcomes(policy)
                print(
                    f"{policy:<7}: {r['preempted']} preempted, {r['interrupted']} recalled, "
                    f"{r['finished']} packed, "
                    f"mean wait {r['wait_mean']:5.2f} s, mean packing {r['service_mean']:4.2f} s"
                )
        ```
