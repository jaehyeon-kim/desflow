# Competing Resources

A picker fetches each order in one second and carries it to the packing bench, where packing takes two seconds on average. When the bench is busy, the picker has a choice: put the order down and fetch the next one, or stay with it until the bench is free. **What does it cost if the picker stays?**

---

## Keep the Picker

Normally a task gives back its resource when it ends. `keep` holds on to it until the next task has started:

=== "YAML"

    ```yaml title="docs/snippets/yaml/competing_resources.yaml:handoff"
    pick_order:
      service: picking
      resource: picker
      # The picker carries the order and stays with it until it is on the bench
      keep: [picker]
      payload: {event_type: order_picked}
      next: pack_order
    pack_order:
      service: packing
      resource: bench
      payload: {event_type: order_packed}
    ```

    Remove `keep: [picker]` to run it without the handoff: `pick_order` then gives the picker back when it finishes, as every task does.

=== "Builder"

    ```python title="docs/snippets/tutorials/competing_resources.py:handoff"
    @app.task(
        service_id="picking",
        resource_id="picker",
        # The picker carries the order and stays with it until it is on the bench
        keep=["picker"] if keep else None,
        next="pack_order",
    )
    def pick_order(task_id: int):
        return {"event_type": "order_picked"}

    @app.task(service_id="packing", resource_id="bench")
    def pack_order(task_id: int):
        return {"event_type": "order_packed"}
    ```

    Without `keep`, `pick_order` gives the picker back when it finishes, as every task does.

=== "Low-level"

    ```python title="docs/snippets/tutorials/competing_resources_low_level.py:handoff"
    def pick_order(env, sampler, shop, key, task_id, keep):
        status, finished, duration = step(
            env, sampler, key, "pick_order", task_id, "picking"
        )
        status("queued")
        env.stats.task_queued("pick_order", task_id)
        picker = shop["picker"].request()
        yield picker
        status("started")
        env.stats.task_started("pick_order", task_id)
        yield env.timeout(duration())
        finished({"event_type": "order_picked"})
        env.stats.task_finished("pick_order", task_id)
        if not keep:
            shop["picker"].release(picker)
            picker = None
        # With keep, the picker carries the order and stays with it until it is on the bench
        yield from pack_order(env, sampler, shop, key, task_id, picker)


    def pack_order(env, sampler, shop, key, task_id, picker):
        status, finished, duration = step(
            env, sampler, key, "pack_order", task_id, "packing"
        )
        status("queued")
        env.stats.task_queued("pack_order", task_id)
        with shop["bench"].request() as bench:
            yield bench
            status("started")
            env.stats.task_started("pack_order", task_id)
            if picker is not None:
                shop["picker"].release(picker)  # the order is on the bench
            yield env.timeout(duration())
            finished({"event_type": "order_packed"})
            env.stats.task_finished("pack_order", task_id)
        env.stats.flow_finished("orders")
    ```

    The picker's request is not in a `with` block, because the next process releases it.

While the order waits for the bench, the picker is held but does no work.

---

## Compare the Two Ways

The statistics tell you how long orders wait at each place, and how much of the time the picker is taken:

=== "YAML"

    ```yaml title="docs/snippets/yaml/competing_resources.yaml:watch"
    # The mean wait of each task and the picker's busy share, at the end
    stats: {level: typical, interval: 1 h}
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/competing_resources.py:watch"
    # The mean wait of each task and the picker's busy share, at the end
    .with_stats("typical", interval=3600)
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/competing_resources_low_level.py:watch"
    # The mean wait of each task and the picker's busy share, at the end
    env.setup_stats("Shop", "typical", interval=3600)
    ```

Save the files from [Full Files](#full-files) in one folder. Run the hour with a picker who puts the order down, then with one who stays:

=== "YAML"

    The first run is the shop without the handoff. `competing_resources_free.yaml` is `competing_resources.yaml` without its `keep: [picker]` line:

    ```yaml title="docs/snippets/yaml/competing_resources_free.yaml:tasks"
    tasks:
      pick_order:
        service: picking
        resource: picker
        payload: {event_type: order_picked}
        next: pack_order
      pack_order:
        service: packing
        resource: bench
        payload: {event_type: order_packed}
    ```

    ```bash
    # Without the handoff: the mean waits and the pickers' utilisation
    desflow run competing_resources_free.yaml --stdout | grep -E '(pick_order|pack_order)\.wait_mean"|picker\.utilization_avg"' | tail -3
    # With the handoff
    desflow run competing_resources.yaml --stdout | grep -E '(pick_order|pack_order)\.wait_mean"|picker\.utilization_avg"' | tail -3
    ```

    <!-- records: handoff-yaml -->
    ```text
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.resources.picker.utilization_avg","value":40.38888888888891}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pick_order.wait_mean","value":0.34588107621855696}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.wait_mean","value":8.430633032800593}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.resources.picker.utilization_avg","value":85.23420399919257}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pick_order.wait_mean","value":14.229028340474315}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.wait_mean","value":1.1103379257021557}
    ```

=== "Builder"

    ```bash
    python competing_resources.py 2>/dev/null
    ```

    ```text
    frees the picker: wait to pick   0.35 s, to pack  8.43 s, picker busy 40.4%
    keeps the picker: wait to pick  14.23 s, to pack  1.11 s, picker busy 85.2%
    ```

=== "Low-level"

    ```bash
    python competing_resources_low_level.py 2>/dev/null
    ```

    ```text
    frees the picker: wait to pick   0.35 s, to pack  8.43 s, picker busy 40.4%
    keeps the picker: wait to pick  14.23 s, to pack  1.11 s, picker busy 85.2%
    ```

| | Puts the order down | Stays with it |
|---|---|---|
| Wait for the picker | 0.35 seconds | 14.23 seconds |
| Wait for the bench | 8.43 seconds | 1.11 seconds |
| **Both together** | **8.78 seconds** | **15.34 seconds** |
| Picker taken | 40% of the time | 85% of the time |

![Mean wait of an order: freeing the picker, 0.35 s for the picker and 8.43 s for the bench, 8.78 s in all; keeping the picker, 14.23 s and 1.11 s, 15.34 s in all](../../assets/charts/handoff-waits.png)

**Staying almost doubles the wait.** The bench is the slow place, or [bottleneck](../concepts/queueing-basics.md#flow-balance-and-the-bottleneck), in both cases, and nothing about it has changed. But a picker who stands beside the bench is not fetching the next order. The queue moves from the bench to the picker, and grows.

The picker looks busy, 85% of the time in place of 40%. More than half of that is standing still. So when a resource looks busy, ask whether it works or only waits for something else.

---

## Avoid Two Tasks That Block Each Other

Holding one thing while you wait for another has a second danger. Suppose that one task holds the picker and waits for the bench, while another holds the bench and waits for the picker. Neither can ever go on. This is a **deadlock**.

It cannot happen if every task takes the two in the same order. Here it is always the picker first and then the bench. desflow checks this for you, and warns when two tasks take the same resources in opposite orders.

---

## Key Takeaways

- A resource that is held while it waits is lost to everybody else.
- Give a resource back as soon as its work is done, unless the work truly needs it to stay.
- Let all tasks take shared resources in the same order.

[Hold Several Resources](../../user-guide/resources/several-resources.md#take-two-at-once-or-hand-one-on) shows how one task can use two resources at the same time, and what else `keep` can do.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/yaml/competing_resources.yaml"
        # The Competing Resources tutorial: an order keeps the picker until it is on the bench.
        # Run it with: desflow run competing_resources.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        resources:
          picker: {current_cap: 1, max_cap: 2}
          bench: {current_cap: 1, max_cap: 2}

        services:
          picking: {dist: constant, value: 1 s}
          packing: {dist: exponential, rate: 0.5}

        arrivals:
          orders: {dist: exponential, rate: 0.4, spawn: pick_order}

        tasks:
          pick_order:
            service: picking
            resource: picker
            # The picker carries the order and stays with it until it is on the bench
            keep: [picker]
            payload: {event_type: order_picked}
            next: pack_order
          pack_order:
            service: packing
            resource: bench
            payload: {event_type: order_packed}

        # The mean wait of each task and the picker's busy share, at the end
        stats: {level: typical, interval: 1 h}

        egress:
          - {type: Console}

        run: {until: 1 h}
        ```

        ```yaml title="docs/snippets/yaml/competing_resources_free.yaml"
        # The Competing Resources tutorial: the same shop without the handoff.
        # Run it with: desflow run competing_resources_free.yaml
        # It is competing_resources.yaml without the keep line.
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        resources:
          picker: {current_cap: 1, max_cap: 2}
          bench: {current_cap: 1, max_cap: 2}

        services:
          picking: {dist: constant, value: 1 s}
          packing: {dist: exponential, rate: 0.5}

        arrivals:
          orders: {dist: exponential, rate: 0.4, spawn: pick_order}

        tasks:
          pick_order:
            service: picking
            resource: picker
            payload: {event_type: order_picked}
            next: pack_order
          pack_order:
            service: packing
            resource: bench
            payload: {event_type: order_packed}

        # The mean wait of each task and the picker's busy share, at the end
        stats: {level: typical, interval: 1 h}

        egress:
          - {type: Console}

        run: {until: 1 h}
        ```

    === "Builder"

        ```python title="docs/snippets/tutorials/competing_resources.py"
        """The Competing Resources tutorial: an order keeps the picker until it is on the bench.

        One picker, one packing bench, and an order every 2.5 seconds on average. Every record
        is printed to the terminal, and the script prints the waits and the picker's busy share
        with and without the handoff at the end. To see only those lines, run:
        python competing_resources.py 2>/dev/null
        """

        import logging

        from desflow import ConsoleEgress, SimulationContext

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )


        def shop(keep: bool = True) -> SimulationContext:
            """The shop; with `keep`, an order keeps the picker until it is on the bench."""
            app = (
                SimulationContext(sim_id="Shop", factor=0, random_seed=42)
                .add_resource("picker", current_cap=1, max_cap=2)
                .add_resource("bench", current_cap=1, max_cap=2)
                .add_service("picking", dist="constant", value=1)
                .add_service("packing", dist="exponential", rate=0.5)
                .add_arrival("orders", dist="exponential", rate=0.4)
                # The mean wait of each task and the picker's busy share, at the end
                .with_stats("typical", interval=3600)
                .add_egress(ConsoleEgress())
            )

            @app.task(
                service_id="picking",
                resource_id="picker",
                # The picker carries the order and stays with it until it is on the bench
                keep=["picker"] if keep else None,
                next="pack_order",
            )
            def pick_order(task_id: int):
                return {"event_type": "order_picked"}

            @app.task(service_id="packing", resource_id="bench")
            def pack_order(task_id: int):
                return {"event_type": "order_packed"}


            @app.arrival_loop("orders")
            def order_generator(context: SimulationContext):
                task_id = 0
                while True:
                    order = yield context.wait_for_arrival("orders")
                    context.spawn(pick_order(task_id, entity=order))
                    task_id += 1

            return app


        def outcomes(keep: bool) -> dict:
            """Runs one hour and returns each task's mean wait and the picker's busy share."""
            app = shop(keep)
            app.run(until="1 h")
            r = app.env.stats.readings()
            return {
                "pick_wait": r["Shop.stats.tasks.pick_order.wait_mean"],
                "pack_wait": r["Shop.stats.tasks.pack_order.wait_mean"],
                "picker_busy": r["Shop.stats.resources.picker.utilization_avg"],
            }


        if __name__ == "__main__":
            for keep in (False, True):
                r = outcomes(keep)
                label = "keeps the picker" if keep else "frees the picker"
                print(
                    f"{label}: wait to pick {r['pick_wait']:6.2f} s, to pack "
                    f"{r['pack_wait']:5.2f} s, picker busy {r['picker_busy']:4.1f}%"
                )
        ```

    === "Low-level"

        ```python title="docs/snippets/tutorials/competing_resources_low_level.py"
        """The Competing Resources tutorial: an order keeps the picker until it is on the bench.

        One picker, one packing bench, and an order every 2.5 seconds on average. Every record
        is printed to the terminal, and the script prints the waits and the picker's busy share
        with and without the handoff at the end. To see only those lines, run:
        python competing_resources_low_level.py 2>/dev/null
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
        )

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.4)},
            service={
                "picking": DistributionConfig(dist="constant", value=1),
                "packing": DistributionConfig(dist="exponential", rate=0.5),
            },
            resources={
                "picker": CapacityConfig(current_cap=1, max_cap=2),
                "bench": CapacityConfig(current_cap=1, max_cap=2),
            },
        )


        def step(env, sampler, key, task, task_id, service):
            """The publish and service-time helpers of one task instance."""
            path_id = f"Shop.service.{service}"

            def status(state):
                value = {
                    "path_id": path_id,
                    "sim_id": "Shop",
                    "service": service,
                    "status": state,
                }
                env.publish_event(key, value, task=task, instance=task_id)

            def finished(value):
                env.publish_event(key, value, task=task, instance=task_id)

            return status, finished, lambda: sampler.sample(env.registry.get_config(path_id))


        def pick_order(env, sampler, shop, key, task_id, keep):
            status, finished, duration = step(
                env, sampler, key, "pick_order", task_id, "picking"
            )
            status("queued")
            env.stats.task_queued("pick_order", task_id)
            picker = shop["picker"].request()
            yield picker
            status("started")
            env.stats.task_started("pick_order", task_id)
            yield env.timeout(duration())
            finished({"event_type": "order_picked"})
            env.stats.task_finished("pick_order", task_id)
            if not keep:
                shop["picker"].release(picker)
                picker = None
            # With keep, the picker carries the order and stays with it until it is on the bench
            yield from pack_order(env, sampler, shop, key, task_id, picker)


        def pack_order(env, sampler, shop, key, task_id, picker):
            status, finished, duration = step(
                env, sampler, key, "pack_order", task_id, "packing"
            )
            status("queued")
            env.stats.task_queued("pack_order", task_id)
            with shop["bench"].request() as bench:
                yield bench
                status("started")
                env.stats.task_started("pack_order", task_id)
                if picker is not None:
                    shop["picker"].release(picker)  # the order is on the bench
                yield env.timeout(duration())
                finished({"event_type": "order_packed"})
                env.stats.task_finished("pack_order", task_id)
            env.stats.flow_finished("orders")


        def order_generator(env, sampler, shop, keep):
            arrival = env.registry.get_config("Shop.arrival.orders")
            for task_id in itertools.count():
                yield env.timeout(sampler.sample(arrival))
                key = f"orders-{task_id + 1}"
                env.process(pick_order(env, sampler, shop, key, task_id, keep))


        def run(keep=True, until=3600, factor=0.0):
            env = DynamicRealtimeEnvironment(factor=factor)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress([ConsoleEgress()])
            # The mean wait of each task and the picker's busy share, at the end
            env.setup_stats("Shop", "typical", interval=3600)
            shop = {
                "picker": DynamicResource(env, "Shop", "picker"),
                "bench": DynamicResource(env, "Shop", "bench"),
            }
            env.process(order_generator(env, Sampler(seed=42), shop, keep))
            try:
                env.run(until=until)
            finally:
                env.teardown()
            return env


        def outcomes(keep: bool) -> dict:
            """Runs one hour and returns each task's mean wait and the picker's busy share."""
            r = run(keep).stats.readings()
            return {
                "pick_wait": r["Shop.stats.tasks.pick_order.wait_mean"],
                "pack_wait": r["Shop.stats.tasks.pack_order.wait_mean"],
                "picker_busy": r["Shop.stats.resources.picker.utilization_avg"],
            }


        if __name__ == "__main__":
            for keep in (False, True):
                r = outcomes(keep)
                label = "keeps the picker" if keep else "frees the picker"
                print(
                    f"{label}: wait to pick {r['pick_wait']:6.2f} s, to pack "
                    f"{r['pack_wait']:5.2f} s, picker busy {r['picker_busy']:4.1f}%"
                )
        ```
