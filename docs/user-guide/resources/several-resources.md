# Hold Several Resources

Wrapping a gift needs a picker **and** a bench. An operation needs a surgeon and a room. This page shows how one task takes several resources, and how an order keeps one from step to step.

---

## Take Two at Once, or Hand One On

- `resource: [picker, bench]` takes both. The work starts when the order has the two, and both are free again at the end.
- `keep: [picker]` hands the picker to the next task. That task gives the picker back when its own work starts. A child flow that a task starts never gives back what its parent kept.

=== "YAML"

    ```yaml title="examples/yaml/competing_resources.yaml:tasks"
    tasks:
      pick:
        service: picking
        resource: picker
        # The picker stays with the order until pack has started.
        keep: [picker]
        payload: {event_type: order_picked}
        next: pack
      pack:
        service: packing
        resource: bench
        payload: {event_type: order_packed}
      wrap:
        service: wrapping
        # Holds the picker, then the bench too: acquired in this order.
        resource: [picker, bench]
        payload: {event_type: gift_wrapped}
    ```

=== "Builder"

    ```python title="examples/builder/competing_resources_example.py:tasks"
    # The picker stays with the order until pack has started
    @app.task(service_id="picking", resource_id="picker", keep=["picker"], next="pack")
    def pick(task_id, context):
        return {"event_type": "order_picked"}


    @app.task(service_id="packing", resource_id="bench")
    def pack(task_id, context):
        return {"event_type": "order_packed"}


    # Holds the picker, then the bench too: acquired in this order
    @app.task(service_id="wrapping", resource_id=["picker", "bench"])
    def wrap(task_id, context):
        return {"event_type": "gift_wrapped"}
    ```

=== "Low-level"

    ```python title="examples/low-level/competing_resources_example.py:tasks"
    def pick(shop, key):
        """Picks an order and keeps the picker for pack, which gives it back."""
        env, stats = shop.env, shop.env.stats
        task_id, publish, status, duration = shop.step(key, "pick", "picking")
        stats.flow_started("orders")  # the order enters the shop
        status("queued")
        stats.task_queued("pick", task_id)
        picker = shop.picker.request()
        yield picker
        status("started")
        stats.task_started("pick", task_id)
        yield env.timeout(duration())
        publish({"event_type": "order_picked"})
        stats.task_finished("pick", task_id)
        yield from pack(shop, key, picker)


    def pack(shop, key, picker):
        env, stats = shop.env, shop.env.stats
        task_id, publish, status, duration = shop.step(key, "pack", "packing")
        status("queued")
        stats.task_queued("pack", task_id)
        with shop.bench.request() as bench:
            yield bench
            status("started")
            stats.task_started("pack", task_id)
            shop.picker.release(picker)  # the order is on the bench
            yield env.timeout(duration())
            publish({"event_type": "order_packed"})
            stats.task_finished("pack", task_id)
        stats.flow_finished("orders")


    def wrap(shop, key):
        """Holds the picker, then the bench too: acquired in this order."""
        env, stats = shop.env, shop.env.stats
        task_id, publish, status, duration = shop.step(key, "wrap", "wrapping")
        stats.flow_started("gifts")
        status("queued")
        stats.task_queued("wrap", task_id)
        with shop.picker.request() as picker:
            yield picker
            with shop.bench.request() as bench:
                yield bench
                status("started")
                stats.task_started("wrap", task_id)
                yield env.timeout(duration())
                publish({"event_type": "gift_wrapped"})
                stats.task_finished("wrap", task_id)
        stats.flow_finished("gifts")
    ```

    In the low-level API several resources are nested requests, and a handoff is a request released by the next process.

**An order holds the first while it waits for the second.** The picker stands beside a gift and does nothing until a bench is free. That costs capacity, and it is easy to overlook. [Competing Resources](../../learn/shop-logic/competing-resources.md) measures how much.

If the order gives up or its flow ends, everything it holds is given back. `patience` covers the wait for both.

---

## Hold a Unit Between Steps

Sometimes an order keeps something for longer than one step, such as a hospital bed. `seize` takes it, and `release` gives it back, some tasks later:

=== "YAML"

    ```yaml title="docs/snippets/yaml/seize_release.yaml:seize"
    tasks:
      pick:
        service: picking
        # Asks for the picker now, with priority 1 and without taking the unit from
        # another order, and keeps it across the next task
        seize: {resource: picker, priority: 1, preempt: false}
        payload: {event_type: order_picked}
        next: pack
      pack:
        service: packing
        resource: bench
        # Gives the picker back when the packing ends
        release: picker
        payload: {event_type: order_packed}
      # Frees the picker from every rush order that still holds it
      clear:
        release: {resource: picker, task: pick, where: attr.rush}
        payload: {event_type: picker_cleared}
    ```

=== "Builder"

    `@app.task(seize="picker")` and `@app.task(release="picker")` take the same values.

=== "Low-level"

    The process holds the request itself: `picker = shop.picker.request()` and `yield picker`, then `shop.picker.release(picker)` when the packing ends.

**Do not forget the `release`.** What was taken with `seize` stays taken, even when the order is long gone.

**`release` acts at the end of its task**, after the service. To give the picker back as soon as packing starts, let `pick` pass it on with `keep`, as [above](#take-two-at-once-or-hand-one-on).

**Urgent work can still take a held unit.** With `preempt: true` on the resource, a more urgent order takes the unit from an order that only holds it between two steps. Give the holder the more urgent `priority` if that must not happen.

`seize` can have a `priority`, a `preempt` and a `patience` of its own. `release` can also free the units that other orders hold, as `clear` does above, or one request that you gave a [name](../tasks-and-processes/advanced-waiting.md#name-an-event-and-cancel-it).

---

## Always Take Them in the Same Order

Task one takes the picker and then the bench. Task two takes the bench and then the picker. One day each has its first and waits for its second, and neither can go on. This is a **deadlock**: the model stands still for ever.

Take shared resources in the same order in every task, and it cannot happen. desflow writes a warning with the names of both tasks when it sees two orders. `seize`, `keep` and the `request` of a wait count too.

---

## Little Room Between Two Machines

A mill makes parts, and a finisher works on them. Between the two there is room for three parts. When it is full, the finished part stays on the mill, and **the mill has to stop**. This is called blocking.

The room is a resource, `place`, with one unit for each part that fits. The part keeps the mill until it has a place, and keeps the place until the finisher takes it:

=== "YAML"

    ```yaml title="docs/snippets/yaml/finite_buffer.yaml:buffer" hl_lines="3 10 15-17"
    resources:
      mill: {current_cap: 1}
      place: {current_cap: 3, max_cap: 10}  # the room between the two machines
      finisher: {current_cap: 1}

    tasks:
      mill_part:
        service: milling
        resource: mill
        keep: [mill]  # the part stays on the mill
        payload: {event_type: milled}
        next: put_down
      # Starts as soon as a place is free, and gives the mill back then
      put_down:
        resource: place
        service_time: 0
        keep: [place]
        payload: null
        next: finish_part
      # Gives the place back when the finisher takes the part
      finish_part:
        service: finishing
        resource: finisher
        payload: {event_type: finished}
    ```

    ??? example "Full file"

        ```yaml title="docs/snippets/yaml/finite_buffer.yaml"
        # The Hold Several Resources page: a mill, three places for finished parts, and a
        # finisher. A part stays on the mill until a place is free. Run it with: desflow run
        # finite_buffer.yaml
        simulation: {sim_id: Line, factor: 0, random_seed: 42}

        services:
          milling: {dist: exponential, mean: 6 s}
          finishing: {dist: exponential, mean: 7 s}

        arrivals:
          parts: {dist: exponential, mean: 8 s, spawn: mill_part}

        resources:
          mill: {current_cap: 1}
          place: {current_cap: 3, max_cap: 10}  # the room between the two machines
          finisher: {current_cap: 1}

        tasks:
          mill_part:
            service: milling
            resource: mill
            keep: [mill]  # the part stays on the mill
            payload: {event_type: milled}
            next: put_down
          # Starts as soon as a place is free, and gives the mill back then
          put_down:
            resource: place
            service_time: 0
            keep: [place]
            payload: null
            next: finish_part
          # Gives the place back when the finisher takes the part
          finish_part:
            service: finishing
            resource: finisher
            payload: {event_type: finished}

        stats: {level: typical, interval: 1 h}

        egress:
          - {type: Console}

        run: {until: 8 h}
        ```

=== "Builder"

    `@app.task(resource_id="place", service_time=0, keep=["place"], next="finish_part")` is the task `put_down`. The other two are as in [Take Two at Once, or Hand One On](#take-two-at-once-or-hand-one-on).

=== "Low-level"

    Request the place while the part still holds the mill, and release the mill when the place is granted. Release the place when the finisher is granted.

How much room is enough? A part comes every 8 seconds, milling takes 6 and finishing 7, all with exponential times. In 8 hours with seed 42:

| Places | Parts finished | Mill in use or blocked | Wait for the mill |
|---|---|---|---|
| 1 | 3,315 | 99.6% | 1,119 s |
| 3 | 3,519 | 94.0% | 163 s |
| 10 | 3,557 | 80.3% | 35 s |

**Do urgent parts push others off the mill?** With `preempt: true`, an urgent part also takes the mill from a part that is finished and only waits for a place. That part does not come back to the mill, so it stands nowhere, and the room holds more than it should. Protect the finished part with an attribute:

- the arrivals give each part `attributes: {tier: 1, milled: 0}`, and an urgent one `tier: 0`;
- the task on the mill has `set: {milled: 1}`;
- the mill has `queue: {rank: attr.tier}` and `preempt: {when: "request.rank < holder.rank and holder.attr.milled == 0", victim: holder.rank}`.

**Does the mill break down?** With a [`breakdown`](../../how-to/modelling/breakdowns.md), a failure also takes the mill from the part that waits for a place, and after the repair the mill starts the next part. The blocked part then stands nowhere, as above. With `work: finish` in the breakdown the part keeps the mill, but so does a part that is still being milled: it is finished before the repair starts.

The mill counts as in use while it is blocked. The task `put_down` measures the blocking alone: its mean wait is how long a part stands on the mill for nothing. For a wait of each class, such as urgent and normal parts, give each class a task of its own.

---

## Example: Hand Off to a Resource

A picker carries each order to the bench, which takes 1 second, and holds it there until the bench is free. Packing takes 4 seconds:

![The order holds the picker for 1 s of walking and while it waits for the bench; when it reaches the bench it releases the picker, then holds the bench for 4 s of packing](../../assets/diagrams/picker-handoff.png)

Save a file from the end of this section and run it: `desflow run multi_resource_handoffs.yaml`, `python multi_resource_handoffs.py` or `python multi_resource_handoffs_low_level.py`. Each runs 30 simulated seconds at once and prints the same events.

An order comes about once a second, but the bench needs 4 seconds for each. So the bench is the [bottleneck](../../learn/concepts/queueing-basics.md#flow-balance-and-the-bottleneck), and you can see the queue for the picker grow, although the picker is not the problem.

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/yaml/multi_resource_handoffs.yaml"
        # A handoff: a picker carries each order to the packing bench
        # and stays with it until the bench is free.
        # Run it with: desflow run multi_resource_handoffs.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        resources:
          picker: {current_cap: 1, max_cap: 1}
          bench: {current_cap: 1, max_cap: 1}

        services:
          # The picker takes 1 s to carry an order to the bench, and packing takes 4 s
          walking: {dist: constant, value: 1 s}
          packing: {dist: constant, value: 4 s}

        arrivals:
          orders: {dist: exponential, rate: 1.0, spawn: pick}

        tasks:
          # The picker carries the order to the bench and stays with it until it is on the
          # bench: keep hands the picker to the next task instead of releasing it
          pick:
            service: walking
            resource: picker
            keep: [picker]
            payload: {event_type: order_picked}
            next: pack
          # pack gives the picker back as soon as it publishes started
          pack:
            service: packing
            resource: bench
            payload: {event_type: order_packed}

        run: {until: 30 s}
        ```

    === "Builder"

        ```python title="docs/snippets/guides/multi_resource_handoffs.py"
        import logging

        from desflow import ConsoleEgress, SimulationContext

        logging.basicConfig(level=logging.INFO)

        app = (
            SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            .add_resource("picker", current_cap=1, max_cap=1)
            .add_resource("bench", current_cap=1, max_cap=1)
            # The picker takes 1 s to carry an order to the bench, and packing takes 4 s
            .add_service("walking", dist="constant", value=1.0)
            .add_service("packing", dist="constant", value=4.0)
            .add_arrival("orders", dist="exponential", rate=1.0)
            .add_egress(ConsoleEgress())
        )


        # The picker carries the order to the bench and stays with it until it is on the
        # bench: keep hands the picker to the next task instead of releasing it
        @app.task(service_id="walking", resource_id="picker", keep=["picker"], next="pack")
        def pick(task_id: int):
            return {"event_type": "order_picked"}


        # pack gives the picker back as soon as it publishes started
        @app.task(service_id="packing", resource_id="bench")
        def pack(task_id: int):
            return {"event_type": "order_packed"}


        @app.arrival_loop("orders")
        def arrival_loop(context: SimulationContext):
            while True:
                order = yield context.wait_for_arrival("orders")
                context.spawn(pick(context.next_instance("pick"), entity=order))


        if __name__ == "__main__":
            app.run(until=30.0)
        ```

    === "Low-level"

        ```python title="docs/snippets/guides/multi_resource_handoffs_low_level.py"
        """A handoff between two resources, low-level API.

        The low-level version of multi_resource_handoffs.py: pick requests the picker and
        passes the granted request to pack, which releases it once the order is on the bench.
        python multi_resource_handoffs_low_level.py runs 30 simulated seconds at once.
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

        logging.basicConfig(level=logging.INFO)

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=1.0)},
            service={
                # The picker takes 1 s to carry an order to the bench, and packing takes 4 s
                "walking": DistributionConfig(dist="constant", value=1.0),
                "packing": DistributionConfig(dist="constant", value=4.0),
            },
            resources={
                "picker": CapacityConfig(current_cap=1, max_cap=1),
                "bench": CapacityConfig(current_cap=1, max_cap=1),
            },
        )


        def pick(env, shop, key):
            """Carries the order to the bench, and hands the picker to pack."""
            task_id, path_id = next(shop["ids"]["pick"]), "Shop.service.walking"
            env.publish_event(
                key,
                {
                    "path_id": path_id,
                    "sim_id": "Shop",
                    "service": "walking",
                    "status": "queued",
                },
                "pick",
                task_id,
            )
            picker = shop["picker"].request()
            yield picker
            env.publish_event(
                key,
                {
                    "path_id": path_id,
                    "sim_id": "Shop",
                    "service": "walking",
                    "status": "started",
                },
                "pick",
                task_id,
            )
            yield env.timeout(shop["sampler"].sample(env.registry.get_config(path_id)))
            env.publish_event(key, {"event_type": "order_picked"}, "pick", task_id)
            yield from pack(env, shop, key, picker)  # the order still holds the picker


        def pack(env, shop, key, picker):
            """Waits for the bench while holding the picker, then gives the picker back."""
            task_id, path_id = next(shop["ids"]["pack"]), "Shop.service.packing"
            env.publish_event(
                key,
                {
                    "path_id": path_id,
                    "sim_id": "Shop",
                    "service": "packing",
                    "status": "queued",
                },
                "pack",
                task_id,
            )
            with shop["bench"].request() as bench:
                yield bench
                env.publish_event(
                    key,
                    {
                        "path_id": path_id,
                        "sim_id": "Shop",
                        "service": "packing",
                        "status": "started",
                    },
                    "pack",
                    task_id,
                )
                shop["picker"].release(picker)  # the order is on the bench
                yield env.timeout(shop["sampler"].sample(env.registry.get_config(path_id)))
                env.publish_event(key, {"event_type": "order_packed"}, "pack", task_id)


        def orders(env, shop):
            """Starts pick for every order, keyed orders-1, orders-2 and so on."""
            gap = env.registry.get_config("Shop.arrival.orders")
            for number in itertools.count(1):
                yield env.timeout(shop["sampler"].sample(gap))
                env.process(pick(env, shop, f"orders-{number}"))


        def run(until=30.0, factor=0, egress=None):
            env = DynamicRealtimeEnvironment(factor=factor)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress(egress or [ConsoleEgress()])
            shop = {
                "picker": DynamicResource(env, "Shop", "picker"),
                "bench": DynamicResource(env, "Shop", "bench"),
                "sampler": Sampler(seed=42),
                "ids": {"pick": itertools.count(), "pack": itertools.count()},
            }
            env.process(orders(env, shop))
            try:
                env.run(until=until)
            finally:
                env.teardown()


        if __name__ == "__main__":
            run()
        ```

---

## Example: Competing Resources

Orders keep the picker until they are on the bench, and gifts hold the picker and the bench together. It needs no other service and ends after 120 seconds of simulation.

=== "YAML"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get competing-resources --api yaml
        cd competing-resources/yaml

        # 3. Run it
        desflow run competing_resources.yaml
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get competing-resources --api yaml
        cd competing-resources/yaml

        # 3. Run it
        desflow run competing_resources.yaml
        ```

    The whole file is [`examples/yaml/competing_resources.yaml`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/yaml/competing_resources.yaml).

=== "Builder"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get competing-resources --api builder
        cd competing-resources/builder

        # 3. Run it
        uv run --no-project --with desflow competing_resources_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get competing-resources --api builder
        cd competing-resources/builder

        # 3. Run it
        python competing_resources_example.py
        ```

    The whole file is [`examples/builder/competing_resources_example.py`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/builder/competing_resources_example.py).

=== "Low-level"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get competing-resources --api low-level
        cd competing-resources/low-level

        # 3. Run it
        uv run --no-project --with desflow competing_resources_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get competing-resources --api low-level
        cd competing-resources/low-level

        # 3. Run it
        python competing_resources_example.py
        ```

    The whole file is [`examples/low-level/competing_resources_example.py`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/low-level/competing_resources_example.py).
