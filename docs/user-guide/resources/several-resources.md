# Hold Several Resources

Wrapping a gift needs a picker **and** a bench. This page shows how one task takes several resources, and how an order keeps one from step to step.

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

If the order gives up or its flow ends, everything it took in this way is given back. `patience` covers the wait for both.

---

## Hold a Unit Between Steps

Sometimes an order keeps something for longer than one step, such as a picker who stays with it until it is packed. `seize` takes it, and `release` gives it back, some tasks later:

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

    ```python title="docs/snippets/pages/shop_forms.py:seize"
    @app.task(
        service_id="picking",
        # Asks for the picker now, with priority 1 and without taking the unit from
        # another order, and keeps it across the next task
        seize=Request(resource="picker", priority=1, preempt=False),
        next="pack",
    )
    def pick(task_id):
        return {"event_type": "order_picked"}

    # Gives the picker back when the packing ends
    @app.task(service_id="packing", resource_id="bench", release="picker")
    def pack(task_id):
        return {"event_type": "order_packed"}

    # Frees the picker from every rush order that still holds it
    @app.task(release=Release(resource="picker", task="pick", where="attr.rush"))
    def clear(task_id):
        return {"event_type": "picker_cleared"}
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/shop_parts_low_level.py:seize"
    def order(env, key):
        held = picker.request()  # asks for the picker, and keeps it across both steps
        yield held
        yield env.timeout(2)
        env.publish_event(key, {"event_type": "order_picked"})
        with bench.request() as request:
            yield request
            yield env.timeout(3)
        env.publish_event(key, {"event_type": "order_packed"})
        picker.release(held)  # gives the picker back when the packing ends
    ```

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

One machine seals parcels, and a second one labels them. The belt between the two has room for three parcels. When it is full, the sealed parcel stays in the sealer, and **the sealer has to stop**. This is called blocking.

The room is a resource, `place`, with one unit for each parcel that fits. The parcel keeps the sealer until it has a place, and keeps the place until the labeller takes it:

=== "YAML"

    ```yaml title="docs/snippets/yaml/finite_buffer.yaml:buffer" hl_lines="3 10 15-17"
    resources:
      sealer: {current_cap: 1}
      place: {current_cap: 3, max_cap: 10}  # the room on the belt between the machines
      labeller: {current_cap: 1}

    tasks:
      seal_parcel:
        service: sealing
        resource: sealer
        keep: [sealer]  # the parcel stays in the sealer
        payload: {event_type: sealed}
        next: move_to_belt
      # Starts as soon as a place is free, and gives the sealer back then
      move_to_belt:
        resource: place
        service_time: 0
        keep: [place]
        payload: null
        next: label_parcel
      # Gives the place back when the labeller takes the parcel
      label_parcel:
        service: labelling
        resource: labeller
        payload: {event_type: labelled}
    ```

    ??? example "Full file"

        ```yaml title="docs/snippets/yaml/finite_buffer.yaml"
        # The Hold Several Resources page: a machine that seals parcels, a belt with room for
        # three, and a machine that labels them. A parcel stays in the sealer until there is
        # room on the belt. Run it with: desflow run finite_buffer.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        services:
          sealing: {dist: exponential, mean: 6 s}
          labelling: {dist: exponential, mean: 7 s}

        arrivals:
          parcels: {dist: exponential, mean: 8 s, spawn: seal_parcel}

        resources:
          sealer: {current_cap: 1}
          place: {current_cap: 3, max_cap: 10}  # the room on the belt between the machines
          labeller: {current_cap: 1}

        tasks:
          seal_parcel:
            service: sealing
            resource: sealer
            keep: [sealer]  # the parcel stays in the sealer
            payload: {event_type: sealed}
            next: move_to_belt
          # Starts as soon as a place is free, and gives the sealer back then
          move_to_belt:
            resource: place
            service_time: 0
            keep: [place]
            payload: null
            next: label_parcel
          # Gives the place back when the labeller takes the parcel
          label_parcel:
            service: labelling
            resource: labeller
            payload: {event_type: labelled}

        stats: {level: typical, interval: 1 h}

        egress:
          - {type: Console}

        run: {until: 8 h}
        ```

=== "Builder"

    ```python title="docs/snippets/pages/shop_forms.py:belt"
    app.add_resource("sealer", current_cap=1)
    app.add_resource("place", current_cap=3, max_cap=10)  # the room on the belt
    app.add_resource("labeller", current_cap=1)

    # The parcel stays in the sealer
    @app.task(
        service_id="sealing", resource_id="sealer", keep=["sealer"], next="move_to_belt"
    )
    def seal_parcel(task_id):
        return {"event_type": "sealed"}

    # Starts as soon as a place is free, and gives the sealer back then
    @app.task(resource_id="place", service_time=0, keep=["place"], next="label_parcel")
    def move_to_belt(task_id):
        return None

    # Gives the place back when the labeller takes the parcel
    @app.task(service_id="labelling", resource_id="labeller")
    def label_parcel(task_id):
        return {"event_type": "labelled"}
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/shop_parts_low_level.py:belt"
    def parcel(env, key):
        sealing = sealer.request()
        yield sealing
        yield env.timeout(2)
        env.publish_event(key, {"event_type": "sealed"})
        # The parcel stays in the sealer until a place on the belt is free
        waiting = place.request()
        yield waiting
        sealer.release(sealing)
        with labeller.request() as labelling:
            yield labelling
            place.release(waiting)  # the labeller has taken the parcel
            yield env.timeout(3)
        env.publish_event(key, {"event_type": "labelled"})
    ```

How much room is enough? A parcel comes every 8 seconds, sealing takes 6 and labelling 7, all with exponential times. In 8 hours with seed 42:

| Places | Parcels labelled | Sealer in use or blocked | Wait for the sealer |
|---|---|---|---|
| 1 | 3,304 | 99.9% | 1,341 s |
| 3 | 3,558 | 95.0% | 177 s |
| 10 | 3,558 | 79.9% | 31 s |

**Do urgent parcels push others out of the sealer?** With `preempt: true`, an urgent parcel also takes the sealer from one that is sealed and only waits for a place. That parcel does not come back to the sealer, so it stands nowhere, and the belt holds more than it should. Protect the sealed parcel with an attribute:

- the arrivals give each parcel `attributes: {tier: 1, sealed: 0}`, and an urgent one `tier: 0`;
- the task `seal_parcel` has `set: {sealed: 1}`;
- the sealer has `queue: {rank: attr.tier}` and `preempt: {when: "request.rank < holder.rank and holder.attr.sealed == 0", victim: holder.rank}`.

**Does the sealer break down?** With a [`breakdown`](../../how-to/modelling/breakdowns.md), a failure also takes the sealer from the parcel that waits for a place, and after the repair the sealer starts the next one. The blocked parcel then stands nowhere, as above. With `work: finish` in the breakdown the parcel keeps the sealer, but so does a parcel that is still being sealed: it is finished before the repair starts.

The sealer counts as in use while it is blocked. The task `move_to_belt` measures the blocking alone: its mean wait is how long a parcel stands in the sealer for nothing. For a wait of each class, such as urgent and normal parcels, give each class a task of its own.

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
