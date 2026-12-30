# Hold Several Resources

A task can hold several resources at once, such as a picker and a bench, and an entity can keep a resource from one task to the next.

---

## Request Several Resources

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

**An order holds the first while it waits for the second.** The picker is held and does no work until a bench is free, which costs capacity. [Competing Resources](../../learn/shop-logic/competing-resources.md) measures how much.

If the order gives up or its flow ends, everything it took in this way is given back. `patience` covers the wait for both.

---

## Hold a Unit Between Steps

Sometimes an order keeps something for longer than one step, such as a picker who stays with it until it is packed. `seize` takes it, and `release` gives it back, some tasks later:

=== "YAML"

    ```yaml title="docs/snippets/full/several-resources/seize_release.yaml:seize"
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

    ```python title="docs/snippets/full/several-resources/seize_release.py:seize"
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

    ```python title="docs/snippets/full/several-resources/seize_release_low_level.py:seize"
    rush_requests = []

    def order(env, key, rush):
        held = picker.request()  # asks for the picker, and keeps it across both steps
        if rush:
            rush_requests.append(held)
        yield held
        yield env.timeout(2)
        env.publish_event(key, {"event_type": "order_picked"})
        with bench.request() as request:
            yield request
            yield env.timeout(3)
        env.publish_event(key, {"event_type": "order_packed"})
        picker.release(held)  # gives the picker back when the packing ends

    def clear(env, key):
        # Frees the picker from every rush order that still holds it
        for held in list(picker.users):
            if held in rush_requests:
                picker.release(held)
        env.publish_event(key, {"event_type": "picker_cleared"})
        yield env.timeout(0)
    ```

**Do not forget the `release`.** A unit taken with `seize` stays held, even after the order has left the model.

**`release` acts at the end of its task**, after the service. To give the picker back as soon as packing starts, let `pick` pass it on with `keep`, as [above](#request-several-resources).

**Urgent work can still take a held unit.** With `preempt: true` on the resource, a more urgent order takes the unit from an order that only holds it between two steps. Give the holder the more urgent `priority` if that must not happen.

`seize` can have a `priority`, a `preempt` and a `patience` of its own. `release` can also free the units that other orders hold, as `clear` does above, or one request that you gave a [name](../waiting-and-signals/advanced-waiting.md#name-an-event-and-cancel-it).

---

## Avoid Deadlock

Task one takes the picker and then the bench. Task two takes the bench and then the picker. When each holds its first and waits for its second, neither can go on. This is a **deadlock**, and both tasks wait for ever.

Take shared resources in the same order in every task, and it cannot happen. desflow writes a warning with the names of both tasks when it sees two orders. `seize`, `keep` and the `request` of a wait count too.

---

## Blocking and Finite Buffers

One machine seals parcels, and a second one labels them. The belt between the two has room for three parcels. When it is full, the sealed parcel stays in the sealer, and **the sealer has to stop**. This is called blocking.

The room is a resource, `place`, with one unit for each parcel that fits. The parcel keeps the sealer until it has a place, and keeps the place until the labeller takes it:

=== "YAML"

    ```yaml title="docs/snippets/full/several-resources/finite_buffer.yaml:buffer" hl_lines="3 10 15-17"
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

=== "Builder"

    ```python title="docs/snippets/full/several-resources/finite_buffer.py:buffer"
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
        return NO_RECORD


    # Gives the place back when the labeller takes the parcel
    @app.task(service_id="labelling", resource_id="labeller")
    def label_parcel(task_id):
        return {"event_type": "labelled"}
    ```

=== "Low-level"

    ```python title="docs/snippets/full/several-resources/finite_buffer_low_level.py:buffer"
    def parcel(env, key):
        sealing = sealer.request()
        yield sealing
        yield work(env, "sealing")
        env.publish_event(key, {"event_type": "sealed"})
        # The parcel stays in the sealer until a place on the belt is free
        waiting = place.request()
        yield waiting
        sealer.release(sealing)
        with labeller.request() as labelling:
            yield labelling
            place.release(waiting)  # the labeller has taken the parcel
            yield work(env, "labelling")
        env.publish_event(key, {"event_type": "labelled"})
    ```

The number of places sets how often the sealer is blocked. A parcel comes every 8 seconds, sealing takes 6 and labelling 7, all with exponential times. In 8 hours with seed 42:

| Places | Parcels labelled | Sealer in use or blocked | Wait for the sealer |
|---|---|---|---|
| 1 | 3,304 | 99.9% | 1,341 s |
| 3 | 3,558 | 95.0% | 177 s |
| 10 | 3,558 | 79.9% | 31 s |

??? note "With preemption or breakdowns"

    **With preemption:** with `preempt: true`, an urgent parcel also takes the sealer from one that is sealed and only waits for a place. That parcel does not come back to the sealer, so it stands nowhere, and the belt holds more than it should. Protect the sealed parcel with an attribute:

    - the arrivals give each parcel `attributes: {tier: 1, sealed: 0}`, and an urgent one `tier: 0`;
    - the task `seal_parcel` has `set: {sealed: 1}`;
    - the sealer has `queue: {rank: attr.tier}` and `preempt: {when: "request.rank < holder.rank and holder.attr.sealed == 0", victim: holder.rank}`.

    **With breakdowns:** with a [`breakdown`](model-breakdowns.md), a failure also takes the sealer from the parcel that waits for a place, and after the repair the sealer starts the next one. The blocked parcel then stands nowhere, as above. With `work: finish` in the breakdown the parcel keeps the sealer, but so does a parcel that is still being sealed: it is finished before the repair starts.

The sealer counts as in use while it is blocked. The task `move_to_belt` measures the blocking alone: its mean wait is how long a parcel stands in the sealer for nothing. For a wait of each class, such as urgent and normal parcels, give each class a task of its own.

---

## Example: Hand Off to a Resource

A picker carries each order to the bench, which takes 1 second, and holds it there until the bench is free. Packing takes 4 seconds:

![The order holds the picker for 1 s of walking and while it waits for the bench; when it reaches the bench it releases the picker, then holds the bench for 4 s of packing](../../assets/diagrams/picker-handoff.png)

Save a file from [Full Files](#full-files) and run it: `desflow run multi_resource_handoffs.yaml`, `python multi_resource_handoffs.py` or `python multi_resource_handoffs_low_level.py`. Each runs 30 simulated seconds at once and prints the same events.

An order comes about once a second, but the bench needs 4 seconds for each. So the bench is the [bottleneck](../../learn/concepts/queueing-basics.md#flow-balance-and-the-bottleneck), and you can see the queue for the picker grow, although the picker is not the problem.

---

## Example: Pickers and Benches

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

    The whole file is in [Full Files](#full-files).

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

    The whole file is in [Full Files](#full-files).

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

    The whole file is in [Full Files](#full-files).

---

## Full Files

??? example "Hold a Unit Between Steps"

    === "YAML"

        ```yaml title="docs/snippets/full/several-resources/seize_release.yaml"
        # Hold a unit between steps: a task takes the picker with seize, and the next task gives
        # it back with release. A supervisor frees the picker from the rush orders that hold it.
        # Run it with: desflow run seize_release.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        resources:
          picker: {current_cap: 1, max_cap: 1, queue: priority}
          bench: {current_cap: 1, max_cap: 1}

        services:
          picking: {dist: constant, value: 2 s}
          packing: {dist: constant, value: 3 s}

        arrivals:
          orders:
            dist: constant
            value: 4 s
            spawn: pick
            attributes:
              rush: {gen: boolean, p: 0.3}
          # A supervisor who walks by every 15 s
          supervisor: {dist: constant, value: 15 s, spawn: clear}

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

        run: {until: 40 s}
        ```

    === "Builder"

        ```python title="docs/snippets/full/several-resources/seize_release.py"
        """Hold a unit between steps: a task takes the picker with seize, and the next task gives
        it back with release. A supervisor frees the picker from the rush orders that hold it.

        Run it with: python seize_release.py
        """

        from desflow import ConsoleEgress, Release, Request, SimulationContext
        from desflow.values import generator

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_resource("picker", current_cap=1, max_cap=1, queue="priority")
        app.add_resource("bench", current_cap=1, max_cap=1)
        app.add_service("picking", dist="constant", value=2)
        app.add_service("packing", dist="constant", value=3)
        app.add_arrival(
            "orders",
            dist="constant",
            value=4,
            spawn="pick",
            attributes={"rush": generator({"gen": "boolean", "p": 0.3})},
        )
        # A supervisor who walks by every 15 s
        app.add_arrival("supervisor", dist="constant", value=15, spawn="clear")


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


        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="40 s")
        ```

    === "Low-level"

        ```python title="docs/snippets/full/several-resources/seize_release_low_level.py"
        """Hold a unit between steps: an order asks for the picker, and gives it back when it is
        packed. A supervisor frees the picker from the rush orders that hold it.

        Run it with: python seize_release_low_level.py
        """

        import itertools

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DynamicResource,
            SimParameter,
            SimulationContext,
        )

        ONE = CapacityConfig(current_cap=1, max_cap=1)
        PARAMS = SimParameter(sim_id="Shop", resources={"picker": ONE, "bench": ONE})


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            picker = DynamicResource(env, "Shop", "picker")
            bench = DynamicResource(env, "Shop", "bench")

            rush_requests = []

            def order(env, key, rush):
                held = picker.request()  # asks for the picker, and keeps it across both steps
                if rush:
                    rush_requests.append(held)
                yield held
                yield env.timeout(2)
                env.publish_event(key, {"event_type": "order_picked"})
                with bench.request() as request:
                    yield request
                    yield env.timeout(3)
                env.publish_event(key, {"event_type": "order_packed"})
                picker.release(held)  # gives the picker back when the packing ends

            def clear(env, key):
                # Frees the picker from every rush order that still holds it
                for held in list(picker.users):
                    if held in rush_requests:
                        picker.release(held)
                env.publish_event(key, {"event_type": "picker_cleared"})
                yield env.timeout(0)


            def orders(env):
                # The random stream that the YAML and the Builder file draw from
                stream = sampler.generator("arrivals.orders.attributes.rush")
                for number in itertools.count(1):
                    yield env.timeout(4)
                    env.process(order(env, f"orders-{number}", rush=stream.random() < 0.3))

            def supervisor(env):
                """Walks by every 15 s."""
                for number in itertools.count(1):
                    yield env.timeout(15)
                    env.process(clear(env, f"supervisor-{number}"))

            return [env.process(orders(env)), env.process(supervisor(env))]


        # The desflow commands read this context
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="40 s")
        ```

??? example "Blocking and Finite Buffers"

    === "YAML"

        ```yaml title="docs/snippets/full/several-resources/finite_buffer.yaml"
        # Little room between two machines: a machine that seals parcels, a belt with room for
        # three, and a machine that labels them. A parcel stays in the sealer until there is
        # room on the belt.
        # Run it with: desflow run finite_buffer.yaml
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

        ```python title="docs/snippets/full/several-resources/finite_buffer.py"
        """Little room between two machines: a machine that seals parcels, a belt with room for
        three, and a machine that labels them. A parcel stays in the sealer until there is room on
        the belt.

        Run it with: python finite_buffer.py
        """

        from desflow import NO_RECORD, ConsoleEgress, SimulationContext

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_service("sealing", dist="exponential", mean=6)
        app.add_service("labelling", dist="exponential", mean=7)
        app.add_arrival("parcels", dist="exponential", mean=8, spawn="seal_parcel")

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
            return NO_RECORD


        # Gives the place back when the labeller takes the parcel
        @app.task(service_id="labelling", resource_id="labeller")
        def label_parcel(task_id):
            return {"event_type": "labelled"}


        app.with_stats("typical", interval="1 h")


        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="8 h")
        ```

    === "Low-level"

        ```python title="docs/snippets/full/several-resources/finite_buffer_low_level.py"
        """Little room between two machines: a machine that seals parcels, a belt with room for
        three, and a machine that labels them. A parcel stays in the sealer until there is room on
        the belt.

        Run it with: python finite_buffer_low_level.py
        """

        import itertools

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicResource,
            SimParameter,
            SimulationContext,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            # Means of 8, 6 and 7 seconds
            arrival={"parcels": DistributionConfig(dist="exponential", mean=8)},
            service={
                "sealing": DistributionConfig(dist="exponential", mean=6),
                "labelling": DistributionConfig(dist="exponential", mean=7),
            },
            resources={
                "sealer": CapacityConfig(current_cap=1, max_cap=1),
                "place": CapacityConfig(current_cap=3, max_cap=10),  # the room on the belt
                "labeller": CapacityConfig(current_cap=1, max_cap=1),
            },
        )


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            sealer = DynamicResource(env, "Shop", "sealer")
            place = DynamicResource(env, "Shop", "place")
            labeller = DynamicResource(env, "Shop", "labeller")

            def work(env, service):
                """The time of one parcel at a machine."""
                time = env.registry.get_config(f"Shop.service.{service}")
                return env.timeout(sampler.sample(time))

            def parcel(env, key):
                sealing = sealer.request()
                yield sealing
                yield work(env, "sealing")
                env.publish_event(key, {"event_type": "sealed"})
                # The parcel stays in the sealer until a place on the belt is free
                waiting = place.request()
                yield waiting
                sealer.release(sealing)
                with labeller.request() as labelling:
                    yield labelling
                    place.release(waiting)  # the labeller has taken the parcel
                    yield work(env, "labelling")
                env.publish_event(key, {"event_type": "labelled"})


            def parcels(env):
                gap = env.registry.get_config("Shop.arrival.parcels")
                for number in itertools.count(1):
                    yield env.timeout(sampler.sample(gap))
                    env.process(parcel(env, f"parcels-{number}"))

            return [env.process(parcels(env))]


        # The desflow commands read this context
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model).with_stats("typical", interval="1 h")

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="8 h")
        ```

??? example "Example: Hand Off to a Resource"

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

??? example "Example: Pickers and Benches"

    === "YAML"

        ```yaml title="examples/yaml/competing_resources.yaml"
        # Competing resources: tasks that hold several resources, and a handoff, in YAML.
        #
        # The YAML version of competing_resources_example.py, which --api builder downloads. A
        # picker collects an order and carries it to a packing bench; the order keeps the picker
        # until it is on the bench, then the picker is free for the next order. A gift needs the
        # picker and the bench together for its wrapping, acquired in that order, the same order
        # every task uses, so no two orders can wait for each other.
        #
        # Needs no containers. Runs unpaced and ends after 120 simulation seconds.
        # Run it from its folder with: desflow run competing_resources.yaml

        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        resources:
          picker: {current_cap: 1, max_cap: 2}
          bench: {current_cap: 1, max_cap: 2}

        services:
          picking: {dist: uniform, low: 1 s, high: 2 s}
          packing: {dist: triangular, low: 1 s, mode: 2 s, high: 4 s}
          wrapping: {dist: constant, value: 3 s}

        arrivals:
          orders: {dist: exponential, rate: 0.25, spawn: pick}
          gifts: {dist: exponential, rate: 0.05, spawn: wrap}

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

        # Every 30 seconds, each resource's readings and the tasks finished so far.
        stats: {level: basic, interval: 30}

        run: {until: 120}
        ```

    === "Builder"

        ```python title="examples/builder/competing_resources_example.py"
        """Competing resources: tasks that hold several resources, and a handoff, builder API.

        A picker collects an order and carries it to a packing bench; the order keeps the
        picker until it is on the bench, then the picker is free for the next order. A gift
        needs the picker and the bench together for its wrapping, acquired in that order,
        the same order every task uses, so no two orders can wait for each other.

        Needs no containers. Runs unpaced and ends after 120 simulation seconds.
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
            .add_resource("picker", current_cap=1, max_cap=2)
            .add_resource("bench", current_cap=1, max_cap=2)
            .add_service("picking", dist="uniform", low=1, high=2)
            .add_service("packing", dist="triangular", low=1, mode=2, high=4)
            .add_service("wrapping", dist="constant", value=3)
            .add_arrival("orders", dist="exponential", rate=0.25)
            .add_arrival("gifts", dist="exponential", rate=0.05)
            # Every 30 seconds, each resource's readings and the tasks finished so far
            .with_stats("basic", interval=30.0)
        )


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


        def spawn_loop(arrival, task, name):
            """Spawns `task` for every arrival of `arrival`."""

            def loop(context):
                while True:
                    entity = yield context.wait_for_arrival(arrival)
                    context.spawn(task(context.next_instance(name), context, entity=entity))

            return loop


        app.arrival_loop("orders")(spawn_loop("orders", pick, "pick"))
        app.arrival_loop("gifts")(spawn_loop("gifts", wrap, "wrap"))


        def run():
            """Runs 120 simulation seconds."""
            app.run(until=120)


        if __name__ == "__main__":
            run()
        ```

    === "Low-level"

        ```python title="examples/low-level/competing_resources_example.py"
        """Competing resources: tasks that hold several resources, and a handoff, low-level API.

        The low-level version of `builder/competing_resources_example.py`. A picker collects an
        order and carries it to a packing bench; the order keeps the picker until it is on
        the bench, then gives it back. A gift needs the picker and the bench together for
        its wrapping: nested requests, the picker first, the same order every process uses,
        so no two orders can wait for each other.

        Needs no containers. Runs unpaced and ends after 120 simulation seconds.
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
            arrival={
                "orders": DistributionConfig(dist="exponential", rate=0.25),
                "gifts": DistributionConfig(dist="exponential", rate=0.05),
            },
            service={
                "picking": DistributionConfig(dist="uniform", low=1, high=2),
                "packing": DistributionConfig(dist="triangular", low=1, mode=2, high=4),
                "wrapping": DistributionConfig(dist="constant", value=3),
            },
            resources={
                "picker": CapacityConfig(current_cap=1, max_cap=2),
                "bench": CapacityConfig(current_cap=1, max_cap=2),
            },
        )


        class Shop:
            """The picker, the bench and the counters the processes share."""

            def __init__(self, env, sampler):
                self.env, self.sampler = env, sampler
                self.picker = DynamicResource(env, "Shop", "picker")
                self.bench = DynamicResource(env, "Shop", "bench")
                self.ids = {}

            def next_id(self, task):
                return next(self.ids.setdefault(task, itertools.count()))

            def step(self, key, task, service):
                """The publish and service-time helpers of one task instance."""
                task_id, path_id = self.next_id(task), f"Shop.service.{service}"

                def publish(value):
                    self.env.publish_event(key, value, task=task, instance=task_id)

                def status(state):
                    publish(
                        {
                            "path_id": path_id,
                            "sim_id": "Shop",
                            "service": service,
                            "status": state,
                        }
                    )

                def duration():
                    return self.sampler.sample(self.env.registry.get_config(path_id))

                return task_id, publish, status, duration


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


        def generator(shop, arrival, task):
            """Starts `task` for every arrival, keyed orders-1, gifts-1 and so on."""
            env = shop.env
            gap = env.registry.get_config(f"Shop.arrival.{arrival}")
            for number in itertools.count(1):
                yield env.timeout(shop.sampler.sample(gap))
                env.process(task(shop, f"{arrival}-{number}"))


        def build(env, sampler):
            return Shop(env, sampler)


        def processes(env, sampler, shop):
            """The two arrivals, in the builder's order."""
            return [generator(shop, "orders", pick), generator(shop, "gifts", wrap)]


        def run():
            env = DynamicRealtimeEnvironment(factor=0)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress([ConsoleEgress()])
            # Every 30 seconds, each resource's readings and the tasks finished so far
            env.setup_stats("Shop", "basic", interval=30.0)
            sampler = Sampler(seed=42)
            shop = build(env, sampler)
            for process in processes(env, sampler, shop):
                env.process(process)
            try:
                env.run(until=120)
            finally:
                env.teardown()


        if __name__ == "__main__":
            run()
        ```
