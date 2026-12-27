# Priority and Urgent Orders

With **priority**, an urgent entity goes to the front of the queue. With **preemption**, it also takes the unit from an entity that is being served. For a machine that breaks, see [Model Breakdowns](../../how-to/modelling/breakdowns.md).

---

## Task Priority

Give the resource `queue: priority`, and the task a `priority`. **The lowest number is served first.**

=== "YAML"

    ```yaml title="docs/snippets/full/priority-and-preemption/task_priority.yaml:priority"
    tasks:
      pack_order:
        service: packing
        resource: packers
        # A number, or an expression read when the order joins the queue
        priority: attr.tier
        payload: {event_type: order_packed}
    ```

=== "Builder"

    ```python title="docs/snippets/full/priority-and-preemption/task_priority.py:priority" hl_lines="28"
    app = (
        SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        .add_resource("packers", current_cap=1, max_cap=4, queue="priority")
        .add_service("packing", dist="constant", value=1.5)
        # An order every 2 s on average (rate 0.5), and an express order every 10 s
        .add_arrival(
            "orders",
            dist="exponential",
            rate=0.5,
            spawn="pack_order",
            attributes={"tier": 2},
        )
        .add_arrival(
            "express",
            dist="exponential",
            rate=0.1,
            spawn="pack_order",
            attributes={"tier": 1},
        )
    )


    # Each order's own priority, from its attributes, when it joins the queue;
    # a number or an expression such as "attr.tier" works too
    @app.task(
        service_id="packing",
        resource_id="packers",
        priority=lambda task_id, attributes: attributes["tier"],
    )
    def pack_order(task_id):
        return {"event_type": "order_packed"}
    ```

=== "Low-level"

    ```python title="docs/snippets/full/priority-and-preemption/task_priority_low_level.py:priority"
    def pack_order(env, entity):
        # The order's own number when it joins the queue; without one it is 0
        with packers.request(priority=entity.attributes["tier"]) as request:
            yield request
            yield env.timeout(1.5)
        env.publish_event(entity.key, {"event_type": "order_packed"})
    ```

    A resource whose queue is `fifo` or `lifo` ignores the priority.

Orders with the same number are served in the order they came, and an order without one counts as 0. The priority is read when the order joins the queue. So it can use what is known then, such as `attr.tier`, but not the result of the task itself.

[Priorities](../../learn/shop-logic/priorities.md) in the tutorial shows the effect on the waiting times of both kinds of orders.

---

## Preemption

With `preempt: true` on the resource, an urgent order does not even wait for the packer to finish. It takes the packer from the order with the **highest** number, if that number is higher than its own. The order that lost its packer goes back to the queue, behind all others with its number. To keep its place in front of those that came later, rank the queue by the time of arrival too, as [Rank the Queue by an Expression](#rank-the-queue-by-an-expression) and [Model Breakdowns](../../how-to/modelling/breakdowns.md#choose-what-an-interrupted-order-does) show:

![express-1, priority 1, takes the unit of orders-2, the regular order of priority 2 that asked last; orders-1, which asked first, keeps its unit; orders-2 publishes preempted and follows its on_interrupt: resume, restart or abandon](../../assets/diagrams/preemption.png)

=== "YAML"

    ```yaml title="examples/yaml/interruptions.yaml:packers"
    # A lower priority value takes the packer from a higher one.
    packers: {current_cap: 1, max_cap: 4, queue: priority, preempt: true}
    ```

    ```yaml title="examples/yaml/interruptions.yaml:pack"
    tasks:
      pack:
        service: packing
        resource: packers
        priority: attr.priority
        # A preempted order queues again and serves what it had left; an interrupted one
        # goes on with its packer.
        on_interrupt: resume
        payload: {event_type: order_packed}
        attributes: [priority]
    ```

=== "Builder"

    ```python title="examples/builder/interruptions_example.py:packers"
    # A lower priority value takes the packer from a higher one
    .add_resource("packers", current_cap=1, max_cap=4, queue="priority", preempt=True)
    ```

    ```python title="examples/builder/interruptions_example.py:pack"
    @app.task(
        service_id="packing",
        resource_id="packers",
        priority=lambda task_id, attributes: attributes["priority"],
        # A preempted order queues again and serves what it had left; an interrupted one
        # goes on with its packer
        on_interrupt="resume",
    )
    def pack(task_id, context, entity):
        return {"event_type": "order_packed", "priority": entity.attributes["priority"]}
    ```

=== "Low-level"

    ```python title="examples/low-level/interruptions_example.py:pack"
    def pack(env, sampler, shop, key, priority, task_id):
        """Packs one order; a preemption sends it back to the queue with the packing
        time it had left, and an interrupt keeps its packer, as `on_interrupt` does."""
        path_id = "Shop.service.packing"

        def publish(value):
            env.publish_event(key, value, task="pack", instance=task_id)

        env.stats.flow_started(key.rsplit("-", 1)[0])  # the order enters the shop
        publish(
            {"path_id": path_id, "sim_id": "Shop", "service": "packing", "status": "queued"}
        )
        env.stats.task_queued("pack", task_id)
        remaining, started = None, False
        shop["packing"].append(env.active_process)
        shop["keys"][env.active_process] = key
        request = None
        while True:
            if request is None:
                request = shop["packers"].request(priority=priority)
            since = None
            try:
                if not request.processed:
                    yield request
                if not started:
                    started = True
                    publish(
                        {
                            "path_id": path_id,
                            "sim_id": "Shop",
                            "service": "packing",
                            "status": "started",
                        }
                    )
                    env.stats.task_started("pack", task_id)
                else:
                    publish(
                        {
                            "path_id": path_id,
                            "sim_id": "Shop",
                            "service": "packing",
                            "status": "resumed",
                        }
                    )
                    env.stats.task_resumed("pack", task_id)
                if remaining is None:
                    remaining = sampler.sample(env.registry.get_config(path_id))
                since = env.now
                yield env.timeout(remaining)
                payload = {"event_type": "order_packed", "priority": priority}
                publish(payload)
                env.stats.task_finished("pack", task_id)
                shop["packers"].release(request)
                break
            except simpy.Interrupt as interrupt:
                if since is not None:
                    remaining -= env.now - since
                if request not in shop["packers"].users:
                    # Queued, or preempted: ask again. A unit still held is kept.
                    request.cancel()
                    request = None
                if isinstance(interrupt.cause, Preempted):
                    value = {
                        "path_id": path_id,
                        "sim_id": "Shop",
                        "service": "packing",
                        "status": "preempted",
                        "resource": "packers",
                        "preempted_by": shop["keys"].get(interrupt.cause.by),
                        "usage_since": interrupt.cause.usage_since,
                    }
                    publish(value)
                    env.stats.task_interrupted("pack", task_id, preempted=True)
                else:
                    value = {
                        "path_id": path_id,
                        "sim_id": "Shop",
                        "service": "packing",
                        "status": "interrupted",
                    }
                    publish({**value, "cause": interrupt.cause})
                    env.stats.task_interrupted("pack", task_id)
        shop["packing"].remove(env.active_process)
        del shop["keys"][env.active_process]
        env.stats.flow_finished(key.rsplit("-", 1)[0])
    ```

    `DynamicResource(env, "Shop", "packers", queue="priority", preempt=True)` builds the resource, and `request(priority, preempt=True)` asks for a unit. The process that loses its unit receives `simpy.Interrupt` with a SimPy `Preempted` cause, whose `resource`, `by` (the process that took the unit) and `usage_since` say what happened.

The `on_interrupt` of the task decides what happens to the order that lost its packer: it goes on later (`resume`), starts again (`restart`) or gives up (`abandon`). [Interrupts](../tasks-and-processes/tasks.md#interrupts) explains the three. It publishes a record `preempted`, which says who took the packer.

With a [`queue_limit`](units-and-queues.md#queue-limit), a full queue refuses the urgent order too, and the order that lost its packer.

Equal numbers never take from each other. If you want an order to go to the front of the queue but not to take a packer away, add `preempt: false` to its task:

=== "YAML"

    ```yaml title="docs/snippets/full/priority-and-preemption/polite_gift.yaml:no-preempt"
    pack_gift:
      service: packing
      resource: packers
      # Served before any regular order that waits, but waits for the packer to be free
      priority: 0
      preempt: false
      payload: {event_type: gift_packed}
    ```

=== "Builder"

    ```python title="docs/snippets/full/priority-and-preemption/polite_gift.py:no-preempt"
    # Served before any regular order that waits, but waits for the packer to be free
    @app.task(service_id="packing", resource_id="packers", priority=0, preempt=False)
    def pack_gift(task_id):
        return {"event_type": "gift_packed"}
    ```

=== "Low-level"

    ```python title="docs/snippets/full/priority-and-preemption/polite_gift_low_level.py:no-preempt"
    def pack_gift(env, key):
        # Served before any regular order that waits, but waits for the packer to be free
        with packers.request(priority=0, preempt=False) as request:
            yield request
            yield env.timeout(4)
        env.publish_event(key, {"event_type": "gift_packed"})
    ```

??? note "SimPy's exact rule"

    SimPy sorts the tasks holding a unit by `(priority, request time, may not preempt)`. The task that sorts last loses its unit, but only when it also sorts after the new request. A task with the same priority asked earlier than the new request, so it sorts before it and keeps its unit. The one exception is a task with the same priority that asked at the same moment, with `preempt: false`: it sorts after a request that may preempt, and loses its unit.

---

## Rank the Queue by an Expression

A rule can need more than one number, for example the largest customer first and, among equals, the newest order. `queue` can be an expression, and so can the rule for taking a packer away:

=== "YAML"

    ```yaml title="docs/snippets/full/priority-and-preemption/ranked_line.yaml:rank"
    resources:
      packers:
        current_cap: 1
        max_cap: 3
        # The line is ranked by an expression read as each request joins; the lowest rank
        # is served first, and equal ranks are served the latest first
        queue: {rank: attr.tier, ties: lifo}
        # A request takes a unit only from a holder whose rank is 2 or more above its own
        preempt: {when: "holder.rank - request.rank >= 2", victim: holder.rank}
    ```

=== "Builder"

    ```python title="docs/snippets/full/priority-and-preemption/ranked_line.py:rank"
    app.add_resource(
        "packers",
        current_cap=1,
        max_cap=3,
        # The line is ranked by an expression read as each request joins; the lowest
        # rank is served first, and equal ranks are served the latest first
        queue=QueueOrder(rank="attr.tier", ties="lifo"),
        # A request takes a unit only from a holder whose rank is 2 or more above its own
        preempt=PreemptRule(when="holder.rank - request.rank >= 2", victim="holder.rank"),
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/full/priority-and-preemption/ranked_line_low_level.py:rank"
    packers = DynamicResource(env, "Shop", "packers", queue="priority", preempt=True)

    def ask_for_packer(env, tier):
        # The lowest tier is served first, and equal tiers are served the latest first
        rank = (tier, -env.now)
        # Takes a unit only from a holder whose tier is 2 or more above its own
        urgent = any(holder.priority[0] - tier >= 2 for holder in packers.users)
        return packers.request(priority=rank, preempt=urgent)
    ```

    A request carries its rank as the priority, and says itself whether it may take a unit. For any other rule, write a subclass of `ResourceBase` ([Custom Resource Types](custom-resource-types.md)).

- `rank` is worked out when an order joins. The lowest goes first.
- `ties` says who is first among equals: `fifo` or `lifo`.
- `when` is true if the new order may take a packer.
- `victim` says from whom: the one with the highest value.

`when` and `victim` read `request.rank`, `.time`, `.preempt` and `.key` of the new order, and `holder.` with the same names, `holder.since` and `holder.attr.<name>` of the one being served. A task on such a resource has no `priority` of its own.

---

## Read the Users of a Resource

`held(packers)` lists the orders being served, and `waiting(packers)` those in the queue. Each entry has `entity`, `rank`, `time`, `preempt` and `key`. The ones being served also have `since`:

=== "YAML"

    ```yaml title="docs/snippets/full/priority-and-preemption/ranked_line.yaml:read"
    payload:
      event_type: packed
      # held(r) lists the units in use and waiting(r) the requests in line, each with
      # its entity, rank and time
      in_use: {gen: expr, expr: "len(held(packers))"}
      waiting: {gen: expr, expr: "len(waiting(packers))"}
    ```

=== "Builder"

    ```python title="docs/snippets/full/priority-and-preemption/ranked_line.py:read"
    # held(r) lists the units in use and waiting(r) the requests in line, each with its
    # entity, rank and time
    record = Template(
        {
            "event_type": "packed",
            "in_use": {"gen": "expr", "expr": "len(held(packers))"},
            "waiting": {"gen": "expr", "expr": "len(waiting(packers))"},
        },
        name="tasks.pack",
    )


    @app.task(
        service_id="packing",
        resource_id="packers",
        # An order that loses its packer goes to this task
        on_interrupt="abandon",
        on_interrupt_next="apologise",
    )
    def pack(task_id):
        return record
    ```

=== "Low-level"

    ```python title="docs/snippets/full/priority-and-preemption/ranked_line_low_level.py:read"
    # users lists the requests that hold a unit, and queue the ones that
    # wait, each with its priority, its process and its times
    value = {
        "event_type": "packed",
        "in_use": len(packers.users),
        "waiting": len(packers.queue),
    }
    ```

---

## Example: Interruptions

Express orders take the packer from normal ones, and a fire drill at 60 seconds stops the packing. Each order goes on later with the time it had left. It needs no other service and ends after 120 seconds of simulation. [Interruptions](../../learn/shop-logic/interruptions.md) in the tutorial explains it.

=== "YAML"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get interruptions --api yaml
        cd interruptions/yaml

        # 3. Run it
        desflow run interruptions.yaml
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get interruptions --api yaml
        cd interruptions/yaml

        # 3. Run it
        desflow run interruptions.yaml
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
        desflow examples get interruptions --api builder
        cd interruptions/builder

        # 3. Run it
        uv run --no-project --with desflow interruptions_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get interruptions --api builder
        cd interruptions/builder

        # 3. Run it
        python interruptions_example.py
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
        desflow examples get interruptions --api low-level
        cd interruptions/low-level

        # 3. Run it
        uv run --no-project --with desflow interruptions_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get interruptions --api low-level
        cd interruptions/low-level

        # 3. Run it
        python interruptions_example.py
        ```

    The whole file is in [Full Files](#full-files).

---

## Full Files

??? example "Task Priority"

    === "YAML"

        ```yaml title="docs/snippets/full/priority-and-preemption/task_priority.yaml"
        # Task priority: express orders are packed before the regular orders that wait.
        # Run it with: desflow run task_priority.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        resources:
          packers: {current_cap: 1, max_cap: 4, queue: priority}

        services:
          packing: {dist: constant, value: 1.5 s}

        arrivals:
          # An order every 2 s on average (rate 0.5), and an express order every 10 s
          orders:
            dist: exponential
            rate: 0.5
            spawn: pack_order
            attributes: {tier: 2}
          express:
            dist: exponential
            rate: 0.1
            spawn: pack_order
            attributes: {tier: 1}

        tasks:
          pack_order:
            service: packing
            resource: packers
            # A number, or an expression read when the order joins the queue
            priority: attr.tier
            payload: {event_type: order_packed}

        run: {until: 1 min}
        ```

    === "Builder"

        ```python title="docs/snippets/full/priority-and-preemption/task_priority.py"
        """Task priority: express orders are packed before the regular orders that wait.

        Run it with: python task_priority.py
        """

        from desflow import ConsoleEgress, SimulationContext

        app = (
            SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            .add_resource("packers", current_cap=1, max_cap=4, queue="priority")
            .add_service("packing", dist="constant", value=1.5)
            # An order every 2 s on average (rate 0.5), and an express order every 10 s
            .add_arrival(
                "orders",
                dist="exponential",
                rate=0.5,
                spawn="pack_order",
                attributes={"tier": 2},
            )
            .add_arrival(
                "express",
                dist="exponential",
                rate=0.1,
                spawn="pack_order",
                attributes={"tier": 1},
            )
        )


        # Each order's own priority, from its attributes, when it joins the queue;
        # a number or an expression such as "attr.tier" works too
        @app.task(
            service_id="packing",
            resource_id="packers",
            priority=lambda task_id, attributes: attributes["tier"],
        )
        def pack_order(task_id):
            return {"event_type": "order_packed"}


        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="1 min")
        ```

    === "Low-level"

        ```python title="docs/snippets/full/priority-and-preemption/task_priority_low_level.py"
        """Task priority: express orders are packed before the regular orders that wait.

        Run it with: python task_priority_low_level.py
        """

        import itertools

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicResource,
            Entity,
            SimParameter,
            SimulationContext,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            # An order every 2 s on average (rate 0.5), and an express order every 10 s
            arrival={
                "orders": DistributionConfig(dist="exponential", rate=0.5),
                "express": DistributionConfig(dist="exponential", rate=0.1),
            },
            resources={"packers": CapacityConfig(current_cap=1, max_cap=4)},
        )


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            packers = DynamicResource(env, "Shop", "packers", queue="priority")

            def pack_order(env, entity):
                # The order's own number when it joins the queue; without one it is 0
                with packers.request(priority=entity.attributes["tier"]) as request:
                    yield request
                    yield env.timeout(1.5)
                env.publish_event(entity.key, {"event_type": "order_packed"})


            def arrivals(env, name, tier):
                gap = env.registry.get_config(f"Shop.arrival.{name}")
                for number in itertools.count(1):
                    yield env.timeout(sampler.sample(gap))
                    order = Entity(f"{name}-{number}", name, {"tier": tier})
                    env.process(pack_order(env, order))

            return [
                env.process(arrivals(env, "orders", tier=2)),
                env.process(arrivals(env, "express", tier=1)),
            ]


        # The desflow commands read this context
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="1 min")
        ```

??? example "Example: Interruptions"

    === "YAML"

        ```yaml title="examples/yaml/interruptions.yaml"
        # Interruptions: express orders preempt regular ones, and a fire drill interrupts
        # packing, in YAML.
        #
        # The YAML version of interruptions_example.py, which --api builder downloads. One
        # packer serves express orders (priority 0) before regular ones (priority 1), and an
        # express order takes the packer from a regular order being packed. The regular order is
        # preempted, queues again and resumes with the packing time it had left. At 60 seconds a
        # fire drill interrupts the order being packed, which goes on with its packer.
        #
        # Needs no containers. Runs unpaced and ends after 120 simulation seconds.
        # Run it from its folder with: desflow run interruptions.yaml

        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        resources:
          # A lower priority value takes the packer from a higher one.
          packers: {current_cap: 1, max_cap: 4, queue: priority, preempt: true}

        services:
          packing: {dist: triangular, low: 1 s, mode: 2 s, high: 4 s}

        arrivals:
          orders:
            dist: exponential
            rate: 0.3
            spawn: pack
            attributes: {priority: 1}
          express:
            dist: exponential
            rate: 0.1
            spawn: pack
            attributes: {priority: 0}

        tasks:
          pack:
            service: packing
            resource: packers
            priority: attr.priority
            # A preempted order queues again and serves what it had left; an interrupted one
            # goes on with its packer.
            on_interrupt: resume
            payload: {event_type: order_packed}
            attributes: [priority]

        scenario:
          # Interrupts every order being packed; each follows its on_interrupt.
          - at: 60
            interrupt: {task: pack, cause: fire drill}

        # Every 30 seconds, how many orders were preempted, interrupted and resumed.
        stats: {level: basic, interval: 30}

        run: {until: 120}
        ```

    === "Builder"

        ```python title="examples/builder/interruptions_example.py"
        """Interruptions: express orders preempt regular ones, and a fire drill interrupts packing, builder API.

        One packer serves express orders (priority 0) before regular ones (priority 1), and
        an express order takes the packer from a regular order being packed. The regular
        order is preempted, queues again and resumes with the packing time it had left. At
        60 seconds a fire drill interrupts the order being packed, which goes on with its
        packer.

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
            # A lower priority value takes the packer from a higher one
            .add_resource("packers", current_cap=1, max_cap=4, queue="priority", preempt=True)
            .add_service("packing", dist="triangular", low=1, mode=2, high=4)
            .add_arrival("orders", dist="exponential", rate=0.3, attributes={"priority": 1})
            .add_arrival("express", dist="exponential", rate=0.1, attributes={"priority": 0})
            # Every 30 seconds, how many orders were preempted, interrupted and resumed
            .with_stats("basic", interval=30.0)
        )


        @app.task(
            service_id="packing",
            resource_id="packers",
            priority=lambda task_id, attributes: attributes["priority"],
            # A preempted order queues again and serves what it had left; an interrupted one
            # goes on with its packer
            on_interrupt="resume",
        )
        def pack(task_id, context, entity):
            return {"event_type": "order_packed", "priority": entity.attributes["priority"]}


        def order_loop(arrival):
            """Spawns a pack task for every arrival of `arrival`."""

            def loop(context):
                while True:
                    entity = yield context.wait_for_arrival(arrival)
                    context.spawn(pack(context.next_instance("pack"), context, entity=entity))

            return loop


        app.arrival_loop("orders")(order_loop("orders"))
        app.arrival_loop("express")(order_loop("express"))


        def fire_drill(context):
            """Interrupts every order being packed; each follows its on_interrupt."""
            yield context.env.timeout(60)
            context.interrupt("pack", cause="fire drill")


        app.add_process(fire_drill)


        def run():
            """Runs 120 simulation seconds."""
            app.run(until=120)


        if __name__ == "__main__":
            run()
        ```

    === "Low-level"

        ```python title="examples/low-level/interruptions_example.py"
        """Interruptions: express orders preempt regular ones, and a fire drill interrupts packing, low-level API.

        The low-level version of `builder/interruptions_example.py`. One packer serves express
        orders (priority 0) before regular ones (priority 1), and an express order takes the
        packer from a regular order being packed: SimPy delivers a `simpy.Interrupt` whose
        cause is `Preempted`. The regular order queues again and resumes with the packing
        time it had left. At 60 seconds a fire drill interrupts the order being packed,
        which goes on with its packer.

        Needs no containers. Runs unpaced and ends after 120 simulation seconds.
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
                "orders": DistributionConfig(dist="exponential", rate=0.3),
                "express": DistributionConfig(dist="exponential", rate=0.1),
            },
            service={
                "packing": DistributionConfig(dist="triangular", low=1, mode=2, high=4),
            },
            resources={"packers": CapacityConfig(current_cap=1, max_cap=4)},
        )
        PRIORITIES = {"orders": 1, "express": 0}


        def pack(env, sampler, shop, key, priority, task_id):
            """Packs one order; a preemption sends it back to the queue with the packing
            time it had left, and an interrupt keeps its packer, as `on_interrupt` does."""
            path_id = "Shop.service.packing"

            def publish(value):
                env.publish_event(key, value, task="pack", instance=task_id)

            env.stats.flow_started(key.rsplit("-", 1)[0])  # the order enters the shop
            publish(
                {"path_id": path_id, "sim_id": "Shop", "service": "packing", "status": "queued"}
            )
            env.stats.task_queued("pack", task_id)
            remaining, started = None, False
            shop["packing"].append(env.active_process)
            shop["keys"][env.active_process] = key
            request = None
            while True:
                if request is None:
                    request = shop["packers"].request(priority=priority)
                since = None
                try:
                    if not request.processed:
                        yield request
                    if not started:
                        started = True
                        publish(
                            {
                                "path_id": path_id,
                                "sim_id": "Shop",
                                "service": "packing",
                                "status": "started",
                            }
                        )
                        env.stats.task_started("pack", task_id)
                    else:
                        publish(
                            {
                                "path_id": path_id,
                                "sim_id": "Shop",
                                "service": "packing",
                                "status": "resumed",
                            }
                        )
                        env.stats.task_resumed("pack", task_id)
                    if remaining is None:
                        remaining = sampler.sample(env.registry.get_config(path_id))
                    since = env.now
                    yield env.timeout(remaining)
                    payload = {"event_type": "order_packed", "priority": priority}
                    publish(payload)
                    env.stats.task_finished("pack", task_id)
                    shop["packers"].release(request)
                    break
                except simpy.Interrupt as interrupt:
                    if since is not None:
                        remaining -= env.now - since
                    if request not in shop["packers"].users:
                        # Queued, or preempted: ask again. A unit still held is kept.
                        request.cancel()
                        request = None
                    if isinstance(interrupt.cause, Preempted):
                        value = {
                            "path_id": path_id,
                            "sim_id": "Shop",
                            "service": "packing",
                            "status": "preempted",
                            "resource": "packers",
                            "preempted_by": shop["keys"].get(interrupt.cause.by),
                            "usage_since": interrupt.cause.usage_since,
                        }
                        publish(value)
                        env.stats.task_interrupted("pack", task_id, preempted=True)
                    else:
                        value = {
                            "path_id": path_id,
                            "sim_id": "Shop",
                            "service": "packing",
                            "status": "interrupted",
                        }
                        publish({**value, "cause": interrupt.cause})
                        env.stats.task_interrupted("pack", task_id)
            shop["packing"].remove(env.active_process)
            del shop["keys"][env.active_process]
            env.stats.flow_finished(key.rsplit("-", 1)[0])


        def order_generator(env, sampler, shop, arrival, pack_ids):
            """Spawns a pack task for every arrival, keyed orders-1, express-1 and so on."""
            gap = env.registry.get_config(f"Shop.arrival.{arrival}")
            for number in itertools.count(1):
                yield env.timeout(sampler.sample(gap))
                key = f"{arrival}-{number}"
                env.process(pack(env, sampler, shop, key, PRIORITIES[arrival], next(pack_ids)))


        def fire_drill(env, shop):
            """Interrupts every order being packed or waiting to be."""
            yield env.timeout(60)
            for process in list(shop["packing"]):
                process.interrupt("fire drill")


        def build(env):
            """Builds the preemptive packers, and a list of the orders being handled."""
            return {
                # A lower priority value takes the packer from a higher one
                "packers": DynamicResource(
                    env, "Shop", "packers", queue="priority", preempt=True
                ),
                "packing": [],
                # The key of the order each process packs, for the `preempted_by` of a record
                "keys": {},
            }


        def processes(env, sampler, shop):
            """The arrivals and the drill, in the builder's order."""
            pack_ids = itertools.count()
            return [
                order_generator(env, sampler, shop, "orders", pack_ids),
                order_generator(env, sampler, shop, "express", pack_ids),
                fire_drill(env, shop),
            ]


        def run():
            env = DynamicRealtimeEnvironment(factor=0)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress([ConsoleEgress()])
            # Every 30 seconds, how many orders were preempted, interrupted and resumed
            env.setup_stats("Shop", "basic", interval=30.0)
            sampler = Sampler(seed=42)
            shop = build(env)
            for process in processes(env, sampler, shop):
                env.process(process)
            try:
                env.run(until=120)
            finally:
                env.teardown()


        if __name__ == "__main__":
            run()
        ```

??? example "Preemption"

    === "YAML"

        ```yaml title="docs/snippets/full/priority-and-preemption/polite_gift.yaml"
        # Preemption: a gift goes to the front of the line, but never takes the packer from a
        # regular order.
        # Run it with: desflow run polite_gift.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        resources:
          packers: {current_cap: 1, max_cap: 1, queue: priority, preempt: true}

        services:
          packing: {dist: constant, value: 4 s}

        arrivals:
          orders: {dist: constant, value: 3 s, spawn: pack_order}
          gifts: {dist: constant, value: 10 s, spawn: pack_gift}

        tasks:
          pack_order:
            service: packing
            resource: packers
            priority: 1
            payload: {event_type: order_packed}
          pack_gift:
            service: packing
            resource: packers
            # Served before any regular order that waits, but waits for the packer to be free
            priority: 0
            preempt: false
            payload: {event_type: gift_packed}

        run: {until: 1 min}
        ```

    === "Builder"

        ```python title="docs/snippets/full/priority-and-preemption/polite_gift.py"
        """Preemption: a gift goes to the front of the line, but never takes the packer from a
        regular order.

        Run it with: python polite_gift.py
        """

        from desflow import ConsoleEgress, SimulationContext

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_resource("packers", current_cap=1, queue="priority", preempt=True)
        app.add_service("packing", dist="constant", value=4)
        app.add_arrival("orders", dist="constant", value=3, spawn="pack_order")
        app.add_arrival("gifts", dist="constant", value=10, spawn="pack_gift")


        @app.task(service_id="packing", resource_id="packers", priority=1)
        def pack_order(task_id):
            return {"event_type": "order_packed"}


        # Served before any regular order that waits, but waits for the packer to be free
        @app.task(service_id="packing", resource_id="packers", priority=0, preempt=False)
        def pack_gift(task_id):
            return {"event_type": "gift_packed"}


        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="1 min")
        ```

    === "Low-level"

        ```python title="docs/snippets/full/priority-and-preemption/polite_gift_low_level.py"
        """Preemption: a gift goes to the front of the line, but never takes the packer from a
        regular order.

        Run it with: python polite_gift_low_level.py
        """

        import itertools

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DynamicResource,
            SimParameter,
            SimulationContext,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            resources={"packers": CapacityConfig(current_cap=1, max_cap=1)},
        )


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            packers = DynamicResource(env, "Shop", "packers", queue="priority", preempt=True)

            def pack_order(env, key):
                with packers.request(priority=1) as request:
                    yield request
                    yield env.timeout(4)
                env.publish_event(key, {"event_type": "order_packed"})

            def pack_gift(env, key):
                # Served before any regular order that waits, but waits for the packer to be free
                with packers.request(priority=0, preempt=False) as request:
                    yield request
                    yield env.timeout(4)
                env.publish_event(key, {"event_type": "gift_packed"})


            def arrivals(env, name, gap, task):
                for number in itertools.count(1):
                    yield env.timeout(gap)
                    env.process(task(env, f"{name}-{number}"))

            return [
                env.process(arrivals(env, "orders", 3, pack_order)),
                env.process(arrivals(env, "gifts", 10, pack_gift)),
            ]


        # The desflow commands read this context
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="1 min")
        ```

??? example "Rank the Queue by an Expression"

    === "YAML"

        ```yaml title="docs/snippets/full/priority-and-preemption/ranked_line.yaml"
        # A line ranked by an expression, a rule that decides who may take the packer away, and
        # a record that says how many orders are served and how many wait.
        # Run it with: desflow run ranked_line.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        resources:
          packers:
            current_cap: 1
            max_cap: 3
            # The line is ranked by an expression read as each request joins; the lowest rank
            # is served first, and equal ranks are served the latest first
            queue: {rank: attr.tier, ties: lifo}
            # A request takes a unit only from a holder whose rank is 2 or more above its own
            preempt: {when: "holder.rank - request.rank >= 2", victim: holder.rank}

        services:
          packing: {dist: constant, value: 4 s}

        arrivals:
          # Regular orders of tier 3, and a rush order of tier 1 every 15 s
          orders:
            dist: constant
            value: 3 s
            spawn: pack
            attributes: {tier: 3}
          rush:
            dist: constant
            value: 15 s
            spawn: pack
            attributes: {tier: 1}

        tasks:
          pack:
            service: packing
            resource: packers
            # An order that loses its packer goes to this task
            on_interrupt: abandon
            on_interrupt_next: apologise
            payload:
              event_type: packed
              # held(r) lists the units in use and waiting(r) the requests in line, each with
              # its entity, rank and time
              in_use: {gen: expr, expr: "len(held(packers))"}
              waiting: {gen: expr, expr: "len(waiting(packers))"}
          apologise:
            payload: {event_type: apologised}

        run: {until: 1 min}
        ```

    === "Builder"

        ```python title="docs/snippets/full/priority-and-preemption/ranked_line.py"
        """A line ranked by an expression, a rule that decides who may take the packer away, and a
        record that says how many orders are served and how many wait.

        Run it with: python ranked_line.py
        """

        from desflow import ConsoleEgress, PreemptRule, QueueOrder, SimulationContext
        from desflow.values import Template

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_resource(
            "packers",
            current_cap=1,
            max_cap=3,
            # The line is ranked by an expression read as each request joins; the lowest
            # rank is served first, and equal ranks are served the latest first
            queue=QueueOrder(rank="attr.tier", ties="lifo"),
            # A request takes a unit only from a holder whose rank is 2 or more above its own
            preempt=PreemptRule(when="holder.rank - request.rank >= 2", victim="holder.rank"),
        )
        app.add_service("packing", dist="constant", value=4)
        # Regular orders of tier 3, and a rush order of tier 1 every 15 s
        app.add_arrival(
            "orders", dist="constant", value=3, spawn="pack", attributes={"tier": 3}
        )
        app.add_arrival("rush", dist="constant", value=15, spawn="pack", attributes={"tier": 1})

        # held(r) lists the units in use and waiting(r) the requests in line, each with its
        # entity, rank and time
        record = Template(
            {
                "event_type": "packed",
                "in_use": {"gen": "expr", "expr": "len(held(packers))"},
                "waiting": {"gen": "expr", "expr": "len(waiting(packers))"},
            },
            name="tasks.pack",
        )


        @app.task(
            service_id="packing",
            resource_id="packers",
            # An order that loses its packer goes to this task
            on_interrupt="abandon",
            on_interrupt_next="apologise",
        )
        def pack(task_id):
            return record


        @app.task()
        def apologise(task_id):
            return {"event_type": "apologised"}


        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="1 min")
        ```

    === "Low-level"

        ```python title="docs/snippets/full/priority-and-preemption/ranked_line_low_level.py"
        """A line ranked by a rule of your own, a rule that decides who may take the packer away,
        and a record that says how many orders are served and how many wait.

        Run it with: python ranked_line_low_level.py
        """

        import itertools

        import simpy

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DynamicResource,
            SimParameter,
            SimulationContext,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            resources={"packers": CapacityConfig(current_cap=1, max_cap=3)},
        )


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            keys = {}  # the key of the order that each process packs

            packers = DynamicResource(env, "Shop", "packers", queue="priority", preempt=True)

            def ask_for_packer(env, tier):
                # The lowest tier is served first, and equal tiers are served the latest first
                rank = (tier, -env.now)
                # Takes a unit only from a holder whose tier is 2 or more above its own
                urgent = any(holder.priority[0] - tier >= 2 for holder in packers.users)
                return packers.request(priority=rank, preempt=urgent)


            def pack(env, key, tier):
                keys[env.active_process] = key
                try:
                    with ask_for_packer(env, tier) as request:
                        yield request
                        yield env.timeout(4)
                        # users lists the requests that hold a unit, and queue the ones that
                        # wait, each with its priority, its process and its times
                        value = {
                            "event_type": "packed",
                            "in_use": len(packers.users),
                            "waiting": len(packers.queue),
                        }
                        env.publish_event(key, value)
                except simpy.Interrupt as interrupt:
                    # Another order took the packer
                    value = {
                        "status": "preempted",
                        "resource": "packers",
                        "preempted_by": keys[interrupt.cause.by],
                        "usage_since": interrupt.cause.usage_since,
                    }
                    env.publish_event(key, value)
                    env.publish_event(key, {"event_type": "apologised"})

            def arrivals(env, name, gap, tier):
                for number in itertools.count(1):
                    yield env.timeout(gap)
                    env.process(pack(env, f"{name}-{number}", tier))

            return [
                env.process(arrivals(env, "orders", 3, tier=3)),
                env.process(arrivals(env, "rush", 15, tier=1)),
            ]


        # The desflow commands read this context
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="1 min")
        ```
