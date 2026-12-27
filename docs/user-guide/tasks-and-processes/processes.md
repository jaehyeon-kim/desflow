# Processes

A **process** starts once, when the run starts, and goes on beside the entities. Use it for work that belongs to no single entity, such as a break every hour or a machine that gets slower.

---

## A Process

The packers take 5 seconds off every 50 seconds:

=== "YAML"

    A blueprint writes this without Python. One entity exists when the run starts, and two tasks hand it to each other: each waits, writes the capacity with an `on:` action, and names the other as its `next`.

    ```yaml title="docs/snippets/full/processes/breaks.yaml:break-arrival"
    # One entity exists when the run starts and drives the breaks
    shifts: {initial: 1, spawn: take_break}
    ```

    ```yaml title="docs/snippets/full/processes/breaks.yaml:break"
    # The packers go on a 5-second break every 50 seconds: wait, set the capacity with
    # on:, and hand over to the other task, which sets it back
    take_break:
      wait: {timeout: 50 s}
      on:
        - {path: Shop.resources.packers.current_cap, value: 0}
      payload: {event_type: break_started}
      next: end_break
    end_break:
      wait: {timeout: 5 s}
      on:
        - {path: Shop.resources.packers.current_cap, value: 1}
      payload: {event_type: break_ended}
      next: take_break
    ```

    A `processes` entry names a Python function of your own, for work the keys cannot say:

    ```yaml title="docs/snippets/full/processes/breaks_function.yaml:process"
    processes:
      # Called as breaks(context, resource="packers", every=50, duration=5)
      - function: !python shop_logic.breaks
        kwargs: {resource: packers, every: 50, duration: 5}
    ```

=== "Builder"

    ```python title="docs/snippets/full/processes/breaks.py:process"
    def breaks(context: SimulationContext, resource: str, every: float, duration: float):
        """Takes every packer off for a break of `duration` seconds every `every` seconds."""
        path = f"{context.sim_id}.resources.{resource}.current_cap"
        registry = context.env.registry
        while True:
            yield context.env.timeout(every)
            normal = registry.get(path).value
            registry.update(path, 0)
            yield context.env.timeout(duration)
            registry.update(path, normal)


    app.add_process(breaks, resource="packers", every=50, duration=5)
    ```

=== "Low-level"

    ```python title="docs/snippets/full/processes/breaks_low_level.py:process"
    def breaks_process(env, resource: str, every: float, duration: float):
        """What add_process starts, by hand: a plain SimPy generator."""
        path = f"Shop.resources.{resource}.current_cap"
        while True:
            yield env.timeout(every)
            normal = env.registry.get(path).value
            env.registry.update(path, 0)
            yield env.timeout(duration)
            env.registry.update(path, normal)
    ```

While the capacity is 0, no new order is packed. A packer who is busy finishes the order first, as [Units and Queues](../resources/units-and-queues.md#change-the-capacity-during-a-run) explains.

**Breaks and shift plans need no Python:** use the YAML above, or a [scenario](../live-runs-and-connectors/scenarios.md#write-a-scenario) for changes at set times. A Python process is for logic of your own.

---

## What a Process Can Do

In the function, `context.env` is the running simulation:

| You want to | Write |
|---|---|
| wait | `yield context.env.timeout(50)` |
| read or change a parameter | `context.env.registry.get(path).value`, `context.env.registry.update(path, value)` |
| publish a record | `context.env.publish_event(key, value)` |
| use a resource, a store or a container of the model | `context.get_resource(name)`, `context.get_store(name)`, `context.get_container(name)`, then `request()`, `get()` or `put()` as in SimPy |
| start work and go on | `context.spawn(generator)` |
| start work and wait for it | `yield context.call(task, entity=...)` |
| interrupt a task that runs | `context.interrupt("pack_order", where="attr.express == 0")`, which returns how many it stopped |
| fire a signal or wait for it | `context.signal(name)` |

A process has no key and writes no records of its own. If something should have those, it is a [task](tasks.md).

---

## List Active Processes

A condition can read what a task is doing: `process.name` is its name, `process.instance` its number, and `process.target` what it waits for, such as `timeout`, `service`, `signal.<name>`, `resource.<name>` or `get.<name>`. In the `where` of an `interrupt` or a `running`, these describe each task that is looked at. That is how you interrupt only the orders that are being packed: `where: "process.target == 'service'"`.

In Python, `context.env.active_process` is the SimPy process that runs now.

---

## Example: Process Interaction

An order is inspected, a gift is wrapped, and each order waits for the courier or goes by post. It needs no other service and ends after 300 seconds of simulation.

=== "YAML"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get process-interaction --api yaml
        cd process-interaction/yaml

        # 3. Find the bottleneck, with no run
        desflow explain process_interaction.yaml

        # 4. Run it
        desflow run process_interaction.yaml
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get process-interaction --api yaml
        cd process-interaction/yaml

        # 3. Find the bottleneck, with no run
        desflow explain process_interaction.yaml

        # 4. Run it
        desflow run process_interaction.yaml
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
        desflow examples get process-interaction --api builder
        cd process-interaction/builder

        # 3. Run it
        uv run --no-project --with desflow process_interaction_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get process-interaction --api builder
        cd process-interaction/builder

        # 3. Run it
        python process_interaction_example.py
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
        desflow examples get process-interaction --api low-level
        cd process-interaction/low-level

        # 3. Run it
        uv run --no-project --with desflow process_interaction_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get process-interaction --api low-level
        cd process-interaction/low-level

        # 3. Run it
        python process_interaction_example.py
        ```

    The whole file is in [Full Files](#full-files).

---

## Full Files

??? example "A Process"

    === "YAML"

        ```yaml title="docs/snippets/full/processes/breaks.yaml"
        # A Process: two tasks take the packers off for a break, and bring them back.
        # Run it with: desflow run breaks.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 1}

        egress:
          - {type: Console}

        resources:
          packers: {current_cap: 1, max_cap: 3}

        services:
          packing: {dist: normal, mean: 4 s, std: 1 s}

        arrivals:
          # An order every 5 s on average (rate 0.2)
          orders: {dist: exponential, rate: 0.2, spawn: pack_order}
          # One entity exists when the run starts and drives the breaks
          shifts: {initial: 1, spawn: take_break}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload: {event_type: order_packed}
          # The packers go on a 5-second break every 50 seconds: wait, set the capacity with
          # on:, and hand over to the other task, which sets it back
          take_break:
            wait: {timeout: 50 s}
            on:
              - {path: Shop.resources.packers.current_cap, value: 0}
            payload: {event_type: break_started}
            next: end_break
          end_break:
            wait: {timeout: 5 s}
            on:
              - {path: Shop.resources.packers.current_cap, value: 1}
            payload: {event_type: break_ended}
            next: take_break

        run: {until: 3 min}
        ```

        ```yaml title="docs/snippets/full/processes/breaks_function.yaml"
        # A Process: a Python function takes the packers off for a break. Keep shop_logic.py in
        # the same folder. Run it with: desflow run breaks_function.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 1}

        egress:
          - {type: Console}

        resources:
          packers: {current_cap: 1, max_cap: 3}

        services:
          packing: {dist: normal, mean: 4 s, std: 1 s}

        arrivals:
          # An order every 5 s on average (rate 0.2)
          orders: {dist: exponential, rate: 0.2, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload: {event_type: order_packed}

        processes:
          # Called as breaks(context, resource="packers", every=50, duration=5)
          - function: !python shop_logic.breaks
            kwargs: {resource: packers, every: 50, duration: 5}

        run: {until: 3 min}
        ```

        ```python title="docs/snippets/full/processes/shop_logic.py"
        """The process of breaks_function.yaml."""


        def breaks(context, resource, every, duration):
            """Takes every packer off for a break of `duration` seconds every `every` seconds."""
            path = f"{context.sim_id}.resources.{resource}.current_cap"
            registry = context.env.registry
            while True:
                yield context.env.timeout(every)
                normal = registry.get(path).value
                registry.update(path, 0)
                yield context.env.timeout(duration)
                registry.update(path, normal)
        ```

    === "Builder"

        A Python process publishes no records, so this file has all the records of `breaks.yaml` except those of the two break tasks.

        ```python title="docs/snippets/full/processes/breaks.py"
        """A Process: a Python function takes the packers off for a break.

        Run it with: python breaks.py
        """

        from desflow import ConsoleEgress, SimulationContext

        app = (
            SimulationContext(sim_id="Shop", factor=0, random_seed=1)
            .add_egress(ConsoleEgress(format="json"))
            .add_resource("packers", current_cap=1, max_cap=3)
            .add_service("packing", dist="normal", mean=4, std=1)
            # An order every 5 s on average (rate 0.2)
            .add_arrival("orders", dist="exponential", rate=0.2, spawn="pack_order")
        )


        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id):
            return {"event_type": "order_packed"}


        def breaks(context: SimulationContext, resource: str, every: float, duration: float):
            """Takes every packer off for a break of `duration` seconds every `every` seconds."""
            path = f"{context.sim_id}.resources.{resource}.current_cap"
            registry = context.env.registry
            while True:
                yield context.env.timeout(every)
                normal = registry.get(path).value
                registry.update(path, 0)
                yield context.env.timeout(duration)
                registry.update(path, normal)


        app.add_process(breaks, resource="packers", every=50, duration=5)

        if __name__ == "__main__":
            app.run(until="3 min")
        ```

    === "Low-level"

        A Python process publishes no records, so this file has all the records of `breaks.yaml` except those of the two break tasks.

        ```python title="docs/snippets/full/processes/breaks_low_level.py"
        """A Process: a Python function takes the packers off for a break.

        Run it with: python breaks_low_level.py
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
            # An order every 5 s on average (rate 0.2)
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.2)},
            service={"packing": DistributionConfig(dist="normal", mean=4, std=1)},
            resources={"packers": CapacityConfig(current_cap=1, max_cap=3)},
        )


        def pack_order(env, sampler, packers, key):
            with packers.request() as request:
                yield request
                packing = env.registry.get_config("Shop.service.packing")
                yield env.timeout(sampler.sample(packing))
            env.publish_event(key, {"event_type": "order_packed"})


        def orders(env, sampler, packers):
            gap = env.registry.get_config("Shop.arrival.orders")
            for number in itertools.count(1):
                yield env.timeout(sampler.sample(gap))
                env.process(pack_order(env, sampler, packers, f"orders-{number}"))


        def breaks_process(env, resource: str, every: float, duration: float):
            """What add_process starts, by hand: a plain SimPy generator."""
            path = f"Shop.resources.{resource}.current_cap"
            while True:
                yield env.timeout(every)
                normal = env.registry.get(path).value
                env.registry.update(path, 0)
                yield env.timeout(duration)
                env.registry.update(path, normal)


        def model(env, sampler):
            """Builds the shop in the environment it is given."""
            env.registry.register_sim_parameter(PARAMS)
            env.process(orders(env, sampler, DynamicResource(env, "Shop", "packers")))
            env.process(breaks_process(env, "packers", every=50, duration=5))


        # The desflow commands read this context
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=1)
        app.add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="3 min")
        ```

??? example "Example: Process Interaction"

    === "YAML"

        ```yaml title="examples/yaml/process_interaction.yaml"
        # Process interaction: a signal, a wait with a time limit, a child flow and a failure,
        # in YAML.
        #
        # The YAML version of process_interaction_example.py, which --api builder downloads. A
        # packed order is inspected by a child flow it waits for; a gift fails inspection, and
        # on_fail sends it to be wrapped, which ends the child flow. The order then waits for
        # the courier, who leaves every 50 seconds and fires the signal courier_left, taking
        # every order that waits; an order that has waited 40 seconds goes by post instead.
        #
        # Needs no containers. Runs unpaced and ends after 300 simulation seconds.
        # Run it from its folder with: desflow run process_interaction.yaml

        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        resources:
          packers: {current_cap: 1, max_cap: 4}

        services:
          packing: {dist: triangular, low: 1 s, mode: 2 s, high: 4 s}
          inspecting: {dist: constant, value: 2 s}
          wrapping: {dist: constant, value: 3 s}

        signals:
          courier_left: {once: false}

        arrivals:
          orders:
            dist: exponential
            rate: 0.12
            spawn: pack
            attributes: {gift: 0}
          gifts:
            dist: exponential
            rate: 0.04
            spawn: pack
            attributes: {gift: 1}
          couriers: {dist: constant, value: 50, spawn: courier}

        tasks:
          pack:
            service: packing
            resource: packers
            payload: {event_type: order_packed}
            next: check
          check:
            # Starts the child flow inspect and waits for it to end.
            wait: {task: inspect}
            payload: {event_type: order_checked}
            next: dispatch
          inspect:
            service: inspecting
            payload: {event_type: inspected}
            # A gift fails inspection; on_fail sends it to wrap, and the flow goes on.
            fail: attr.gift == 1
            fail_reason: gift needs wrapping
            on_fail: wrap
          wrap:
            service: wrapping
            payload: {event_type: wrapped}
          dispatch:
            # The courier's departure, or 40 seconds, whichever comes first.
            wait:
              any:
                courier: {signal: courier_left}
                limit: {timeout: 40 s}
            payload: {event_type: dispatched}
            next:
              when:
                - {condition: wait.courier.done, task: by_courier}
              default: by_post
          by_courier:
            payload: {event_type: sent_by_courier}
          by_post:
            payload: {event_type: sent_by_post}
          courier:
            payload: {event_type: courier_left}
            # Fires courier_left with this payload; every order waiting for it resumes.
            signal: courier_left

        # Every 60 seconds, finished and failed counts so far.
        stats: {level: basic, interval: 60}

        run: {until: 300}
        ```

    === "Builder"

        ```python title="examples/builder/process_interaction_example.py"
        """Process interaction: a signal, a wait with a time limit, a child flow and a failure, builder API.

        A packed order is inspected by a child flow it waits for; a gift fails inspection,
        and on_fail sends it to be wrapped, which ends the child flow. The order then waits
        for the courier, who leaves every 50 seconds and fires the signal courier_left,
        taking every order that waits; an order that has waited 40 seconds goes by post
        instead.

        Needs no containers. Runs unpaced and ends after 300 simulation seconds.
        """

        import logging

        from desflow import ConsoleEgress, Next, Rule, SimulationContext, Wait

        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
            datefmt="%H:%M:%S",
        )

        app = (
            SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            .add_egress(ConsoleEgress())
            .add_resource("packers", current_cap=1, max_cap=4)
            .add_service("packing", dist="triangular", low=1, mode=2, high=4)
            .add_service("inspecting", dist="constant", value=2)
            .add_service("wrapping", dist="constant", value=3)
            .add_signal("courier_left", once=False)
            .add_arrival("orders", dist="exponential", rate=0.12, attributes={"gift": 0})
            .add_arrival("gifts", dist="exponential", rate=0.04, attributes={"gift": 1})
            .add_arrival("couriers", dist="constant", value=50)
            # Every 60 seconds, finished and failed counts so far
            .with_stats("basic", interval=60.0)
        )


        @app.task(service_id="packing", resource_id="packers", next="check")
        def pack(task_id, context):
            return {"event_type": "order_packed"}


        # Starts the child flow inspect and waits for it to end
        @app.task(wait=Wait(task="inspect"), next="dispatch")
        def check(task_id, context):
            return {"event_type": "order_checked"}


        # A gift fails inspection; on_fail sends it to wrap, and the flow goes on
        @app.task(
            service_id="inspecting",
            fail="attr.gift == 1",
            fail_reason="gift needs wrapping",
            on_fail="wrap",
        )
        def inspect(task_id, context):
            return {"event_type": "inspected"}


        @app.task(service_id="wrapping")
        def wrap(task_id, context):
            return {"event_type": "wrapped"}


        # The courier's departure, or 40 seconds, whichever comes first
        @app.task(
            wait=Wait(any={"courier": Wait(signal="courier_left"), "limit": Wait(timeout=40)}),
            next=Next(
                when=[Rule(condition="wait.courier.done", task="by_courier")],
                default="by_post",
            ),
        )
        def dispatch(task_id, context):
            return {"event_type": "dispatched"}


        @app.task()
        def by_courier(task_id, context):
            return {"event_type": "sent_by_courier"}


        @app.task()
        def by_post(task_id, context):
            return {"event_type": "sent_by_post"}


        # Fires courier_left with this payload; every order waiting for it resumes
        @app.task(signal="courier_left")
        def courier(task_id, context):
            return {"event_type": "courier_left"}


        def spawn_loop(arrival, task, name):
            """Spawns `task` for every arrival of `arrival`."""

            def loop(context):
                while True:
                    entity = yield context.wait_for_arrival(arrival)
                    context.spawn(task(context.next_instance(name), context, entity=entity))

            return loop


        app.arrival_loop("orders")(spawn_loop("orders", pack, "pack"))
        app.arrival_loop("gifts")(spawn_loop("gifts", pack, "pack"))
        app.arrival_loop("couriers")(spawn_loop("couriers", courier, "courier"))


        def run():
            """Runs 300 simulation seconds."""
            app.run(until=300)


        if __name__ == "__main__":
            run()
        ```

    === "Low-level"

        ```python title="examples/low-level/process_interaction_example.py"
        """Process interaction: a signal, a wait with a time limit, a child flow and a failure, low-level API.

        The low-level version of `builder/process_interaction_example.py`. A packed order is
        inspected by a child process it waits for; a gift fails inspection, and is wrapped
        instead, which ends the child. The order then waits for the courier, who leaves every
        50 seconds and fires the signal courier_left, taking every order that waits; an
        order that has waited 40 seconds goes by post instead.

        Needs no containers. Runs unpaced and ends after 300 simulation seconds.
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
            Signal,
        )

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={
                "orders": DistributionConfig(dist="exponential", rate=0.12),
                "gifts": DistributionConfig(dist="exponential", rate=0.04),
                "couriers": DistributionConfig(dist="constant", value=50),
            },
            service={
                "packing": DistributionConfig(dist="triangular", low=1, mode=2, high=4),
                "inspecting": DistributionConfig(dist="constant", value=2),
                "wrapping": DistributionConfig(dist="constant", value=3),
            },
            resources={"packers": CapacityConfig(current_cap=1, max_cap=4)},
        )
        GIFT = {"orders": 0, "gifts": 1}


        class Shop:
            """The shop's parts and counters, shared by its processes."""

            def __init__(self, env, sampler):
                self.env, self.sampler = env, sampler
                self.packers = DynamicResource(env, "Shop", "packers")
                self.courier_left = Signal(env, "courier_left", once=False)
                self.ids = {}

            def next_id(self, task):
                return next(self.ids.setdefault(task, itertools.count()))

            def publish(self, key, task, task_id, value):
                self.env.publish_event(key, value, task=task, instance=task_id)

            def service(self, name):
                path_id = f"Shop.service.{name}"
                return path_id, self.sampler.sample(self.env.registry.get_config(path_id))


        def pack(shop, key, arrival):
            env, stats, task_id = shop.env, shop.env.stats, shop.next_id("pack")
            path_id = "Shop.service.packing"
            stats.flow_started(arrival)  # the order enters the shop
            shop.publish(
                key,
                "pack",
                task_id,
                {
                    "path_id": path_id,
                    "sim_id": "Shop",
                    "service": "packing",
                    "status": "queued",
                },
            )
            stats.task_queued("pack", task_id)
            with shop.packers.request() as req:
                yield req
                shop.publish(
                    key,
                    "pack",
                    task_id,
                    {
                        "path_id": path_id,
                        "sim_id": "Shop",
                        "service": "packing",
                        "status": "started",
                    },
                )
                stats.task_started("pack", task_id)
                yield env.timeout(shop.service("packing")[1])
                shop.publish(key, "pack", task_id, {"event_type": "order_packed"})
                stats.task_finished("pack", task_id)
            yield from check(shop, key, arrival)


        def check(shop, key, arrival):
            """Starts the child process inspect and waits for it to end."""
            env, stats, task_id = shop.env, shop.env.stats, shop.next_id("check")
            shop.publish(key, "check", task_id, {"status": "queued"})
            stats.task_queued("check", task_id)
            yield env.process(inspect(shop, key, arrival))
            shop.publish(key, "check", task_id, {"status": "started"})
            stats.task_started("check", task_id)
            shop.publish(key, "check", task_id, {"event_type": "order_checked"})
            stats.task_finished("check", task_id)
            yield from dispatch(shop, key, arrival)


        def inspect(shop, key, arrival):
            """A gift fails inspection and is wrapped instead; returns the last payload."""
            env, stats, task_id = shop.env, shop.env.stats, shop.next_id("inspect")
            path_id = "Shop.service.inspecting"
            shop.publish(
                key,
                "inspect",
                task_id,
                {
                    "path_id": path_id,
                    "sim_id": "Shop",
                    "service": "inspecting",
                    "status": "started",
                },
            )
            stats.task_started("inspect", task_id)
            yield env.timeout(shop.service("inspecting")[1])
            if GIFT[arrival] == 1:
                failed = {
                    "path_id": path_id,
                    "sim_id": "Shop",
                    "service": "inspecting",
                    "status": "failed",
                    "reason": "gift needs wrapping",
                }
                shop.publish(key, "inspect", task_id, failed)
                stats.task_failed("inspect", task_id)
                return (yield env.process(wrap(shop, key)))
            payload = {"event_type": "inspected"}
            shop.publish(key, "inspect", task_id, payload)
            stats.task_finished("inspect", task_id)
            return payload


        def wrap(shop, key):
            env, stats, task_id = shop.env, shop.env.stats, shop.next_id("wrap")
            path_id = "Shop.service.wrapping"
            shop.publish(
                key,
                "wrap",
                task_id,
                {
                    "path_id": path_id,
                    "sim_id": "Shop",
                    "service": "wrapping",
                    "status": "started",
                },
            )
            stats.task_started("wrap", task_id)
            yield env.timeout(shop.service("wrapping")[1])
            payload = {"event_type": "wrapped"}
            shop.publish(key, "wrap", task_id, payload)
            stats.task_finished("wrap", task_id)
            return payload


        def dispatch(shop, key, arrival):
            """The courier's departure, or 40 seconds, whichever comes first."""
            env, stats, task_id = shop.env, shop.env.stats, shop.next_id("dispatch")
            shop.publish(key, "dispatch", task_id, {"status": "queued"})
            stats.task_queued("dispatch", task_id)
            courier = shop.courier_left.wait()
            done = yield env.any_of([courier, env.timeout(40)])
            shop.publish(key, "dispatch", task_id, {"status": "started"})
            stats.task_started("dispatch", task_id)
            shop.publish(key, "dispatch", task_id, {"event_type": "dispatched"})
            stats.task_finished("dispatch", task_id)
            task = "by_courier" if courier in done else "by_post"
            yield from send(shop, key, arrival, task)


        def send(shop, key, arrival, task):
            task_id = shop.next_id(task)
            event = "sent_by_courier" if task == "by_courier" else "sent_by_post"
            shop.publish(key, task, task_id, {"event_type": event})
            shop.env.stats.task_finished(task, task_id)
            shop.env.stats.flow_finished(arrival)
            yield shop.env.timeout(0)


        def courier(shop, key):
            """Fires courier_left; every order waiting for it resumes."""
            task_id = shop.next_id("courier")
            shop.env.stats.flow_started("couriers")
            payload = {"event_type": "courier_left"}
            shop.publish(key, "courier", task_id, payload)
            shop.env.stats.task_finished("courier", task_id)
            shop.courier_left.fire(payload)
            shop.env.stats.flow_finished("couriers")
            yield shop.env.timeout(0)


        def generator(shop, arrival):
            """Starts a pack, or a courier, for every arrival, keyed orders-1 and so on."""
            env = shop.env
            gap = env.registry.get_config(f"Shop.arrival.{arrival}")
            for number in itertools.count(1):
                yield env.timeout(shop.sampler.sample(gap))
                key = f"{arrival}-{number}"
                if arrival == "couriers":
                    env.process(courier(shop, key))
                else:
                    env.process(pack(shop, key, arrival))


        def build(env, sampler):
            """Builds the packers and the signal."""
            return Shop(env, sampler)


        def processes(env, sampler, shop):
            """The three arrivals, in the builder's order."""
            return [generator(shop, a) for a in ("orders", "gifts", "couriers")]


        def run():
            env = DynamicRealtimeEnvironment(factor=0)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress([ConsoleEgress()])
            # Every 60 seconds, finished and failed counts so far
            env.setup_stats("Shop", "basic", interval=60.0)
            sampler = Sampler(seed=42)
            shop = build(env, sampler)
            for process in processes(env, sampler, shop):
                env.process(process)
            try:
                env.run(until=300)
            finally:
                env.teardown()


        if __name__ == "__main__":
            run()
        ```
