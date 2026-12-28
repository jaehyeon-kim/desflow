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

While the capacity is 0, no new order is packed. A packer who is busy finishes the order first, as [Units and Queues](../resources-and-queues/units-and-queues.md#change-the-capacity-during-a-run) explains.

**Breaks and shift plans need no Python:** use the YAML above, or a [scenario](../when-things-happen/scenarios-and-incidents.md#write-a-scenario) for changes at set times. A Python process is for logic of your own.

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

A process has no key and writes no records of its own. If something should have those, it is a [task](../tasks-and-routes/tasks.md).

---

## Full Files

??? example "Full files"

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
