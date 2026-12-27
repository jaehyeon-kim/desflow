# Custom Resource Types

A resource class of your own decides which request gets a unit, for example to share the packers between customers or to keep one free for emergencies. Use it when [priority rules](priority-and-preemption.md#rank-the-queue-by-an-expression) are not enough. It needs knowledge of SimPy's resources.

---

## Write a Resource Class

Make a subclass of `ResourceBase` and name it with `type`. It works like a subclass of SimPy's `Resource`, and its capacity still follows the parameters. This one notes how long each request waited:

=== "YAML"

    ```yaml title="docs/snippets/full/custom-resource-types/logged_packers.yaml:declare"
    resources:
      # A subclass of ResourceBase that keeps how long each request waited
      packers: {current_cap: 1, max_cap: 4, type: !python shop_logic.LoggedPackers}
    ```

    The class is in `shop_logic.py`, beside the blueprint:

    ```python title="docs/snippets/full/custom-resource-types/shop_logic.py:class"
    class LoggedPackers(ResourceBase):
        """A resource that keeps how long each request waited before it was granted."""

        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.waits = []

        def _do_put(self, request):
            super()._do_put(request)
            if request.triggered:  # the request was granted just now
                self.waits.append(self.env.now - request.time)
    ```

=== "Builder"

    ```python title="docs/snippets/full/custom-resource-types/logged_packers.py:declare"
    app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
    app.add_resource("packers", current_cap=1, max_cap=4, type=LoggedPackers)
    ```

    The class is the one the Low-level tab shows.

=== "Low-level"

    ```python title="docs/snippets/full/custom-resource-types/logged_packers_low_level.py:class"
    class LoggedPackers(ResourceBase):
        """A resource that keeps how long each request waited before it was granted."""

        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.waits = []

        def _do_put(self, request):
            super()._do_put(request)
            if request.triggered:  # the request was granted just now
                self.waits.append(self.env.now - request.time)
    ```

    ```python title="docs/snippets/full/custom-resource-types/logged_packers_low_level.py:use"
    packers = LoggedPackers(env, "Shop", "packers")

    def pack_order(env, key):
        with packers.request() as request:
            yield request
            yield env.timeout(1.5)
            waited = packers.waits[-1]  # the wait that the class kept last
        env.publish_event(key, {"event_type": "order_packed", "waited": waited})
    ```

---

## Methods to Override

| You want to change | Do this |
|---|---|
| when a request is granted | override `_do_put(request)` |
| what a release gives back | override `_do_get(release)` |
| the order of the queue | set `PutQueue` to a class of yours, or to SimPy's `SortedQueue` |
| the request itself | set `request` to `BoundClass(MyRequest)`, with a subclass of `DynamicResourceRequest` |
| the release itself | the same with `release` and `DynamicRelease` |

- **Always call the method of the base class.** The readings and the breakdowns depend on it.
- Your `__init__` takes `*args, **kwargs` and passes them on.
- With a `PutQueue` of your own, there is no `queue_limit`.

[Share Work by Weight](../../how-to/modelling/share-by-weight.md) builds a useful one: customers share the packers in set parts.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/full/custom-resource-types/logged_packers.yaml"
        # A resource type of your own, which keeps how long each request waited. Its class is in
        # shop_logic.py, in the same folder.
        # Run it with: desflow run logged_packers.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        resources:
          # A subclass of ResourceBase that keeps how long each request waited
          packers: {current_cap: 1, max_cap: 4, type: !python shop_logic.LoggedPackers}

        services:
          packing: {dist: constant, value: 1.5 s}

        arrivals:
          orders: {dist: exponential, rate: 0.4, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            # A function that reads the waits of the class
            payload: !python shop_logic.packed

        run: {until: 1 min}
        ```

        ```python title="docs/snippets/full/custom-resource-types/shop_logic.py"
        """The resource class that logged_packers.yaml names. Keep the two files in one folder."""

        from desflow import ResourceBase


        class LoggedPackers(ResourceBase):
            """A resource that keeps how long each request waited before it was granted."""

            def __init__(self, *args, **kwargs):
                super().__init__(*args, **kwargs)
                self.waits = []

            def _do_put(self, request):
                super()._do_put(request)
                if request.triggered:  # the request was granted just now
                    self.waits.append(self.env.now - request.time)


        def packed(task_id, context):
            """The record of an order, with the wait that the class kept last."""
            waits = context.get_resource("packers").waits
            return {"event_type": "order_packed", "waited": waits[-1]}
        ```

    === "Builder"

        ```python title="docs/snippets/full/custom-resource-types/logged_packers.py"
        """A resource type of your own, which keeps how long each request waited.

        Run it with: python logged_packers.py
        """

        from desflow import ConsoleEgress, ResourceBase, SimulationContext


        class LoggedPackers(ResourceBase):
            """A resource that keeps how long each request waited before it was granted."""

            def __init__(self, *args, **kwargs):
                super().__init__(*args, **kwargs)
                self.waits = []

            def _do_put(self, request):
                super()._do_put(request)
                if request.triggered:  # the request was granted just now
                    self.waits.append(self.env.now - request.time)


        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_resource("packers", current_cap=1, max_cap=4, type=LoggedPackers)
        app.add_service("packing", dist="constant", value=1.5)
        app.add_arrival("orders", dist="exponential", rate=0.4, spawn="pack_order")


        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id, context):
            # The wait that the class kept last
            waits = context.get_resource("packers").waits
            return {"event_type": "order_packed", "waited": waits[-1]}


        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="1 min")
        ```

    === "Low-level"

        ```python title="docs/snippets/full/custom-resource-types/logged_packers_low_level.py"
        """A resource type of your own, which keeps how long each request waited.

        Run it with: python logged_packers_low_level.py
        """

        import itertools

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            ResourceBase,
            SimParameter,
            SimulationContext,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.4)},
            resources={"packers": CapacityConfig(current_cap=1, max_cap=4)},
        )


        class LoggedPackers(ResourceBase):
            """A resource that keeps how long each request waited before it was granted."""

            def __init__(self, *args, **kwargs):
                super().__init__(*args, **kwargs)
                self.waits = []

            def _do_put(self, request):
                super()._do_put(request)
                if request.triggered:  # the request was granted just now
                    self.waits.append(self.env.now - request.time)


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)

            packers = LoggedPackers(env, "Shop", "packers")

            def pack_order(env, key):
                with packers.request() as request:
                    yield request
                    yield env.timeout(1.5)
                    waited = packers.waits[-1]  # the wait that the class kept last
                env.publish_event(key, {"event_type": "order_packed", "waited": waited})


            def orders(env):
                gap = env.registry.get_config("Shop.arrival.orders")
                for number in itertools.count(1):
                    yield env.timeout(sampler.sample(gap))
                    env.process(pack_order(env, f"orders-{number}"))

            return [env.process(orders(env))]


        # The desflow commands read this context
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="1 min")
        ```
