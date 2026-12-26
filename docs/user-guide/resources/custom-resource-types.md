# Custom Resource Types

First come, first served does not fit every place. Perhaps you want to share the packers fairly between customers, or keep one free for emergencies. If [priority rules](priority-and-preemption.md#rank-the-line-by-an-expression) are not enough, write the rule in Python. This page is for people who know SimPy's resources.

---

## Write Your Own Resource

Make a subclass of `ResourceBase` and name it with `type`. It works like a subclass of SimPy's `Resource`, and its capacity still follows the parameters. This one notes how long each request waited:

=== "YAML"

    ```yaml title="docs/snippets/yaml/resources_custom.yaml:declare"
    resources:
      # A subclass of ResourceBase that keeps how long each request waited
      packers: {current_cap: 1, max_cap: 4, type: !python shop_logic.LoggedPackers}
    ```

    The class is in `shop_logic.py`, beside the blueprint:

    ```python title="docs/snippets/yaml/shop_logic.py:logged-packers"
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

    ```python title="docs/snippets/pages/custom_resources.py:builder"
    app = SimulationContext(sim_id="Shop", factor=0.0)
    app.add_resource("packers", current_cap=1, max_cap=4, type=LoggedPackers)
    ```

    The class is the one the Low-level tab shows.

=== "Low-level"

    ```python title="docs/snippets/pages/custom_resources.py:class"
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

    ```python title="docs/snippets/pages/custom_resources.py:low-level"
    env = DynamicRealtimeEnvironment(factor=0.0)
    env.registry.register_sim_parameter(
        SimParameter(
            sim_id="Shop", resources={"packers": CapacityConfig(current_cap=1, max_cap=4)}
        )
    )
    packers = LoggedPackers(env, "Shop", "packers")


    def order(env):
        with packers.request() as request:
            yield request
            yield env.timeout(2.0)
    ```

---

## What You Can Change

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
