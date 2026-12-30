# Custom Resource Types

A resource class of your own, written in Python, decides which request gets a unit. Use it when [priority rules](../resources-and-queues/priority-and-urgent-orders.md#rank-the-queue-by-an-expression) are not enough. It needs knowledge of SimPy's resources.

This page builds one that shares the packers between customers by weight. A priority queue cannot do that, because it serves no other order as long as a premium order waits. Here premium orders are served three times for each time of the others.

---

## Example: Share Work by Weight

### Choose the Weights

Tier 1 is premium and weighs 3. Tier 2 weighs 1:

```python title="docs/snippets/yaml/share_by_weight_logic.py:weights"
# Tier 1 is served three times for each time tier 2 is served
WEIGHTS = {1: 3, 2: 1}
```

### Order the Queue by Finish Tags

Every order that joins the queue gets a number, its **finish tag**, and the smallest tag goes first. The weights set how fast the numbers grow. A new order of a class gets the last tag of its class plus 1 divided by the weight. So the tags of tier 1 go up in steps of 1/3 and those of tier 2 in steps of 1, and three orders of tier 1 fit between two of tier 2.

- **Clock:** the queue remembers the tag that was served last. A new tag is never below it, so a class that had no orders for a time gets no extra turns.
- **Equal tags:** the older request goes first.

`ResourceBase` keeps its queue in `PutQueue`, and a request joins it with `append`. So the queue needs one method:

```python title="docs/snippets/yaml/share_by_weight_logic.py:queue"
class FinishTagQueue(list):
    """Waiting requests in the order of their finish tags, smallest first.

    A request's tag is where its class would finish it if every class had its share:
    the later of the queue's clock and the class's last tag, plus 1 divided by the
    class's weight. Equal tags leave in the order the requests arrived.
    """

    def __init__(self):
        super().__init__()
        self.clock = Fraction(0)  # the tag of the request granted last
        self.last = {}  # the last tag given to each class
        self.arrived = itertools.count()

    def append(self, request):
        tier = request.priority  # set by `priority: attr.tier`, not by _rank
        start = max(self.clock, self.last.get(tier, Fraction(0)))
        tag = start + Fraction(1, WEIGHTS[tier])
        self.last[tier] = tag
        request.tag = (tag, next(self.arrived))
        bisect.insort(self, request, key=lambda waiting: waiting.tag)

    def pop(self, index=-1):
        request = super().pop(index)
        self.clock = request.tag[0]  # a grant moves the clock to its tag
        return request
```

The tier of an order is its `priority`, which the task sets. The tags are fractions, so that equal ones really are equal. The shares are right when each order takes about the same time, as here, where each takes 1 second.

### Make the Resource

Make a resource that uses the queue. This one also writes down the tier of each order it serves, so that you can check it:

```python title="docs/snippets/yaml/share_by_weight_logic.py:resource"
class WeightedPackers(ResourceBase):
    """A resource that grants its units by weight and keeps the tier of each grant."""

    PutQueue = FinishTagQueue

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.granted = []

    def _do_put(self, request):
        super()._do_put(request)
        if request.triggered:  # the request was granted just now
            self.granted.append(request.priority)
```

### Use the Resource

Give the resource your `type`, and set `queue: priority`. Without that setting a task may not have a priority. The order itself comes from your queue.

=== "YAML"

    ```yaml title="docs/snippets/yaml/share_by_weight.yaml:resource"
    resources:
      # queue: priority lets a task set a priority; the class orders the waiting requests
      # itself
      packers:
        current_cap: 1
        max_cap: 4
        queue: priority
        type: !python share_by_weight_logic.WeightedPackers
    ```

    The class is in `share_by_weight_logic.py`, beside the blueprint. The task takes the tier from the order's attributes:

    ```yaml title="docs/snippets/yaml/share_by_weight.yaml:task"
    tasks:
      pack_order:
        service: packing
        resource: packers
        priority: attr.tier  # the tier of the order is the class of its request
        payload: {event_type: order_packed}
    ```

    The nine orders arrive at time 0, from `share_by_weight_orders.csv`, one row each:

    ```csv title="docs/snippets/yaml/share_by_weight_orders.csv"
    time,tier
    0,2
    0,1
    0,1
    0,1
    0,1
    0,1
    0,1
    0,2
    0,2
    ```

=== "Builder"

    ```python title="docs/snippets/guides/share_by_weight.py:builder"
    app = (
        SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        .add_service("packing", dist="constant", value=1.0)
        .add_arrival_replay(
            "orders", [{"time": 0, "tier": tier} for tier in TIERS], fields=["tier"]
        )
    )
    # queue="priority" lets a task set a priority; the class orders the waiting requests itself
    app.add_resource(
        "packers", current_cap=1, max_cap=4, queue="priority", type=WeightedPackers
    )

    # The tier of the order is the class of its request
    @app.task(
        service_id="packing",
        resource_id="packers",
        priority=lambda task_id, attributes: attributes["tier"],
    )
    def pack_order(task_id: int):
        return {"event_type": "order_packed"}

    @app.arrival_loop("orders")
    def order_generator(context: SimulationContext):
        task_id = 0
        while True:
            order = yield context.wait_for_arrival("orders")
            context.spawn(pack_order(task_id, entity=order))
            task_id += 1
    ```

    The class is the one the YAML tab shows.

=== "Low-level"

    ```python title="docs/snippets/guides/share_by_weight_low_level.py:low-level"
    env = DynamicRealtimeEnvironment(factor=0.0)
    env.registry.register_sim_parameter(
        SimParameter(
            sim_id="Shop",
            service={"packing": DistributionConfig(dist="constant", value=1.0)},
            resources={"packers": CapacityConfig(current_cap=1, max_cap=4)},
        )
    )
    packers = WeightedPackers(env, "Shop", "packers", queue="priority")

    def order(env, tier):
        # The tier is the priority of the request
        with packers.request(priority=tier) as request:
            yield request
            yield env.timeout(1.0)

    for tier in TIERS:
        env.process(order(env, tier))
    ```

    The class is the one the YAML tab shows.

### Read the Order of Service

Look at the tags the queue gives the orders, on a line from 1 to 3:

![Finish tags on a line: the first order, tier 2, gets tag 1 and is granted at once; tier 1, of weight 3, then gets tags 4/3, 5/3, 2, 7/3, 8/3 and 3; tier 2, of weight 1, gets 2 and 3; smallest tag first, tier 1 first on a tie, grants 1, 1, 1, 2, 1, 1, 1, 2](../../assets/diagrams/finish-tags.png)

The first order is tier 2. The packer is free, so it is served at once. After it the packer serves **1, 1, 1, 2, 1, 1, 1, 2**: three of tier 1 for each of tier 2. In the order of arrival it would be 1, 1, 1, 1, 1, 1, 2, 2, and the two orders of tier 2 would be last.

`python share_by_weight.py` prints the served tiers for YAML and the Builder, and `python share_by_weight_low_level.py` for the low-level form.

Three limits of this small queue:

- An order that leaves the queue early keeps its tag, so its class loses that turn.
- A tier that is not in `WEIGHTS` raises `KeyError`.
- Do not set `preempt`. It goes by the tier alone, and would take the packer away from tier 2 whatever the weights say.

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

---

## Full Files

Every form uses the class in `share_by_weight_logic.py` unchanged. Put it, the blueprint and the orders file in one folder with the scripts, and run them from there.

??? example "Full files"

    ```python title="docs/snippets/yaml/share_by_weight_logic.py"
    """Python for share_by_weight.yaml: a packer that shares its time between classes by
    weight, as the Share Work by Weight guide builds it."""

    import bisect
    import itertools
    from fractions import Fraction

    from desflow import ResourceBase

    # Tier 1 is served three times for each time tier 2 is served
    WEIGHTS = {1: 3, 2: 1}


    class FinishTagQueue(list):
        """Waiting requests in the order of their finish tags, smallest first.

        A request's tag is where its class would finish it if every class had its share:
        the later of the queue's clock and the class's last tag, plus 1 divided by the
        class's weight. Equal tags leave in the order the requests arrived.
        """

        def __init__(self):
            super().__init__()
            self.clock = Fraction(0)  # the tag of the request granted last
            self.last = {}  # the last tag given to each class
            self.arrived = itertools.count()

        def append(self, request):
            tier = request.priority  # set by `priority: attr.tier`, not by _rank
            start = max(self.clock, self.last.get(tier, Fraction(0)))
            tag = start + Fraction(1, WEIGHTS[tier])
            self.last[tier] = tag
            request.tag = (tag, next(self.arrived))
            bisect.insort(self, request, key=lambda waiting: waiting.tag)

        def pop(self, index=-1):
            request = super().pop(index)
            self.clock = request.tag[0]  # a grant moves the clock to its tag
            return request


    class WeightedPackers(ResourceBase):
        """A resource that grants its units by weight and keeps the tier of each grant."""

        PutQueue = FinishTagQueue

        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.granted = []

        def _do_put(self, request):
            super()._do_put(request)
            if request.triggered:  # the request was granted just now
                self.granted.append(request.priority)


    ```

    === "YAML"

        ```yaml title="docs/snippets/yaml/share_by_weight.yaml"
        # The Share Work by Weight guide: one packer shared between two tiers of orders by
        # weight. Run it with: desflow run share_by_weight.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        resources:
          # queue: priority lets a task set a priority; the class orders the waiting requests
          # itself
          packers:
            current_cap: 1
            max_cap: 4
            queue: priority
            type: !python share_by_weight_logic.WeightedPackers

        services:
          packing: {dist: constant, value: 1 s}

        # Nine orders at time 0, each with a tier
        arrivals:
          orders:
            replay: {path: share_by_weight_orders.csv, time: time, unit: s}
            spawn: pack_order

        tasks:
          pack_order:
            service: packing
            resource: packers
            priority: attr.tier  # the tier of the order is the class of its request
            payload: {event_type: order_packed}

        egress:
          - {type: Console}

        run: {until: 20 s}
        ```

        ```csv title="docs/snippets/yaml/share_by_weight_orders.csv"
        time,tier
        0,2
        0,1
        0,1
        0,1
        0,1
        0,1
        0,1
        0,2
        0,2
        ```

    === "Builder"

        ```python title="docs/snippets/guides/share_by_weight.py"
        """Share Work by Weight: one packer shared between two tiers of orders, 3 to 1.

        Nine orders arrive at time 0: the first is tier 2, then six of tier 1, then two more
        of tier 2. The first takes the packer and the rest wait. The packer grants the
        waiting orders by weight, three of tier 1 for each of tier 2. `builder_form` runs
        the shop with the builder and `yaml_form` runs share_by_weight.yaml, which loads as
        a context; share_by_weight_low_level.py is the low-level API. Each returns the tier
        of each order in the order the packer granted them.
        """

        import logging
        import sys
        from pathlib import Path

        from desflow import SimulationContext

        HERE = Path(__file__).resolve().parent
        sys.path.insert(0, str(HERE))  # share_by_weight_logic.py is beside the blueprint
        from share_by_weight_logic import WeightedPackers  # noqa: E402

        logging.basicConfig(
            level=logging.WARNING, format="%(levelname)s [%(asctime)s] %(message)s"
        )
        # The tier of each order, in the order the orders arrive
        TIERS = [2, 1, 1, 1, 1, 1, 1, 2, 2]


        def yaml_form():
            """The blueprint beside the class."""
            app = SimulationContext.from_yaml(HERE / "share_by_weight.yaml")
            app.run()
            return app.get_resource("packers").granted


        def builder_form():
            """The same shop with the builder."""
            app = (
                SimulationContext(sim_id="Shop", factor=0, random_seed=42)
                .add_service("packing", dist="constant", value=1.0)
                .add_arrival_replay(
                    "orders", [{"time": 0, "tier": tier} for tier in TIERS], fields=["tier"]
                )
            )
            # queue="priority" lets a task set a priority; the class orders the waiting requests itself
            app.add_resource(
                "packers", current_cap=1, max_cap=4, queue="priority", type=WeightedPackers
            )

            # The tier of the order is the class of its request
            @app.task(
                service_id="packing",
                resource_id="packers",
                priority=lambda task_id, attributes: attributes["tier"],
            )
            def pack_order(task_id: int):
                return {"event_type": "order_packed"}

            @app.arrival_loop("orders")
            def order_generator(context: SimulationContext):
                task_id = 0
                while True:
                    order = yield context.wait_for_arrival("orders")
                    context.spawn(pack_order(task_id, entity=order))
                    task_id += 1

            app.run(until=20)
            return app.get_resource("packers").granted


        if __name__ == "__main__":
            for form in (yaml_form, builder_form):
                print(f"{form.__name__:15} {form()}")
        ```

    === "Low-level"

        ```python title="docs/snippets/guides/share_by_weight_low_level.py"
        """Share Work by Weight, low-level API: one packer shared between two tiers of
        orders, 3 to 1.

        The low-level version of share_by_weight.py: nine orders at time 0, the first of
        tier 2, then six of tier 1, then two more of tier 2. `low_level_form` returns the
        tier of each order in the order the packer granted them.
        """

        import logging
        import sys
        from pathlib import Path

        from desflow import (
            CapacityConfig,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            SimParameter,
        )

        HERE = Path(__file__).resolve().parent
        sys.path.insert(0, str(HERE))  # share_by_weight_logic.py is beside the blueprint
        from share_by_weight_logic import WeightedPackers  # noqa: E402

        logging.basicConfig(
            level=logging.WARNING, format="%(levelname)s [%(asctime)s] %(message)s"
        )
        # The tier of each order, in the order the orders arrive
        TIERS = [2, 1, 1, 1, 1, 1, 1, 2, 2]


        def low_level_form():
            """The same shop with the environment and the resource."""
            env = DynamicRealtimeEnvironment(factor=0.0)
            env.registry.register_sim_parameter(
                SimParameter(
                    sim_id="Shop",
                    service={"packing": DistributionConfig(dist="constant", value=1.0)},
                    resources={"packers": CapacityConfig(current_cap=1, max_cap=4)},
                )
            )
            packers = WeightedPackers(env, "Shop", "packers", queue="priority")

            def order(env, tier):
                # The tier is the priority of the request
                with packers.request(priority=tier) as request:
                    yield request
                    yield env.timeout(1.0)

            for tier in TIERS:
                env.process(order(env, tier))
            env.run(until=20)
            return packers.granted


        if __name__ == "__main__":
            print(f"{'low_level_form':15} {low_level_form()}")
        ```
