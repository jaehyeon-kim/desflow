# Units and Queues

A **resource** has a number of units and a queue. An order requests a unit, waits while all are busy, holds one while it is served, and releases it. This page covers the number of units, the order and limit of the queue, and capacity changes during a run.

---

## Declare a Resource

=== "YAML"

    ```yaml title="docs/snippets/full/units-and-queues/queue_order.yaml:queue-order"
    resources:
      # fifo (the default), lifo or priority; priority serves the lowest number first,
      # and equal priorities first in, first out
      packers: {current_cap: 1, max_cap: 4, queue: priority}
    ```

=== "Builder"

    ```python title="docs/snippets/full/units-and-queues/queue_order.py:declare"
    app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
    # fifo (the default), lifo or priority
    app.add_resource("packers", current_cap=1, max_cap=4, queue="priority")
    ```

=== "Low-level"

    ```python title="docs/snippets/full/units-and-queues/queue_order_low_level.py:resource"
    # Capacity from the registry: 1. The queue is fifo (the default), lifo or priority
    packers = DynamicResource(env, "Shop", "packers", queue="priority")

    def pack_order(env, key, tier):
        with packers.request(priority=tier) as request:
            yield request  # waits until a unit is free
            yield env.timeout(1.5)  # holds the unit for 1.5 s
        # leaving the with block releases the unit
        env.publish_event(key, {"event_type": "order_packed"})
        env.process(check_order(env, key))
    ```

    `packers.request()` is an event that happens when a unit is granted, and leaving the `with` block gives the unit back. A request whose `with` block is left before it is granted, for example after a timeout, is cancelled and never takes a unit.

`current_cap` is how many there are now. `max_cap` is the most there can ever be, for example to add units during the run. Leave both out for a single unit, and write `current_cap: .inf` for no limit.

For units with names, different speeds or different skills, see [Worker Skills, Speeds and Hours](named-units.md).

---

## Queue Order

`queue` sets the order in which entities are served:

| Value | Served first |
|---|---|
| `fifo` | the oldest request. This is the default |
| `lifo` | the newest request |
| `priority` | the request with the lowest [priority](priority-and-preemption.md) number |

Four orders wait for one bench, and two of them are express:

![Four requests join in the order orders-1, express-1, orders-2, express-2. fifo serves them in that order; lifo serves express-2, orders-2, express-1, orders-1; priority serves express-1 and express-2 first, then orders-1 and orders-2](../../assets/diagrams/queue-order.png)

=== "YAML"

    `queue` sits beside the capacity:

    ```yaml title="docs/snippets/full/units-and-queues/queue_order.yaml:queue"
    # The newest order is served first
    benches: {current_cap: 1, queue: lifo}
    ```

=== "Builder"

    ```python title="docs/snippets/full/units-and-queues/queue_order.py:queue"
    # The newest order is served first
    app.add_resource("benches", current_cap=1, queue="lifo")
    ```

=== "Low-level"

    ```python title="docs/snippets/full/units-and-queues/queue_order_low_level.py:served-order"
    def served_order(queue):
        """Four requests join while the only bench is busy; returns who is served when."""
        env = DynamicRealtimeEnvironment(factor=0.0)
        env.registry.register_sim_parameter(
            SimParameter(
                sim_id="Shop",
                resources={"benches": CapacityConfig(current_cap=1, max_cap=1)},
            )
        )
        bench = DynamicResource(env, "Shop", "benches", queue=queue)
        served = []

        def use(name, priority, after=0.0):
            yield env.timeout(after)
            # The priority counts only under the priority order
            with bench.request(priority=priority) as request:
                yield request
                served.append(name)
                yield env.timeout(1.0)

        env.process(use("first", 1))  # takes the bench at once
        for name, priority in [
            ("orders-1", 1),
            ("express-1", 0),
            ("orders-2", 1),
            ("express-2", 0),
        ]:
            env.process(use(name, priority, after=0.1))  # all join while it is busy
        env.run(until=10)
        return served[1:]


    def print_served_orders():
        for queue in ("fifo", "lifo", "priority"):
            print(f"{queue:<8} {', '.join(served_order(queue))}")
    ```

<!-- records: resources-printed -->
```text
fifo     orders-1, express-1, orders-2, express-2
lifo     express-2, orders-2, express-1, orders-1
priority express-1, express-2, orders-1, orders-2
```

**With `priority`, a request may wait for ever.** If express orders alone keep the packers busy, a normal order is never served.

**A queue that only grows** has more work than its units can do. [`desflow explain`](../../cli/explain.md) shows this before a run, with the number of units that is enough.

---

## Queue Limit

`queue_limit` sets how many requests may wait. Here three can wait for the packers, and the benches have no limit at all:

=== "YAML"

    ```yaml title="docs/snippets/full/units-and-queues/queue_limit.yaml:declare"
    resources:
      # No capacity: one unit. At most 3 requests wait; a fourth is refused.
      packers: {queue_limit: 3}
      # No limit: every request is granted at once
      benches: {current_cap: .inf}
    ```

=== "Builder"

    ```python title="docs/snippets/full/units-and-queues/queue_limit.py:limits"
    # No capacity: one unit. At most 3 requests wait; a fourth is refused
    app.add_resource("packers", queue_limit=3)
    # No limit: every request is granted at once
    app.add_resource("benches", current_cap=float("inf"))
    ```

=== "Low-level"

    ```python title="docs/snippets/full/units-and-queues/queue_limit_low_level.py:limits"
    # At most 3 requests wait; a fourth is refused
    packers = DynamicResource(env, "Shop", "packers", queue_limit=3)
    ```

An order that finds the queue full does not join it. It publishes `balked` and goes to the task in `on_balk`, or leaves. [Reneging](../tasks-and-processes/tasks.md#reneging) shows other ways to leave. In the low-level API, `request()` raises `QueueFull`.

The limit can change during the run. A smaller limit removes no request that already waits.

**The limit comes first,** before priority and preemption:

- An urgent order that finds the queue full is refused, also when it could take the unit from another order at once.
- An order that loses its unit, by a [breakdown](../../how-to/modelling/breakdowns.md) or to an urgent order, has to queue again. If the queue is full, it publishes `balked` and leaves.

---

## Read the Queue and Users

Conditions read `queue.<name>`, how many wait, and `users.<name>`, how many are being served. Here `balk` turns an order away, and `wait` holds a task back until something is true:

=== "YAML"

    ```yaml title="docs/snippets/full/units-and-queues/queue_limit.yaml:conditions"
    tasks:
      pack_order:
        service: packing
        resource: packers
        # Turn an order away when two are waiting already
        balk: queue.packers >= 2
        payload: {event_type: order_packed}
      close_up:
        # Wait until nobody holds a packer
        wait: {condition: users.packers < 1}
        payload: {event_type: packers_idle}
    ```

=== "Builder"

    `context.get_resource("packers")` returns the running `DynamicResource`. Its `count` is the number of units held. `users` lists the requests that hold them, in the order of their grants. `queue` lists the waiting requests in the order they will be served, so `queue[0]` is served next. A request has `usage_since`, the time it was granted its unit, and `proc`, the process that made it. A task's process has the task's name.

    ```python title="docs/snippets/full/units-and-queues/queue_limit.py:look"
    def look(context):
        """A process of the model: reads the packers every 30 seconds."""
        packers = context.get_resource("packers")
        while True:
            yield context.env.timeout(30)
            # The tasks holding a unit
            held = [request.proc.name for request in packers.users]
            print(packers.count, "held,", len(packers.queue), "waiting:", held)


    app.add_process(look)
    ```

=== "Low-level"

    ```python title="docs/snippets/full/units-and-queues/queue_limit_low_level.py:conditions"
    def pack_order(env, key):
        # Turn an order away when two are waiting already
        if len(packers.queue) >= 2:
            env.publish_event(key, {"status": "balked"})
            return
        with packers.request() as request:
            yield request
            yield env.timeout(1.5)
        env.publish_event(key, {"event_type": "order_packed"})

    def close_up(env, key):
        # Wait until nobody holds a packer
        if packers.users:
            yield packers.when_idle()
        env.publish_event(key, {"event_type": "packers_idle"})
    ```

---

## Change the Capacity During a Run

Change `current_cap`, and the resource follows at once. No service in progress is stopped.

- **More packers:** waiting orders are served at once.
- **Fewer packers:** the busy ones finish their order first. No new order starts until enough have finished.

Here 5 packers become 2 while 4 are busy:

![Capacity drops from 5 to 2 with 4 units busy: the free unit is gone, two units are owed and are not handed on as tasks finish, and only then does a waiting task start](../../assets/diagrams/resource-shrink.gif)

=== "YAML"

    A step of a [scenario](../live-runs-and-connectors/scenarios.md#write-a-scenario) changes it at a set time:

    ```yaml title="docs/snippets/full/units-and-queues/capacity_change.yaml:capacity"
    scenario:
      # Two packers from 5 seconds on
      - {at: 5, path: Shop.resources.packers.current_cap, value: 2}
    ```

=== "Builder"

    ```python title="docs/snippets/full/units-and-queues/capacity_change.py:capacity"
    # Two packers from 5 seconds on
    app.add_step(5, path="Shop.resources.packers.current_cap", value=2)
    ```

=== "Low-level"

    ```python title="docs/snippets/full/units-and-queues/capacity_change_low_level.py:capacity"
    def capacity_drop(env):
        """Takes 3 of 5 packers off the floor at t=5 s. Orders being packed are not stopped."""
        yield env.timeout(5.0)
        env.registry.update("Shop.resources.packers.current_cap", 2)
        yield env.timeout(0.1)  # the resource applies the change in its own process
        print(f"capacity {packers.capacity}, in use {packers.in_use}")
    ```

<!-- records: resources-shrink -->
```text
capacity 2, in use 4
```

For a moment more packers are in use than there are, and the utilisation is above 100%. That is right: two of them finish their last order.

A number above `max_cap` or below 0 is set to the nearest that is allowed, with a warning. While a machine is under repair, the change waits until the repair is done.

---

## Several Resources of One Kind

`family: true` makes several resources from one entry, each with a queue of its own. Here they are three benches:

=== "YAML"

    ```yaml title="docs/snippets/full/units-and-queues/capacity_change.yaml:benches"
    resources:
      # Three benches, bench[0] to bench[2], each an ordinary resource of one unit
      bench: {family: true, members: 3, current_cap: 1}
    ```

=== "Builder"

    ```python title="docs/snippets/full/units-and-queues/capacity_change.py:benches"
    # Three benches, bench[0] to bench[2], each an ordinary resource of one unit
    app.add_resource("bench", family=True, members=3, current_cap=1)
    ```

=== "Low-level"

    ```python title="docs/snippets/full/units-and-queues/capacity_change_low_level.py:benches"
    # Three benches, each an ordinary resource of one unit with its own line
    benches = [DynamicResource(env, "Shop", f"bench[{n}]") for n in range(3)]

    def check(env, key):
        # The bench with the fewest users and waiting requests
        bench = min(benches, key=lambda one: one.in_use + len(one.queue))
        with bench.request() as request:
            yield request
            yield env.timeout(4)
        env.publish_event(key, {"event_type": "checked"})
    ```

Each is an ordinary resource with a name such as `bench[2]`. Without `members`, a bench is made when it is first used. Parameters have the name in their path, such as `Shop.resources.bench[2].current_cap`. [Pick a Member of a Family](../tasks-and-processes/advanced-waiting.md#pick-a-member-of-a-family) shows how an order goes to the shortest line.

---

## Parameters and Readings

These you can change during a run, as [Change Values During a Run](../live-runs-and-connectors/live-parameters.md) shows:

| Path | What it is |
|---|---|
| `<sim_id>.resources.<name>.current_cap` | how many there are |
| `<sim_id>.resources.<name>.max_cap` | the most there can be |
| `<sim_id>.resources.<name>.queue_limit` | how many may wait, or `null` for no limit |

And these every resource reports, if you switch the [statistics](../results/statistics.md) on, such as `Shop.stats.resources.packers.utilization`:

| Reading | What it is |
|---|---|
| `capacity` | how many there are, or `null` without a limit |
| `in_use` | how many are busy |
| `queue_length` | how many orders wait |
| `utilization` | the busy ones in percent |

A resource that breaks down also has `down`, which is 1 during a repair. [Built-in Statistics](../results/statistics.md) lists more.

---

## Order of Grants

The order of events at the same moment is SimPy's:

![A task's request joins the queue, ranked by queue order and a sequence number; it is granted, moving to users, when a unit is free and it is at the head. A release creates a release event, which grants the head of the queue when it is processed. The registry's current_cap and max_cap set how many users there can be](../../assets/diagrams/resource-grant.png)

A free unit goes to the first in the queue. When a unit is given back, the next order gets it one event later, at the same time on the clock. So an order whose patience ends at that very moment may still leave.

In the low-level API you can cancel and release by hand:

```python title="docs/snippets/full/units-and-queues/queue_order_low_level.py:cancel"
held = packers.request()  # granted at once: the packer was free
waiting = packers.request()  # waits behind it

waiting.cancel()  # leaves the queue at once; it is never granted
held.cancel()  # granted already, so this releases nothing, as in SimPy
assert packers.in_use == 1 and packers.queue == []

released = packers.release(held)  # gives the packer back
assert released.request is held  # the release is an event that holds its request
packers.release(held)  # a second release does nothing
```

Cancelling a request that was already granted does nothing. Releasing twice does nothing either. A `with` block does both for you.

**SimPy and desflow.** SimPy fixes the capacity of a resource when you make it. desflow has its own class, `DynamicResource`, so that the capacity can change and the order can be chosen. `request()` and the `with` block are the same, so SimPy code works as it is.

**Names.** Resources, stores, containers and signals share one set of names. A name has no dot and no space.

---

## Full Files

??? example "Queue Order"

    === "YAML"

        ```yaml title="docs/snippets/full/units-and-queues/queue_order.yaml"
        # Queue order: the packers serve express orders first, and the bench where each order is
        # checked serves the newest one first.
        # Run it with: desflow run queue_order.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        resources:
          # fifo (the default), lifo or priority; priority serves the lowest number first,
          # and equal priorities first in, first out
          packers: {current_cap: 1, max_cap: 4, queue: priority}
          # The newest order is served first
          benches: {current_cap: 1, queue: lifo}

        services:
          packing: {dist: constant, value: 1.5 s}
          checking: {dist: constant, value: 2 s}

        arrivals:
          orders:
            dist: exponential
            rate: 0.4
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
            priority: attr.tier
            payload: {event_type: order_packed}
            next: check_order
          check_order:
            service: checking
            resource: benches
            payload: {event_type: order_checked}

        run: {until: 1 min}
        ```

    === "Builder"

        ```python title="docs/snippets/full/units-and-queues/queue_order.py"
        """Queue order: the packers serve express orders first, and the bench where each order is
        checked serves the newest one first.

        Run it with: python queue_order.py
        """

        from desflow import ConsoleEgress, SimulationContext

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        # fifo (the default), lifo or priority
        app.add_resource("packers", current_cap=1, max_cap=4, queue="priority")
        # The newest order is served first
        app.add_resource("benches", current_cap=1, queue="lifo")
        app.add_service("packing", dist="constant", value=1.5)
        app.add_service("checking", dist="constant", value=2)
        app.add_arrival(
            "orders", dist="exponential", rate=0.4, spawn="pack_order", attributes={"tier": 2}
        )
        app.add_arrival(
            "express", dist="exponential", rate=0.1, spawn="pack_order", attributes={"tier": 1}
        )


        @app.task(
            service_id="packing",
            resource_id="packers",
            priority="attr.tier",
            next="check_order",
        )
        def pack_order(task_id):
            return {"event_type": "order_packed"}


        @app.task(service_id="checking", resource_id="benches")
        def check_order(task_id):
            return {"event_type": "order_checked"}


        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="1 min")
        ```

    === "Low-level"

        ```python title="docs/snippets/full/units-and-queues/queue_order_low_level.py"
        """Queue order: the packers serve express orders first, and the bench where each order is
        checked serves the newest one first.

        After the run it prints the order in which each kind of queue serves the same four orders.

        Run it with: python queue_order_low_level.py
        """

        import itertools

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            SimParameter,
            SimulationContext,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={
                "orders": DistributionConfig(dist="exponential", rate=0.4),
                "express": DistributionConfig(dist="exponential", rate=0.1),
            },
            resources={
                "packers": CapacityConfig(current_cap=1, max_cap=4),
                "benches": CapacityConfig(current_cap=1, max_cap=1),
            },
        )


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)

            # Capacity from the registry: 1. The queue is fifo (the default), lifo or priority
            packers = DynamicResource(env, "Shop", "packers", queue="priority")

            def pack_order(env, key, tier):
                with packers.request(priority=tier) as request:
                    yield request  # waits until a unit is free
                    yield env.timeout(1.5)  # holds the unit for 1.5 s
                # leaving the with block releases the unit
                env.publish_event(key, {"event_type": "order_packed"})
                env.process(check_order(env, key))


            # The newest order is served first
            benches = DynamicResource(env, "Shop", "benches", queue="lifo")

            def check_order(env, key):
                with benches.request() as request:
                    yield request
                    yield env.timeout(2)
                env.publish_event(key, {"event_type": "order_checked"})

            def arrivals(env, name, tier):
                gap = env.registry.get_config(f"Shop.arrival.{name}")
                for number in itertools.count(1):
                    yield env.timeout(sampler.sample(gap))
                    env.process(pack_order(env, f"{name}-{number}", tier))

            cancel_and_release(packers)
            return [
                env.process(arrivals(env, "orders", tier=2)),
                env.process(arrivals(env, "express", tier=1)),
            ]


        def cancel_and_release(packers):
            """Takes the packer and gives it back by hand, before the first order comes."""
            held = packers.request()  # granted at once: the packer was free
            waiting = packers.request()  # waits behind it

            waiting.cancel()  # leaves the queue at once; it is never granted
            held.cancel()  # granted already, so this releases nothing, as in SimPy
            assert packers.in_use == 1 and packers.queue == []

            released = packers.release(held)  # gives the packer back
            assert released.request is held  # the release is an event that holds its request
            packers.release(held)  # a second release does nothing


        def served_order(queue):
            """Four requests join while the only bench is busy; returns who is served when."""
            env = DynamicRealtimeEnvironment(factor=0.0)
            env.registry.register_sim_parameter(
                SimParameter(
                    sim_id="Shop",
                    resources={"benches": CapacityConfig(current_cap=1, max_cap=1)},
                )
            )
            bench = DynamicResource(env, "Shop", "benches", queue=queue)
            served = []

            def use(name, priority, after=0.0):
                yield env.timeout(after)
                # The priority counts only under the priority order
                with bench.request(priority=priority) as request:
                    yield request
                    served.append(name)
                    yield env.timeout(1.0)

            env.process(use("first", 1))  # takes the bench at once
            for name, priority in [
                ("orders-1", 1),
                ("express-1", 0),
                ("orders-2", 1),
                ("express-2", 0),
            ]:
                env.process(use(name, priority, after=0.1))  # all join while it is busy
            env.run(until=10)
            return served[1:]


        def print_served_orders():
            for queue in ("fifo", "lifo", "priority"):
                print(f"{queue:<8} {', '.join(served_order(queue))}")


        # The desflow commands read this context
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="1 min")
            print_served_orders()
        ```

??? example "Queue Limit"

    === "YAML"

        ```yaml title="docs/snippets/full/units-and-queues/queue_limit.yaml"
        # Queue limit: a waiting line with a limit, and conditions that read how many units are
        # held and how many orders wait.
        # Run it with: desflow run queue_limit.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        resources:
          # No capacity: one unit. At most 3 requests wait; a fourth is refused.
          packers: {queue_limit: 3}
          # No limit: every request is granted at once
          benches: {current_cap: .inf}

        services:
          packing: {dist: constant, value: 1.5 s}
          wrapping: {dist: constant, value: 1 s}

        arrivals:
          orders: {dist: exponential, rate: 0.7, spawn: pack_order}
          gifts: {dist: exponential, rate: 0.2, spawn: pack_gift}
          checks: {dist: constant, value: 20 s, spawn: close_up}

        tasks:
          pack_order:
            service: packing
            resource: packers
            # Turn an order away when two are waiting already
            balk: queue.packers >= 2
            payload: {event_type: order_packed}
          close_up:
            # Wait until nobody holds a packer
            wait: {condition: users.packers < 1}
            payload: {event_type: packers_idle}
          pack_gift:
            # No balk: a gift is refused only when three are waiting already
            service: packing
            resource: packers
            payload: {event_type: gift_packed}
            next: wrap_gift
          wrap_gift:
            service: wrapping
            resource: benches
            payload: {event_type: gift_wrapped}

        run: {until: 1 min}
        ```

    === "Builder"

        ```python title="docs/snippets/full/units-and-queues/queue_limit.py"
        """Queue limit: a waiting line with a limit, and conditions that read how many units are
        held and how many orders wait.

        A process also prints who holds the packer every 30 seconds.

        Run it with: python queue_limit.py
        """

        from desflow import ConsoleEgress, SimulationContext, Wait

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        # No capacity: one unit. At most 3 requests wait; a fourth is refused
        app.add_resource("packers", queue_limit=3)
        # No limit: every request is granted at once
        app.add_resource("benches", current_cap=float("inf"))
        app.add_service("packing", dist="constant", value=1.5)
        app.add_service("wrapping", dist="constant", value=1)
        app.add_arrival("orders", dist="exponential", rate=0.7, spawn="pack_order")
        app.add_arrival("gifts", dist="exponential", rate=0.2, spawn="pack_gift")
        app.add_arrival("checks", dist="constant", value=20, spawn="close_up")


        # Turn an order away when two are waiting already
        @app.task(service_id="packing", resource_id="packers", balk="queue.packers >= 2")
        def pack_order(task_id):
            return {"event_type": "order_packed"}


        # Wait until nobody holds a packer
        @app.task(wait=Wait(condition="users.packers < 1"))
        def close_up(task_id):
            return {"event_type": "packers_idle"}


        # No balk: a gift is refused only when three are waiting already
        @app.task(service_id="packing", resource_id="packers", next="wrap_gift")
        def pack_gift(task_id):
            return {"event_type": "gift_packed"}


        @app.task(service_id="wrapping", resource_id="benches")
        def wrap_gift(task_id):
            return {"event_type": "gift_wrapped"}


        def look(context):
            """A process of the model: reads the packers every 30 seconds."""
            packers = context.get_resource("packers")
            while True:
                yield context.env.timeout(30)
                # The tasks holding a unit
                held = [request.proc.name for request in packers.users]
                print(packers.count, "held,", len(packers.queue), "waiting:", held)


        app.add_process(look)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="1 min")
        ```

    === "Low-level"

        ```python title="docs/snippets/full/units-and-queues/queue_limit_low_level.py"
        """Queue limit: a waiting line with a limit, and code that reads how many units are held
        and how many orders wait.

        A process also prints who holds the packer every 30 seconds.

        Run it with: python queue_limit_low_level.py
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
        from desflow.resources import QueueFull

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={
                "orders": DistributionConfig(dist="exponential", rate=0.7),
                "gifts": DistributionConfig(dist="exponential", rate=0.2),
                "checks": DistributionConfig(dist="constant", value=20),
            },
            resources={"packers": CapacityConfig(current_cap=1, max_cap=1)},
        )


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its processes."""
            env.registry.register_sim_parameter(PARAMS)

            # At most 3 requests wait; a fourth is refused
            packers = DynamicResource(env, "Shop", "packers", queue_limit=3)

            def pack_order(env, key):
                # Turn an order away when two are waiting already
                if len(packers.queue) >= 2:
                    env.publish_event(key, {"status": "balked"})
                    return
                with packers.request() as request:
                    yield request
                    yield env.timeout(1.5)
                env.publish_event(key, {"event_type": "order_packed"})

            def close_up(env, key):
                # Wait until nobody holds a packer
                if packers.users:
                    yield packers.when_idle()
                env.publish_event(key, {"event_type": "packers_idle"})


            def pack_gift(env, key):
                try:
                    request = packers.request()
                except QueueFull:  # three are waiting already
                    env.publish_event(key, {"status": "balked"})
                    return
                with request:
                    yield request
                    yield env.timeout(1.5)
                env.publish_event(key, {"event_type": "gift_packed"})
                # There is always a free bench, so wrapping needs no resource
                yield env.timeout(1)
                env.publish_event(key, {"event_type": "gift_wrapped"})

            def arrivals(env, name, task):
                gap = env.registry.get_config(f"Shop.arrival.{name}")
                for number in itertools.count(1):
                    yield env.timeout(sampler.sample(gap))
                    env.process(task(env, f"{name}-{number}"))

            def look(env):
                """Reads the packers every 30 seconds."""
                while True:
                    yield env.timeout(30)
                    # The processes holding a unit
                    held = [request.proc.name for request in packers.users]
                    print(packers.count, "held,", len(packers.queue), "waiting:", held)


            return [
                env.process(arrivals(env, "orders", pack_order)),
                env.process(arrivals(env, "gifts", pack_gift)),
                env.process(arrivals(env, "checks", close_up)),
                env.process(look(env)),
            ]


        # The desflow commands read this context
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="1 min")
        ```

??? example "Change the Capacity During a Run"

    === "YAML"

        ```yaml title="docs/snippets/full/units-and-queues/capacity_change.yaml"
        # A change of the capacity and a family: 5 packers become 2 after 5 seconds, and each
        # packed order is checked at the bench with the shortest line.
        # Run it with: desflow run capacity_change.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        resources:
          # Three benches, bench[0] to bench[2], each an ordinary resource of one unit
          bench: {family: true, members: 3, current_cap: 1}
          packers: {current_cap: 5, max_cap: 5}

        services:
          packing: {dist: constant, value: 10 s}
          checking: {dist: constant, value: 4 s}

        arrivals:
          # Four orders are being packed after 5 seconds
          orders: {dist: constant, value: 1.2 s, max_events: 8, spawn: pack}

        tasks:
          pack:
            service: packing
            resource: packers
            payload: {event_type: packed}
            next: check
          check:
            service: checking
            # The bench with the fewest users and waiting requests
            resource: {of: bench, lowest: "member.users + member.queue"}
            payload: {event_type: checked}

        scenario:
          # Two packers from 5 seconds on
          - {at: 5, path: Shop.resources.packers.current_cap, value: 2}

        run: {until: 1 min}
        ```

    === "Builder"

        ```python title="docs/snippets/full/units-and-queues/capacity_change.py"
        """A change of the capacity and a family: 5 packers become 2 after 5 seconds, and each
        packed order is checked at the bench with the shortest line.

        Run it with: python capacity_change.py
        """

        from desflow import ConsoleEgress, Member, SimulationContext

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_resource("packers", current_cap=5, max_cap=5)
        # Three benches, bench[0] to bench[2], each an ordinary resource of one unit
        app.add_resource("bench", family=True, members=3, current_cap=1)
        app.add_service("packing", dist="constant", value=10)
        app.add_service("checking", dist="constant", value=4)
        # Four orders are being packed after 5 seconds
        app.add_arrival("orders", dist="constant", value=1.2, max_events=8, spawn="pack")
        # Two packers from 5 seconds on
        app.add_step(5, path="Shop.resources.packers.current_cap", value=2)


        @app.task(service_id="packing", resource_id="packers", next="check")
        def pack(task_id):
            return {"event_type": "packed"}


        @app.task(
            service_id="checking",
            # The bench with the fewest users and waiting requests
            resource_id=Member(of="bench", lowest="member.users + member.queue"),
        )
        def check(task_id):
            return {"event_type": "checked"}


        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="1 min")
        ```

    === "Low-level"

        ```python title="docs/snippets/full/units-and-queues/capacity_change_low_level.py"
        """A change of the capacity and a family: 5 packers become 2 after 5 seconds, and each
        packed order is checked at the bench with the shortest line.

        Run it with: python capacity_change_low_level.py
        """

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DynamicResource,
            SimParameter,
            SimulationContext,
        )

        ONE = CapacityConfig(current_cap=1, max_cap=1)
        PARAMS = SimParameter(
            sim_id="Shop",
            resources={
                "packers": CapacityConfig(current_cap=5, max_cap=5),
                "bench[0]": ONE,
                "bench[1]": ONE,
                "bench[2]": ONE,
            },
        )


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its processes."""
            env.registry.register_sim_parameter(PARAMS)
            packers = DynamicResource(env, "Shop", "packers")

            # Three benches, each an ordinary resource of one unit with its own line
            benches = [DynamicResource(env, "Shop", f"bench[{n}]") for n in range(3)]

            def check(env, key):
                # The bench with the fewest users and waiting requests
                bench = min(benches, key=lambda one: one.in_use + len(one.queue))
                with bench.request() as request:
                    yield request
                    yield env.timeout(4)
                env.publish_event(key, {"event_type": "checked"})


            def pack(env, key):
                with packers.request() as request:
                    yield request
                    yield env.timeout(10)
                env.publish_event(key, {"event_type": "packed"})
                env.process(check(env, key))

            def orders(env):
                for number in range(1, 9):
                    yield env.timeout(1.2)
                    env.process(pack(env, f"orders-{number}"))

            def capacity_drop(env):
                """Takes 3 of 5 packers off the floor at t=5 s. Orders being packed are not stopped."""
                yield env.timeout(5.0)
                env.registry.update("Shop.resources.packers.current_cap", 2)
                yield env.timeout(0.1)  # the resource applies the change in its own process
                print(f"capacity {packers.capacity}, in use {packers.in_use}")


            return [env.process(orders(env)), env.process(capacity_drop(env))]


        # The desflow commands read this context
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="1 min")
        ```
