# Units and Queues

Three packers and a line of orders: that is a **resource**. An order asks for a packer, waits while all are busy, keeps one while it is packed, and gives the packer back. This page shows how to say how many there are, who is served first, and what happens when some go home.

---

## Declare a Resource

=== "YAML"

    ```yaml title="docs/snippets/yaml/resources.yaml:queue-order"
    resources:
      # fifo (the default), lifo or priority; priority serves the lowest number first,
      # and equal priorities first in, first out
      packers: {current_cap: 1, max_cap: 4, queue: priority}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/resources.py:declare"
    app = SimulationContext(sim_id="Shop", factor=0.0)
    # fifo (the default), lifo or priority
    app.add_resource("packers", current_cap=1, max_cap=4, queue="priority")
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/resources.py:resource"
    packers = DynamicResource(env, "Shop", "packers")  # capacity from the registry: 2


    def order(env, order_id):
        with packers.request() as request:
            yield request  # waits until a unit is free
            yield env.timeout(10.0)  # holds the unit for 10 s
        # leaving the with block releases the unit
    ```

    `packers.request()` is an event that happens when a unit is granted, and leaving the `with` block gives the unit back. A request whose `with` block is left before it is granted, for example after a timeout, is cancelled and never takes a unit.

`current_cap` is how many there are now. `max_cap` is the most there can ever be, for example when you want to call in more people during the run. Leave both out for a single one, and write `current_cap: .inf` when nobody ever has to wait.

Do the packers have names, different speeds or different skills? Then see [Worker Skills, Speeds and Hours](named-units.md).

---

## Queue Order

**Does the queue only grow?** Then more work comes in than the units can do. [`desflow explain`](../../cli/explain.md) says so before a run, and how many units are enough.

Who is next? `queue` decides:

| Value | Served first |
|---|---|
| `fifo` | who came first. This is the default |
| `lifo` | who came last, like the top plate of a pile |
| `priority` | who has the lowest [priority](priority-and-preemption.md) number |

Four orders wait for one bench, and two of them are express:

![Four requests join in the order orders-1, express-1, orders-2, express-2. fifo serves them in that order; lifo serves express-2, orders-2, express-1, orders-1; priority serves express-1 and express-2 first, then orders-1 and orders-2](../../assets/diagrams/queue-order.png)

=== "YAML"

    `queue` sits beside the capacity:

    ```yaml title="docs/snippets/yaml/shop_forms.yaml:queue"
    # The newest order is served first
    benches: {current_cap: 1, queue: lifo}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/shop_forms.py:queue"
    # The newest order is served first
    app.add_resource("packers", current_cap=1, queue="lifo")
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/resources.py:queue-order"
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


    for queue in ("fifo", "lifo", "priority"):
        print(f"{queue:<8} {', '.join(served_order(queue))}")
    ```

<!-- records: resources-printed -->
```text
fifo     orders-1, express-1, orders-2, express-2
lifo     express-2, orders-2, express-1, orders-1
priority express-1, express-2, orders-1, orders-2
```

**With `priority`, somebody may wait for ever.** If express orders alone keep the packers busy, a normal order never gets its turn.

---

## Queue Limit

The packing hall has room for a few waiting orders, and no more. `queue_limit` sets how many may wait. Here three can wait for the packers, and the benches have no limit at all:

=== "YAML"

    ```yaml title="docs/snippets/yaml/resources_read.yaml:declare"
    resources:
      # No capacity: one unit. At most 3 requests wait; a fourth is refused.
      packers: {queue_limit: 3}
      # No limit: every request is granted at once
      benches: {current_cap: .inf}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/shop_forms.py:limits"
    # No capacity: one unit. At most 3 requests wait; a fourth is refused
    app.add_resource("packers", queue_limit=3)
    # No limit: every request is granted at once
    app.add_resource("benches", current_cap=float("inf"))
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/shop_parts_low_level.py:limits"
    # At most 3 requests wait; a fourth is refused
    packers = DynamicResource(env, "Shop", "packers", queue_limit=3)
    ```

An order that finds the queue full does not join it. It publishes `balked` and goes to the task in `on_balk`, or leaves. [Leave the Line](../tasks-and-processes/tasks.md#leave-the-line) shows other ways to leave. In the low-level API, `request()` raises `QueueFull`.

The limit can change during the run. A smaller one sends nobody away who already waits.

**The limit comes first,** before priority and preemption:

- An urgent order that finds the queue full is refused, also when it could take the unit from another order at once.
- An order that loses its unit, by a [breakdown](../../how-to/modelling/breakdowns.md) or to an urgent order, has to queue again. If the queue is full, it publishes `balked` and leaves.

---

## Read the Queue and Users

Is the line long? Is somebody at work? Conditions read `queue.<name>`, how many wait, and `users.<name>`, how many are being served. Here `balk` turns an order away, and `wait` holds a task back until something is true:

=== "YAML"

    ```yaml title="docs/snippets/yaml/resources_read.yaml:conditions"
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

    ```python title="docs/snippets/pages/resource_read.py:builder"
    def look(context):
        """A process of the model: reads the packers every 30 seconds."""
        packers = context.get_resource("packers")
        while True:
            yield context.env.timeout(30)
            held = [
                request.proc.name for request in packers.users
            ]  # the tasks holding a unit
            seen.append((packers.count, len(packers.queue), held))


    app.add_process(look)
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/resource_read.py:low-level"
    requests = [packers.request() for _ in range(4)]  # two are granted, two wait

    assert packers.count == len(packers.users) == 2  # the units held now
    assert packers.users == requests[:2]  # the granted requests, in the order of the grants
    assert len(packers.queue) == 2  # the requests waiting
    assert packers.queue[0] is requests[2]  # the next to be served
    assert packers.users[0].usage_since == 0.0  # when this request was granted its unit
    ```

---

## Change the Capacity During a Run

Packers go on a break, or help arrives. Change `current_cap`, and the resource follows at once. Nobody has to stop in the middle of an order.

- **More packers:** waiting orders are served at once.
- **Fewer packers:** the busy ones finish their order first. No new order starts until enough have finished.

Here 5 packers become 2 while 4 are busy:

![Capacity drops from 5 to 2 with 4 units busy: the free unit is gone, two units are owed and are not handed on as tasks finish, and only then does a waiting task start](../../assets/diagrams/resource-shrink.gif)

=== "YAML"

    A step of a [scenario](../live-runs-and-connectors/scenarios.md#script-an-experiment) changes it at a set time:

    ```yaml title="docs/snippets/yaml/shop_forms.yaml:capacity"
    scenario:
      # Two packers from 5 seconds on
      - {at: 5, path: Shop.resources.packers.current_cap, value: 2}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/shop_forms.py:capacity"
    # Two packers from 5 seconds on
    app.add_step(5, path="Shop.resources.packers.current_cap", value=2)
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/resources.py:shrink"
    def capacity_drop(env):
        """Takes 3 of 5 packers off the floor at t=5 s. Orders being packed are not stopped."""
        env.registry.update("Shop.resources.packers.current_cap", 5)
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

A packing hall has three benches, each with its own line. `family: true` makes them from one entry:

=== "YAML"

    ```yaml title="docs/snippets/yaml/families.yaml:benches"
    resources:
      # Three benches, bench[0] to bench[2], each an ordinary resource of one unit
      bench: {family: true, members: 3, current_cap: 1}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/families.py:benches"
    # Three benches, bench[0] to bench[2], each an ordinary resource of one unit
    app.add_resource("bench", family=True, members=3, current_cap=1)
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/shop_parts_low_level.py:family"
    # Three benches, each an ordinary resource of one unit with its own line
    benches = {n: DynamicResource(env, "Shop", f"bench{n}") for n in range(3)}
    replies = {}  # one event for each order, made at its first use

    def pack(env, number):
        # The bench with the fewest users and waiting requests
        bench = min(benches.values(), key=lambda one: one.in_use + len(one.queue))
        with bench.request() as request:
            yield request
            yield env.timeout(4)
        replies.setdefault(number, env.event()).succeed()

    def customer(env, number):
        yield replies.setdefault(number, env.event())
        env.publish_event(f"orders-{number}", {"event_type": "thanked"})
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

## How a Unit Is Given Out

You need this only when two things happen at the same moment and you want to know which comes first. desflow does what SimPy does:

![A task's request joins the queue, ranked by queue order and a sequence number; it is granted, moving to users, when a unit is free and it is at the head. A release creates a release event, which grants the head of the queue when it is processed. The registry's current_cap and max_cap set how many users there can be](../../assets/diagrams/resource-grant.png)

A free unit goes to the first in the queue. When a unit is given back, the next order gets it one event later, at the same time on the clock. So an order whose patience ends at that very moment may still leave.

In the low-level API you can cancel and release by hand:

```python title="docs/snippets/pages/resource_cancel.py:cancel"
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
