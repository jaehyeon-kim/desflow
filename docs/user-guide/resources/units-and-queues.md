# Units and Queues

A resource is what an entity must hold while it works, and may have to wait for. This page shows how to declare one, how its queue is ordered, how it hands out units, and what happens when its capacity changes during a run. The class behind it is `DynamicResource`.

---

## What It Is

A resource is a number of units that do the same work: packers, packing benches, checkout lanes, loading bays. A task asks for one unit, waits in the resource's queue while every unit is busy, holds the unit while it works, and gives it back. How many units there are is the resource's capacity, and it can change while the run goes on, as when packers go on a break. The units are alike, unless you give them [names](#named-units), each with a speed of its own.

---

## How to Use It

### Declare a Resource

Two whole numbers set the size of a resource, and both may be left out:

- `current_cap` is the number of units now. Left out, it is 1, so `packers: {}` is a resource of one unit, as `simpy.Resource(env)` is.
- `max_cap` is the most units a live change can set. Left out, it equals `current_cap`.

`current_cap: .inf` (`float("inf")` in Python) is a resource with no limit. Every request is granted at once, `capacity` is published as `null` and `utilization` as 0. A capacity or `queue_limit` below 0, `true` or a fraction for a whole number is refused, naming the resource. A name used by two of the resources, stores, containers and signals is refused too, because they are one set of names, and so is a name with a dot or a space, which an expression cannot name, or with a character that an expression reads as another, such as `µ`.

`queue_limit` sets the most requests that may wait, as [Queue Limit](#queue-limit) describes. `run()` builds a `DynamicResource` for each resource the context declares. In the low-level API you build it yourself, after registering the parameters. A resource of one unit needs no registration at all:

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

### Named Units

The units of `current_cap` are alike. When the clerks of a team work at different speeds or at different hours, give the resource `units` in place of `current_cap` and `max_cap`: a name for each unit, with settings that may all be left out.

- `speed` is how fast the unit works. A task divides its service time by the speed of the unit that serves it, so 60 seconds of work take 48 at a speed of 1.25. It is 1 when left out.
- `on_duty` says whether the unit takes work. The capacity is the number of units on duty. A unit that goes off duty while it works ends that work first.
- `skills` lists what the unit can do, as [Skills](#skills) shows.

`choose` picks among the free units:

- `longest_idle`, the default: the one that has been free for longest;
- `in_order`: the first as written;
- `fastest`: the one with the highest `speed`;
- `least_busy`: the one that worked for the smallest share of its time on duty;
- `fewest_skills`: the one that can do the least, which keeps the others free for the work that needs them.

The payload, the `set` and the `next` of a task read the unit that served it as `unit.name` and `unit.speed`:

=== "YAML"

    ```yaml title="docs/snippets/yaml/named_units.yaml:units"
    simulation: {sim_id: Shop, factor: 0, random_seed: 7}

    resources:
      clerks:
        units:
          ana: {speed: 1.25}  # does 60 seconds of work in 48
          ben: {speed: 0.8}
          cy: {on_duty: false}  # speed 1, and takes no work yet
        choose: longest_idle  # the default; in_order takes the first free one as written

    arrivals:
      orders: {gap: 20, first_at: 0, max_events: 6, spawn: approve}

    tasks:
      approve:
        resource: clerks
        service_time: 60
        payload:
          event_type: approved
          clerk: {gen: expr, expr: unit.name}
          speed: {gen: expr, expr: unit.speed}

    scenario:
      # Cy starts work after a minute, and Ana goes home once she has ended her order
      - {at: 1 min, path: Shop.resources.clerks.units.cy.on_duty, value: true}
      - {at: 1 min, path: Shop.resources.clerks.units.ana.on_duty, value: false}

    run: {until: 10 min}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/named_units.py:builder"
    app = SimulationContext(sim_id="Shop", factor=0.0, random_seed=7)
    app.add_resource(
        "clerks",
        units={
            "ana": Unit(speed=1.25),  # does 60 seconds of work in 48
            "ben": Unit(speed=0.8),
            "cy": Unit(on_duty=False),  # speed 1, and takes no work yet
        },
        choose="longest_idle",  # the default; in_order takes the first free one as written
    )
    app.add_scenario(
        [
            # Cy starts work after a minute, and Ana goes home once she has ended her order
            {
                "at": "1 min",
                "path": "Shop.resources.clerks.units.cy.on_duty",
                "value": True,
            },
            {
                "at": "1 min",
                "path": "Shop.resources.clerks.units.ana.on_duty",
                "value": False,
            },
        ]
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/named_units.py:low-level"
    env = DynamicRealtimeEnvironment(factor=0.0)
    clerks = UnitResource(
        env, "Shop", "clerks", units={"ana": Unit(speed=1.25), "ben": Unit(speed=0.8)}
    )
    served = []


    def approve(order_id):
        with clerks.request() as request:
            yield request
            clerk = request.unit  # a ResourceUnit, with its name and its present speed
            yield env.timeout(60 / clerk.speed)  # the process divides the time itself
            served.append((order_id, clerk.name, env.now))


    for number in range(1, 4):
        env.process(approve(f"orders-{number}"))
    env.run()
    print(served)
    ```

The first order goes to Ana, who ends it after 48 seconds and takes the third. Ben needs 75 seconds for the second. After a minute Cy takes the fourth order at once, and Ana gets no more once her second one ends at 96 seconds.

The speed that counts, and what a named unit does not change:

- **Change of speed:** it counts from the next service.
- **Interrupted work:** a preempted task keeps the work that is left, and its next unit does that work at its own speed.
- **Several resources:** a task that holds more than one works at the speed of its slowest unit.
- **Kept units:** `keep: true` keeps a place in the resource for the next task, not the same unit.
- **Breakdowns:** a breakdown takes the whole resource down.
- **Other keys:** `units` cannot be combined with `family` or `type`.
- **Estimates:** `desflow explain` gives none for such a resource, because its formulas are for units that are alike. Measure one with [`replicate`](../results/replications.md).

### Skills

A unit with `skills` serves only the tasks that ask for one of them, and the tasks that ask for none. A unit with no `skills` serves every task. A task asks with `skill`, an expression, so `attr.device` reads the entity's attribute and `"'laptop'"` is a fixed text:

=== "YAML"

    ```yaml title="docs/snippets/yaml/skills.yaml:skills"
    simulation: {sim_id: Shop, factor: 0, random_seed: 30}

    resources:
      technicians:
        units:
          ana: {skills: [phone, laptop]}
          ben: {skills: [phone]}
          cy: {}  # no skills written: does everything
        choose: fewest_skills  # keeps Ana and Cy free for the work that needs them

    arrivals:
      repairs:
        gap: 10
        first_at: 0
        max_events: 6
        attributes:
          device: {gen: one_of, choices: [phone, laptop]}
        spawn: repair

    tasks:
      repair:
        resource: technicians
        skill: attr.device  # an expression; write a fixed skill as "'laptop'"
        service_time: 60
        payload:
          event_type: repaired
          device: {gen: attr, name: device}
          technician: {gen: expr, expr: unit.name}

    run: {until: 10 min}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/hours_incidents_skills.py:skills-builder"
    app = SimulationContext(sim_id="Shop", factor=0, random_seed=30)
    app.add_resource(
        "technicians",
        units={
            "ana": Unit(skills=["phone", "laptop"]),
            "ben": Unit(skills=["phone"]),
            "cy": Unit(),  # no skills written: does everything
        },
        choose="fewest_skills",
    )


    @app.task(resource_id="technicians", skill="attr.device", service_time=60)
    def repair(task_id):
        return {"event_type": "repaired"}
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/hours_incidents_skills.py:skills-low-level"
    env = DynamicRealtimeEnvironment(factor=0)
    technicians = UnitResource(
        env,
        "Shop",
        "technicians",
        units={"ana": Unit(skills=["phone", "laptop"]), "ben": Unit(skills=["phone"])},
        choose="fewest_skills",
    )


    def fix(device):
        with technicians.request(skill=device) as request:
            yield request
            yield env.timeout(60)
            print(device, request.unit.name, env.now)


    for device in ("phone", "laptop", "laptop", "phone"):
        env.process(fix(device))
    env.run()
    ```

The queue keeps its order, but a repair that waits for a skill does not hold back the ones behind it. In the YAML model the fourth repair is a laptop and the fifth a phone. Ben, who repairs only phones, takes the fifth at 60 seconds, while the fourth waits for Ana. A skill that no unit has stops the run with an error, because that task would wait for ever.

### Queue Order

`queue` sets the order in which a resource serves the requests waiting for it:

- `fifo`, the default: the oldest first;
- `lifo`: the newest first;
- `priority`: the lowest priority number first, and the oldest first among equal priorities.

Four requests that join while the only unit is busy are served in these orders:

=== "YAML"

    `queue` sits beside the capacity: `packers: {current_cap: 1, queue: lifo}`.

=== "Builder"

    `app.add_resource("packers", current_cap=1, queue="lifo")`.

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
capacity 2, in use 4
```

The last line is a capacity drop, which [Under Live Changes](#under-live-changes) describes below. The same four requests, drawn:

![Four requests join in the order orders-1, express-1, orders-2, express-2. fifo serves them in that order; lifo serves express-2, orders-2, express-1, orders-1; priority serves express-1 and express-2 first, then orders-1 and orders-2](../../assets/diagrams/queue-order.png)

### Queue Limit

`queue_limit` sets the most requests that may wait for a resource. With a limit of 5, a request made while five requests wait already is refused, as SimPy's `SortedQueue(maxlen=5)` does. Set it with `queue_limit: 5` in a blueprint, `add_resource(..., queue_limit=5)` in the builder, or the same argument of `DynamicResource`. The refusal comes before a grant or a preemption, so a limit of 0 refuses every request.

A task that is refused **balks**: it leaves without being served. It gives back the units it holds, publishes `balked` with the name of the resource, counts as balked and ends its flow. When it balks depends on how it asked:

- A task whose first resource is the limited one, with no wait before it, balks before it publishes `queued`.
- A `request` branch of a `wait`, in an `any` or an `all`, fails the wait at once, with SimPy's message "Cannot append event. Queue is full.".
- A `request` branch that has won its wait and then loses the unit to preemption asks for a unit again. The task balks if the line is full then. It reneges, that is, leaves the line, if its patience runs out while it waits, as for a `resource:` unit.
- In the low-level API, `request()` raises `QueueFull` (in `desflow.resources`), a `RuntimeError` with that message. Your process catches it as it would catch a balk condition.

A request that reneges or is cancelled leaves the line and makes room for the next. A limit can change during a run through the registry path `<sim_id>.resources.<name>.queue_limit`, set by a scenario step, an `on:` action or a low-level `registry.update`. It applies from the next request, a smaller limit removes nobody who waits, and `null` is no limit. A resource with a `PutQueue` of its own has no such path. A limit is changed through the path and not by assigning `queue_limit`, which is read-only. [Refuse to Join](../../learn/shop-logic/patience.md#turn-orders-away) shows the other way an order balks, by a condition of its own.

In a blueprint, `queue_limit` sits beside the capacity. `packers` has the default of one unit, and refuses a fourth waiting request:

=== "YAML"

    ```yaml title="docs/snippets/yaml/resources_read.yaml:declare"
    resources:
      # No capacity: one unit. At most 3 requests wait; a fourth is refused.
      packers: {queue_limit: 3}
      # No limit: every request is granted at once
      benches: {current_cap: .inf}
    ```

=== "Builder"

    `app.add_resource("packers", queue_limit=3)` and `app.add_resource("benches", current_cap=float("inf"))`.

=== "Low-level"

    `DynamicResource(env, "Shop", "packers", queue_limit=3)`.

### Cancel and Release

A task leaves a queue when its patience runs out, when it is interrupted, or under `on_interrupt: abandon`. It then cancels its request, so the request is never granted later. Once a unit is granted, the task gives it back when it finishes, under `on_interrupt: abandon`, and when it is preempted (the preempting task has it then). A plain interrupt under `resume` or `restart` leaves the unit with the task. In the low-level API these are SimPy's calls:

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

`request.cancel()` takes a waiting request out of the queue, and does nothing to a granted one. `packers.release(request)` gives a granted unit back once. Releasing it again, or releasing a request that was never granted, gives nothing back. A release is an event, a `DynamicRelease`, as SimPy's `Release` is. Its `request` is the request it releases (with no request, the oldest unit held). It is triggered as soon as it is made, and the next waiting request is granted one event later, when the release is processed. A `with` block does both on its way out, as in SimPy.

### Read the Queue and Users

A resource counts the units held and the requests waiting. In a condition, `users.<resource>` is how many units are held, and `queue.<resource>` is how many requests wait. A task can therefore turn an order away when the line is long, or wait until nobody holds a unit. The names are checked when the blueprint loads, as `level.<name>` is:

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

`count` is the same as `in_use`, SimPy's name for it. `queue` is a list of the waiting requests, in service order.

### Make a Family of Resources

A resource with `family: true` is a family. Each member is an ordinary resource named after the family and its key in brackets, such as `desk[3]` or `desk['a.b']`. `members` makes that many when the run starts, and a member not made yet is made at its first use. A capacity written as text is read once, when the member is made, in the scope of the entity that makes it; a family with `members` reads the run, so `attr.` is refused there. A family's name alone in a place that wants a name is refused when the blueprint loads, and so is a declared name that starts with the family's name and a bracket. A registry path takes a bracketed part as one part, such as `S.resources.desk['a.b'].current_cap`. A scenario step or an `on:` action on a member's path is refused when the member has no such attribute, or when the family can never have the member: a family with `members: 2` makes only `desk[0]` and `desk[1]`, unless a task names the family with a `key`. It ends the run with `KeyError` when a task makes the member at its first use and it is not made yet at the step's time. A task picks a member with `{of: desk, key: ...}` or `{of: desk, lowest: ...}` ([Pick a Member of a Family](../tasks-and-processes/signals-and-waiting.md#pick-a-member-of-a-family)).

=== "YAML"

    ```yaml title="docs/snippets/yaml/families.yaml:desks"
    resources:
      # Three desks, desk[0] to desk[2], each an ordinary resource of one unit
      desk: {family: true, members: 3, current_cap: 1}
    ```

=== "Builder"

    `app.add_resource("desk", family=True, members=3, current_cap=1)` declares the same family.

=== "Low-level"

    A family is a dictionary of resources that your code keeps, one `DynamicResource` for each key.

### Registry Paths and Readings

Each resource with units that are alike has three registry paths, `<sim_id>.resources.<name>.current_cap`, `.max_cap` and `.queue_limit` (`None` when unset), which a scenario, an ingress message or a process can change. A live write is checked by the path's rule. `compile_parameters()` returns a `ResourceConfig` for a resource, which holds all three. [Live Parameters](../live-runs-and-connectors/live-parameters.md) explains how. A resource with named units has `<sim_id>.resources.<name>.units.<unit>.speed` and `.on_duty` for each unit, and its capacity cannot be set, because it follows from `on_duty`. A resource that breaks down adds `<sim_id>.breakdown.<name>.time_to_failure` and `.repair`, its two distributions.

With statistics at the `minimal` level or above, each resource publishes four readings, such as `Shop.stats.resources.packers.utilization`:

- `capacity`: the number of units, or `null` for a resource with no limit.
- `in_use`: the units held by tasks.
- `queue_length`: the requests waiting.
- `utilization`: the units in use as a percentage of the capacity, or 0 for a resource with no limit.

Each named unit publishes `capacity`, `in_use` and `utilization` too, such as `Shop.stats.units.clerks.ana.utilization`. A resource that breaks down adds `down`, which is 1 while it is down. [Statistics](../results/statistics.md) lists what the other levels add, among them `downtime` and `failures`.

---

## How It Works

A `DynamicResource` grants units the way SimPy's `Resource` does, with two lists. `queue` holds the waiting requests, ranked by the queue order and then by a sequence number, so requests that rank the same are served in the order they arrived. `users` holds the granted requests. A request is granted when it is made if a unit is free and nothing waits ahead of it. Otherwise it waits, and each release grants the head of the queue when its release event is processed, one event later, as SimPy's `Release` does:

![A task's request joins the queue, ranked by queue order and a sequence number; it is granted, moving to users, when a unit is free and it is at the head. A release creates a release event, which grants the head of the queue when it is processed. The registry's current_cap and max_cap set how many users there can be](../../assets/diagrams/resource-grant.png)

Because each step is the one SimPy takes, two events at the same simulation time are granted in SimPy's order. A patience whose event comes before the grant at the same instant reneges, and this holds on a `request` branch of a `wait` too. This is SimPy's reneging pattern, `result = yield request | env.timeout(patience)` with `request not in result` when the patience wins. `in_use` counts `users`: it goes up when a request is granted and down when a unit is released.

A waiting request leaves the queue at once when it is cancelled. A `with` block cancels it when the block is left before the grant, and `request.cancel()` does the same by hand. `packers.release(request)` gives a granted unit back. Cancelling a granted request releases nothing, and releasing a request twice, or one never granted, gives nothing back, as in SimPy. Every release still tries the head of the queue when its release event is processed, as SimPy's does: when a request that reneged was the head, the request behind it may then be granted or preempt a user.

**SimPy and desflow.** SimPy's `Resource` serves requests in the order they arrive, and `PriorityResource` by priority. Both take their capacity when they are created and keep it: `capacity` has no setter, so assigning a new one raises `AttributeError` (SimPy 4.1). desflow builds its own resource, so that the capacity can follow the registry and the queue order can be chosen. The `request()` call and the `with` block are SimPy's, so code written for SimPy works unchanged. [SimPy and desflow](../../simpy/index.md) compares the two.

---

## Under Live Changes

A change to `current_cap` takes effect at once, without stopping any work:

- **Growing** grants waiting requests at once, up to the new capacity.
- **Shrinking** stops nothing. The units still busy above the new capacity are owed: each one given back brings the busy count down, and no waiting task starts until the busy count is within the new capacity.
- **Growing again** before the owed units are given back cancels them first, so only the rest of the rise grants waiting requests.
- A `current_cap` outside 0 to `max_cap` is clamped to that range, with a warning.
- **Lowering `max_cap`** lowers the capacity with it. A `current_cap` above the new `max_cap` is stored as `max_cap`, with a warning.
- **During a repair** the capacity is 0 and `current_cap` keeps the planned value. A change to it sets the capacity the resource returns to and does not end the repair.

The example below takes three of five packers off the floor while four orders are being packed: the capacity is 2 at once, and `in_use` stays 4 until two orders finish. The animation steps through it:

![Capacity drops from 5 to 2 with 4 units busy: the free unit is gone, two units are owed and are not handed on as tasks finish, and only then does a waiting task start](../../assets/diagrams/resource-shrink.gif)

=== "YAML"

    A scenario step makes the same change at a set time: `scenario: [{at: 5, path: Shop.resources.packers.current_cap, value: 2}]`. [Live Parameters](../live-runs-and-connectors/live-parameters.md#script-an-experiment) explains the steps.

=== "Builder"

    `app.add_scenario([{"at": 5, "path": "Shop.resources.packers.current_cap", "value": 2}])` makes the same change at a set time.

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

Until the owed units finish, `in_use` is above `capacity`, and the `utilization` reading is above 100%.

---

## Stability and Limits

- **Utilisation decides waits.** A resource whose load is at or above its capacity has a queue that grows for as long as the run lasts. [Queues and Capacity](../../learn/first-model/queues-and-capacity.md) shows how to work it out, and [Queueing Basics](../../learn/concepts/queueing-basics.md#utilisation) explains utilisation.
- **Priority needs `queue: priority`.** A task priority on a resource of another order, or on one with a `rank`, is a load error, while a low-level request's priority is ignored under `fifo` and `lifo`.
- **Priority can starve.** Under `priority`, a request with a high number is served only when no lower number is waiting. If the low numbers alone keep the resource busy, it is never served.
- **One order of acquisition.** A model whose tasks acquire two resources in opposite orders loads and logs one WARNING. [Several Resources](several-resources.md#several-resources) explains why.
- **A shrink never stops work.** Lowering `current_cap` lets busy units finish. Work in progress stops only for an interrupt, a preemption or a breakdown: [Interruptions](../../learn/shop-logic/interruptions.md), and [Model Breakdowns](../../how-to/modelling/breakdowns.md) for a machine that fails.
- **A preempted task queues again.** With `resume` or `restart` it joins the back of its priority among the waiting requests, as a new SimPy request does. The time it waited before counts in its wait.

Amounts and items that tasks take and add, rather than hold, are [Stores and Containers](../model-parts/stores-and-containers.md).

---

## Example: Open Orders

The `open-orders` example asks when the orders that are in the shop now will be approved. Its run starts with [open work](../time-and-pacing/run-length.md#start-with-open-work): Ana and Ben have begun one order each, and two more wait. The two clerks work at different speeds, and Cy comes to help after 25 minutes. It needs no Docker service and ends on its own.

=== "YAML"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get open-orders --api yaml
        cd open-orders/yaml

        # 3. Run it
        desflow run open_orders.yaml
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get open-orders --api yaml
        cd open-orders/yaml

        # 3. Run it
        desflow run open_orders.yaml
        ```

    ```yaml title="examples/yaml/open_orders.yaml:open"
    resources:
      clerks:
        units:
          ana: {speed: 1.25}  # does 10 minutes of work in 8
          ben: {speed: 0.8}
          cy: {on_duty: false}

    start_state:
      entities:
        - {key: open-1, task: approve, in_service: 2 min, unit: ana}
        - {key: open-2, task: approve, in_service: 4 min, unit: ben}
        - {key: open-3, task: approve, waiting: 20 min}
        - {key: open-4, task: approve, waiting: 5 min}
    ```

    ```yaml title="examples/yaml/open_orders.yaml:approve"
    tasks:
      approve:
        resource: clerks
        service_time: 10 min
        payload:
          event_type: order_approved
          clerk: {gen: expr, expr: unit.name}

    scenario:
      # Cy starts work
      - {at: 25 min, path: Shop.resources.clerks.units.cy.on_duty, value: true}
    ```

    The whole file is [`examples/yaml/open_orders.yaml`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/yaml/open_orders.yaml).

=== "Builder"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get open-orders --api builder
        cd open-orders/builder

        # 3. Run it
        uv run --no-project --with desflow open_orders_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get open-orders --api builder
        cd open-orders/builder

        # 3. Run it
        python open_orders_example.py
        ```

    ```python title="examples/builder/open_orders_example.py:open"
    app.add_resource(
        "clerks",
        units={
            "ana": Unit(speed=1.25),  # does 10 minutes of work in 8
            "ben": Unit(speed=0.8),
            "cy": Unit(on_duty=False),
        },
    )
    app.add_start_state(
        [
            {"key": "open-1", "task": "approve", "in_service": "2 min", "unit": "ana"},
            {"key": "open-2", "task": "approve", "in_service": "4 min", "unit": "ben"},
            {"key": "open-3", "task": "approve", "waiting": "20 min"},
            {"key": "open-4", "task": "approve", "waiting": "5 min"},
        ]
    )
    # Cy starts work
    app.add_scenario(
        [{"at": "25 min", "path": "Shop.resources.clerks.units.cy.on_duty", "value": True}]
    )


    approved = Template(
        {"event_type": "order_approved", "clerk": {"gen": "expr", "expr": "unit.name"}},
        name="tasks.approve",
    )


    @app.task(resource_id="clerks", service_time="10 min")
    def approve(task_id):
        """Approves one order."""
        return approved
    ```

    The whole file is [`examples/builder/open_orders_example.py`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/builder/open_orders_example.py).

=== "Low-level"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get open-orders --api low-level
        cd open-orders/low-level

        # 3. Run it
        uv run --no-project --with desflow open_orders_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get open-orders --api low-level
        cd open-orders/low-level

        # 3. Run it
        python open_orders_example.py
        ```

    ```python title="examples/low-level/open_orders_example.py:open"
    UNITS = {
        "ana": Unit(speed=1.25),  # does 10 minutes of work in 8
        "ben": Unit(speed=0.8),
        "cy": Unit(on_duty=False),
    }
    # The orders in service come first, so Ana and Ben take them. The others wait in the
    # order of their arrival.
    IN_SERVICE = {"open-1": 120, "open-2": 240}
    WAITING = ["open-3", "open-4"]


    def approve(env, clerks, key, task_id, passed=0, new=True):
        """Approves one order, whose service has gone on for `passed` seconds."""

        def publish(value):
            env.publish_event(key, value, task="approve", instance=task_id)

        if new:
            publish({"status": "queued"})
        with clerks.request() as request:
            yield request
            publish({"status": "started"})
            yield env.timeout(WORK / request.unit.speed - passed)
            publish({"event_type": "order_approved", "clerk": request.unit.name})


    def start_cy(env):
        """Cy starts work after 25 minutes."""
        yield env.timeout(1500)
        env.registry.update("Shop.resources.clerks.units.cy.on_duty", True)


    def processes(env, sampler, clerks):
        """The open orders, then the arrivals and the change."""
        numbers = itertools.count()
        in_service = [
            approve(env, clerks, key, next(numbers), passed, new=False)
            for key, passed in IN_SERVICE.items()
        ]
        waiting = [approve(env, clerks, key, next(numbers), new=False) for key in WAITING]
        arrivals = order_generator(env, sampler, clerks, numbers)
        return [*in_service, *waiting, arrivals, start_cy(env)]
    ```

    The whole file is [`examples/low-level/open_orders_example.py`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/low-level/open_orders_example.py).

Ana approves the third order after 14 minutes, and Ben the fourth after 21. New orders arrive all the while, and wait behind the four.
