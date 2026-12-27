# Advanced Waiting

[Signals and Waiting](signals-and-waiting.md) covers what most models need. This page is for four special cases: an order that is put aside, a number of things that you know only during the run, a request that you want to cancel, and one queue for each packing bench.

---

## Park a Task Until Another Resumes It

Three orders are put aside, and nobody knows for how long. When the truck comes, it takes the two oldest:

=== "YAML"

    ```yaml title="docs/snippets/yaml/wait_suspend.yaml:suspend"
    simulation: {sim_id: Shop, factor: 0}

    arrivals:
      orders: {dist: constant, value: 1, max_events: 3, spawn: hold}
      trucks: {dist: constant, value: 5, first_at: 5, max_events: 1, spawn: unload}

    tasks:
      # Parks until a resume wakes it; wait.suspend.value is the value of that resume
      hold:
        wait: {suspend: true}
        payload:
          event_type: released
          by: {gen: expr, expr: wait.suspend.value}
      # Wakes the two oldest parked orders; the third stays parked
      unload:
        resume: {task: hold, limit: 2, value: truck-1}
        payload: {event_type: unloaded}

    run: {until: 10}
    ```

=== "Builder"

    ```python title="docs/snippets/guides/wait_for_one_or_all.py:suspend"
    def suspend_and_resume() -> list:
        """(time, value) of each order a truck woke: it wakes the two oldest of three."""
        app, capture = _shop()
        woken = []

        @app.task(wait=Wait(suspend=True))
        def hold(task_id, wait):
            # wait["suspend"]["value"] is the value of the resume that woke the order
            woken.append((float(app.env.now), wait["suspend"]["value"]))
            return {"event_type": "released"}

        @app.task(resume=Resume(task="hold", limit=2, value="truck-1"))
        def unload(task_id):
            return {"event_type": "unloaded"}

        def script(context):
            for number in range(3):
                yield context.env.timeout(1)
                context.spawn(hold(number))
            yield context.env.timeout(2)
            context.spawn(unload(0))

        app.add_process(script)
        app.run(until=10)
        return woken
    ```

    `_shop` makes a `SimulationContext` with a sink that keeps the records. The whole script is in the [Full Files of Wait for One or All](../../how-to/modelling/wait-for-one-or-all.md#full-files).

=== "Low-level"

    ```python title="docs/snippets/guides/wait_for_one_or_all_low_level.py:suspend"
    def suspend_and_resume() -> list:
        """(time, value) of each order a truck woke: it wakes the two oldest of three."""
        env = DynamicRealtimeEnvironment(factor=0)
        parked = []  # the event each parked order waits for, oldest first
        woken = []

        def hold():
            wake = env.event()
            parked.append(wake)
            value = yield wake  # the value of the succeed() that wakes it
            woken.append((env.now, value))

        def orders():
            for _ in range(3):
                yield env.timeout(1)
                env.process(hold())

        def truck():
            yield env.timeout(5)
            for wake in parked[:2]:  # the oldest first
                wake.succeed("truck-1")

        env.process(orders())
        env.process(truck())
        env.run(until=10)
        env.teardown()
        return woken
    ```

`suspend` parks the order. `resume` wakes the parked ones, the oldest first. `limit` says how many, `where` says which, and each of them reads `value` as `wait.suspend.value`. A `limit` of 0 wakes nobody.

---

## Wait for a Computed Number of Branches

An order has three boxes today and five tomorrow. `each` makes one branch for each of them when the wait starts. This order goes on when two of its three boxes are packed:

=== "YAML"

    ```yaml title="docs/snippets/yaml/wait_each.yaml:each"
    simulation: {sim_id: Shop, factor: 0}

    arrivals:
      orders: {initial: 1, spawn: order}

    tasks:
      order:
        wait:
          all:
            boxes:
              each: [2, 5, 9]  # one branch for each element
              group: {at_least: 2}  # done when two branches are
              branch:  # each.value is the element
                timeout: {after: each.value}
        payload:
          event_type: packed
          flags: {gen: expr, expr: wait.boxes.flags}  # which branches were done

    run: {until: 30}
    ```

    The group of an `each` can also be a `when` expression, which reads only `done_count`:

    ```yaml title="docs/snippets/yaml/wait_groups.yaml:each-when"
    # Pack three boxes and go on when two are done; the group reads only done_count
    wait:
      all:
        boxes:
          each: [2, 5, 9]
          group: {when: done_count >= 2}
          branch:
            timeout: {after: each.value}
    ```

=== "Builder"

    ```python title="docs/snippets/guides/wait_for_one_or_all.py:each"
    def each_of_three() -> tuple:
        """(time, flags) of an order that packs three boxes, of 2, 5 and 9 seconds, and
        goes on when two are packed."""
        app, capture = _shop()
        seen = {}

        @app.task(
            wait=Wait(
                all={
                    "boxes": Wait(
                        each=[2, 5, 9],
                        group=Group(at_least=2),
                        branch=Wait(timeout=After(after="each.value")),
                    )
                }
            )
        )
        def order(task_id, wait):
            seen["done"] = (float(app.env.now), wait["boxes"]["flags"])
            return {"event_type": "packed"}

        def script(context):
            context.spawn(order(0))
            yield context.env.timeout(0)

        app.add_process(script)
        app.run(until=30)
        return seen["done"]
    ```

    `_shop` makes a `SimulationContext` with a sink that keeps the records. The whole script is in the [Full Files of Wait for One or All](../../how-to/modelling/wait-for-one-or-all.md#full-files).

=== "Low-level"

    ```python title="docs/snippets/guides/wait_for_one_or_all_low_level.py:each"
    from simpy.events import Condition


    def each_of_three() -> tuple:
        """(time, flags) of an order that packs three boxes, of 2, 5 and 9 seconds, and
        goes on when two are packed."""
        env = DynamicRealtimeEnvironment(factor=0)
        seen = {}

        def order():
            boxes = [env.timeout(seconds) for seconds in (2, 5, 9)]
            done = yield Condition(env, lambda events, count: count >= 2, boxes)
            seen["done"] = (env.now, [box in done for box in boxes])

        env.process(order())
        env.run(until=30)
        env.teardown()
        return seen["done"]
    ```

`each` is a number, a list or an expression. The expression can read an attribute, such as `attr.lines`, so each order can have another number of parts. It cannot read the `vars` of the task. [Give an Order Several Items](../../how-to/generate-data/look-up-other-records.md#give-an-order-several-items) shows a whole file. In the branch, `each.value` is the element and `each.index` counts from 0. The results are lists in the same order: `wait.boxes.values` and `wait.boxes.flags`.

??? note "Rules for `each`"

    - The `branch` is one leaf: a signal, task, timeout, request, get, put or handle. A group as the branch is refused.
    - A literal `each: 2.0` is refused, and an `each` that computes 2.0 fails the run.
    - An empty `each` succeeds at once under every group.
    - The `when` of an `each` group reads only `done_count`. A reference to `wait.<name>`, its `values` or its `flags` is refused when the file loads. Read the flags in the payload or the task function after the wait.
    - `each.index` and `each.value` are read only in the `branch`. A read in a `when` group, an `at_least` count, an `on` entry or a `listen` is refused when the file loads.
    - A request of an `each` that is still queued is cancelled when the task ends.
    - `subscribe` refuses an `each` branch.
    - After a `resume` the wait keeps every leaf's event and reads no reference or index again. After a `restart` it reads `each` again. A granted request is kept for the leaf of the same name that asks for the same resource, and any other kept grant is given back and its leaf asks again.

---

## Name an Event and Cancel It

An order asks for several packers, takes the first and cancels the others. `open` starts things without waiting for them and gives them a name, a **handle**. Later steps use the name to wait (`wait`), to cancel (`cancel`), to give back (`release`) or to interrupt.

Here an order asks for three:

=== "YAML"

    ```yaml title="docs/snippets/yaml/wait_pool.yaml:pool"
    simulation: {sim_id: Shop, factor: 0}

    resources:
      packers: {current_cap: 1}

    arrivals:
      orders: {initial: 1, spawn: order}
      late: {dist: constant, value: 1, first_at: 1, max_events: 1, spawn: late_order}

    tasks:
      order:
        open:
          # three requests, made at once
          pool:
            each: 3
            branch: {request: packers}
        wait: {handle: pool, index: 0}  # the first of them
        service_time: 2
        cancel: pool  # the requests not yet granted: the second and the third
        release: {handle: pool, index: 0}  # the unit of the first, when the task ends
        payload:
          event_type: packed
          granted: {gen: expr, expr: handle.pool.flags}

      late_order:
        resource: packers
        service_time: 1
        payload: {event_type: late_packed}

    run: {until: 30}
    ```

    A handle names one element of an `each` as `{handle: name, index: <expression>}`. `listen`, `interrupt`, `cancel` and `release` take that form. Here a task opens three child flows and two requests for a van. It hears the second child flow end, stops the third, gives up the second request and gives back the first:

    ```yaml title="docs/snippets/yaml/wait_groups.yaml:handles"
    # Open three child flows and two requests for a van, without waiting for them
    open:
      boxes:
        each: 3
        branch:
          task: label_box
          args:
            box: {gen: expr, expr: each.index}
      seats:
        each: 2
        branch: {request: vans}
    # Hear the end of the second child flow
    listen:
      handle: boxes
      index: 1
      on:
        - fire: {signal: second_done}
    service_time: 1 s
    # Stop the third child flow, give up the second request, and give back the first
    interrupt: {handle: boxes, index: 2, cause: stop}
    cancel: {handle: seats, index: 1}
    release: {handle: seats, index: 0}
    ```

=== "Builder"

    ```python title="docs/snippets/guides/wait_for_one_or_all.py:pool"
    def pool_of_requests() -> tuple:
        """(time, granted, time of the next order) of an order that asks for three packers
        at once, packs with the first it gets and cancels the other two requests. A second
        order arrives at 1 s and asks for a packer."""
        from desflow.values import Template

        app, capture = _shop()
        app.add_resource("packers", current_cap=1)
        packed = Template(
            {
                "event_type": "packed",
                "granted": {"gen": "expr", "expr": "handle.pool.flags"},
            },
            name="tasks.order",
        )

        @app.task(
            open={"pool": Wait(each=3, branch=Wait(request="packers"))},
            wait=Wait(handle="pool", index=0),
            service_time=2,
            cancel="pool",  # the requests not yet granted: the second and the third
            release=Release(handle="pool", index=0),
        )
        def order(task_id):
            return packed

        @app.task(resource_id="packers", service_time=1)
        def late_order(task_id):
            return {"event_type": "late_packed"}

        def script(context):
            context.spawn(order(0))
            yield context.env.timeout(1)
            context.spawn(late_order(0))

        app.add_process(script)
        app.run(until=30)
        return _pool_result(capture)
    ```

    `_shop` makes a `SimulationContext` with a sink that keeps the records. The whole script is in the [Full Files of Wait for One or All](../../how-to/modelling/wait-for-one-or-all.md#full-files).

    One element of an `each` is named with `handle` and `index`. Here a task opens three child flows and two requests for a van. It hears the second child flow end, stops the third, gives up the second request and gives back the first:

    ```python title="docs/snippets/pages/wait_groups.py:handles"
    @app.task(
        open={
            "boxes": Wait(
                each=3,
                branch=Wait(task="label_box", args={"box": BOX}),
            ),
            "seats": Wait(each=2, branch=Wait(request="vans")),
        },
        listen=Listen(handle="boxes", index=1, on=[On(fire=Fire(signal="second_done"))]),
        service_time=1,
        interrupt=Interrupt(handle="boxes", index=2, cause="stop"),
        cancel=Cancel(handle="seats", index=1),
        release=Release(handle="seats", index=0),
    )
    def stage(task_id):
        return {"event_type": "staged"}
    ```

=== "Low-level"

    ```python title="docs/snippets/guides/wait_for_one_or_all_low_level.py:pool"
    from simpy import Resource


    def pool_of_requests() -> tuple:
        """(time, granted, time of the next order) of an order that asks for three packers
        at once, packs with the first it gets and cancels the other two requests. A second
        order arrives at 1 s and asks for a packer."""
        env = DynamicRealtimeEnvironment(factor=0)
        packers = Resource(env, capacity=1)
        seen: dict = {"late": None}

        def order():
            pool = [packers.request() for _ in range(3)]
            yield pool[0]
            yield env.timeout(2)  # the service
            for request in pool[1:]:
                request.cancel()  # a request not granted leaves the line
            packers.release(pool[0])
            seen["done"] = (env.now, [request.triggered for request in pool])

        def late_order():
            yield env.timeout(1)
            with packers.request() as request:
                yield request
                yield env.timeout(1)
            seen["late"] = env.now

        env.process(order())
        env.process(late_order())
        env.run(until=30)
        env.teardown()
        finished, granted = seen["done"]
        return finished, granted, seen["late"]
    ```

An expression reads the state of a handle as `handle.<name>.triggered`, `.processed`, `.ok`, `.value` and `.alive`.

---

## Pick a Member of a Family

Three packing benches, each with its own queue. You do not write three resources. Declare one with `family: true`, and each bench is a **member** with a key, such as `bench[2]`. An order can go to the bench with the shortest queue, and each order can have a signal of its own:

=== "YAML"

    ```yaml title="docs/snippets/yaml/families.yaml:benches"
    resources:
      # Three benches, bench[0] to bench[2], each an ordinary resource of one unit
      bench: {family: true, members: 3, current_cap: 1}
    ```

    ```yaml title="docs/snippets/yaml/families.yaml:reply"
    signals:
      # One signal for each order, reply[1], reply[2], ...; the member is made at its
      # first use
      reply: {family: true, once: true}
    ```

    ```yaml title="docs/snippets/yaml/families.yaml:lowest"
    pack:
      # The member of the family with the fewest users and waiting requests
      resource: {of: bench, lowest: "member.users + member.queue"}
      service: packing
      payload: {event_type: packed}
      next: thank
    ```

    ```yaml title="docs/snippets/yaml/families.yaml:key"
    thank:
      # Fires this order's own signal, and no other order's
      on:
        - fire:
            signal: {of: reply, key: attr.number}
            value: thanks
      payload: {event_type: thanked}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/families.py:benches"
    # Three benches, bench[0] to bench[2], each an ordinary resource of one unit
    app.add_resource("bench", family=True, members=3, current_cap=1)
    ```

    ```python title="docs/snippets/pages/families.py:reply"
    # One signal for each order, reply[1], reply[2], ...; the member is made at its first
    # use
    app.add_signal("reply", family=True, once=True)
    ```

    ```python title="docs/snippets/pages/families.py:tasks"
    @app.task(
        service_id="packing",
        # The member of the family with the fewest users and waiting requests
        resource_id=Member(of="bench", lowest="member.users + member.queue"),
        next="thank",
    )
    def pack(task_id):
        return {"event_type": "packed"}


    @app.task(
        # Fires this order's own signal, and no other order's
        on=[On(fire=Fire(signal=Member(of="reply", key="attr.number"), value="thanks"))]
    )
    def thank(task_id):
        return {"event_type": "thanked"}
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

A task that should wait for the reply of its own order writes `wait: {signal: {of: reply, key: attr.number}}`.

- `{of: bench, key: ...}` is the member with that key.
- `{of: bench, lowest: ...}` is the member for which the expression is lowest. It can read `member.users`, `member.queue`, `member.level`, `member.count`, `member.putters`, `member.getters` and `member.key`.

`members: 3` makes three when the run starts. Others are made when they are first used. This works in `resource`, `seize`, `release`, `get`, `put`, a `request`, and wherever a signal is named, but not in `keep`.

A condition reads one as `queue.bench[2]` or `signal.reply[7].count`, and `members(bench)` is the list of those made so far. [Units and Queues](../resources/units-and-queues.md#several-resources-of-one-kind) shows how to set their capacity.
