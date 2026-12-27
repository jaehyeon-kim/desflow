# Advanced Waiting

This page covers four special cases of [Signals and Waiting](signals-and-waiting.md): a task that is parked until another resumes it, a number of branches that is computed during the run, a request that is cancelled, and the choice of one resource or signal from a family.

---

## Park a Task Until Another Resumes It

Three orders are parked with no known end. When the truck arrives, it takes the two oldest:

=== "YAML"

    ```yaml title="docs/snippets/full/advanced-waiting/parked_orders.yaml:suspend"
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

    ```python title="docs/snippets/full/advanced-waiting/parked_orders.py:suspend"
    app = SimulationContext(sim_id="Shop", factor=0)
    app.add_arrival("orders", dist="constant", value=1, max_events=3, spawn="hold")
    app.add_arrival(
        "trucks", dist="constant", value=5, first_at=5, max_events=1, spawn="unload"
    )


    # Parks until a resume wakes it
    @app.task(wait=Wait(suspend=True))
    def hold(task_id, wait):
        # wait["suspend"]["value"] is the value of the resume that woke the order
        return {"event_type": "released", "by": wait["suspend"]["value"]}


    # Wakes the two oldest parked orders; the third stays parked
    @app.task(resume=Resume(task="hold", limit=2, value="truck-1"))
    def unload(task_id):
        return {"event_type": "unloaded"}
    ```

=== "Low-level"

    ```python title="docs/snippets/full/advanced-waiting/parked_orders_low_level.py:suspend"
    def model(env, sampler):
        parked = []  # the event each parked order waits for, oldest first

        def hold(key):
            wake = env.event()
            parked.append(wake)
            value = yield wake  # the value of the succeed() that wakes it
            env.publish_event(key, {"event_type": "released", "by": value})

        def orders():
            for number in (1, 2, 3):
                yield env.timeout(1)
                env.process(hold(f"orders-{number}"))

        def truck():
            yield env.timeout(5)
            env.publish_event("trucks-1", {"event_type": "unloaded"})
            for wake in parked[:2]:  # the oldest first
                wake.succeed("truck-1")

        env.process(orders())
        env.process(truck())
    ```

`suspend` parks the order. `resume` wakes the parked ones, the oldest first. `limit` says how many, `where` says which, and each of them reads `value` as `wait.suspend.value`. A `limit` of 0 wakes nobody.

---

## Wait for a Computed Number of Branches

The number of branches can differ from entity to entity, such as the boxes of an order. `each` makes one branch for each of them when the wait starts. This order goes on when two of its three boxes are packed:

=== "YAML"

    ```yaml title="docs/snippets/full/advanced-waiting/boxes_of_an_order.yaml:each"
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
    ```

    The group of an `each` can also be a `when` expression, which reads only `done_count`:

    ```yaml title="docs/snippets/full/advanced-waiting/boxes_of_an_order.yaml:each-when"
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

    ```python title="docs/snippets/full/advanced-waiting/boxes_of_an_order.py:each"
    app = SimulationContext(sim_id="Shop", factor=0)
    app.add_initial_arrival("orders", 1, spawn="order")


    @app.task(
        wait=Wait(
            all={
                "boxes": Wait(
                    each=[2, 5, 9],  # one branch for each element
                    group=Group(at_least=2),  # done when two branches are
                    # each.value is the element
                    branch=Wait(timeout=After(after="each.value")),
                )
            }
        ),
        next="wrap",
    )
    def order(task_id, wait):
        # Which branches were done
        return {"event_type": "packed", "flags": wait["boxes"]["flags"]}
    ```

=== "Low-level"

    ```python title="docs/snippets/full/advanced-waiting/boxes_of_an_order_low_level.py:each"
    def model(env, sampler):
        def order(key):
            boxes = [env.timeout(seconds) for seconds in (2, 5, 9)]
            # Condition is from simpy.events
            done = yield Condition(env, lambda events, count: count >= 2, boxes)
            flags = [box in done for box in boxes]
            env.publish_event(key, {"event_type": "packed", "flags": flags})
            yield from wrap(key)

        def wrap(key):
            boxes = [env.timeout(seconds) for seconds in (2, 5, 9)]
            yield Condition(env, lambda events, count: count >= 2, boxes)
            env.publish_event(key, {"event_type": "wrapped"})

        env.process(order("orders-1"))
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

    ```yaml title="docs/snippets/full/advanced-waiting/pool_of_requests.yaml:pool"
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

    ```yaml title="docs/snippets/full/advanced-waiting/handles.yaml:handles"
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

    ```python title="docs/snippets/full/advanced-waiting/pool_of_requests.py:pool"
    app = SimulationContext(sim_id="Shop", factor=0)
    app.add_resource("packers", current_cap=1)
    app.add_initial_arrival("orders", 1, spawn="order")
    app.add_arrival(
        "late", dist="constant", value=1, first_at=1, max_events=1, spawn="late_order"
    )

    # Template is from desflow.values
    packed = Template(
        {"event_type": "packed", "granted": {"gen": "expr", "expr": "handle.pool.flags"}},
        name="tasks.order",
    )


    @app.task(
        # Three requests, made at once
        open={"pool": Wait(each=3, branch=Wait(request="packers"))},
        wait=Wait(handle="pool", index=0),  # the first of them
        service_time=2,
        cancel="pool",  # the requests not yet granted: the second and the third
        release=Release(handle="pool", index=0),  # the unit of the first
    )
    def order(task_id):
        return packed


    @app.task(resource_id="packers", service_time=1)
    def late_order(task_id):
        return {"event_type": "late_packed"}
    ```

    One element of an `each` is named with `handle` and `index`. Here a task opens three child flows and two requests for a van. It hears the second child flow end, stops the third, gives up the second request and gives back the first:

    ```python title="docs/snippets/full/advanced-waiting/handles.py:handles"
    BOX = generator({"gen": "expr", "expr": "each.index"})  # from desflow.values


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

    ```python title="docs/snippets/full/advanced-waiting/pool_of_requests_low_level.py:pool"
    def model(env, sampler):
        env.registry.register_sim_parameter(PARAMS)  # one packer
        packers = DynamicResource(env, "Shop", "packers")

        def order():
            pool = [packers.request() for _ in range(3)]
            yield pool[0]
            yield env.timeout(2)  # the service
            granted = [request.triggered for request in pool]
            env.publish_event("orders-1", {"event_type": "packed", "granted": granted})
            for request in pool[1:]:
                request.cancel()  # a request not granted leaves the line
            packers.release(pool[0])

        def late_order():
            yield env.timeout(1)
            with packers.request() as request:
                yield request
                yield env.timeout(1)
            env.publish_event("late-1", {"event_type": "late_packed"})

        env.process(order())
        env.process(late_order())
    ```

An expression reads the state of a handle as `handle.<name>.triggered`, `.processed`, `.ok`, `.value` and `.alive`.

---

## Pick a Member of a Family

A resource declared with `family: true` stands for several, each with a queue of its own. Each is a **member** with a key, such as `bench[2]`. An order can go to the bench with the shortest queue, and each order can have a signal of its own:

=== "YAML"

    ```yaml title="docs/snippets/full/advanced-waiting/benches.yaml:benches"
    resources:
      # Three benches, bench[0] to bench[2], each an ordinary resource of one unit
      bench: {family: true, members: 3, current_cap: 1}
    ```

    ```yaml title="docs/snippets/full/advanced-waiting/benches.yaml:reply"
    signals:
      # One signal for each order, reply[1], reply[2], ...; the member is made at its
      # first use
      reply: {family: true, once: true}
    ```

    ```yaml title="docs/snippets/full/advanced-waiting/benches.yaml:lowest"
    pack:
      # The member of the family with the fewest users and waiting requests
      resource: {of: bench, lowest: "member.users + member.queue"}
      service: packing
      payload: {event_type: packed}
      next: thank
    ```

    ```yaml title="docs/snippets/full/advanced-waiting/benches.yaml:key"
    thank:
      # Fires this order's own signal, and no other order's
      on:
        - fire:
            signal: {of: reply, key: attr.number}
            value: thanks
      payload: {event_type: thanked}
    ```

=== "Builder"

    ```python title="docs/snippets/full/advanced-waiting/benches.py:benches"
    # Three benches, bench[0] to bench[2], each an ordinary resource of one unit
    app.add_resource("bench", family=True, members=3, current_cap=1)
    ```

    ```python title="docs/snippets/full/advanced-waiting/benches.py:reply"
    # One signal for each order, reply[1], reply[2], ...; the member is made at its first
    # use
    app.add_signal("reply", family=True, once=True)
    ```

    ```python title="docs/snippets/full/advanced-waiting/benches.py:tasks"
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

    ```python title="docs/snippets/full/advanced-waiting/benches_low_level.py:family"
    # Three benches, each an ordinary resource of one unit with its own line
    benches = {n: DynamicResource(env, "Shop", f"bench[{n}]") for n in range(3)}
    replies = {}  # one event for each order, made at its first use

    def pack(env, number):
        # The bench with the fewest users and waiting requests
        bench = min(benches.values(), key=lambda one: one.in_use + len(one.queue))
        with bench.request() as request:
            yield request
            yield env.timeout(4)
        env.publish_event(f"orders-{number}", {"event_type": "packed"})
        replies.setdefault(number, env.event()).succeed("thanks")
        env.publish_event(f"orders-{number}", {"event_type": "thanked"})

    def customer(env, number):
        yield replies.setdefault(number, env.event())
        env.publish_event(f"customers-{number}", {"event_type": "reply_heard"})
    ```

A task that should wait for the reply of its own order writes `wait: {signal: {of: reply, key: attr.number}}`.

- `{of: bench, key: ...}` is the member with that key.
- `{of: bench, lowest: ...}` is the member for which the expression is lowest. It can read `member.users`, `member.queue`, `member.level`, `member.count`, `member.putters`, `member.getters` and `member.key`.

`members: 3` makes three when the run starts. Others are made when they are first used. This works in `resource`, `seize`, `release`, `get`, `put`, a `request`, and wherever a signal is named, but not in `keep`.

A condition reads one as `queue.bench[2]` or `signal.reply[7].count`, and `members(bench)` is the list of those made so far. [Units and Queues](../resources/units-and-queues.md#several-resources-of-one-kind) shows how to set their capacity.

---

## Full Files

??? example "Park a Task Until Another Resumes It"

    === "YAML"

        ```yaml title="docs/snippets/full/advanced-waiting/parked_orders.yaml"
        # Park a Task: three orders are put aside, and one truck takes the two oldest.
        # Run it with: desflow run parked_orders.yaml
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

        egress:
          - {type: Console}
        ```

    === "Builder"

        ```python title="docs/snippets/full/advanced-waiting/parked_orders.py"
        """Park a Task: three orders are put aside, and one truck takes the two oldest.

        Run it with: python parked_orders.py
        """

        from desflow import ConsoleEgress, Resume, SimulationContext, Wait

        app = SimulationContext(sim_id="Shop", factor=0)
        app.add_arrival("orders", dist="constant", value=1, max_events=3, spawn="hold")
        app.add_arrival(
            "trucks", dist="constant", value=5, first_at=5, max_events=1, spawn="unload"
        )


        # Parks until a resume wakes it
        @app.task(wait=Wait(suspend=True))
        def hold(task_id, wait):
            # wait["suspend"]["value"] is the value of the resume that woke the order
            return {"event_type": "released", "by": wait["suspend"]["value"]}


        # Wakes the two oldest parked orders; the third stays parked
        @app.task(resume=Resume(task="hold", limit=2, value="truck-1"))
        def unload(task_id):
            return {"event_type": "unloaded"}


        app.add_egress(ConsoleEgress(format="json"))


        if __name__ == "__main__":
            app.run(until=10)
        ```

    === "Low-level"

        ```python title="docs/snippets/full/advanced-waiting/parked_orders_low_level.py"
        """Park a Task: three orders are put aside, and one truck takes the two oldest.

        Run it with: python parked_orders_low_level.py
        """

        from desflow import ConsoleEgress, SimulationContext


        def model(env, sampler):
            parked = []  # the event each parked order waits for, oldest first

            def hold(key):
                wake = env.event()
                parked.append(wake)
                value = yield wake  # the value of the succeed() that wakes it
                env.publish_event(key, {"event_type": "released", "by": value})

            def orders():
                for number in (1, 2, 3):
                    yield env.timeout(1)
                    env.process(hold(f"orders-{number}"))

            def truck():
                yield env.timeout(5)
                env.publish_event("trucks-1", {"event_type": "unloaded"})
                for wake in parked[:2]:  # the oldest first
                    wake.succeed("truck-1")

            env.process(orders())
            env.process(truck())


        # The desflow commands read this context
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until=10)
        ```

??? example "Wait for a Computed Number of Branches"

    === "YAML"

        ```yaml title="docs/snippets/full/advanced-waiting/boxes_of_an_order.yaml"
        # Wait for a Computed Number of Branches: an order goes on when two of its three boxes
        # are packed. The next task says the same with a when expression.
        # Run it with: desflow run boxes_of_an_order.yaml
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
            next: wrap
          wrap:
            # Pack three boxes and go on when two are done; the group reads only done_count
            wait:
              all:
                boxes:
                  each: [2, 5, 9]
                  group: {when: done_count >= 2}
                  branch:
                    timeout: {after: each.value}
            payload: {event_type: wrapped}

        run: {until: 30}

        egress:
          - {type: Console}
        ```

    === "Builder"

        ```python title="docs/snippets/full/advanced-waiting/boxes_of_an_order.py"
        """Wait for a Computed Number of Branches: an order goes on when two of its three boxes
        are packed. The next task says the same with a when expression.

        Run it with: python boxes_of_an_order.py
        """

        from desflow import After, ConsoleEgress, Group, SimulationContext, Wait

        app = SimulationContext(sim_id="Shop", factor=0)
        app.add_initial_arrival("orders", 1, spawn="order")


        @app.task(
            wait=Wait(
                all={
                    "boxes": Wait(
                        each=[2, 5, 9],  # one branch for each element
                        group=Group(at_least=2),  # done when two branches are
                        # each.value is the element
                        branch=Wait(timeout=After(after="each.value")),
                    )
                }
            ),
            next="wrap",
        )
        def order(task_id, wait):
            # Which branches were done
            return {"event_type": "packed", "flags": wait["boxes"]["flags"]}


        @app.task(
            wait=Wait(
                all={
                    "boxes": Wait(
                        each=[2, 5, 9],
                        group=Group(when="done_count >= 2"),
                        branch=Wait(timeout=After(after="each.value")),
                    )
                }
            )
        )
        def wrap(task_id):
            return {"event_type": "wrapped"}


        app.add_egress(ConsoleEgress(format="json"))


        if __name__ == "__main__":
            app.run(until=30)
        ```

    === "Low-level"

        ```python title="docs/snippets/full/advanced-waiting/boxes_of_an_order_low_level.py"
        """Wait for a Computed Number of Branches: an order goes on when two of its three boxes
        are packed. The next task waits in the same way.

        Run it with: python boxes_of_an_order_low_level.py
        """

        from simpy.events import Condition

        from desflow import ConsoleEgress, SimulationContext


        def model(env, sampler):
            def order(key):
                boxes = [env.timeout(seconds) for seconds in (2, 5, 9)]
                # Condition is from simpy.events
                done = yield Condition(env, lambda events, count: count >= 2, boxes)
                flags = [box in done for box in boxes]
                env.publish_event(key, {"event_type": "packed", "flags": flags})
                yield from wrap(key)

            def wrap(key):
                boxes = [env.timeout(seconds) for seconds in (2, 5, 9)]
                yield Condition(env, lambda events, count: count >= 2, boxes)
                env.publish_event(key, {"event_type": "wrapped"})

            env.process(order("orders-1"))


        # The desflow commands read this context
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until=30)
        ```

??? example "Name an Event and Cancel It"

    === "YAML"

        ```yaml title="docs/snippets/full/advanced-waiting/pool_of_requests.yaml"
        # Name an Event and Cancel It: an order asks for three packers at once, packs with the
        # first it gets, and cancels the other two requests.
        # Run it with: desflow run pool_of_requests.yaml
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

        egress:
          - {type: Console}
        ```

        ```yaml title="docs/snippets/full/advanced-waiting/handles.yaml"
        # Name an Event and Cancel It: a task opens three child flows and two requests for a
        # van, and names one of them to hear, stop, cancel or give back.
        # Run it with: desflow run handles.yaml
        simulation: {sim_id: Shop, factor: 0}

        resources:
          vans: {current_cap: 1, max_cap: 1}

        services:
          labelling: {dist: constant, value: 3 s}

        signals:
          second_done: {once: true}

        arrivals:
          orders: {initial: 1, spawn: stage}
          listeners: {initial: 1, spawn: hear_second}

        tasks:
          stage:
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
            payload: {event_type: staged}
          label_box:
            service: labelling
            on_interrupt: abandon
            on_interrupt_next: box_stopped
            payload:
              event_type: box_labelled
              box: {gen: expr, expr: arg.box}
          box_stopped:
            payload:
              event_type: box_stopped
              box: {gen: expr, expr: arg.box}
          hear_second:
            wait: {signal: second_done}
            payload: {event_type: second_box_heard}

        run: {until: 10 s}

        egress:
          - {type: Console}
        ```

    === "Builder"

        ```python title="docs/snippets/full/advanced-waiting/pool_of_requests.py"
        """Name an Event and Cancel It: an order asks for three packers at once, packs with the
        first it gets, and cancels the other two requests.

        Run it with: python pool_of_requests.py
        """

        from desflow import ConsoleEgress, Release, SimulationContext, Wait
        from desflow.values import Template

        app = SimulationContext(sim_id="Shop", factor=0)
        app.add_resource("packers", current_cap=1)
        app.add_initial_arrival("orders", 1, spawn="order")
        app.add_arrival(
            "late", dist="constant", value=1, first_at=1, max_events=1, spawn="late_order"
        )

        # Template is from desflow.values
        packed = Template(
            {"event_type": "packed", "granted": {"gen": "expr", "expr": "handle.pool.flags"}},
            name="tasks.order",
        )


        @app.task(
            # Three requests, made at once
            open={"pool": Wait(each=3, branch=Wait(request="packers"))},
            wait=Wait(handle="pool", index=0),  # the first of them
            service_time=2,
            cancel="pool",  # the requests not yet granted: the second and the third
            release=Release(handle="pool", index=0),  # the unit of the first
        )
        def order(task_id):
            return packed


        @app.task(resource_id="packers", service_time=1)
        def late_order(task_id):
            return {"event_type": "late_packed"}


        app.add_egress(ConsoleEgress(format="json"))


        if __name__ == "__main__":
            app.run(until=30)
        ```

        ```python title="docs/snippets/full/advanced-waiting/handles.py"
        """Name an Event and Cancel It: a task opens three child flows and two requests for a
        van, and names one of them to hear, stop, cancel or give back.

        Run it with: python handles.py
        """

        from desflow import (
            Cancel,
            ConsoleEgress,
            Fire,
            Interrupt,
            Listen,
            On,
            Release,
            SimulationContext,
            Wait,
        )
        from desflow.values import Template, generator

        app = (
            SimulationContext(sim_id="Shop", factor=0)
            .add_egress(ConsoleEgress(format="json"))
            .add_resource("vans", current_cap=1, max_cap=1)
            .add_service("labelling", dist="constant", value=3)
            .add_signal("second_done", once=True)
            .add_initial_arrival("orders", 1, spawn="stage")
            .add_initial_arrival("listeners", 1, spawn="hear_second")
        )

        BOX = generator({"gen": "expr", "expr": "each.index"})  # from desflow.values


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


        def with_box(event_type):
            """The record of a box, with the number the child flow was given."""
            box = {"gen": "expr", "expr": "arg.box"}
            return Template({"event_type": event_type, "box": box}, name=f"tasks.{event_type}")


        LABELLED, STOPPED = with_box("box_labelled"), with_box("box_stopped")


        @app.task(
            service_id="labelling", on_interrupt="abandon", on_interrupt_next="box_stopped"
        )
        def label_box(task_id):
            return LABELLED


        @app.task()
        def box_stopped(task_id):
            return STOPPED


        @app.task(wait=Wait(signal="second_done"))
        def hear_second(task_id):
            return {"event_type": "second_box_heard"}


        if __name__ == "__main__":
            app.run(until="10 s")
        ```

    === "Low-level"

        ```python title="docs/snippets/full/advanced-waiting/pool_of_requests_low_level.py"
        """Name an Event and Cancel It: an order asks for three packers at once, packs with the
        first it gets, and cancels the other two requests.

        Run it with: python pool_of_requests_low_level.py
        """

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DynamicResource,
            SimParameter,
            SimulationContext,
        )

        PARAMS = SimParameter(
            sim_id="Shop", resources={"packers": CapacityConfig(current_cap=1, max_cap=1)}
        )


        def model(env, sampler):
            env.registry.register_sim_parameter(PARAMS)  # one packer
            packers = DynamicResource(env, "Shop", "packers")

            def order():
                pool = [packers.request() for _ in range(3)]
                yield pool[0]
                yield env.timeout(2)  # the service
                granted = [request.triggered for request in pool]
                env.publish_event("orders-1", {"event_type": "packed", "granted": granted})
                for request in pool[1:]:
                    request.cancel()  # a request not granted leaves the line
                packers.release(pool[0])

            def late_order():
                yield env.timeout(1)
                with packers.request() as request:
                    yield request
                    yield env.timeout(1)
                env.publish_event("late-1", {"event_type": "late_packed"})

            env.process(order())
            env.process(late_order())


        # The desflow commands read this context
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until=30)
        ```

        ```python title="docs/snippets/full/advanced-waiting/handles_low_level.py"
        """Name an Event and Cancel It: a task opens three child flows and two requests for a
        van, and names one of them to hear, stop, cancel or give back.

        Run it with: python handles_low_level.py
        """

        import simpy

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DynamicResource,
            SimParameter,
            SimulationContext,
        )

        PARAMS = SimParameter(
            sim_id="Shop", resources={"vans": CapacityConfig(current_cap=1, max_cap=1)}
        )


        def model(env, sampler):
            """Builds the shop in the environment it is given."""
            env.registry.register_sim_parameter(PARAMS)
            vans = DynamicResource(env, "Shop", "vans")
            second_done = env.event()

            def label_box(key, box):
                try:
                    yield env.timeout(3)
                    env.publish_event(key, {"event_type": "box_labelled", "box": box})
                except simpy.Interrupt as stop:
                    stopped = {"status": "interrupted", "cause": stop.cause}
                    env.publish_event(key, stopped)
                    env.publish_event(key, {"event_type": "box_stopped", "box": box})

            def stage(key):
                # Open three child flows and two requests for a van, without waiting for them
                boxes = [env.process(label_box(key, box)) for box in range(3)]
                seats = [vans.request() for _ in range(2)]
                # Hear the end of the second child flow
                boxes[1].callbacks.append(lambda event: second_done.succeed())
                yield env.timeout(1)
                env.publish_event(key, {"event_type": "staged"})
                # Stop the third child flow, give up the second request, and give back the first
                boxes[2].interrupt("stop")
                seats[1].cancel()
                vans.release(seats[0])

            def hear_second(key):
                yield second_done
                env.publish_event(key, {"event_type": "second_box_heard"})

            env.process(stage("orders-1"))
            env.process(hear_second("listeners-1"))


        # The desflow commands read this context
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="10 s")
        ```

??? example "Pick a Member of a Family"

    === "YAML"

        ```yaml title="docs/snippets/full/advanced-waiting/benches.yaml"
        # Pick a Member of a Family: an order goes to the bench with the shortest line, and each
        # order has a reply signal of its own.
        # Run it with: desflow run benches.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        resources:
          # Three benches, bench[0] to bench[2], each an ordinary resource of one unit
          bench: {family: true, members: 3, current_cap: 1}

        signals:
          # One signal for each order, reply[1], reply[2], ...; the member is made at its
          # first use
          reply: {family: true, once: true}

        services:
          packing: {dist: constant, value: 4 s}

        arrivals:
          # An order every 2 s, numbered from 1 by the sequence
          orders:
            dist: constant
            value: 2 s
            spawn: pack
            attributes:
              number: {gen: sequence, start: 1}
          # The customer of each order waits for the reply
          customers:
            dist: constant
            value: 2 s
            spawn: hear_reply
            attributes:
              number: {gen: sequence, start: 1}

        tasks:
          pack:
            # The member of the family with the fewest users and waiting requests
            resource: {of: bench, lowest: "member.users + member.queue"}
            service: packing
            payload: {event_type: packed}
            next: thank
          thank:
            # Fires this order's own signal, and no other order's
            on:
              - fire:
                  signal: {of: reply, key: attr.number}
                  value: thanks
            payload: {event_type: thanked}
          hear_reply:
            wait:
              signal: {of: reply, key: attr.number}
            payload: {event_type: reply_heard}

        run: {until: 30 s}
        ```

    === "Builder"

        ```python title="docs/snippets/full/advanced-waiting/benches.py"
        """Pick a Member of a Family: an order goes to the bench with the shortest line, and each
        order has a reply signal of its own.

        Run it with: python benches.py
        """

        from desflow import ConsoleEgress, Fire, Member, On, SimulationContext, Wait
        from desflow.values import generator

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_egress(ConsoleEgress(format="json"))

        # Three benches, bench[0] to bench[2], each an ordinary resource of one unit
        app.add_resource("bench", family=True, members=3, current_cap=1)
        # One signal for each order, reply[1], reply[2], ...; the member is made at its first
        # use
        app.add_signal("reply", family=True, once=True)

        app.add_service("packing", "constant", value=4)
        app.add_arrival(
            "orders",
            "constant",
            value=2,
            spawn="pack",
            attributes={"number": generator({"gen": "sequence", "start": 1})},
        )
        # The customer of each order waits for the reply
        app.add_arrival(
            "customers",
            "constant",
            value=2,
            spawn="hear_reply",
            attributes={"number": generator({"gen": "sequence", "start": 1})},
        )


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


        @app.task(wait=Wait(signal=Member(of="reply", key="attr.number")))
        def hear_reply(task_id):
            return {"event_type": "reply_heard"}


        if __name__ == "__main__":
            app.run(until="30 s")
        ```

    === "Low-level"

        ```python title="docs/snippets/full/advanced-waiting/benches_low_level.py"
        """Pick a Member of a Family: an order goes to the bench with the shortest line, and each
        order has a reply signal of its own.

        Run it with: python benches_low_level.py
        """

        import itertools

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DynamicResource,
            SimParameter,
            SimulationContext,
        )

        ONE = CapacityConfig(current_cap=1, max_cap=1)
        PARAMS = SimParameter(
            sim_id="Shop", resources={f"bench[{number}]": ONE for number in range(3)}
        )


        def model(env, sampler):
            """Builds the shop in the environment it is given."""
            env.registry.register_sim_parameter(PARAMS)

            # Three benches, each an ordinary resource of one unit with its own line
            benches = {n: DynamicResource(env, "Shop", f"bench[{n}]") for n in range(3)}
            replies = {}  # one event for each order, made at its first use

            def pack(env, number):
                # The bench with the fewest users and waiting requests
                bench = min(benches.values(), key=lambda one: one.in_use + len(one.queue))
                with bench.request() as request:
                    yield request
                    yield env.timeout(4)
                env.publish_event(f"orders-{number}", {"event_type": "packed"})
                replies.setdefault(number, env.event()).succeed("thanks")
                env.publish_event(f"orders-{number}", {"event_type": "thanked"})

            def customer(env, number):
                yield replies.setdefault(number, env.event())
                env.publish_event(f"customers-{number}", {"event_type": "reply_heard"})


            def orders(env):
                for number in itertools.count(1):
                    yield env.timeout(2)
                    env.process(pack(env, number))
                    env.process(customer(env, number))

            env.process(orders(env))


        # The desflow commands read this context
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="30 s")
        ```
