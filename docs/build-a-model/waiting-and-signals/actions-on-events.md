# Actions on Events

The end of a task or a signal can start actions at the same moment, such as firing a signal, interrupting tasks or changing a parameter.

---

## Actions at the End of a Task

List the actions under `on`. When this task ends, it stops the packing by hand, changes how often orders come, and reminds the couriers 5 seconds later:

=== "YAML"

    ```yaml title="docs/snippets/full/actions-on-events/closing_time.yaml:on-actions"
    # However the task ends: stop the packing by hand, make the orders come every
    # 6 seconds, and remind the couriers 5 seconds later
    on:
      - interrupt: {task: pack_by_hand, cause: closing}
      - {path: Shop.arrival.orders.value, value: 6}
      - fire: {signal: reminder, value: last parcels, after: 5 s}
    ```

    This task turns one arrival on and another off, and wakes the parked orders of VIP customers:

    ```yaml title="docs/snippets/full/actions-on-events/stock_count.yaml:toggle"
    reopen:
      on:
        # Turn the rush source on, turn the web source off, and wake the parked
        # orders of vip customers
        - {activate: rush}
        - {deactivate: web_orders}
        - resume: {task: parked, where: attr.vip}
      payload: {event_type: reopened}
    ```

=== "Builder"

    ```python title="docs/snippets/full/actions-on-events/closing_time.py:close"
    @app.task(
        signal="closing",
        # When the shop closes: stop each order still being checked, and start a sweep
        # 2 seconds later
        interrupt=Interrupt(
            task="check",
            where="process.target == 'service'",
            cause="closing",
        ),
        spawn=Spawn(task="sweep", after=2),
        # However the task ends: stop the packing by hand, make the orders come every
        # 6 seconds, and remind the couriers 5 seconds later
        on=[
            On(interrupt=Interrupt(task="pack_by_hand", cause="closing")),
            On(path="Shop.arrival.orders.value", value=6),
            On(fire=Fire(signal="reminder", value="last parcels", after=5)),
        ],
    )
    def close(task_id):
        return {"event_type": "closed"}
    ```

    ```python title="docs/snippets/full/actions-on-events/stock_count.py:toggle"
    @app.task(
        on=[
            # Turn the rush source on, turn the web source off, and wake the parked
            # orders of vip customers
            On(activate="rush"),
            On(deactivate="web_orders"),
            On(resume=Resume(task="parked", where="attr.vip")),
        ]
    )
    def reopen(task_id):
        return {"event_type": "reopened"}
    ```

=== "Low-level"

    A process is an event that fires when it ends. Add a function to its `callbacks`:

    ```python title="docs/snippets/full/actions-on-events/closing_time_low_level.py:on-end"
    def pack_by_hand(env, key):
        """Packs by hand, until it is done or somebody stops it."""
        try:
            yield env.timeout(2.5)
            env.publish_event(key, {"event_type": "packed_by_hand"})
        except simpy.Interrupt as stop:
            stopped = {"status": "interrupted", "cause": stop.cause}
            env.publish_event(key, stopped)

    def close(env):
        yield env.timeout(40)
        env.publish_event("closer-1", {"event_type": "closed"})

    def remind(env):
        yield env.timeout(5)
        reminder.succeed("last parcels")

    def when_closed(event):
        """Runs at the moment the task ends: stop the packing by hand, make the orders
        come every 6 seconds, and remind the couriers 5 seconds later."""
        for packing in by_hand:
            if packing.is_alive:
                packing.interrupt("closing")
        env.registry.update("Shop.arrival.orders.value", 6)
        env.process(remind(env))

    reminder = env.event()
    closing = env.process(close(env))
    closing.callbacks.append(when_closed)
    ```

These are the actions:

| Action | What it does |
|---|---|
| `fire: {signal: name, value: ...}` | fires a signal |
| `spawn: {task: name}` | starts a new entity |
| `interrupt: {task: name, cause: ...}` | interrupts running tasks |
| `path: ...` with `value: ...` | changes a parameter |
| the same with `key: ...` | changes one key of a variable that holds a mapping, and removes it when the value is null |
| `resume: {task: name}` | wakes [parked](advanced-waiting.md#park-a-task-until-another-resumes-it) tasks |
| `activate: name`, `deactivate: name` | turns an arrival on or off |

Add `when: <condition>` to an action to run it only sometimes.

They run however the task ends: finished, failed with an `on_fail`, or left by reneging or balking. They do not run when an error stops the whole model.

---

## Actions of a Signal

A signal can have the same list. When `closing` fires, the couriers are told before anything else happens at that moment:

=== "YAML"

    ```yaml title="docs/snippets/full/actions-on-events/closing_time.yaml:urgent"
    closing:
      once: true
      on:
        # Tell the couriers before anything else that happens at closing time
        - fire: {signal: last_call, urgent: true}
    last_call: {once: true}
    ```

=== "Builder"

    ```python title="docs/snippets/full/actions-on-events/closing_time.py:urgent"
    app.add_signal(
        "closing",
        once=True,
        # Tell the couriers before anything else that happens at closing time
        on=[On(fire=Fire(signal="last_call", urgent=True))],
    )
    app.add_signal("last_call", once=True)
    ```

=== "Low-level"

    Schedule the event with SimPy's `URGENT` priority, from `simpy.events`. `closing` is the process above:

    ```python title="docs/snippets/full/actions-on-events/closing_time_low_level.py:urgent"
    last_call = env.event()

    def tell_couriers(event):
        """Runs before anything else that happens at closing time."""
        last_call._ok, last_call._value = True, None
        env.schedule(last_call, URGENT)

    closing.callbacks.append(tell_couriers)
    ```

The actions run before the tasks that wait for the signal go on.

---

## Interrupt Tasks

A task can interrupt others when it finishes. At closing time, each order that is still being checked is stopped, and a sweep starts 2 seconds later:

=== "YAML"

    ```yaml title="docs/snippets/full/actions-on-events/closing_time.yaml:task-actions"
    # When the shop closes: stop each order still being checked, and start a sweep
    # 2 seconds later
    interrupt: {task: check, where: "process.target == 'service'", cause: closing}
    spawn: {task: sweep, after: 2 s}
    ```

=== "Builder"

    `interrupt` and `spawn` are arguments of the task that closes the shop:

    ```python title="docs/snippets/full/actions-on-events/closing_time.py:close"
    @app.task(
        signal="closing",
        # When the shop closes: stop each order still being checked, and start a sweep
        # 2 seconds later
        interrupt=Interrupt(
            task="check",
            where="process.target == 'service'",
            cause="closing",
        ),
        spawn=Spawn(task="sweep", after=2),
        # However the task ends: stop the packing by hand, make the orders come every
        # 6 seconds, and remind the couriers 5 seconds later
        on=[
            On(interrupt=Interrupt(task="pack_by_hand", cause="closing")),
            On(path="Shop.arrival.orders.value", value=6),
            On(fire=Fire(signal="reminder", value="last parcels", after=5)),
        ],
    )
    def close(task_id):
        return {"event_type": "closed"}
    ```

=== "Low-level"

    ```python title="docs/snippets/full/actions-on-events/closing_time_low_level.py:stop-work"
    def check(env, key):
        """Checks one order, and stops when the shop closes."""
        try:
            yield env.timeout(2)
            env.publish_event(key, {"event_type": "checked"})
            env.process(pack(env, key))
        except simpy.Interrupt as stop:
            stopped = {"status": "interrupted", "cause": stop.cause}
            env.publish_event(key, stopped)

    def sweep(env):
        yield env.timeout(2)
        env.publish_event("sweep-1", {"event_type": "swept"})

    def close_shop(env):
        """Stop each order still being checked, and start a sweep 2 seconds later."""
        yield closing
        for one in checks:
            if one.is_alive:
                one.interrupt("closing")
        env.process(sweep(env))

    env.process(close_shop(env))
    ```

    YAML and the Builder publish a record for each stopped task. Here `check` publishes its own.

`where` picks whom to interrupt, here only the orders whose [service runs now](#read-what-a-task-is-doing). `cause` gives the reason. How each task reacts is set by its own [`on_interrupt`](../tasks-and-routes/tasks.md#interrupts).

---

## Read What a Task Is Doing

A condition can read what a task is doing: `process.name` is its name, `process.instance` its number, and `process.target` what it waits for, such as `timeout`, `service`, `signal.<name>`, `resource.<name>` or `get.<name>`. In the `where` of an `interrupt` or a `running`, these describe each task that is looked at. That is how you interrupt only the orders that are being packed: `where: "process.target == 'service'"`.

In Python, `context.env.active_process` is the SimPy process that runs now.

---

## Listen Without Waiting

`listen` attaches an action to the next firing of a signal and lets the task go on. This task asks for a note when the shop closes. What the task itself waits for is written apart, under `wait`:

=== "YAML"

    ```yaml title="docs/snippets/full/actions-on-events/stock_count.yaml:listen"
    watch:
      # Adds a callback to the next firing of closing, before the task waits
      listen:
        signal: closing
        on:
          - fire: {signal: logged, value: closing seen}
      wait: {signal: closing}
      payload: {event_type: watched}
    ```

=== "Builder"

    ```python title="docs/snippets/full/actions-on-events/stock_count.py:listen"
    @app.task(
        # Adds a callback to the next firing of closing, before the task waits
        listen=Listen(
            signal="closing",
            on=[On(fire=Fire(signal="logged", value="closing seen"))],
        ),
        wait=Wait(signal="closing"),
    )
    def watch(task_id):
        return {"event_type": "watched"}
    ```

=== "Low-level"

    ```python title="docs/snippets/full/actions-on-events/stock_count_low_level.py:listen"
    logged = env.event()

    def log_it(event):
        logged.succeed("closing seen")

    closing.callbacks.append(log_it)  # called once, when closing fires
    ```

`listen` hears one firing. To hear the next one too, listen again. It cannot be attached to a signal that has already happened.

---

## Make a Signal Fail

A signal can also **fail**. The tasks that wait for it receive the failure, and their [`on_fail`](../tasks-and-routes/failures-and-errors.md) deals with it. With `defused: true`, a failure that no task waits for does not stop the run:

=== "YAML"

    The task that closes the shop counts the stock, and boxes are missing:

    ```yaml title="docs/snippets/full/actions-on-events/stock_count.yaml:actions"
    on:
      # Fail the stock_count signal with a reason; waiters receive the failure, and a
      # failure that nobody waits for is defused, so it does not stop the run
      - fire: {signal: stock_count, fail: true, defused: true, value: 5 boxes missing}
      # Run this entry only when the condition holds
      - when: t >= 10
        fire: {signal: reminder, value: last parcels, priority: 2, after: 3 s}
    ```

    Written on the signal itself, `defused: true` holds for all its failures. `family` with `members` makes three signals, `lane[0]` to `lane[2]`:

    ```yaml title="docs/snippets/full/actions-on-events/stock_count.yaml:signals"
    signals:
      closing: {once: true}
      stock_count: {once: true}
      reminder: {once: true}
      # Every failure of this signal is defused, so none of them stops the run
      logged: {once: true, defused: true}
      # A family of signals: one for each lane, numbered 0 to 2
      lane: {family: true, members: 3}
    ```

=== "Builder"

    ```python title="docs/snippets/full/actions-on-events/stock_count.py:actions"
    @app.task(
        signal="closing",
        on=[
            # Fail the stock_count signal with a reason; waiters receive the failure, and
            # a failure that nobody waits for is defused, so it does not stop the run
            On(
                fire=Fire(
                    signal="stock_count",
                    fail=True,
                    defused=True,
                    value="5 boxes missing",
                )
            ),
            # Run this entry only when the condition holds
            On(
                when="t >= 10",
                fire=Fire(
                    signal="reminder",
                    value="last parcels",
                    priority=2,
                    after=3,
                ),
            ),
        ],
    )
    def close(task_id):
        return {"event_type": "closed"}
    ```

    ```python title="docs/snippets/full/actions-on-events/stock_count.py:signals"
    app.add_signal("closing", once=True)
    app.add_signal("stock_count", once=True)
    app.add_signal("reminder", once=True)
    # Every failure of this signal is defused, so none of them stops the run
    app.add_signal("logged", once=True, defused=True)
    # A family of signals: one for each lane, numbered 0 to 2
    app.add_signal("lane", family=True, members=3)
    ```

=== "Low-level"

    ```python title="docs/snippets/full/actions-on-events/stock_count_low_level.py:fail"
    stock_count = env.event()

    def close(env):
        yield env.timeout(10)
        env.publish_event("closers-1", {"event_type": "closed"})
        closing.succeed()
        # Whoever waits for stock_count receives this error
        stock_count.fail(RuntimeError("5 boxes missing"))
        stock_count.defused = True  # it does not stop the run when nobody waits
        yield env.timeout(3)
        reminder.succeed("last parcels")

    env.process(close(env))
    # One event for each lane, as a family of three signals
    lanes = {number: env.event() for number in range(3)}
    ```

---

## End of a Flow

`subscribe` starts a task, goes on at once, and interrupts the subscriber when that flow ends. Here a packer prepares parcels while the van is out: `subscribe: {task: van_round}` starts the round, and interrupts the packer when it is over. The cause is `{"event": "van_round", "value": ...}` with the last record of the round. The [example](signals-and-waiting.md#example-process-events) of Signals and Waiting uses it.

From a process, `context.subscribe(event)` does the same for any SimPy event that has not happened yet.

---

## All Settings of `fire`

| Setting | What it does | Works with |
|---|---|---|
| `value` | the value that the waiting tasks get | |
| `from: name` | takes the value, or the failure, of a signal or of the last run of a task for the same order. With nothing to take it fires nothing and logs a warning | not with `value` or `fail` |
| `after: 5 s` | fires later. The signal counts as fired at once, so nobody can fire it again | signals that happen once |
| `urgent: true` | the waiting tasks go on before everything else at that moment | signals that happen once; not with `priority` |
| `priority: 2` | the order among things at the same moment. 0 is urgent and 1 is normal | signals that happen once; not with `urgent` |
| `fail: true` | fails the signal, with `value` as the reason | not with `from` |
| `defused: true` | a failure that nobody waits for does not stop the run. Written on the signal itself, it holds for all its failures | `fail` |

**Order of the steps:** the next task is chosen first, then the actions run, and then the next task starts. So a `next` condition does not see what the actions change, and the next task does. What the task's own `set` changes is seen by both.

**At the end of a run** that waits for its open work, the actions still run before the last order counts as gone. A signal that would fire `after` some time does not keep the run alive.

---

## Full Files

??? example "Actions at the End of a Task"

    === "YAML"

        ```yaml title="docs/snippets/full/actions-on-events/closing_time.yaml"
        # Do Something When a Task Ends: the shop closes at 40 seconds. That stops the work that
        # still runs, changes how often orders come, and tells the couriers.
        # Run it with: desflow run closing_time.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        resources:
          packers: {current_cap: 1, max_cap: 1, queue: priority, preempt: true}

        services:
          checking: {dist: constant, value: 2 s}
          packing: {dist: constant, value: 2.5 s}

        arrivals:
          orders: {dist: constant, value: 3 s, spawn: check}
          # One rush order, which takes the packer from another order
          rush: {dist: constant, value: 39 s, max_events: 1, spawn: rush_pack}
          closer: {dist: constant, value: 40 s, max_events: 1, spawn: close}
          couriers: {initial: 1, spawn: hear_last_call}

        signals:
          closing:
            once: true
            on:
              # Tell the couriers before anything else that happens at closing time
              - fire: {signal: last_call, urgent: true}
          last_call: {once: true}
          reminder: {once: true}

        tasks:
          check:
            service: checking
            on_interrupt: abandon
            payload: {event_type: checked}
            next: pack
          pack:
            service: packing
            resource: packers
            priority: 1
            # An order that loses its packer to a rush order is packed by hand instead
            on_interrupt: abandon
            on_interrupt_next: pack_by_hand
            payload: {event_type: packed}
          pack_by_hand:
            service: packing
            on_interrupt: abandon
            payload: {event_type: packed_by_hand}
          rush_pack:
            service: packing
            resource: packers
            priority: 0
            payload: {event_type: rush_packed}
          close:
            signal: closing
            # When the shop closes: stop each order still being checked, and start a sweep
            # 2 seconds later
            interrupt: {task: check, where: "process.target == 'service'", cause: closing}
            spawn: {task: sweep, after: 2 s}
            # However the task ends: stop the packing by hand, make the orders come every
            # 6 seconds, and remind the couriers 5 seconds later
            on:
              - interrupt: {task: pack_by_hand, cause: closing}
              - {path: Shop.arrival.orders.value, value: 6}
              - fire: {signal: reminder, value: last parcels, after: 5 s}
            payload: {event_type: closed}
          sweep:
            payload: {event_type: swept}
          # The couriers hear the last call, and then the reminder
          hear_last_call:
            wait: {signal: last_call}
            payload: {event_type: last_call_heard}
            next: hear_reminder
          hear_reminder:
            wait: {signal: reminder}
            payload:
              event_type: reminded
              about: {gen: expr, expr: wait.reminder.value}

        run: {until: 1 min}
        ```

    === "Builder"

        ```python title="docs/snippets/full/actions-on-events/closing_time.py"
        """Do Something When a Task Ends: the shop closes at 40 seconds. That stops the work that
        still runs, changes how often orders come, and tells the couriers.

        Run it with: python closing_time.py
        """

        from desflow import (
            ConsoleEgress,
            Fire,
            Interrupt,
            On,
            SimulationContext,
            Spawn,
            Wait,
        )

        app = (
            SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            .add_egress(ConsoleEgress(format="json"))
            .add_resource("packers", current_cap=1, max_cap=1, queue="priority", preempt=True)
            .add_service("checking", dist="constant", value=2)
            .add_service("packing", dist="constant", value=2.5)
            .add_arrival("orders", dist="constant", value=3, spawn="check")
            # One rush order, which takes the packer from another order
            .add_arrival("rush", dist="constant", value=39, max_events=1, spawn="rush_pack")
            .add_arrival("closer", dist="constant", value=40, max_events=1, spawn="close")
            .add_initial_arrival("couriers", 1, spawn="hear_last_call")
        )

        app.add_signal(
            "closing",
            once=True,
            # Tell the couriers before anything else that happens at closing time
            on=[On(fire=Fire(signal="last_call", urgent=True))],
        )
        app.add_signal("last_call", once=True)
        app.add_signal("reminder", once=True)


        @app.task(service_id="checking", on_interrupt="abandon", next="pack")
        def check(task_id):
            return {"event_type": "checked"}


        # An order that loses its packer to a rush order is packed by hand instead
        @app.task(
            service_id="packing",
            resource_id="packers",
            priority=1,
            on_interrupt="abandon",
            on_interrupt_next="pack_by_hand",
        )
        def pack(task_id):
            return {"event_type": "packed"}


        @app.task(service_id="packing", on_interrupt="abandon")
        def pack_by_hand(task_id):
            return {"event_type": "packed_by_hand"}


        @app.task(service_id="packing", resource_id="packers", priority=0)
        def rush_pack(task_id):
            return {"event_type": "rush_packed"}


        @app.task(
            signal="closing",
            # When the shop closes: stop each order still being checked, and start a sweep
            # 2 seconds later
            interrupt=Interrupt(
                task="check",
                where="process.target == 'service'",
                cause="closing",
            ),
            spawn=Spawn(task="sweep", after=2),
            # However the task ends: stop the packing by hand, make the orders come every
            # 6 seconds, and remind the couriers 5 seconds later
            on=[
                On(interrupt=Interrupt(task="pack_by_hand", cause="closing")),
                On(path="Shop.arrival.orders.value", value=6),
                On(fire=Fire(signal="reminder", value="last parcels", after=5)),
            ],
        )
        def close(task_id):
            return {"event_type": "closed"}


        @app.task()
        def sweep(task_id):
            return {"event_type": "swept"}


        # The couriers hear the last call, and then the reminder
        @app.task(wait=Wait(signal="last_call"), next="hear_reminder")
        def hear_last_call(task_id):
            return {"event_type": "last_call_heard"}


        @app.task(wait=Wait(signal="reminder"))
        def hear_reminder(task_id, wait):
            return {"event_type": "reminded", "about": wait["reminder"]["value"]}


        if __name__ == "__main__":
            app.run(until="1 min")
        ```

    === "Low-level"

        ```python title="docs/snippets/full/actions-on-events/closing_time_low_level.py"
        """Do Something When a Task Ends: the shop closes at 40 seconds. That stops the work that
        still runs, changes how often orders come, and tells the couriers.

        Run it with: python closing_time_low_level.py
        """

        import itertools

        import simpy
        from simpy.events import URGENT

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
            arrival={"orders": DistributionConfig(dist="constant", value=3)},
            resources={"packers": CapacityConfig(current_cap=1, max_cap=1)},
        )


        def model(env, sampler):
            """Builds the shop in the environment it is given."""
            env.registry.register_sim_parameter(PARAMS)
            packers = DynamicResource(env, "Shop", "packers", queue="priority", preempt=True)
            by_hand = []  # the packing by hand that was started
            checks = []  # the checks that were started

            def pack(env, key):
                try:
                    with packers.request(priority=1) as request:
                        yield request
                        yield env.timeout(2.5)
                    env.publish_event(key, {"event_type": "packed"})
                except simpy.Interrupt:
                    # The rush order took the packer
                    by_hand.append(env.process(pack_by_hand(env, key)))

            def rush_pack(env):
                yield env.timeout(39)
                with packers.request(priority=0) as request:
                    yield request
                    yield env.timeout(2.5)
                env.publish_event("rush-1", {"event_type": "rush_packed"})

            def pack_by_hand(env, key):
                """Packs by hand, until it is done or somebody stops it."""
                try:
                    yield env.timeout(2.5)
                    env.publish_event(key, {"event_type": "packed_by_hand"})
                except simpy.Interrupt as stop:
                    stopped = {"status": "interrupted", "cause": stop.cause}
                    env.publish_event(key, stopped)

            def close(env):
                yield env.timeout(40)
                env.publish_event("closer-1", {"event_type": "closed"})

            def remind(env):
                yield env.timeout(5)
                reminder.succeed("last parcels")

            def when_closed(event):
                """Runs at the moment the task ends: stop the packing by hand, make the orders
                come every 6 seconds, and remind the couriers 5 seconds later."""
                for packing in by_hand:
                    if packing.is_alive:
                        packing.interrupt("closing")
                env.registry.update("Shop.arrival.orders.value", 6)
                env.process(remind(env))

            reminder = env.event()
            closing = env.process(close(env))
            closing.callbacks.append(when_closed)

            last_call = env.event()

            def tell_couriers(event):
                """Runs before anything else that happens at closing time."""
                last_call._ok, last_call._value = True, None
                env.schedule(last_call, URGENT)

            closing.callbacks.append(tell_couriers)

            def check(env, key):
                """Checks one order, and stops when the shop closes."""
                try:
                    yield env.timeout(2)
                    env.publish_event(key, {"event_type": "checked"})
                    env.process(pack(env, key))
                except simpy.Interrupt as stop:
                    stopped = {"status": "interrupted", "cause": stop.cause}
                    env.publish_event(key, stopped)

            def sweep(env):
                yield env.timeout(2)
                env.publish_event("sweep-1", {"event_type": "swept"})

            def close_shop(env):
                """Stop each order still being checked, and start a sweep 2 seconds later."""
                yield closing
                for one in checks:
                    if one.is_alive:
                        one.interrupt("closing")
                env.process(sweep(env))

            env.process(close_shop(env))

            def orders(env):
                gap = env.registry.get_config("Shop.arrival.orders")
                for number in itertools.count(1):
                    yield env.timeout(sampler.sample(gap))
                    checks.append(env.process(check(env, f"orders-{number}")))

            def couriers(env):
                """The couriers hear the last call, and then the reminder."""
                yield last_call
                env.publish_event("couriers-1", {"event_type": "last_call_heard"})
                about = yield reminder
                env.publish_event("couriers-1", {"event_type": "reminded", "about": about})

            env.process(orders(env))
            env.process(rush_pack(env))
            env.process(couriers(env))


        # The desflow commands read this context
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="1 min")
        ```

??? example "Make a Signal Fail"

    === "YAML"

        ```yaml title="docs/snippets/full/actions-on-events/stock_count.yaml"
        # Listen Without Waiting, and Make a Signal Fail: at 10 seconds the shop closes and
        # boxes are missing. At 20 seconds it opens again, and the parked orders of VIP
        # customers go on.
        # Run it with: desflow run stock_count.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        signals:
          closing: {once: true}
          stock_count: {once: true}
          reminder: {once: true}
          # Every failure of this signal is defused, so none of them stops the run
          logged: {once: true, defused: true}
          # A family of signals: one for each lane, numbered 0 to 2
          lane: {family: true, members: 3}

        arrivals:
          closers: {dist: constant, value: 10 s, spawn: close, max_events: 1}
          reopeners: {dist: constant, value: 20 s, spawn: reopen, max_events: 1}
          watchers: {initial: 1, spawn: watch}
          # A source that starts off, and one that runs until it is turned off
          rush: {dist: constant, value: 5 s, active: false, spawn: tick}
          web_orders:
            dist: constant
            value: 4 s
            spawn: parked
            attributes:
              vip: {gen: boolean, p: 0.8}

        tasks:
          close:
            signal: closing
            on:
              # Fail the stock_count signal with a reason; waiters receive the failure, and a
              # failure that nobody waits for is defused, so it does not stop the run
              - fire: {signal: stock_count, fail: true, defused: true, value: 5 boxes missing}
              # Run this entry only when the condition holds
              - when: t >= 10
                fire: {signal: reminder, value: last parcels, priority: 2, after: 3 s}
            payload: {event_type: closed}
          watch:
            # Adds a callback to the next firing of closing, before the task waits
            listen:
              signal: closing
              on:
                - fire: {signal: logged, value: closing seen}
            wait: {signal: closing}
            payload: {event_type: watched}
          # An order that parks until it is woken
          parked:
            wait: {suspend: true}
            payload: {event_type: woken}
          tick:
            payload: {event_type: ticked}
          reopen:
            on:
              # Turn the rush source on, turn the web source off, and wake the parked
              # orders of vip customers
              - {activate: rush}
              - {deactivate: web_orders}
              - resume: {task: parked, where: attr.vip}
            payload: {event_type: reopened}

        run: {until: 30 s}
        ```

    === "Builder"

        ```python title="docs/snippets/full/actions-on-events/stock_count.py"
        """Listen Without Waiting, and Make a Signal Fail: at 10 seconds the shop closes and boxes
        are missing. At 20 seconds it opens again, and the parked orders of VIP customers go on.

        Run it with: python stock_count.py
        """

        from desflow import ConsoleEgress, Fire, Listen, On, Resume, SimulationContext, Wait
        from desflow.values import generator

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_egress(ConsoleEgress(format="json"))

        app.add_signal("closing", once=True)
        app.add_signal("stock_count", once=True)
        app.add_signal("reminder", once=True)
        # Every failure of this signal is defused, so none of them stops the run
        app.add_signal("logged", once=True, defused=True)
        # A family of signals: one for each lane, numbered 0 to 2
        app.add_signal("lane", family=True, members=3)

        app.add_arrival("closers", "constant", value=10, spawn="close", max_events=1)
        app.add_arrival("reopeners", "constant", value=20, spawn="reopen", max_events=1)
        app.add_arrival("watchers", gap=float("inf"), initial=1, spawn="watch")
        app.add_arrival("rush", "constant", value=5, active=False, spawn="tick")
        app.add_arrival(
            "web_orders",
            "constant",
            value=4,
            spawn="parked",
            attributes={"vip": generator({"gen": "boolean", "p": 0.8})},
        )


        @app.task(
            signal="closing",
            on=[
                # Fail the stock_count signal with a reason; waiters receive the failure, and
                # a failure that nobody waits for is defused, so it does not stop the run
                On(
                    fire=Fire(
                        signal="stock_count",
                        fail=True,
                        defused=True,
                        value="5 boxes missing",
                    )
                ),
                # Run this entry only when the condition holds
                On(
                    when="t >= 10",
                    fire=Fire(
                        signal="reminder",
                        value="last parcels",
                        priority=2,
                        after=3,
                    ),
                ),
            ],
        )
        def close(task_id):
            return {"event_type": "closed"}


        @app.task(
            # Adds a callback to the next firing of closing, before the task waits
            listen=Listen(
                signal="closing",
                on=[On(fire=Fire(signal="logged", value="closing seen"))],
            ),
            wait=Wait(signal="closing"),
        )
        def watch(task_id):
            return {"event_type": "watched"}


        @app.task(wait=Wait(suspend=True))
        def parked(task_id):
            return {"event_type": "woken"}


        @app.task()
        def tick(task_id):
            return {"event_type": "ticked"}


        @app.task(
            on=[
                # Turn the rush source on, turn the web source off, and wake the parked
                # orders of vip customers
                On(activate="rush"),
                On(deactivate="web_orders"),
                On(resume=Resume(task="parked", where="attr.vip")),
            ]
        )
        def reopen(task_id):
            return {"event_type": "reopened"}


        if __name__ == "__main__":
            app.run(until="30 s")
        ```

    === "Low-level"

        ```python title="docs/snippets/full/actions-on-events/stock_count_low_level.py"
        """Listen Without Waiting, and Make a Signal Fail: at 10 seconds the shop closes and boxes
        are missing. At 20 seconds it opens again, and the parked orders of VIP customers go on.

        Run it with: python stock_count_low_level.py
        """

        import itertools

        from desflow import ConsoleEgress, SimulationContext


        def model(env, sampler):
            """Builds the shop in the environment it is given."""
            closing = env.event()
            reminder = env.event()

            logged = env.event()

            def log_it(event):
                logged.succeed("closing seen")

            closing.callbacks.append(log_it)  # called once, when closing fires

            stock_count = env.event()

            def close(env):
                yield env.timeout(10)
                env.publish_event("closers-1", {"event_type": "closed"})
                closing.succeed()
                # Whoever waits for stock_count receives this error
                stock_count.fail(RuntimeError("5 boxes missing"))
                stock_count.defused = True  # it does not stop the run when nobody waits
                yield env.timeout(3)
                reminder.succeed("last parcels")

            env.process(close(env))
            # One event for each lane, as a family of three signals
            lanes = {number: env.event() for number in range(3)}
            assert len(lanes) == 3

            def watch(env):
                yield closing
                env.publish_event("watchers-1", {"event_type": "watched"})

            parked = []  # for each order, whether it is of a vip customer, and its event

            def park(env, key, vip):
                wake = env.event()
                parked.append((vip, wake))
                yield wake
                env.publish_event(key, {"event_type": "woken"})

            def web_orders(env):
                """An order every 4 seconds, until the shop opens again at 20 seconds."""
                # The random stream that the YAML and the Builder file draw from
                stream = sampler.generator("arrivals.web_orders.attributes.vip")
                for number in itertools.count(1):
                    yield env.timeout(4)
                    if env.now >= 20:
                        return
                    env.process(park(env, f"web_orders-{number}", vip=stream.random() < 0.8))

            rush_is_on = env.event()

            def rush(env):
                """A tick every 5 seconds, which counts only while the source is on."""
                numbers = itertools.count(1)
                while True:
                    yield env.timeout(5)
                    if rush_is_on.triggered:
                        key = f"rush-{next(numbers)}"
                        env.publish_event(key, {"event_type": "ticked"})

            def reopen(env):
                """Turns the rush source on, and wakes the parked orders of vip customers."""
                yield env.timeout(20)
                env.publish_event("reopeners-1", {"event_type": "reopened"})
                rush_is_on.succeed()
                for vip, wake in parked:
                    if vip:
                        wake.succeed()

            env.process(watch(env))
            env.process(web_orders(env))
            env.process(reopen(env))
            env.process(rush(env))


        # The desflow commands read this context
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="30 s")
        ```
