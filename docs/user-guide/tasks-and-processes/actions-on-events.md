# Actions on Events

Sometimes one event should cause another at the very same moment: when the shop closes, the packing stops, fewer orders come in, and the couriers are told. This page shows how to attach such actions to the end of a task or to a signal.

---

## Do Something When a Task Ends

List the actions under `on`. When this task ends, it stops the packing by hand, changes how often orders come, and reminds the couriers 5 seconds later:

=== "YAML"

    ```yaml title="docs/snippets/yaml/task_endings.yaml:on-actions"
    # However the task ends: stop the packing by hand, make the orders come every
    # 6 seconds, and remind the couriers 5 seconds later
    on:
      - interrupt: {task: pack_by_hand, cause: closing}
      - {path: Shop.arrival.orders.value, value: 6}
      - fire: {signal: reminder, value: last parcels, after: 5 s}
    ```

    This task turns one arrival on and another off, and wakes the parked orders of VIP customers:

    ```yaml title="docs/snippets/yaml/signal_actions.yaml:toggle"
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

    ```python title="docs/snippets/pages/task_endings.py:close"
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

    ```python title="docs/snippets/pages/signal_actions.py:toggle"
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

    ```python title="docs/snippets/pages/event_actions_low_level.py:on-end"
    def by_hand(env):
        """Packs by hand until somebody stops it."""
        try:
            yield env.timeout(100)
        except simpy.Interrupt as stop:
            seen.append((env.now, "packing stopped", stop.cause))


    def close(env):
        yield env.timeout(10)
        return {"event_type": "closed"}


    def remind(env, reminder):
        yield env.timeout(5)
        reminder.succeed("last parcels")


    def when_closed(event):
        """Runs at the moment the task ends: stop the packing by hand, make the orders come
        every 6 seconds, and remind the couriers 5 seconds later."""
        if packing.is_alive:
            packing.interrupt("closing")
        env.registry.update("Shop.arrival.orders.value", 6)
        env.process(remind(env, reminder))


    packing = env.process(by_hand(env))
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
| `resume: {task: name}` | wakes [parked](advanced-waiting.md#park-a-task-until-another-resumes-it) tasks |
| `activate: name`, `deactivate: name` | turns an arrival on or off |

Add `when: <condition>` to an action to run it only sometimes.

They run however the task ends: finished, failed with an `on_fail`, or left because the customer gave up. They do not run when an error stops the whole model.

---

## Do Something When a Signal Fires

A signal can have the same list. When `closing` fires, the couriers are told before anything else happens at that moment:

=== "YAML"

    ```yaml title="docs/snippets/yaml/task_endings.yaml:urgent"
    closing:
      once: true
      on:
        # Tell the couriers before anything else that happens at closing time
        - fire: {signal: last_call, urgent: true}
    last_call: {once: true}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/task_endings.py:urgent"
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

    ```python title="docs/snippets/pages/event_actions_low_level.py:urgent"
    last_call = env.event()


    def tell_couriers(event):
        """Runs before anything else that happens at closing time."""
        last_call._ok, last_call._value = True, None
        env.schedule(last_call, URGENT)


    closing.callbacks.append(tell_couriers)
    ```

The actions run before the tasks that wait for the signal go on.

---

## Stop Other Work

A task can interrupt others when it finishes. At closing time, each order that is still being checked is stopped, and a sweep starts 2 seconds later:

=== "YAML"

    ```yaml title="docs/snippets/yaml/task_endings.yaml:task-actions"
    # When the shop closes: stop each order still being checked, and start a sweep
    # 2 seconds later
    interrupt: {task: check, where: "process.target == 'service'", cause: closing}
    spawn: {task: sweep, after: 2 s}
    ```

=== "Builder"

    `interrupt` and `spawn` are arguments of the task that closes the shop:

    ```python title="docs/snippets/pages/task_endings.py:close"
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

    ```python title="docs/snippets/pages/event_actions_low_level.py:stop-work"
    def check(env, key):
        """Checks one order, and stops when the shop closes."""
        try:
            yield env.timeout(60)
        except simpy.Interrupt as stop:
            seen.append((env.now, f"{key} stopped", stop.cause))


    def sweep(env):
        yield env.timeout(2)
        seen.append((env.now, "swept", None))


    def close_shop(env, checks):
        """Stop each order still being checked, and start a sweep 2 seconds later."""
        yield closing
        for one in checks:
            if one.is_alive:
                one.interrupt("closing")
        env.process(sweep(env))


    checks = [env.process(check(env, key)) for key in ("orders-1", "orders-2")]
    env.process(close_shop(env, checks))
    ```

`where` picks whom to interrupt, here only the orders whose [service runs now](processes.md#see-what-runs-now). `cause` tells them why. What they do then is their own [`on_interrupt`](tasks.md#interrupts).

---

## Listen Without Waiting

`listen` attaches an action to the next firing of a signal and lets the task go on. This task asks for a note when the shop closes. What the task itself waits for is written apart, under `wait`:

=== "YAML"

    ```yaml title="docs/snippets/yaml/signal_actions.yaml:listen"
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

    ```python title="docs/snippets/pages/signal_actions.py:listen"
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

    ```python title="docs/snippets/pages/event_actions_low_level.py:listen"
    logged = env.event()


    def log_it(event):
        logged.succeed("closing seen")


    closing.callbacks.append(log_it)  # called once, when closing fires
    ```

`listen` hears one firing. To hear the next one too, listen again. It cannot be attached to a signal that has already happened.

---

## Make a Signal Fail

A signal can also bring bad news. Tasks that wait for a signal that **fails** receive the failure, as if the thing they waited for had gone wrong, and their [`on_fail`](failures.md) deals with it. `defused: true` says that it is no problem when nobody waits:

=== "YAML"

    The task that closes the shop counts the stock, and boxes are missing:

    ```yaml title="docs/snippets/yaml/signal_actions.yaml:actions"
    on:
      # Fail the stock_count signal with a reason; waiters receive the failure, and a
      # failure that nobody waits for is defused, so it does not stop the run
      - fire: {signal: stock_count, fail: true, defused: true, value: 5 boxes missing}
      # Run this entry only when the condition holds
      - when: t >= 10
        fire: {signal: reminder, value: last parcels, priority: 2, after: 3 s}
    ```

    Written on the signal itself, `defused: true` holds for all its failures. `family` with `members` makes three signals, `lane[0]` to `lane[2]`:

    ```yaml title="docs/snippets/yaml/signal_actions.yaml:signals"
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

    ```python title="docs/snippets/pages/signal_actions.py:actions"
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

    ```python title="docs/snippets/pages/signal_actions.py:signals"
    app.add_signal("closing", once=True)
    app.add_signal("stock_count", once=True)
    app.add_signal("reminder", once=True)
    # Every failure of this signal is defused, so none of them stops the run
    app.add_signal("logged", once=True, defused=True)
    # A family of signals: one for each lane, numbered 0 to 2
    app.add_signal("lane", family=True, members=3)
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/event_actions_low_level.py:fail"
    stock_count = env.event()


    def count_stock(env):
        yield env.timeout(12)
        # Whoever waits for stock_count receives this error
        stock_count.fail(RuntimeError("5 boxes missing"))
        stock_count.defused = True  # it does not stop the run when nobody waits


    env.process(count_stock(env))
    # One event for each lane, as a family of three signals
    lanes = {number: env.event() for number in range(3)}
    ```

---

## Be Told When a Flow Ends

A packer prepares parcels while the van is out, and must be told when it is back. `subscribe: {task: van_round}` starts the round, goes on with the work, and interrupts the packer when the round is over. The cause is `{"event": "van_round", "value": ...}` with the last record of the round. The [example](signals-and-waiting.md#example-process-events) of Signals and Waiting uses it.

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

**What reads the old value and what the new?** The next task is chosen first, then the actions run, and then the next task starts. So a `next` condition does not see what the actions change, and the next task does. What the task's own `set` changes is seen by both.

**At the end of a run** that waits for its open work, the actions still run before the last order counts as gone. A signal that would fire `after` some time does not keep the run alive.
