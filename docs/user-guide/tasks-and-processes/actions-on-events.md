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

=== "Builder"

    `@app.task(on=[...])` takes the same list of mappings.

=== "Low-level"

    A low-level model adds a callback to the event, as SimPy's `event.callbacks` runs one when the event fires.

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

    `app.add_signal("closing", once=True, on=[{"fire": {"signal": "last_call", "urgent": True}}])` declares the same signal, and `app.add_signal("last_call", once=True)` the other.

=== "Low-level"

    A low-level model schedules the event with SimPy's `URGENT` priority, `env.schedule(event, URGENT)`.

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

    `@app.task(interrupt=..., spawn=...)` takes the same two mappings as dicts.

=== "Low-level"

    A low-level process calls `process.interrupt(cause)` on each process it stops, and starts the sweep with `env.process` after a timeout of 2 seconds.

`where` picks whom to interrupt, and `cause` tells them why. What they do then is their own [`on_interrupt`](tasks.md#interrupts).

---

## Listen Without Waiting

`listen` attaches an action to the next firing of a signal and lets the task go on. This task writes a note each time the shop closes, whatever else it does:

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

    A task with an `on:` list that fails a signal, and runs one entry only when a condition holds:

    ```yaml title="docs/snippets/yaml/signal_actions.yaml:actions"
    on:
      # Fail the till signal with a reason; waiters receive the failure, and a failure
      # that nobody waits for is defused, so it does not stop the run
      - fire: {signal: till, fail: true, defused: true, value: the till did not balance}
      # Run this entry only when the condition holds
      - when: t >= 10
        fire: {signal: reminder, value: last parcels, priority: 2, after: 3 s}
    ```

    The signals of that model are declared in the mapping form. `defused: true` on a signal does what `defused: true` on a `fire` does for every failure of that signal, and `family` with `members` makes three signals, `lane[0]` to `lane[2]`, when the run starts:

    ```yaml title="docs/snippets/yaml/signal_actions.yaml:signals"
    signals:
      closing: {once: true}
      till: {once: true}
      reminder: {once: true}
      # Every failure of this signal is defused, so none of them stops the run
      logged: {once: true, defused: true}
      # A family of signals: one for each lane, numbered 0 to 2
      lane: {family: true, members: 3}
    ```

    An `on:` list also turns an arrival on (`activate`) or off (`deactivate`), and wakes parked orders (`resume`, with a `task` and a `where` that keeps the instances it holds for):

    ```yaml title="docs/snippets/yaml/signal_actions.yaml:toggle"
    reopen:
      on:
        # Turn the rush source on, turn the walk-in source off, and wake the parked
        # orders of vip customers
        - {activate: rush}
        - {deactivate: walkins}
        - resume: {task: parked, where: attr.vip}
      payload: {event_type: reopened}
    ```

=== "Builder"

    `@app.task(listen={"signal": "closing", "on": [...]})` and `@app.task(on=[...])` take the same mappings, and `app.add_signal("logged", once=True, defused=True)` and `app.add_signal("lane", family=True, members=3)` declare the signals.

=== "Low-level"

    `event.callbacks.append(fn)` adds the callback, as SimPy code does.

The YAML tab also shows a signal that **fails**. Tasks that wait for it receive the failure, as if the thing they waited for had gone wrong. `defused: true` says that it is no problem when nobody waits.

`listen` hears one firing. To hear the next one too, listen again. It cannot be attached to a signal that has already happened.

---

## Be Told When a Flow Ends

A guard sits at a desk while an alarm round goes on, and must be told when it ends. `subscribe: {task: alarm}` starts the round, goes on with the work, and interrupts the guard when the round is over. The cause is `{"event": "alarm", "value": ...}` with the last record of the round. The [example](signals-and-waiting.md#example-process-events) of Signals and Waiting uses it.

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

**What reads the old value and what the new?** The next task is chosen first, then the actions run, and then the next task starts. So a `next` condition reads the old values, and the next task reads the new ones.

**At the end of a run** that waits for its open work, the actions still run before the last order counts as gone. A signal that would fire `after` some time does not keep the run alive.
