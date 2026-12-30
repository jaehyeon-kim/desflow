# SimPy Compatibility

desflow is built on [SimPy](https://simpy.readthedocs.io/), a Python library for discrete-event simulation, and keeps its event list, its clock, its processes and its resources. This page explains each part of SimPy, with an example in plain SimPy, and lists how to write every feature of it in desflow.

SimPy 4.1.2 has 98 features for a model:

- **Native: 95.** A test runs a plain SimPy 4.1.2 model and the same model in desflow, and compares the event times, outcomes and balances.
- **Gap: 1.** desflow gives other times, order or values than SimPy, or has no key for the feature.
- **Differences kept by design: 2.** desflow behaves differently on purpose.

To move a SimPy program to desflow, start with [Coming from SimPy](https://jaehyeon.me/desflow/latest/reference/simpy/coming-from-simpy/index.md).

______________________________________________________________________

## Where desflow Differs

**Holds the functions that run when an event is processed.** In [Events and Timeout](#events-and-timeout).

- SimPy: `Event.callbacks`
- **What differs:** A Builder `on=` refuses a callable. A generator started with `add_process` can add a function to an event's callbacks.

**Lets an interrupted process wait again for the event it waited for before.** In [Interrupts](#interrupts).

- SimPy: A process waits again for the same event after an interrupt
- **Difference kept by design:** In YAML and the builder, a task that is interrupted in the queue of a resource asks for it again, at the back of the line, where a SimPy process keeps its place. A task that waits for anything else, such as a time or another task, goes on with the same wait. To keep the place in the queue, write the task as a SimPy process: the low-level API gives SimPy's order.

**Refuses a capacity of 0 or below for a resource, container or store.** In [Resources](#resources).

- SimPy: Capacity must be above 0
- **Difference kept by design:** A resource, store or container may have a capacity of 0, at the start or later, because its capacity changes during a run: a shift with no packers, a shelf that is closed. At capacity 0 a resource grants no request, and a store or container accepts no put, until the capacity rises; a get still takes what a store or container holds.

______________________________________________________________________

## Environment

An `Environment` holds the clock and the **event list**, which is ordered by time. `env.step()` takes the earliest event, moves the clock to its time and runs its callbacks. `env.run(until=...)` repeats that until a time or an event. Two events at one time run in the order in which they were scheduled, unless one has the higher priority. [Two Things at the Same Moment](https://jaehyeon.me/desflow/latest/build-a-model/ways-to-write-it/low-level-api/#order-at-one-instant) shows how to change that order.

In plain SimPy: two events in the wrong order

```python
def event_list():
    """Two events scheduled out of order are processed in time order."""
    env = simpy.Environment()
    env.timeout(2.6)  # order 2 arrives
    env.timeout(1.5)  # order 1 is packed
    seen = []
    while env.peek() != math.inf:  # peek is the time of the next event
        seen.append((env.peek(), env.now))
        env.step()  # take the earliest event, move the clock to its time
    return seen, env.now
```

The event at 2.6 was scheduled first, but the event at 1.5 comes first. Each pair is the time of the next event and the clock before the step:

```text
event list: [(1.5, 0), (2.6, 1.5)], clock at 2.6
```

**Starts the simulation clock at a given time instead of 0.** Explained in [Initial Time](https://jaehyeon.me/desflow/latest/build-a-model/time-and-run-control/start-end-and-warm-up/#initial-time).

- SimPy: `Environment(initial_time)`
- YAML: `simulation.initial_time`
- Builder: `SimulationContext(..., initial_time=100)`
- Low-level: `DynamicRealtimeEnvironment(initial_time=100)`

**Gives the current simulation time.** Explained in [Read the Current Time](https://jaehyeon.me/desflow/latest/build-a-model/time-and-run-control/#read-the-current-time).

- SimPy: `Environment.now`
- YAML: `t` in a condition, such as `t < 110`
- Builder: `context.env.now`
- Low-level: `env.now`

**Gives the process whose code is running at this moment.** Explained in [What a Process Can Do](https://jaehyeon.me/desflow/latest/build-a-model/custom-logic-in-code/processes/#what-a-process-can-do).

- SimPy: `Environment.active_process`
- YAML: `process.name`, `process.instance`, `process.target` in a condition
- Builder: `context.env.active_process`; `.name` and `.target` on a process
- Low-level: `env.active_process.name`, `.target`

**Starts a process that runs alongside the one that started it, which carries on without waiting.** Explained in [Start a Process Without Waiting](https://jaehyeon.me/desflow/latest/build-a-model/waiting-and-signals/signals-and-waiting/#start-a-process-without-waiting).

- SimPy: `env.process(...)` without `yield`
- YAML: `spawn: {task: courier}`
- Builder: `@app.task(spawn=...)`, or `context.spawn(generator)`
- Low-level: `env.process(generator)`

**Puts an event on the schedule with a priority and a delay.** Explained in [Actions at the End of a Task](https://jaehyeon.me/desflow/latest/build-a-model/waiting-and-signals/actions-on-events/#actions-at-the-end-of-a-task).

- SimPy: `Environment.schedule(event, priority, delay)`
- YAML: `fire: {signal: s, after: 5 s}` on a signal with `once: true`
- Builder: `{"fire": {"signal": "s", "after": 5}}` in `on=`, or `context.env.schedule(event, priority, delay)`
- Low-level: `env.schedule(event, priority, delay)`

**Orders events due at the same time: an urgent event is processed before a normal one.** Explained in [Actions at the End of a Task](https://jaehyeon.me/desflow/latest/build-a-model/waiting-and-signals/actions-on-events/#actions-at-the-end-of-a-task).

- SimPy: `URGENT` and `NORMAL` event priorities
- YAML: `fire: {signal: s, urgent: true}` or `fire: {signal: s, priority: 2}` on a signal with `once: true`
- Builder: `{"fire": {"signal": "s", "urgent": True}}` in `on=` (`"priority": 2` for another priority), or `simpy.events.URGENT` in `context.env.schedule`
- Low-level: `env.schedule(event, URGENT)`

**Processes events due at the same time and with the same priority in the order they were scheduled.** Explained in [Wait for the First](https://jaehyeon.me/desflow/latest/build-a-model/waiting-and-signals/wait-for-one-or-all/#wait-for-the-first).

- SimPy: Events at one time run in the order they were scheduled
- YAML: `wait: {any: {stock: {signal: restocked}, limit: {timeout: 3}}}`
- Builder: `wait=Wait(any={...})`
- Low-level: `yield a | b`
- Where desflow differs: When the first branch has happened, the task goes on. The other branches that waited for a signal, a time or a condition end then. A child flow that has not finished runs on, as a process does in SimPy. A request that has not been granted is taken back. In SimPy it stays in the queue when the rest of the process stands inside its `with` block.

**Gives the time of the next scheduled event, or infinity when none is left.** Explained in [Step and Peek](https://jaehyeon.me/desflow/latest/build-a-model/time-and-run-control/drive-a-run-from-python/#step-and-peek).

- SimPy: `Environment.peek()`
- YAML: `run: {steps: true}` publishes `peek` after each step, or `SimulationContext.from_yaml(path).start()`, then `.peek()`
- Builder: `app.peek()`
- Low-level: `env.peek()`

**Processes the next event, and raises `EmptySchedule` when none is left.** Explained in [Step and Peek](https://jaehyeon.me/desflow/latest/build-a-model/time-and-run-control/drive-a-run-from-python/#step-and-peek).

- SimPy: `Environment.step()`
- YAML: `run: {steps: true}`, or `SimulationContext.from_yaml(path).start()`, then `.step()`
- Builder: `app.start()`, `app.step()`, `app.close()`
- Low-level: `env.step()`
- Where desflow differs: `run.steps` publishes the step count and the clock after each step of a run; stepping a model by hand is for a script, which steps the context from `from_yaml` as it steps a builder context.

**Steps through the events of the model one at a time from a script.** Explained in [Step and Peek](https://jaehyeon.me/desflow/latest/build-a-model/time-and-run-control/drive-a-run-from-python/#step-and-peek).

- SimPy: A step processes only the model's events
- YAML: `SimulationContext.from_yaml(path).start()`, then `.step()` and `.peek()`; `processes:` entries are model events
- Builder: `app.start()`, `app.step()`, `app.peek()`; `add_process` functions are model events
- Low-level: `env.step()` and `env.peek()`
- Where desflow differs: With only desflow's own events left, `step()` raises `EmptySchedule` and `peek()` gives infinity, but the queue is not empty: `run()` and `finish()` with an `until` still process those events, and a run with no `until` ends when only they are left.

**Runs until no event is left.** Explained in [End After a Time](https://jaehyeon.me/desflow/latest/build-a-model/time-and-run-control/start-end-and-warm-up/#end-after-a-time).

- SimPy: `run()` with no `until`
- YAML: `run:` with no `until`
- Builder: `app.run()` with no `until`
- Low-level: `env.run()` with no `until`

**Runs until the clock reaches a given time.** Explained in [End After a Time](https://jaehyeon.me/desflow/latest/build-a-model/time-and-run-control/start-end-and-warm-up/#end-after-a-time).

- SimPy: `run(until=time)`
- YAML: `run.until`, or `run.segments` for several stops with a `look` at each
- Builder: `app.run(until=...)`
- Low-level: `env.run(until=...)`

**Runs until a given event is processed.** Explained in [Stop Early](https://jaehyeon.me/desflow/latest/build-a-model/time-and-run-control/start-end-and-warm-up/#stop-early).

- SimPy: `run(until=event)`
- YAML: `run.stop: {signal: closing}` beside `run.until`
- Builder: `app.run(until=..., stop=Stop(signal="closing"))`, a signal's name, or a function returning an event
- Low-level: `env.run(until=event)`
- Where desflow differs: When the stop and `until` fall at the same time, `until` ends the run first, as SimPy's own `until` would.

**Returns the value of the event a run stops at, or raises its exception when it failed.** Explained in [Stop Early](https://jaehyeon.me/desflow/latest/build-a-model/time-and-run-control/start-end-and-warm-up/#stop-early).

- SimPy: The value or exception of `run(until=event)`
- YAML: `SimulationContext.from_yaml(path).run()` returns the value; `desflow run` exits with an error when the stop failed
- Builder: `app.run(until=..., stop=...)` and `app.finish()` return the value
- Low-level: `env.run(until=event)`

**Continues a stopped run up to a later time.** Explained in [Run in Segments](https://jaehyeon.me/desflow/latest/build-a-model/time-and-run-control/drive-a-run-from-python/#run-in-segments).

- SimPy: `run(until=t)` again with a later `t`
- YAML: `app = SimulationContext.from_yaml(file)`, then `app.start()`, `app.advance(until)` and `app.finish()`
- Builder: `app.start()`, `app.advance(until)`, `app.finish()`
- Low-level: `env.run(until=)`, called again; `env.resume_pacing()`

**Runs the callbacks of the event a run stopped at when the run continues.** Explained in [Run in Segments](https://jaehyeon.me/desflow/latest/build-a-model/time-and-run-control/drive-a-run-from-python/#run-in-segments).

- SimPy: Callbacks of the stopping event run when the run resumes
- YAML: `app = SimulationContext.from_yaml(file)`, then `app.start()`, `app.advance(until)` and `app.finish()`
- Builder: `app.start()`, `app.advance(until)`, `app.finish()`
- Low-level: `env.run(until=)`, called again; `env.resume_pacing()`

**Changes how the environment schedules or steps events, in a class of your own.** Explained in [Use Your Own Environment](https://jaehyeon.me/desflow/latest/build-a-model/custom-logic-in-code/call-python-from-yaml/#use-your-own-environment).

- SimPy: A subclass of `Environment`
- YAML: `simulation: {environment: !python module.Env}`
- Builder: `SimulationContext(environment=Env)`
- Low-level: `class Env(DynamicRealtimeEnvironment)`

______________________________________________________________________

## Events and Timeout

An event happens once. It is **pending** at first, **triggered** when `succeed(value)` or `fail(exception)` schedules it, and **processed** when the environment has run its **callbacks**. A `timeout` is triggered from the start. A process that yields an event adds itself to the callbacks, so one event can wake several processes.

In desflow, an event that tasks fire and wait for is a **signal**. It fires once, as in SimPy, or again and again with `once: false`. [Signals and Waiting](https://jaehyeon.me/desflow/latest/build-a-model/waiting-and-signals/signals-and-waiting/index.md) shows both.

In plain SimPy: a callback and two processes wait for one event

```python
def events():
    """An event is triggered once, and its callbacks and waiting processes run when it is processed."""
    env = simpy.Environment()
    packed = env.event()
    log = []
    packed.callbacks.append(
        lambda event: log.append(f"callback at {env.now}: {event.value}")
    )

    def courier(name):
        value = yield packed  # every process waiting on the event resumes with its value
        log.append(f"{name} at {env.now}: {value}")

    env.process(courier("courier 1"))
    env.process(courier("courier 2"))

    def packer():
        yield env.timeout(1.5)
        packed.succeed("order 1")  # triggers the event, which schedules it for now

    env.process(packer())
    env.run()
    return log, (packed.triggered, packed.processed, packed.ok)
```

The callback was added first, so it runs first. Both couriers go on at the same moment, with the value of the event:

```text
callback at 1.5: order 1
courier 1 at 1.5: order 1
courier 2 at 1.5: order 1
triggered, processed, ok: (True, True, True)
```

**Marks an event as successful with a value, and wakes every process that waits for it.** Explained in [Wait Conditions](https://jaehyeon.me/desflow/latest/build-a-model/waiting-and-signals/signals-and-waiting/#wait-conditions).

- SimPy: `Event.succeed(value)` waking every waiter
- YAML: `signals: [restocked]`, `signal: restocked` on the firing task and `wait: {signal: restocked}`; `wait: {suspend: true}` and `resume: {task, where, value, limit}` wake instances that no signal names
- Builder: `add_signal`, `@app.task(signal=...)`, `wait=Wait(signal=...)`, or `context.signal(name).fire(value)`
- Low-level: `Signal(env, name)`: `yield signal.wait()` and `signal.fire(value)`

**Marks an event as failed with an exception, which is raised in every process that waits for it.** Explained in [Wait Conditions](https://jaehyeon.me/desflow/latest/build-a-model/waiting-and-signals/signals-and-waiting/#wait-conditions).

- SimPy: `Event.fail(exception)`
- YAML: a failing task with `signal`; its waiters fail with its reason
- Builder: the same, or `context.signal(name).fail(reason)`
- Low-level: `signal.fail(reason)`; waiters receive `SignalFailed`

**Lets an event succeed or fail only once.** Explained in [One-Time and Repeating Signals](https://jaehyeon.me/desflow/latest/build-a-model/waiting-and-signals/signals-and-waiting/#one-time-and-repeating-signals).

- SimPy: An event that triggers once
- YAML: `signals: {closing: {}}`, or `once: false` to re-arm
- Builder: `add_signal(name)`, or `once=False` to re-arm
- Low-level: `Signal(env, name)`, or `once=False` to re-arm

**Gives an event the outcome and value of another event, so one event can set off the next.** Explained in [Actions at the End of a Task](https://jaehyeon.me/desflow/latest/build-a-model/waiting-and-signals/actions-on-events/#actions-at-the-end-of-a-task).

- SimPy: `Event.trigger(event)`
- YAML: `on: [{fire: {signal, from}}, {spawn: {...}}]` on a task or a signal, `fire` with `fail`, `defused` and `priority`, `when` on an entry, and `listen` on a task for a callback added during the run
- Builder: `on=[...]` on `@app.task` and `add_signal`
- Low-level: `event.callbacks.append(fn)`, `ev.trigger(other)`, `ev.defused = True`

**Holds the functions that run when an event is processed.** Explained in [Actions at the End of a Task](https://jaehyeon.me/desflow/latest/build-a-model/waiting-and-signals/actions-on-events/#actions-at-the-end-of-a-task). desflow does this in another way: see [Where desflow Differs](#where-desflow-differs).

- SimPy: `Event.callbacks`
- YAML: `on: [{fire: {signal, from}}, {spawn: {...}}]` on a task or a signal, `fire` with `fail`, `defused` and `priority`, `when` on an entry, and `listen` on a task for a callback added during the run
- Builder: `on=[...]` on `@app.task` and `add_signal`
- Low-level: `event.callbacks.append(fn)`, `ev.trigger(other)`, `ev.defused = True`

**Marks a failed event as handled, so its exception does not stop the run.** Explained in [Actions at the End of a Task](https://jaehyeon.me/desflow/latest/build-a-model/waiting-and-signals/actions-on-events/#actions-at-the-end-of-a-task).

- SimPy: `Event.defused`
- YAML: `on: [{fire: {signal, from}}, {spawn: {...}}]` on a task or a signal, `fire` with `fail`, `defused` and `priority`, `when` on an entry, and `listen` on a task for a callback added during the run
- Builder: `on=[...]` on `@app.task` and `add_signal`
- Low-level: `event.callbacks.append(fn)`, `ev.trigger(other)`, `ev.defused = True`

**Stops the run with the exception of a failed event that no process or callback handles.** Explained in [Unhandled Failures](https://jaehyeon.me/desflow/latest/build-a-model/tasks-and-routes/failures-and-errors/#unhandled-failures).

- SimPy: A failed event nobody handles stops the run
- YAML: `run: {on_unhandled_failure: continue}` to go on, `stop` is the default
- Builder: `run(on_unhandled_failure=...)` or `start(on_unhandled_failure=...)`
- Low-level: `DynamicRealtimeEnvironment(on_unhandled_failure=...)`

**Tell whether an event has been triggered, has been processed and succeeded, and give its value.** Explained in [Wait Conditions](https://jaehyeon.me/desflow/latest/build-a-model/waiting-and-signals/signals-and-waiting/#wait-conditions).

- SimPy: `Event.triggered`, `processed`, `ok` and `value`
- YAML: `signal.<name>.count`, `.ok` and `.value` in a condition
- Builder: `context.signal(name).wait()` and its SimPy attributes, or the signal's `count`, `ok` and `value`
- Low-level: the same attributes of SimPy events and `Signal`

**Combine events into one that waits for all of them (`&`) or for the first of them (`|`).** Explained in [Wait for the First](https://jaehyeon.me/desflow/latest/build-a-model/waiting-and-signals/wait-for-one-or-all/#wait-for-the-first).

- SimPy: `a & b` and `a | b`
- YAML: `wait: {any: {stock: {signal: restocked}, limit: {timeout: 3}}}`
- Builder: `wait=Wait(any={...})`
- Low-level: `yield a | b`
- Where desflow differs: When the first branch has happened, the task goes on. The other branches that waited for a signal, a time or a condition end then. A child flow that has not finished runs on, as a process does in SimPy. A request that has not been granted is taken back. In SimPy it stays in the queue when the rest of the process stands inside its `with` block.

**An event that happens after a delay.** Explained in [A Timed Step](https://jaehyeon.me/desflow/latest/build-a-model/tasks-and-routes/tasks/#a-timed-step).

- SimPy: `Timeout(delay)`
- YAML: a task with `service` or `service_time` and no `resource`
- Builder: `@app.task(service_id=...)` with no resource
- Low-level: `yield env.timeout(delay)`

**An event that happens after a delay and carries a value.** Explained in [Wait Conditions](https://jaehyeon.me/desflow/latest/build-a-model/waiting-and-signals/signals-and-waiting/#wait-conditions).

- SimPy: `Timeout(delay, value)`
- YAML: `wait: {timeout: {after: 40 s, value: ...}}`
- Builder: the same mapping in `wait=`
- Low-level: `env.timeout(delay, value)`

______________________________________________________________________

## Processes

A process is a Python generator that SimPy runs. Each `yield` gives SimPy an event, and the process goes on when that event is processed. The process is an event too, which triggers when the generator returns. So another process can wait for it and gets its return value, or its exception.

In desflow, each run of a task is such a process.

In plain SimPy: a shop waits for each packing

```python
def processes():
    """A process is a generator; yielding another process waits for it and returns its value."""
    env = simpy.Environment()
    log = []

    def pack(order):
        yield env.timeout(1.5)
        return f"order {order} packed"

    def shop():
        for order in (1, 2):
            yield env.timeout(2)  # time to the next arrival
            result = yield env.process(pack(order))  # wait for the child
            log.append((env.now, result))

    env.process(shop())
    env.run()
    return log
```

An order comes 2 seconds after the last one was packed, and packing takes 1.5 seconds:

```text
[(3.5, 'order 1 packed'), (7.0, 'order 2 packed')]
```

**Starts a process and suspends the one that started it until the new process ends.** Explained in [Wait Conditions](https://jaehyeon.me/desflow/latest/build-a-model/waiting-and-signals/signals-and-waiting/#wait-conditions).

- SimPy: Start a process and wait for it
- YAML: `wait: {task: inspect}`
- Builder: `wait=Wait(task="inspect")`, or `yield context.call("inspect")`
- Low-level: `yield env.process(child())`

**Gives the waiting process the value a process returns when it ends.** Explained in [Wait Conditions](https://jaehyeon.me/desflow/latest/build-a-model/waiting-and-signals/signals-and-waiting/#wait-conditions).

- SimPy: A process's return value
- YAML: `wait.inspect.value.<field>`, the last payload of the child flow
- Builder: the same, or the value of `context.call(...)`
- Low-level: `value = yield env.process(child())`

**Raises an exception from a process in the process that waits for it.** Explained in [Wait Conditions](https://jaehyeon.me/desflow/latest/build-a-model/waiting-and-signals/signals-and-waiting/#wait-conditions).

- SimPy: An exception in a process reaches the process that waits for it
- YAML: `fail`, `fail_reason` and `on_fail` on a task, and `on_fail` alone for a failed wait or step; a failure no `on_fail` handles fails the waiting task
- Builder: the same, and a function that raises fails its task
- Low-level: `try: yield env.process(child())` and `except`
- Where desflow differs: By default (`on_unhandled_failure` is `stop`) a failure no task waits for stops the run, matching SimPy and the low-level API, where an exception nobody handles stops the run; under `on_unhandled_failure` of `continue` it ends the entity's flow in YAML and the builder, publishes `failed` and is counted, and the run goes on.

**Tells whether a process is still running.** Explained in [Wait Conditions](https://jaehyeon.me/desflow/latest/build-a-model/waiting-and-signals/signals-and-waiting/#wait-conditions).

- SimPy: `Process.is_alive`
- YAML: `wait.<branch>.done`, `.ok` and `.value` after the wait
- Builder: the process `context.spawn` and `context.call` return
- Low-level: the process `env.process` returns

**Gives the event a process waits for at this moment.** Explained in [What a Process Can Do](https://jaehyeon.me/desflow/latest/build-a-model/custom-logic-in-code/processes/#what-a-process-can-do).

- SimPy: `Process.target`
- YAML: `process.name`, `process.instance`, `process.target` in a condition
- Builder: `context.env.active_process`; `.name` and `.target` on a process
- Low-level: `env.active_process.name`, `.target`

**Gives the name of the function that started a process.** Explained in [What a Process Can Do](https://jaehyeon.me/desflow/latest/build-a-model/custom-logic-in-code/processes/#what-a-process-can-do).

- SimPy: `Process.name`
- YAML: `process.name`, `process.instance`, `process.target` in a condition
- Builder: `context.env.active_process`; `.name` and `.target` on a process
- Low-level: `env.active_process.name`, `.target`

**Suspends a process until another process, started earlier, ends.** Explained in [Wait Conditions](https://jaehyeon.me/desflow/latest/build-a-model/waiting-and-signals/signals-and-waiting/#wait-conditions).

- SimPy: Wait for a process that is already running
- YAML: `wait: {running: {task: charge, where: ...}}`
- Builder: the same in `wait=`, or `yield` a process from `context.spawn` or `call`
- Low-level: `yield process`

**Starts a process after a delay instead of now.** Explained in [Start a Process Without Waiting](https://jaehyeon.me/desflow/latest/build-a-model/waiting-and-signals/signals-and-waiting/#start-a-process-without-waiting).

- SimPy: `start_delayed(env, generator, delay)`
- YAML: `spawn: {task: courier, after: 3 s}`
- Builder: `spawn=Spawn(task=..., after=...)`, or `context.spawn(generator, delay=3)`
- Low-level: `simpy.util.start_delayed(env, generator, 3)`

______________________________________________________________________

## Conditions

`a | b` triggers when the first of the two events is processed, and `a & b` when both are. They are the classes `AnyOf` and `AllOf`, which `env.any_of(events)` and `env.all_of(events)` build from a list. The value holds the events that have been processed, so `event in result` tells which ones.

In plain SimPy: a courier waits for an order or for a limit

```python
def conditions():
    """`|` waits for the first of several events, `&` for all of them."""
    env = simpy.Environment()
    log = []

    def courier():
        packed = env.timeout(2.0, value="packed")
        limit = env.timeout(1.0, value="limit")
        first = yield packed | limit  # AnyOf: holds every event processed so far
        log.append((env.now, packed in first, limit in first))
        both = yield packed & env.timeout(3.0)  # AllOf: waits for both
        log.append((env.now, len(both.todict())))

    env.process(courier())
    env.run()
    return log
```

At 1.0 the limit was processed and the packing was not. The second wait ends at 4.0, when both events are in the value:

```text
[(1.0, False, True), (4.0, 2)]
```

**An event that happens when the first of several events happens.** Explained in [Wait for the First](https://jaehyeon.me/desflow/latest/build-a-model/waiting-and-signals/wait-for-one-or-all/#wait-for-the-first).

- SimPy: `AnyOf` and `env.any_of`
- YAML: `wait: {any: {stock: {signal: restocked}, limit: {timeout: 3}}}`
- Builder: `wait=Wait(any={...})`
- Low-level: `yield a | b`
- Where desflow differs: When the first branch has happened, the task goes on. The other branches that waited for a signal, a time or a condition end then. A child flow that has not finished runs on, as a process does in SimPy. A request that has not been granted is taken back. In SimPy it stays in the queue when the rest of the process stands inside its `with` block.

**An event that happens when all of several events have happened.** Explained in [Wait for All](https://jaehyeon.me/desflow/latest/build-a-model/waiting-and-signals/wait-for-one-or-all/#wait-for-all).

- SimPy: `AllOf` and `env.all_of`
- YAML: `wait: {all: {...}}`
- Builder: `wait=Wait(all={...})`
- Low-level: `yield a & b`

**Gives the events of a condition that have happened, with their values, in the order of the condition.** Explained in [Wait for the First](https://jaehyeon.me/desflow/latest/build-a-model/waiting-and-signals/wait-for-one-or-all/#wait-for-the-first).

- SimPy: `ConditionValue`
- YAML: `wait: {any: {stock: {signal: restocked}, limit: {timeout: 3}}}`
- Builder: `wait=Wait(any={...})`
- Low-level: `yield a | b`
- Where desflow differs: When the first branch has happened, the task goes on. The other branches that waited for a signal, a time or a condition end then. A child flow that has not finished runs on, as a process does in SimPy. A request that has not been granted is taken back. In SimPy it stays in the queue when the rest of the process stands inside its `with` block.

**Fails a condition at once when one of its events fails.** Explained in [Wait for All](https://jaehyeon.me/desflow/latest/build-a-model/waiting-and-signals/wait-for-one-or-all/#wait-for-all).

- SimPy: A member that fails fails the condition
- YAML: `wait: {all: {...}}`
- Builder: `wait=Wait(all={...})`
- Low-level: `yield a & b`

**Builds a condition from other conditions, such as `(a & b) | c`.** Explained in [Nest Any and All](https://jaehyeon.me/desflow/latest/build-a-model/waiting-and-signals/wait-for-one-or-all/#nest-any-and-all).

- SimPy: Nested and mixed conditions
- YAML: `wait: {all: {look: {task: inspect}, either: {any: {...}}}}`
- Builder: `wait=Wait(all={...})` with nested groups
- Low-level: `yield (a | b) & c`

**Builds a condition with a rule of your own that decides when it happens.** Explained in [Wait for Some of Them](https://jaehyeon.me/desflow/latest/build-a-model/waiting-and-signals/wait-for-one-or-all/#wait-for-some-of-them).

- SimPy: `Condition(env, evaluate, events)` with a rule of your own
- YAML: `wait: {at_least: 2, of: {...}}`
- Builder: `wait=Wait(at_least=2, of={...})`
- Low-level: `Condition(env, lambda evs, c: c >= 2, [...])`

**Builds a condition from an empty list of events, which happens at once.** Explained in [Wait for All](https://jaehyeon.me/desflow/latest/build-a-model/waiting-and-signals/wait-for-one-or-all/#wait-for-all).

- SimPy: A condition over no events
- YAML: `wait: {any: {}}` or `wait: {all: {}}`
- Builder: `wait=Wait(any={})`
- Low-level: `env.any_of([])`

**Uses a request, get or put as one of the events of a condition.** Explained in [Wait for a Unit, an Item or Room](https://jaehyeon.me/desflow/latest/build-a-model/waiting-and-signals/wait-for-one-or-all/#wait-for-a-unit-an-item-or-room).

- SimPy: A request, get or put as a member of a condition
- YAML: `wait: {request: packers}`, `wait: {get: {store: parcels}}`, `wait: {put: {store: ...}}`
- Builder: `wait=Wait(request="packers")` or `wait=Wait(get=Transfer(...))`
- Low-level: `yield req | env.timeout(3)`

______________________________________________________________________

## Interrupts

`process.interrupt(cause)` raises `simpy.Interrupt` at the `yield` where the process waits. It is scheduled as `URGENT`, so it comes before every other event of that time. The process can catch it and go on. A process cannot interrupt itself or one that has ended: that raises `RuntimeError`.

In desflow, `on_interrupt` says what a task does then. The example does by hand what `resume` does.

In plain SimPy: a packer takes a break

```python
def interrupts():
    """A packer is interrupted at 1.0 s and finds how much of the 1.5 s packing is left."""
    env = simpy.Environment()
    log = []

    def packer():
        left = 1.5
        while left > 0:
            started = env.now
            try:
                yield env.timeout(left)
                left = 0
            except (
                simpy.Interrupt
            ) as interrupt:  # raised inside the process, at its yield
                left -= env.now - started
                log.append((env.now, interrupt.cause, left))
                yield env.timeout(0.5)  # the break
        log.append((env.now, "packed", 0))

    process = env.process(packer())

    def supervisor():
        yield env.timeout(1.0)
        process.interrupt("break")  # the cause is any object

    env.process(supervisor())
    env.run()
    return log
```

The packer stops at 1.0 with half a second left, rests for half a second and finishes at 2.0:

```text
[(1.0, 'break', 0.5), (2.0, 'packed', 0)]
```

**Raises an `Interrupt` in a process that is waiting, with a cause.** Explained in [Interrupt from Another Task](https://jaehyeon.me/desflow/latest/learn/shop-logic/interruptions/#interrupt-from-another-task).

- SimPy: `Process.interrupt(cause)` while the process waits
- YAML: `interrupt: {task: waiter}` on a scenario step or a task; `on_interrupt` on the task
- Builder: `context.interrupt("waiter")`; `@app.task(on_interrupt=...)`
- Low-level: `process.interrupt(cause)`, caught as `simpy.Interrupt`
- Where desflow differs: A task's own `spawn:` and `interrupt:` keys run in a fixed order, interrupt first, so one task cannot interrupt the instance it spawns with them. List a `spawn` and then an `interrupt` in `on:`, which run in the order written, or use `context.spawn` and `context.interrupt`.

**Interrupts a process during a delay, which ends the delay early.** Explained in [Handle the Interrupted Order](https://jaehyeon.me/desflow/latest/learn/shop-logic/interruptions/#handle-the-interrupted-order).

- SimPy: An interrupt during a timeout
- YAML: `on_interrupt: resume`, `restart` or `abandon`, and `on_interrupt_run` for a task that runs first
- Builder: `@app.task(on_interrupt=...)`
- Low-level: `except simpy.Interrupt`, then request again

**The exception an interrupted process receives, and the cause given with it.** Explained in [Handle the Interrupted Order](https://jaehyeon.me/desflow/latest/learn/shop-logic/interruptions/#handle-the-interrupted-order).

- SimPy: `Interrupt` and `Interrupt.cause`
- YAML: `on_interrupt: resume`, `restart` or `abandon`, and `on_interrupt_run` for a task that runs first
- Builder: `@app.task(on_interrupt=...)`
- Low-level: `except simpy.Interrupt`, then request again

**Delivers several interrupts sent at the same time one after another, in the order they were sent.** Explained in [Handle the Interrupted Order](https://jaehyeon.me/desflow/latest/learn/shop-logic/interruptions/#handle-the-interrupted-order).

- SimPy: Several interrupts at one time arrive in order
- YAML: `on_interrupt: resume`, `restart` or `abandon`, and `on_interrupt_run` for a task that runs first
- Builder: `@app.task(on_interrupt=...)`
- Low-level: `except simpy.Interrupt`, then request again

**Lets an interrupted process wait again for the event it waited for before.** Difference kept by design: see [Where desflow Differs](#where-desflow-differs).

- SimPy: A process waits again for the same event after an interrupt
- YAML: `on_interrupt: resume` on the task
- Builder: `@app.task(on_interrupt="resume")`
- Low-level: `yield request` again after `simpy.Interrupt`, as in SimPy

**Interrupts the calling process when a given event happens, most often the end of another process.** Explained in [End of a Flow](https://jaehyeon.me/desflow/latest/build-a-model/waiting-and-signals/actions-on-events/#end-of-a-flow).

- SimPy: `subscribe_at(event)`
- YAML: `subscribe: {task: charger}`
- Builder: `@app.task(subscribe=...)`, or `context.subscribe(event)`
- Low-level: `simpy.util.subscribe_at(event)`

______________________________________________________________________

## Resources

A `Resource` has a number of units. `request()` is an event that triggers when a unit is free, and leaving its `with` block gives the unit back, or takes a waiting request out of the queue. `PriorityResource` serves the lowest `priority` number first. With `PreemptiveResource`, such a request also takes the unit of a user with a higher number, who gets an interrupt with a `Preempted` object as its cause.

In desflow, one class, `DynamicResource`, does all three, and its capacity can change during a run.

In plain SimPy: three orders and one packer

```python
def resource():
    """Three orders at 0 s and one packer: each waits in the queue for the one before."""
    env = simpy.Environment()
    packers = simpy.Resource(env, capacity=1)
    log = []

    def order(name):
        with packers.request() as request:  # leaving the block releases the packer
            yield request
            log.append((name, env.now))
            yield env.timeout(1.5)

    for name in "ABC":
        env.process(order(name))
    env.run()
    return log
```

Each order waits for the one before it:

```text
[('A', 0), ('B', 1.5), ('C', 3.0)]
```

In plain SimPy: an express order goes first

```python
def priority():
    """The packer is busy at 0 s; a lower priority number is served first, ties in arrival order."""
    env = simpy.Environment()
    packers = simpy.PriorityResource(env, capacity=1)
    log = []

    def order(name, priority, arrives):
        yield env.timeout(arrives)
        with packers.request(priority=priority) as request:
            yield request
            log.append((name, env.now))
            yield env.timeout(1.5)

    env.process(order("first", priority=1, arrives=0))
    env.process(order("standard", priority=1, arrives=0.5))
    env.process(order("express", priority=0, arrives=1.0))
    env.run()
    return log
```

The express order arrives after the standard one and is served before it:

```text
[('first', 0), ('express', 1.5), ('standard', 3.0)]
```

In plain SimPy: an express order takes the packer

```python
def preemptive():
    """An express order takes the packer from a standard one, which is interrupted."""
    env = simpy.Environment()
    packers = simpy.PreemptiveResource(env, capacity=1)
    log = []

    def standard():
        with packers.request(priority=1) as request:
            yield request
            try:
                yield env.timeout(1.5)
                log.append(("standard packed", env.now))
            except simpy.Interrupt as interrupt:
                cause = interrupt.cause  # a Preempted object
                log.append(("standard preempted", env.now, cause.usage_since))

    def express():
        yield env.timeout(1.0)
        with packers.request(priority=0) as request:  # preempt=True is the default
            yield request
            yield env.timeout(1.0)
            log.append(("express packed", env.now))

    env.process(standard())
    env.process(express())
    env.run()
    return log
```

The standard order has used the packer since 0 and loses it at 1.0. It does not get the packer back unless it asks again:

```text
[('standard preempted', 1.0, 0), ('express packed', 2.0)]
```

**Gives the maximum capacity of a resource, container or store.** Explained in [Declare a Resource](https://jaehyeon.me/desflow/latest/build-a-model/resources-and-queues/units-and-queues/#declare-a-resource).

- SimPy: `capacity`
- YAML: `resources.<name>.current_cap`
- Builder: `add_resource(name, current_cap=2, ...)`
- Low-level: `CapacityConfig(current_cap=2, ...)`

**Asks for a unit of a resource and waits for it, then gives it back.** Explained in [Declare a Resource](https://jaehyeon.me/desflow/latest/build-a-model/resources-and-queues/units-and-queues/#declare-a-resource).

- SimPy: `Resource.request()` and `release(request)`
- YAML: `resource: packers` on a task
- Builder: `@app.task(resource_id="packers")`
- Low-level: `with packers.request() as req: yield req`

**Gives a resource one unit when no capacity is set.** Explained in [Declare a Resource](https://jaehyeon.me/desflow/latest/build-a-model/resources-and-queues/units-and-queues/#declare-a-resource).

- SimPy: Capacity defaults to 1
- YAML: `resources: {packers: {}}`; `current_cap: .inf` for no limit
- Builder: `add_resource("packers")`; `current_cap=float("inf")` for no limit
- Low-level: `DynamicResource(env, sim_id, name)` with no registry entry; `CapacityConfig(current_cap=float("inf"))` for no limit

**Refuses a capacity of 0 or below for a resource, container or store.** Difference kept by design: see [Where desflow Differs](#where-desflow-differs).

- SimPy: Capacity must be above 0
- YAML: `current_cap: 0` on a resource
- Builder: `add_resource(name, current_cap=0)`
- Low-level: `DynamicResource(env, ..., current_cap=0)`

**Gives the number of units of a resource in use.** Explained in [Read the Queue and Users](https://jaehyeon.me/desflow/latest/build-a-model/resources-and-queues/units-and-queues/#read-the-queue-and-users).

- SimPy: `Resource.count`
- YAML: `users.<resource>` and `queue.<resource>` in a condition, such as `balk: queue.machine >= 2`
- Builder: `get_resource(name).count`, `.users` and `.queue`
- Low-level: `resource.count`, `.users` and `.queue`, the list of waiting requests in service order
- Where desflow differs: A `lifo` queue serves the newest request first, which SimPy has no counterpart of.

**Gives the requests that wait for a unit of a resource.** Explained in [Read the Queue and Users](https://jaehyeon.me/desflow/latest/build-a-model/resources-and-queues/units-and-queues/#read-the-queue-and-users).

- SimPy: `Resource.queue`
- YAML: `users.<resource>` and `queue.<resource>` in a condition, such as `balk: queue.machine >= 2`
- Builder: `get_resource(name).count`, `.users` and `.queue`
- Low-level: `resource.count`, `.users` and `.queue`, the list of waiting requests in service order
- Where desflow differs: A `lifo` queue serves the newest request first, which SimPy has no counterpart of.

**Gives the requests that hold a unit of a resource.** Explained in [Read the Queue and Users](https://jaehyeon.me/desflow/latest/build-a-model/resources-and-queues/units-and-queues/#read-the-queue-and-users).

- SimPy: `Resource.users`
- YAML: `users.<resource>` and `queue.<resource>` in a condition, such as `balk: queue.machine >= 2`
- Builder: `get_resource(name).count`, `.users` and `.queue`
- Low-level: `resource.count`, `.users` and `.queue`, the list of waiting requests in service order
- Where desflow differs: A `lifo` queue serves the newest request first, which SimPy has no counterpart of.

**Gives back a unit of a resource when a `with` block ends, or cancels the request if the block ends before the grant.** Explained in [Grant, Cancel and Release](https://jaehyeon.me/desflow/latest/build-a-model/resources-and-queues/units-and-queues/#grant-cancel-and-release).

- SimPy: `Request` as a context manager
- YAML: `patience`, or an interrupt with `on_interrupt: abandon`
- Builder: the same
- Low-level: `request.cancel()`, or leaving the `with` block

**Withdraws a request that still waits for a unit.** Explained in [Grant, Cancel and Release](https://jaehyeon.me/desflow/latest/build-a-model/resources-and-queues/units-and-queues/#grant-cancel-and-release).

- SimPy: `Request.cancel()` before the grant
- YAML: `patience`, or an interrupt with `on_interrupt: abandon`
- Builder: the same
- Low-level: `request.cancel()`, or leaving the `with` block

**Gives back a unit that a request already holds.** Explained in [Grant, Cancel and Release](https://jaehyeon.me/desflow/latest/build-a-model/resources-and-queues/units-and-queues/#grant-cancel-and-release).

- SimPy: `cancel()` after the grant
- YAML: an interrupt with `on_interrupt: abandon` gives the unit back, as `release(request)` does; for a request made with `open`, `cancel` after the grant releases nothing, and `release: {handle: <name>}` does
- Builder: the same
- Low-level: `request.cancel()` releases nothing; `resource.release(request)`

**The event that gives back a unit, and the request it gives back.** Explained in [Grant, Cancel and Release](https://jaehyeon.me/desflow/latest/build-a-model/resources-and-queues/units-and-queues/#grant-cancel-and-release).

- SimPy: `Release` and `Release.request`
- YAML: implicit: a task releases its units when it ends
- Builder: `get_resource(name).release(request)`
- Low-level: `resource.release(request)` returns a `DynamicRelease` whose `request` is the request

**Gives the time a request was granted its unit.** Explained in [Read the Queue and Users](https://jaehyeon.me/desflow/latest/build-a-model/resources-and-queues/units-and-queues/#read-the-queue-and-users).

- SimPy: `Request.usage_since`
- YAML: `usage_since` in the `preempted` record
- Builder: `get_resource(name).users[i].usage_since`, and the `preempted` record
- Low-level: `request.usage_since`

**Holds units of more than one resource at the same time.** Explained in [Request Several Resources](https://jaehyeon.me/desflow/latest/build-a-model/resources-and-queues/hold-several-resources/#request-several-resources).

- SimPy: Hold several resources at once
- YAML: `resource: [picker, bench]`, acquired in that order; `keep` hands units to the next task; `seize` keeps a unit across later tasks until `release`
- Builder: `@app.task(resource_id=["picker", "bench"], keep=[...])`, or `seize=` and `release=`
- Low-level: nested `with` blocks
- Where desflow differs: A model whose tasks acquire two resources in opposite orders gets a warning when it is built, because those tasks could each wait for ever; it runs as SimPy runs it. Two requests under one `all` wait are made together, so another task that acquires the two one after the other, in either order, gets the warning too. A task that keeps a unit for a task that requests it in its wait is refused, because the wait would queue behind the unit it keeps.

**Leaves the queue when a unit is not granted within a time limit.** Explained in [Renege After a Wait](https://jaehyeon.me/desflow/latest/learn/shop-logic/patience/#renege-after-a-wait).

- SimPy: Reneging: `req | env.timeout(patience)`
- YAML: `patience: 3 min` on a task, and `on_renege` for the task that follows
- Builder: `@app.task(..., patience=180)`
- Low-level: `yield req | env.timeout(patience)`, then `req not in result`

**Does not join the queue when a condition holds, such as the queue being too long.** Explained in [Limit the Queue](https://jaehyeon.me/desflow/latest/learn/shop-logic/patience/#limit-the-queue).

- SimPy: Balking: a check before `request()`
- YAML: `balk: <condition>` on a task
- Builder: `@app.task(..., balk="...")`
- Low-level: an `if` before the request

**Asks for a unit with a priority, and a lower number is served first.** Explained in [Task Priority](https://jaehyeon.me/desflow/latest/build-a-model/resources-and-queues/priority-and-urgent-orders/#task-priority).

- SimPy: `PriorityResource.request(priority)`
- YAML: `queue: priority` on the resource and `priority` on a task
- Builder: `add_resource(..., queue="priority")` and `@app.task(priority=...)`
- Low-level: `DynamicResource(..., queue="priority")` and `request(priority=...)`
- Where desflow differs: Equal priorities are served first in, first out, as in SimPy; desflow also offers `fifo` and `lifo` queues, under which a request's priority is ignored.

**Gives a request priority 0 when none is set.** Explained in [Task Priority](https://jaehyeon.me/desflow/latest/build-a-model/resources-and-queues/priority-and-urgent-orders/#task-priority).

- SimPy: Default request priority 0
- YAML: a task with no `priority` on a `queue: priority` resource
- Builder: `@app.task(resource_id=...)` with no `priority`
- Low-level: `request()` with no priority

**Orders waiting requests by priority, then by the time they were made, then preempting before not preempting.** Explained in [Task Priority](https://jaehyeon.me/desflow/latest/build-a-model/resources-and-queues/priority-and-urgent-orders/#task-priority).

- SimPy: Queue key `(priority, time, not preempt)`
- YAML: `queue: priority` on the resource and `priority` on a task
- Builder: `add_resource(..., queue="priority")` and `@app.task(priority=...)`
- Low-level: `DynamicResource(..., queue="priority")` and `request(priority=...)`
- Where desflow differs: Equal priorities are served first in, first out, as in SimPy; desflow also offers `fifo` and `lifo` queues, under which a request's priority is ignored.

**Lets a request with a higher priority take a unit from its user, unless it asks not to preempt.** Explained in [Preemption](https://jaehyeon.me/desflow/latest/build-a-model/resources-and-queues/priority-and-urgent-orders/#preemption).

- SimPy: `PreemptiveResource` and `request(preempt=False)`
- YAML: `resources.<name>.preempt: true` with `queue: priority`; `preempt: false` on a task opts out, and `preempt` on a task, a `seize` or a `request` mapping can be an expression read for each request
- Builder: `add_resource(..., queue="priority", preempt=True)`
- Low-level: `DynamicResource(..., queue="priority", preempt=True)` and `request(priority, preempt=True)`

**Picks as the user to preempt the one whose request has the largest key: the lowest priority, then the latest.** Explained in [Preemption](https://jaehyeon.me/desflow/latest/build-a-model/resources-and-queues/priority-and-urgent-orders/#preemption).

- SimPy: The user to preempt is picked with `max`
- YAML: `resources.<name>.preempt: true` with `queue: priority`; `preempt: false` on a task opts out, and `preempt` on a task, a `seize` or a `request` mapping can be an expression read for each request
- Builder: `add_resource(..., queue="priority", preempt=True)`
- Low-level: `DynamicResource(..., queue="priority", preempt=True)` and `request(priority, preempt=True)`

**The cause a preempted process receives: the process that took the unit, when the unit was granted, and the resource.** Explained in [Preemption](https://jaehyeon.me/desflow/latest/build-a-model/resources-and-queues/priority-and-urgent-orders/#preemption).

- SimPy: `Preempted` cause: `by`, `usage_since`, `resource`
- YAML: `preempted_by` and `usage_since` in the `preempted` record
- Builder: the same record
- Low-level: `simpy.Interrupt.cause` is a `Preempted` with `by`, `usage_since` and `resource`

**A waiting line that refuses a new request when a given number of requests already wait.** Explained in [Limit the Queue](https://jaehyeon.me/desflow/latest/learn/shop-logic/patience/#limit-the-queue).

- SimPy: `SortedQueue(maxlen)`, a waiting line with a limit
- YAML: `queue_limit: 5` on the resource; a scenario step, an `on:` entry or an ingress message can write the registry path `<sim_id>.resources.<name>.queue_limit` during the run, with a whole number or `null` for no limit
- Builder: `add_resource(..., queue_limit=5)`
- Low-level: `DynamicResource(..., queue_limit=5)`: `request()` raises `RuntimeError`
- Where desflow differs: A task whose first resource refuses it publishes `balked` with the resource before it publishes `queued`, which SimPy has no counterpart of.

**Changes how a resource grants requests or keeps its waiting line, in a class of your own.** Explained in [Custom Resource Types](https://jaehyeon.me/desflow/latest/build-a-model/custom-logic-in-code/custom-resource-types/#custom-resource-types).

- SimPy: A subclass of `PreemptiveResource` or `Resource`
- YAML: `type: !python module.Class` on the resource; for a queue order and a preemption rule, `queue: {rank, ties}` and `preempt: {when, victim}`
- Builder: `add_resource(..., type=Class)`, or `queue=QueueOrder(...)` and `preempt=PreemptRule(...)`
- Low-level: a subclass of `ResourceBase`, built as `Class(env, sim_id, name)`

______________________________________________________________________

## Containers

A `Container` holds an amount, such as boxes on a shelf. `get(amount)` waits until enough is there, and `put(amount)` until there is room. Requests are served in order, so a large `get` at the head holds back the smaller ones behind it.

In plain SimPy: a packer waits for a delivery

```python
def container():
    """A shelf holds a quantity of boxes: a get for 3 waits until a put makes them available."""
    env = simpy.Environment()
    shelf = simpy.Container(env, capacity=10, init=2)
    log = []

    def packer():
        yield shelf.get(3)
        log.append(("took 3 boxes", env.now, shelf.level))

    def delivery():
        yield env.timeout(4)
        yield shelf.put(5)  # the waiting get is served as the boxes arrive

    env.process(packer())
    env.process(delivery())
    env.run()
    return log
```

The packer needs 3 boxes and the shelf holds 2. A delivery of 5 comes at 4 seconds, and 4 boxes are left:

```text
[('took 3 boxes', 4, 4)]
```

**Adds an amount to a container, and waits while there is not enough space.** Explained in [Refill the Container](https://jaehyeon.me/desflow/latest/learn/shop-logic/stock/#refill-the-container).

- SimPy: `Container.put(amount)`
- YAML: `put: {container: stock, amount: 2}` on a task
- Builder: `@app.task(put=Transfer(container="stock", amount=2))`
- Low-level: `yield stock.put(2)`

**Takes an amount from a container, and waits while there is not enough in it.** Explained in [Take a Box for Each Order](https://jaehyeon.me/desflow/latest/learn/shop-logic/stock/#take-a-box-for-each-order).

- SimPy: `Container.get(amount)`
- YAML: `get: {container: stock, amount: 1}` on a task
- Builder: `@app.task(get=Transfer(container="stock", amount=1))`
- Low-level: `yield stock.get(1)`

**Starts a container with an amount already in it.** Explained in [Start with Items and Serve by Priority](https://jaehyeon.me/desflow/latest/build-a-model/stock/stores-and-containers/#start-with-items-and-serve-by-priority).

- SimPy: `Container(init=)`
- YAML: `containers.<name>.level` and `stores.<name>.items`
- Builder: `add_container(..., level=6)` and `add_store(..., items=[...])`
- Low-level: `ContainerConfig(level=6)` and `DynamicStore(..., items=[...])`

**Gives the amount a container holds.** Explained in [Wait Conditions](https://jaehyeon.me/desflow/latest/build-a-model/waiting-and-signals/signals-and-waiting/#wait-conditions).

- SimPy: `Container.level`
- YAML: `wait: {condition: level.stock >= 5}`
- Builder: `wait=Wait(condition="level.stock >= 5")`
- Low-level: `env.watch_changes(check)`, or a SimPy loop

**Gives a container no upper limit when no capacity is set.** Explained in [Declare Them](https://jaehyeon.me/desflow/latest/build-a-model/stock/stores-and-containers/#declare-them).

- SimPy: Capacity defaults to infinity
- YAML: `containers.<name>` with no `current_cap`, or `current_cap: .inf`
- Builder: `add_container("tank")`
- Low-level: `DynamicContainer(env, "Dock", "tank")`

______________________________________________________________________

## Stores

A `Store` holds items, and `get()` returns the oldest one. With a `FilterStore`, `get` takes a function and returns the first item that it accepts. A `PriorityStore` returns the smallest item, and `PriorityItem(priority, item)` wraps items that cannot be compared.

In plain SimPy: three ways to take a parcel

```python
def stores():
    """A store holds distinct items; the filtered and priority kinds change which one a get returns."""
    env = simpy.Environment()
    parcels = simpy.Store(env)
    by_size = simpy.FilterStore(env)
    by_urgency = simpy.PriorityStore(env)
    got = {}

    def run():
        for name, size in (("p1", "small"), ("p2", "large"), ("p3", "small")):
            yield parcels.put(name)
            yield by_size.put((name, size))
        yield by_urgency.put(simpy.PriorityItem(2, "standard"))
        yield by_urgency.put(simpy.PriorityItem(1, "express"))
        got["store"] = yield parcels.get()  # first in, first out
        got["filter"] = yield by_size.get(
            lambda item: item[1] == "large"
        )  # first match
        got["priority"] = (yield by_urgency.get()).item  # smallest priority first

    env.process(run())
    env.run()
    return got
```

The first parcel, the first large one and the most urgent one:

```text
{'store': 'p1', 'filter': ('p2', 'large'), 'priority': 'express'}
```

**Adds an item to a store, and waits while the store is full.** Explained in [Take and Add](https://jaehyeon.me/desflow/latest/build-a-model/stock/stores-and-containers/#take-and-add).

- SimPy: `Store.put(item)`
- YAML: `put: {store: parcels}` on a task
- Builder: `@app.task(put=Transfer(store="parcels"))`
- Low-level: `yield parcels.put(item)`

**Takes the first item from a store, and waits while the store is empty.** Explained in [Take and Add](https://jaehyeon.me/desflow/latest/build-a-model/stock/stores-and-containers/#take-and-add).

- SimPy: `Store.get()`
- YAML: `get: {store: parcels}` on a task
- Builder: `@app.task(get=Transfer(store="parcels"))`
- Low-level: `item = yield parcels.get()`

**Grants one waiting get for each put made at the same time.** Explained in [Take and Add](https://jaehyeon.me/desflow/latest/build-a-model/stock/stores-and-containers/#take-and-add).

- SimPy: One waiting get is granted per put at one time
- YAML: `get: {store: parcels}` and `put: {store: parcels}` on tasks
- Builder: `@app.task(get=Transfer(store="parcels"))`
- Low-level: `yield parcels.put(item)`, `item = yield parcels.get()`
- Where desflow differs: While a get with a filter waits, the store grants as SimPy's `FilterStore` does, looking at every waiting get each time. Once no filtered get waits, it grants one get per trigger, as `Store` does, where `FilterStore` goes on to the next. With filtered and unfiltered gets in one queue, gets at the same instant can therefore resume in a different order than in `FilterStore`; each get receives the same item.

**Starts a store with items already in it.** Explained in [Start with Items and Serve by Priority](https://jaehyeon.me/desflow/latest/build-a-model/stock/stores-and-containers/#start-with-items-and-serve-by-priority).

- SimPy: A store that starts with items
- YAML: `containers.<name>.level` and `stores.<name>.items`
- Builder: `add_container(..., level=6)` and `add_store(..., items=[...])`
- Low-level: `ContainerConfig(level=6)` and `DynamicStore(..., items=[...])`

**Gives the items a store holds.** Explained in [Read the Content](https://jaehyeon.me/desflow/latest/build-a-model/stock/advanced-stores/#read-the-content).

- SimPy: `Store.items`
- YAML: `count(parcels) > 3`, `payload.sku in items(shelf, item.sku)`
- Builder: `wait=Wait(condition="count(parcels) > 3")`
- Low-level: `len(parcels.items)`, `sku in [i["sku"] for i in shelf.items]`

**Gives a store no upper limit when no capacity is set.** Explained in [Declare Them](https://jaehyeon.me/desflow/latest/build-a-model/stock/stores-and-containers/#declare-them).

- SimPy: Capacity defaults to infinity
- YAML: `stores.<name>` with no `current_cap`, or `current_cap: .inf`
- Builder: `add_store("parcels")`
- Low-level: `DynamicStore(env, "Shop", "parcels")`

**A store that gives out its items smallest first, and the wrapper that pairs an item with a priority.** Explained in [Start with Items and Serve by Priority](https://jaehyeon.me/desflow/latest/build-a-model/stock/stores-and-containers/#start-with-items-and-serve-by-priority).

- SimPy: `PriorityStore` and `PriorityItem`
- YAML: `stores.<name>.priority: true` and a `put` with `priority`; `get_queue` and `put_queue` of a store or container rank the waiting gets and puts by an expression
- Builder: `add_store(..., priority=True)` and `put=Transfer(store=..., priority=...)`
- Low-level: `DynamicStore(..., priority=True)` with `simpy.PriorityItem`

**Ranks the items of a priority store by any value that can be ordered, such as a number, a string or a tuple.** Explained in [Start with Items and Serve by Priority](https://jaehyeon.me/desflow/latest/build-a-model/stock/stores-and-containers/#start-with-items-and-serve-by-priority).

- SimPy: Priorities of any orderable type
- YAML: `put: {store: queue, priority: [1, urgent]}`
- Builder: `put=Transfer(store="queue", priority=(1, "urgent"))`
- Low-level: `simpy.PriorityItem((1, "urgent"), item)`

**Takes the first item of a store that a given function accepts.** Explained in [Pick an Item, or Give Up Waiting](https://jaehyeon.me/desflow/latest/build-a-model/stock/stores-and-containers/#pick-an-item-or-give-up-waiting).

- SimPy: `FilterStore.get(filter)`
- YAML: `get: {store: parcels, filter: item.area == attr.area}`
- Builder: `get=Transfer(store="parcels", filter=...)`, a condition or a function of the item
- Low-level: `parcels.get(filter=lambda item: ...)`
- Where desflow differs: A priority store takes no filter, because SimPy has no store that both ranks and filters.

**Give the puts and gets that wait at a store or container.** Explained in [Read the Content](https://jaehyeon.me/desflow/latest/build-a-model/stock/advanced-stores/#read-the-content).

- SimPy: `put_queue` and `get_queue`
- YAML: `wait: {condition: putters.dock > 2}`, `getters.dock == 0`
- Builder: `wait=Wait(condition="putters.dock > 2")`
- Low-level: `dock.put_queue`, `dock.get_queue`

**Cancel a waiting put or get, by hand or when a `with` block ends before the grant.** Explained in [Pick an Item, or Give Up Waiting](https://jaehyeon.me/desflow/latest/build-a-model/stock/stores-and-containers/#pick-an-item-or-give-up-waiting).

- SimPy: `Put` and `Get` as context managers, and `cancel()`
- YAML: `patience` on a task with a store `get`
- Builder: `@app.task(get=Transfer(store=...), patience=...)`
- Low-level: `get.cancel()`

**Tries waiting gets and puts in the order they joined their queue.** Explained in [Take and Add](https://jaehyeon.me/desflow/latest/build-a-model/stock/stores-and-containers/#take-and-add).

- SimPy: Grant rules: waiting gets and puts are tried in queue order
- YAML: `get: {store: parcels}` and `put: {store: parcels}` on tasks
- Builder: `@app.task(get=Transfer(store="parcels"))`
- Low-level: `yield parcels.put(item)`, `item = yield parcels.get()`
- Where desflow differs: While a get with a filter waits, the store grants as SimPy's `FilterStore` does, looking at every waiting get each time. Once no filtered get waits, it grants one get per trigger, as `Store` does, where `FilterStore` goes on to the next. With filtered and unfiltered gets in one queue, gets at the same instant can therefore resume in a different order than in `FilterStore`; each get receives the same item.

**Changes what a put or get does to a store or container, in a class of your own.** Explained in [Custom Store Types](https://jaehyeon.me/desflow/latest/build-a-model/stock/advanced-stores/#custom-store-types).

- SimPy: A custom store or container with `_do_put` and `_do_get`
- YAML: `stores.<name>.type: !python pkg.module.MyStore`
- Builder: `add_store(..., type=MyStore)`
- Low-level: `class MyStore(StoreBase)`

**Changes how the puts and gets that wait are kept, in a class of your own.** Explained in [Custom Store Types](https://jaehyeon.me/desflow/latest/build-a-model/stock/advanced-stores/#custom-store-types).

- SimPy: Custom `PutQueue` and `GetQueue` types
- YAML: `stores.<name>.type: !python pkg.module.MyStore`, with `PutQueue` and `GetQueue` set on the class
- Builder: `add_store(..., type=MyStore)`
- Low-level: `class MyStore(StoreBase): PutQueue = MyQueue`

**Changes the put and get events of a store or container, in a class of your own.** Explained in [Custom Store Types](https://jaehyeon.me/desflow/latest/build-a-model/stock/advanced-stores/#custom-store-types).

- SimPy: Custom `Put` and `Get` event classes
- YAML: `stores.<name>.type: !python pkg.module.MyStore`, with `put` and `get` set on the class
- Builder: `add_store(..., type=MyStore)`
- Low-level: `class MyStore(StoreBase): put = BoundClass(MyPut)`

**Makes a put or get and carries on at once, without waiting for it to be granted.** Explained in [Take and Add](https://jaehyeon.me/desflow/latest/build-a-model/stock/stores-and-containers/#take-and-add).

- SimPy: A put or get the process does not wait for
- YAML: `put: {store: dock, wait: false}` on a task
- Builder: `put=Transfer(store="dock", wait=False)`
- Low-level: `dock.put(item)` without `yield`

______________________________________________________________________

## Real-Time

`RealtimeEnvironment(factor)` waits, so that one unit of time takes `factor` seconds. With `strict=True`, `step` raises `RuntimeError` when the model falls behind by more than `factor` seconds.

In desflow, one environment does both: it can run without waiting first and go to real time later. [Speed and Pacing](https://jaehyeon.me/desflow/latest/run-live/speed-and-pacing/index.md) shows how.

In plain SimPy: 2 simulated seconds in 0.4 seconds

```python
def realtime():
    """One simulated second takes 0.2 wall-clock seconds; the run lasts at least 2 x 0.2 s."""
    env = simpy.rt.RealtimeEnvironment(factor=0.2)  # strict=True is the default

    def packer():
        yield env.timeout(2)

    env.process(packer())
    started = time.monotonic()
    env.run()
    return env.now, time.monotonic() - started
```

Each simulated second takes 0.2 seconds:

```text
clock 2, wall clock at least 0.4 s: True
```

**Runs the simulation in step with the wall clock, with each time unit taking `factor` seconds.** Explained in [Factor](https://jaehyeon.me/desflow/latest/run-live/speed-and-pacing/#factor).

- SimPy: `RealtimeEnvironment(factor)`
- YAML: `simulation.factor`
- Builder: `SimulationContext(factor=)`
- Low-level: `DynamicRealtimeEnvironment(factor=)`

**Raises `RuntimeError` when processing falls behind the wall clock by more than `factor` seconds.** Explained in [Strict Pacing](https://jaehyeon.me/desflow/latest/run-live/speed-and-pacing/#strict-pacing).

- SimPy: `strict`: a step that falls behind raises `RuntimeError`
- YAML: `simulation.strict`
- Builder: `SimulationContext(strict=True)`
- Low-level: `DynamicRealtimeEnvironment(strict=True)`

**Turns strict mode on by default, so falling behind raises `RuntimeError` unless `strict=False` is set.** Explained in [Strict Pacing](https://jaehyeon.me/desflow/latest/run-live/speed-and-pacing/#strict-pacing).

- SimPy: `strict` defaults to true
- YAML: `simulation.strict`, default `true` when `factor` is above 0 or `go_live_at` is set
- Builder: `SimulationContext(strict=None)`, the default, resolves the same way
- Low-level: `DynamicRealtimeEnvironment(strict=None)`, the default, resolves the same way

**Sets the real-time clock to the wall clock now, so a delay before the run does not count as falling behind.** Explained in [Strict Pacing](https://jaehyeon.me/desflow/latest/run-live/speed-and-pacing/#strict-pacing).

- SimPy: `sync()`
- YAML: `run: {sync: true}` syncs as the run starts, and `sync: true` on a segment as that segment starts, or `app.start()`, then `app.env.sync()`
- Builder: `app.env.sync()` after `start()`; the builder syncs once when it builds a strict run
- Low-level: `env.sync()`

______________________________________________________________________

## Full Files

Full files

```python
"""The examples of the SimPy Compatibility page, each on the packing shop.

Every function is plain SimPy, with no desflow in it, and returns what the page shows.
The checks at the end assert what the page states about each one, so a wrong sentence on
the page fails this test. Times are seconds, and the whole file takes under a second.
"""

import math
import time

import simpy


def event_list():
    """Two events scheduled out of order are processed in time order."""
    env = simpy.Environment()
    env.timeout(2.6)  # order 2 arrives
    env.timeout(1.5)  # order 1 is packed
    seen = []
    while env.peek() != math.inf:  # peek is the time of the next event
        seen.append((env.peek(), env.now))
        env.step()  # take the earliest event, move the clock to its time
    return seen, env.now


def events():
    """An event is triggered once, and its callbacks and waiting processes run when it is processed."""
    env = simpy.Environment()
    packed = env.event()
    log = []
    packed.callbacks.append(
        lambda event: log.append(f"callback at {env.now}: {event.value}")
    )

    def courier(name):
        value = yield packed  # every process waiting on the event resumes with its value
        log.append(f"{name} at {env.now}: {value}")

    env.process(courier("courier 1"))
    env.process(courier("courier 2"))

    def packer():
        yield env.timeout(1.5)
        packed.succeed("order 1")  # triggers the event, which schedules it for now

    env.process(packer())
    env.run()
    return log, (packed.triggered, packed.processed, packed.ok)


def processes():
    """A process is a generator; yielding another process waits for it and returns its value."""
    env = simpy.Environment()
    log = []

    def pack(order):
        yield env.timeout(1.5)
        return f"order {order} packed"

    def shop():
        for order in (1, 2):
            yield env.timeout(2)  # time to the next arrival
            result = yield env.process(pack(order))  # wait for the child
            log.append((env.now, result))

    env.process(shop())
    env.run()
    return log


def interrupts():
    """A packer is interrupted at 1.0 s and finds how much of the 1.5 s packing is left."""
    env = simpy.Environment()
    log = []

    def packer():
        left = 1.5
        while left > 0:
            started = env.now
            try:
                yield env.timeout(left)
                left = 0
            except (
                simpy.Interrupt
            ) as interrupt:  # raised inside the process, at its yield
                left -= env.now - started
                log.append((env.now, interrupt.cause, left))
                yield env.timeout(0.5)  # the break
        log.append((env.now, "packed", 0))

    process = env.process(packer())

    def supervisor():
        yield env.timeout(1.0)
        process.interrupt("break")  # the cause is any object

    env.process(supervisor())
    env.run()
    return log


def conditions():
    """`|` waits for the first of several events, `&` for all of them."""
    env = simpy.Environment()
    log = []

    def courier():
        packed = env.timeout(2.0, value="packed")
        limit = env.timeout(1.0, value="limit")
        first = yield packed | limit  # AnyOf: holds every event processed so far
        log.append((env.now, packed in first, limit in first))
        both = yield packed & env.timeout(3.0)  # AllOf: waits for both
        log.append((env.now, len(both.todict())))

    env.process(courier())
    env.run()
    return log


def resource():
    """Three orders at 0 s and one packer: each waits in the queue for the one before."""
    env = simpy.Environment()
    packers = simpy.Resource(env, capacity=1)
    log = []

    def order(name):
        with packers.request() as request:  # leaving the block releases the packer
            yield request
            log.append((name, env.now))
            yield env.timeout(1.5)

    for name in "ABC":
        env.process(order(name))
    env.run()
    return log


def priority():
    """The packer is busy at 0 s; a lower priority number is served first, ties in arrival order."""
    env = simpy.Environment()
    packers = simpy.PriorityResource(env, capacity=1)
    log = []

    def order(name, priority, arrives):
        yield env.timeout(arrives)
        with packers.request(priority=priority) as request:
            yield request
            log.append((name, env.now))
            yield env.timeout(1.5)

    env.process(order("first", priority=1, arrives=0))
    env.process(order("standard", priority=1, arrives=0.5))
    env.process(order("express", priority=0, arrives=1.0))
    env.run()
    return log


def preemptive():
    """An express order takes the packer from a standard one, which is interrupted."""
    env = simpy.Environment()
    packers = simpy.PreemptiveResource(env, capacity=1)
    log = []

    def standard():
        with packers.request(priority=1) as request:
            yield request
            try:
                yield env.timeout(1.5)
                log.append(("standard packed", env.now))
            except simpy.Interrupt as interrupt:
                cause = interrupt.cause  # a Preempted object
                log.append(("standard preempted", env.now, cause.usage_since))

    def express():
        yield env.timeout(1.0)
        with packers.request(priority=0) as request:  # preempt=True is the default
            yield request
            yield env.timeout(1.0)
            log.append(("express packed", env.now))

    env.process(standard())
    env.process(express())
    env.run()
    return log


def container():
    """A shelf holds a quantity of boxes: a get for 3 waits until a put makes them available."""
    env = simpy.Environment()
    shelf = simpy.Container(env, capacity=10, init=2)
    log = []

    def packer():
        yield shelf.get(3)
        log.append(("took 3 boxes", env.now, shelf.level))

    def delivery():
        yield env.timeout(4)
        yield shelf.put(5)  # the waiting get is served as the boxes arrive

    env.process(packer())
    env.process(delivery())
    env.run()
    return log


def stores():
    """A store holds distinct items; the filtered and priority kinds change which one a get returns."""
    env = simpy.Environment()
    parcels = simpy.Store(env)
    by_size = simpy.FilterStore(env)
    by_urgency = simpy.PriorityStore(env)
    got = {}

    def run():
        for name, size in (("p1", "small"), ("p2", "large"), ("p3", "small")):
            yield parcels.put(name)
            yield by_size.put((name, size))
        yield by_urgency.put(simpy.PriorityItem(2, "standard"))
        yield by_urgency.put(simpy.PriorityItem(1, "express"))
        got["store"] = yield parcels.get()  # first in, first out
        got["filter"] = yield by_size.get(
            lambda item: item[1] == "large"
        )  # first match
        got["priority"] = (yield by_urgency.get()).item  # smallest priority first

    env.process(run())
    env.run()
    return got


def realtime():
    """One simulated second takes 0.2 wall-clock seconds; the run lasts at least 2 x 0.2 s."""
    env = simpy.rt.RealtimeEnvironment(factor=0.2)  # strict=True is the default

    def packer():
        yield env.timeout(2)

    env.process(packer())
    started = time.monotonic()
    env.run()
    return env.now, time.monotonic() - started


if __name__ == "__main__":
    seen, now = event_list()
    print(f"event list: {seen}, clock at {now}")
    assert seen == [(1.5, 0), (2.6, 1.5)] and now == 2.6

    log, state = events()
    print(*log, sep="\n")
    print(f"triggered, processed, ok: {state}")
    assert log[0] == "callback at 1.5: order 1" and len(log) == 3
    assert state == (True, True, True)

    log = processes()
    print(log)
    assert log == [(3.5, "order 1 packed"), (7.0, "order 2 packed")]

    log = interrupts()
    print(log)
    assert log == [(1.0, "break", 0.5), (2.0, "packed", 0)]

    log = conditions()
    print(log)
    assert log == [(1.0, False, True), (4.0, 2)]

    log = resource()
    print(log)
    assert log == [("A", 0), ("B", 1.5), ("C", 3.0)]

    log = priority()
    print(log)
    assert log == [("first", 0), ("express", 1.5), ("standard", 3.0)]

    log = preemptive()
    print(log)
    assert log == [("standard preempted", 1.0, 0), ("express packed", 2.0)]

    log = container()
    print(log)
    assert log == [("took 3 boxes", 4, 4)]

    got = stores()
    print(got)
    assert got == {"store": "p1", "filter": ("p2", "large"), "priority": "express"}

    now, wall = realtime()
    print(f"clock {now}, wall clock at least 0.4 s: {wall >= 0.4}")
    assert now == 2 and wall >= 0.4
```
