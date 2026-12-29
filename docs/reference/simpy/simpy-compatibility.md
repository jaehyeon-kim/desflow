# SimPy Compatibility

desflow is built on [SimPy](https://simpy.readthedocs.io/), a Python library for discrete-event simulation, and keeps its event list, its clock, its processes and its resources. This page explains each part of SimPy, with an example in plain SimPy, and lists how to write every feature of it in desflow.

<!-- compatibility: summary -->

To move a SimPy program to desflow, start with [Coming from SimPy](coming-from-simpy.md).

---

## Where desflow Differs

<!-- compatibility: exceptions -->

---

## Environment

An `Environment` holds the clock and the **event list**, which is ordered by time. `env.step()` takes the earliest event, moves the clock to its time and runs its callbacks. `env.run(until=...)` repeats that until a time or an event. Two events at one time run in the order in which they were scheduled, unless one has the higher priority. [Two Things at the Same Moment](../../build-a-model/ways-to-write-it/low-level-api.md#order-at-one-instant) shows how to change that order.

??? example "In plain SimPy: two events in the wrong order"

    ```python title="docs/snippets/pages/simpy_and_desflow.py:event_list"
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

<!-- compatibility: Environment -->

---

## Events and Timeout

An event happens once. It is **pending** at first, **triggered** when `succeed(value)` or `fail(exception)` schedules it, and **processed** when the environment has run its **callbacks**. A `timeout` is triggered from the start. A process that yields an event adds itself to the callbacks, so one event can wake several processes.

In desflow, an event that tasks fire and wait for is a **signal**. It fires once, as in SimPy, or again and again with `once: false`. [Signals and Waiting](../../build-a-model/waiting-and-signals/signals-and-waiting.md) shows both.

??? example "In plain SimPy: a callback and two processes wait for one event"

    ```python title="docs/snippets/pages/simpy_and_desflow.py:events"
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

<!-- compatibility: Events and Timeout -->

---

## Processes

A process is a Python generator that SimPy runs. Each `yield` gives SimPy an event, and the process goes on when that event is processed. The process is an event too, which triggers when the generator returns. So another process can wait for it and gets its return value, or its exception.

In desflow, each run of a task is such a process.

??? example "In plain SimPy: a shop waits for each packing"

    ```python title="docs/snippets/pages/simpy_and_desflow.py:processes"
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

<!-- compatibility: Processes -->

---

## Conditions

`a | b` triggers when the first of the two events is processed, and `a & b` when both are. They are the classes `AnyOf` and `AllOf`, which `env.any_of(events)` and `env.all_of(events)` build from a list. The value holds the events that have been processed, so `event in result` tells which ones.

??? example "In plain SimPy: a courier waits for an order or for a limit"

    ```python title="docs/snippets/pages/simpy_and_desflow.py:conditions"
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

<!-- compatibility: Conditions -->

---

## Interrupts

`process.interrupt(cause)` raises `simpy.Interrupt` at the `yield` where the process waits. It is scheduled as `URGENT`, so it comes before every other event of that time. The process can catch it and go on. A process cannot interrupt itself or one that has ended: that raises `RuntimeError`.

In desflow, `on_interrupt` says what a task does then. The example does by hand what `resume` does.

??? example "In plain SimPy: a packer takes a break"

    ```python title="docs/snippets/pages/simpy_and_desflow.py:interrupts"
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

<!-- compatibility: Interrupts -->

---

## Resources

A `Resource` has a number of units. `request()` is an event that triggers when a unit is free, and leaving its `with` block gives the unit back, or takes a waiting request out of the queue. `PriorityResource` serves the lowest `priority` number first. With `PreemptiveResource`, such a request also takes the unit of a user with a higher number, who gets an interrupt with a `Preempted` object as its cause.

In desflow, one class, `DynamicResource`, does all three, and its capacity can change during a run.

??? example "In plain SimPy: three orders and one packer"

    ```python title="docs/snippets/pages/simpy_and_desflow.py:resource"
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

??? example "In plain SimPy: an express order goes first"

    ```python title="docs/snippets/pages/simpy_and_desflow.py:priority"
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

??? example "In plain SimPy: an express order takes the packer"

    ```python title="docs/snippets/pages/simpy_and_desflow.py:preemptive"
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

<!-- compatibility: Resources -->

---

## Containers

A `Container` holds an amount, such as boxes on a shelf. `get(amount)` waits until enough is there, and `put(amount)` until there is room. Requests are served in order, so a large `get` at the head holds back the smaller ones behind it.

??? example "In plain SimPy: a packer waits for a delivery"

    ```python title="docs/snippets/pages/simpy_and_desflow.py:container"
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

<!-- compatibility: Containers -->

---

## Stores

A `Store` holds items, and `get()` returns the oldest one. With a `FilterStore`, `get` takes a function and returns the first item that it accepts. A `PriorityStore` returns the smallest item, and `PriorityItem(priority, item)` wraps items that cannot be compared.

??? example "In plain SimPy: three ways to take a parcel"

    ```python title="docs/snippets/pages/simpy_and_desflow.py:stores"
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

<!-- compatibility: Stores -->

---

## Real-Time

`RealtimeEnvironment(factor)` waits, so that one unit of time takes `factor` seconds. With `strict=True`, `step` raises `RuntimeError` when the model falls behind by more than `factor` seconds.

In desflow, one environment does both: it can run without waiting first and go to real time later. [Speed and Pacing](../../run-live/speed-and-pacing.md) shows how.

??? example "In plain SimPy: 2 simulated seconds in 0.4 seconds"

    ```python title="docs/snippets/pages/simpy_and_desflow.py:realtime"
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

<!-- compatibility: Real-Time -->

---

## Full Files


??? example "Full files"

    ```python title="docs/snippets/pages/simpy_and_desflow.py"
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
