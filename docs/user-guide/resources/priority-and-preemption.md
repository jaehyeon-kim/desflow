# Priority, Preemption and Breakdowns

Not every order waits its turn. An express order goes first (**priority**), or even takes the packer away from another order (**preemption**). And sometimes nobody is served, because the machine is broken (**breakdown**).

---

## Task Priority

Give the resource `queue: priority`, and the task a `priority`. **The lowest number is served first.**

=== "YAML"

    ```yaml title="docs/snippets/yaml/resources.yaml:priority"
    tasks:
      pack_order:
        service: packing
        resource: packers
        # A number, or an expression read when the order joins the queue
        priority: attr.tier
        payload: {event_type: order_packed}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/resources.py:priority" hl_lines="15"
    app = (
        SimulationContext(sim_id="Shop", factor=0.0, random_seed=42)
        .add_resource("packers", current_cap=1, max_cap=4, queue="priority")
        .add_service("packing", dist="constant", value=1.5)
        # An order every 2 s on average (rate 0.5)
        .add_arrival("orders", dist="exponential", rate=0.5, attributes={"tier": 2})
    )


    # Each order's own priority, from its attributes, when it joins the queue;
    # a number or an expression such as "attr.tier" works too
    @app.task(
        service_id="packing",
        resource_id="packers",
        priority=lambda task_id, attributes: attributes["tier"],
    )
    def pack_order(task_id: int):
        return {"event_type": "order_packed"}
    ```

=== "Low-level"

    A low-level process passes the priority to the request: `packers.request(priority=entity.attributes["tier"])`, as [Queue Order](units-and-queues.md#queue-order) shows. A request with no priority has priority 0. A resource whose queue is `fifo` or `lifo` ignores it.

Orders with the same number are served in the order they came, and an order without one counts as 0. The priority is read when the order joins the queue. So it can use what is known then, such as `attr.tier`, but not the result of the task itself.

[Priorities](../../learn/shop-logic/priorities.md) in the tutorial shows what this does to the waiting times: the express orders win a little, and the others lose.

---

## Preemption

With `preempt: true` on the resource, an urgent order does not even wait for the packer to finish. It takes the packer from the order with the **highest** number, if that number is higher than its own:

![express-1, priority 1, takes the unit of orders-2, the regular order of priority 2 that asked last; orders-1, which asked first, keeps its unit; orders-2 publishes preempted and follows its on_interrupt: resume, restart or abandon](../../assets/diagrams/preemption.png)

=== "YAML"

    ```yaml title="examples/yaml/interruptions.yaml:packers"
    # A lower priority value takes the packer from a higher one.
    packers: {current_cap: 1, max_cap: 4, queue: priority, preempt: true}
    ```

    ```yaml title="examples/yaml/interruptions.yaml:pack"
    tasks:
      pack:
        service: packing
        resource: packers
        priority: attr.priority
        # A preempted order queues again and serves what it had left; an interrupted one
        # goes on with its packer.
        on_interrupt: resume
        payload: {event_type: order_packed}
        attributes: [priority]
    ```

=== "Builder"

    ```python title="examples/builder/interruptions_example.py:packers"
    # A lower priority value takes the packer from a higher one
    .add_resource("packers", current_cap=1, max_cap=4, queue="priority", preempt=True)
    ```

    ```python title="examples/builder/interruptions_example.py:pack"
    @app.task(
        service_id="packing",
        resource_id="packers",
        priority="attr.priority",
        # A preempted order queues again and serves what it had left; an interrupted one
        # goes on with its packer
        on_interrupt="resume",
    )
    def pack(task_id, context, entity):
        return {"event_type": "order_packed", "priority": entity.attributes["priority"]}
    ```

=== "Low-level"

    ```python title="examples/low-level/interruptions_example.py:pack"
    def pack(env, sampler, shop, key, priority, task_id):
        """Packs one order; a preemption sends it back to the queue with the packing
        time it had left, and an interrupt keeps its packer, as `on_interrupt` does."""
        path_id = "Shop.service.packing"

        def publish(value):
            env.publish_event(key, value, task="pack", instance=task_id)

        env.stats.flow_started(key.rsplit("-", 1)[0])  # the order enters the shop
        publish(
            {"path_id": path_id, "sim_id": "Shop", "service": "packing", "status": "queued"}
        )
        env.stats.task_queued("pack", task_id)
        remaining, started = None, False
        shop["packing"].append(env.active_process)
        shop["keys"][env.active_process] = key
        request = None
        while True:
            if request is None:
                request = shop["packers"].request(priority=priority)
            since = None
            try:
                if not request.processed:
                    yield request
                if not started:
                    started = True
                    publish(
                        {
                            "path_id": path_id,
                            "sim_id": "Shop",
                            "service": "packing",
                            "status": "started",
                        }
                    )
                    env.stats.task_started("pack", task_id)
                else:
                    publish(
                        {
                            "path_id": path_id,
                            "sim_id": "Shop",
                            "service": "packing",
                            "status": "resumed",
                        }
                    )
                    env.stats.task_resumed("pack", task_id)
                if remaining is None:
                    remaining = sampler.sample(env.registry.get_config(path_id))
                since = env.now
                yield env.timeout(remaining)
                payload = {"event_type": "order_packed", "priority": priority}
                publish(payload)
                env.stats.task_finished("pack", task_id)
                shop["packers"].release(request)
                break
            except simpy.Interrupt as interrupt:
                if since is not None:
                    remaining -= env.now - since
                if request not in shop["packers"].users:
                    # Queued, or preempted: ask again. A unit still held is kept.
                    request.cancel()
                    request = None
                if isinstance(interrupt.cause, Preempted):
                    value = {
                        "path_id": path_id,
                        "sim_id": "Shop",
                        "service": "packing",
                        "status": "preempted",
                        "resource": "packers",
                        "preempted_by": shop["keys"].get(interrupt.cause.by),
                        "usage_since": interrupt.cause.usage_since,
                    }
                    publish(value)
                    env.stats.task_interrupted("pack", task_id, preempted=True)
                else:
                    value = {
                        "path_id": path_id,
                        "sim_id": "Shop",
                        "service": "packing",
                        "status": "interrupted",
                    }
                    publish({**value, "cause": interrupt.cause})
                    env.stats.task_interrupted("pack", task_id)
        shop["packing"].remove(env.active_process)
        del shop["keys"][env.active_process]
        env.stats.flow_finished(key.rsplit("-", 1)[0])
    ```

    `DynamicResource(env, "Shop", "packers", queue="priority", preempt=True)` builds the resource, and `request(priority, preempt=True)` asks for a unit. The process that loses its unit receives `simpy.Interrupt` with a SimPy `Preempted` cause, whose `resource`, `by` (the process that took the unit) and `usage_since` say what happened.

What happens to the order that lost its packer? Its `on_interrupt` decides: it goes on later (`resume`), starts again (`restart`) or gives up (`abandon`). [Interrupts](../tasks-and-processes/tasks.md#interrupts) explains the three. It publishes a record `preempted`, which says who took the packer.

Equal numbers never take from each other. If you want an order to go to the front of the queue but not to take a packer away, add `preempt: false` to its task:

=== "YAML"

    ```yaml title="docs/snippets/yaml/preemption.yaml:no-preempt"
    pack_gift:
      service: packing
      resource: packers
      # Served before any regular order that waits, but waits for the packer to be free
      priority: 0
      preempt: false
      payload: {event_type: gift_packed}
    ```

=== "Builder"

    `@app.task(..., priority=0, preempt=False)` sets the same on a builder task.

=== "Low-level"

    `request(priority=0, preempt=False)` asks for a unit without taking one from a lower-priority order.

??? note "SimPy's exact rule"

    SimPy sorts the tasks holding a unit by `(priority, request time, may not preempt)`. The task that sorts last loses its unit, but only when it also sorts after the new request. A task with the same priority asked earlier than the new request, so it sorts before it and keeps its unit. The one exception is a task with the same priority that asked at the same moment, with `preempt: false`: it sorts after a request that may preempt, and loses its unit.

---

## Breakdowns

A machine works for a while, fails, and is repaired. You give the two times:

=== "YAML"

    ```yaml title="examples/yaml/breakdowns.yaml:station"
    resources:
      station:
        current_cap: 2
        max_cap: 3
        breakdown:
          # Calendar time from a repair, or the start, to the next failure.
          # A failure every 60 s on average (rate 0.0167)
          time_to_failure: {dist: exponential, rate: 0.0167}
          repair: {dist: uniform, low: 5 s, high: 15 s}
          # The orders being packed are interrupted, and follow their on_interrupt.
          work: interrupt
    ```

=== "Builder"

    ```python title="examples/builder/breakdowns_example.py:station"
    .add_resource("station", current_cap=2, max_cap=3)
    .add_breakdown(
        "station",
        # Calendar time from a repair, or the start, to the next failure
        # A failure every 60 s on average (rate 0.0167)
        time_to_failure={"dist": "exponential", "rate": 0.0167},
        repair={"dist": "uniform", "low": 5, "high": 15},
        # The orders being packed are interrupted, and follow their on_interrupt
        work="interrupt",
    )
    ```

=== "Low-level"

    ```python title="examples/low-level/breakdowns_example.py:station"
    breakdowns={
        "station": BreakdownConfig(
            # Calendar time from a repair, or the start, to the next failure
            # A failure every 60 s on average (rate 0.0167)
            time_to_failure=DistributionConfig(dist="exponential", rate=0.0167),
            repair=DistributionConfig(dist="uniform", low=5, high=15),
            # The orders being packed are interrupted
            work="interrupt",
        )
    },
    ```

    Start `run_breakdowns(env, station, sampler, work="interrupt")` as a SimPy process beside the arrivals. `station.fail()` and `station.repair()` put a resource down and back by hand.

While it is down, nobody is served. `work` says what happens to the orders on the machine: with `interrupt` they stop and follow their `on_interrupt`, and with `finish` they are completed first.

**Does the machine wear out only while it works?** By default the time to the next failure passes also when the machine stands still. With `clock: busy` only working time counts.

Each failure and each repair publishes an event with the name of the machine as its key, and the status `down` or `repaired`. [Model Breakdowns](../../how-to/modelling/breakdowns.md) builds a model step by step and checks how long the machine is down.

---

## Rank the Line by an Expression

Sometimes one number is not enough, for example when the largest customer goes first and, among equals, the newest order. `queue` can be an expression, and so can the rule for taking a packer away:

=== "YAML"

    ```yaml title="docs/snippets/yaml/priority_rules.yaml:rank"
    resources:
      packers:
        current_cap: 1
        max_cap: 3
        # The line is ranked by an expression read as each request joins; the lowest rank
        # is served first, and equal ranks are served the latest first
        queue: {rank: attr.tier, ties: lifo}
        # A request takes a unit only from a holder whose rank is 2 or more above its own
        preempt: {when: "holder.rank - request.rank >= 2", victim: holder.rank}
    ```

=== "Builder"

    `app.add_resource("packers", queue={"rank": "attr.tier", "ties": "lifo"}, preempt={"when": "...", "victim": "..."})` takes the same mappings.

=== "Low-level"

    A request carries its priority, and a subclass of `ResourceBase` decides the order and who is taken ([Custom Resource Types](custom-resource-types.md)).

- `rank` is worked out when an order joins. The lowest goes first.
- `ties` says who is first among equals: `fifo` or `lifo`.
- `when` is true if the new order may take a packer.
- `victim` says from whom: the one with the highest value.

`when` and `victim` read `request.rank`, `.time`, `.preempt` and `.key` of the new order, and `holder.` with the same names, `holder.since` and `holder.attr.<name>` of the one being served. A task on such a resource has no `priority` of its own.

---

## Read Who Holds a Unit

`held(packers)` lists the orders being served, and `waiting(packers)` those in the queue. Each entry has `entity`, `rank`, `time`, `preempt` and `key`. The ones being served also have `since`:

=== "YAML"

    ```yaml title="docs/snippets/yaml/priority_rules.yaml:read"
    payload:
      event_type: packed
      # held(r) lists the units in use and waiting(r) the requests in line, each with
      # its entity, rank and time
      in_use: {gen: expr, expr: "len(held(packers))"}
      waiting: {gen: expr, expr: "len(waiting(packers))"}
    ```

=== "Builder"

    A task function reads the resource directly, as [Units and Queues](units-and-queues.md#read-the-queue-and-users) shows; a `Template` takes the same expressions as the YAML tab.

=== "Low-level"

    `packers.users` and `packers.queue` are the lists, and a request has `usage_since`.

---

## Example: Interruptions

Express orders take the packer from normal ones, and a fire drill at 60 seconds stops the packing. Each order goes on later with the time it had left. It needs no other service and ends after 120 seconds of simulation. [Interruptions](../../learn/shop-logic/interruptions.md) in the tutorial explains it.

=== "YAML"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get interruptions --api yaml
        cd interruptions/yaml

        # 3. Run it
        desflow run interruptions.yaml
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get interruptions --api yaml
        cd interruptions/yaml

        # 3. Run it
        desflow run interruptions.yaml
        ```

    The whole file is [`examples/yaml/interruptions.yaml`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/yaml/interruptions.yaml).

=== "Builder"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get interruptions --api builder
        cd interruptions/builder

        # 3. Run it
        uv run --no-project --with desflow interruptions_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get interruptions --api builder
        cd interruptions/builder

        # 3. Run it
        python interruptions_example.py
        ```

    The whole file is [`examples/builder/interruptions_example.py`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/builder/interruptions_example.py).

=== "Low-level"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get interruptions --api low-level
        cd interruptions/low-level

        # 3. Run it
        uv run --no-project --with desflow interruptions_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get interruptions --api low-level
        cd interruptions/low-level

        # 3. Run it
        python interruptions_example.py
        ```

    The whole file is [`examples/low-level/interruptions_example.py`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/low-level/interruptions_example.py).
