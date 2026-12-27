# Wait for One or All

An order waits for a restock, but no longer than 30 seconds. Another waits until its label and its invoice are both printed. [Signals and Waiting](../../user-guide/tasks-and-processes/signals-and-waiting.md) shows a wait for one thing. This page shows how to wait for several, how to see what ended the wait, and what happens when two things come at the same moment or when one fails.

---

## Before You Start

- [Waiting for a Signal](../../learn/shop-logic/process-interaction.md) introduces signals and a wait with a limit.
- [Signals and Waiting](../../user-guide/tasks-and-processes/signals-and-waiting.md#what-can-a-task-wait-for) lists what a task can wait for.

Each YAML example in the first three steps is a whole file, which you can save and run. The Builder and Low-level examples are functions of two scripts, which are in [Full Files](#full-files).

---

## Steps

### Wait for the First

Put the things in an `any` group, and give each a name. The wait ends when the first one happens. Here an order waits for a restock or for 30 seconds:

=== "YAML"

    ```yaml title="docs/snippets/yaml/wait_first.yaml:first"
    simulation: {sim_id: Shop, factor: 0}

    signals: [restocked]

    arrivals:
      orders: {initial: 1, spawn: order}  # one order, at 0
      # one restock, at 10 seconds unless RESTOCK_AT says otherwise
      restocks:
        dist: constant
        value: 1
        first_at: ${RESTOCK_AT:-10}
        max_events: 1
        spawn: restock

    tasks:
      order:
        wait:
          any:
            stock: {signal: restocked}
            limit: {timeout: 30}
        # wait.<branch>.done is true for each branch that was done when the wait ended
        payload:
          event_type: resumed
          done:
            stock: {gen: expr, expr: wait.stock.done}
            limit: {gen: expr, expr: wait.limit.done}
      restock:
        signal: restocked
        payload: {boxes: 6}

    run: {until: 60}
    ```

=== "Builder"

    ```python title="docs/snippets/guides/wait_for_one_or_all.py:first"
    def _shop():
        app = SimulationContext("Shop", factor=0)
        capture = Capture()
        app.add_egress(capture)
        return app, capture


    def first(gap: float) -> dict:
        """Which branches were done when the order's wait ended."""
        app, capture = _shop()
        app.add_signal("restocked")
        seen = {}

        @app.task(
            wait=Wait(any={"stock": Wait(signal="restocked"), "limit": Wait(timeout=30)})
        )
        def order(task_id, wait):
            # `wait` holds each branch's done, ok and value
            seen.update({name: branch["done"] for name, branch in wait.items()})
            return {"event_type": "resumed"}

        @app.task(signal="restocked")
        def restock(task_id):
            return {"boxes": 6}

        def script(context):
            context.spawn(order(0))
            yield context.env.timeout(gap)
            context.spawn(restock(0))

        app.add_process(script)
        app.run(until=60)
        return seen
    ```

=== "Low-level"

    ```python title="docs/snippets/guides/wait_for_one_or_all_low_level.py:first"
    def first(gap: float) -> dict:
        """Which branches were done when the order's wait ended."""
        env = DynamicRealtimeEnvironment(factor=0)
        restocked = Signal(env, "restocked")
        seen = {}

        def order():
            branches = {"stock": restocked.wait(), "limit": env.timeout(30)}
            done = yield env.any_of(list(branches.values()))
            # The value of AnyOf holds the events that had happened
            seen.update({name: event in done for name, event in branches.items()})

        def restock():
            yield env.timeout(gap)
            restocked.fire({"boxes": 6})

        env.process(order())
        env.process(restock())
        env.run(until=60)
        env.teardown()
        return seen
    ```

Run it, and then once more with a restock that comes too late:

=== "YAML"

    ```bash
    desflow run wait_first.yaml --sample 5
    desflow run wait_first.yaml --sample 5 --var RESTOCK_AT=50
    ```

=== "Builder"

    The [script of this page](https://github.com/jaehyeon-kim/desflow/blob/main/docs/snippets/guides/wait_for_one_or_all.py) runs both cases:

    ```bash
    python wait_for_one_or_all.py | grep restock
    ```

=== "Low-level"

    The [script of this page](https://github.com/jaehyeon-kim/desflow/blob/main/docs/snippets/guides/wait_for_one_or_all_low_level.py) runs both cases:

    ```bash
    python wait_for_one_or_all_low_level.py | grep restock
    ```

The first time, `done` is `{"stock": true, "limit": false}`: the restock came first. The second time it is `{"stock": false, "limit": true}`: the 30 seconds were over.

To send the order to different tasks, use the same names in a condition: `condition: wait.stock.done`. The [whole shop](#check-the-result) below does so.

What did not win is forgotten: a signal or a time limit does nothing later. A child flow that lost goes on to its end, because that work has started.

### Read Both Branches When They Tie

Boxes and labels are delivered at the same second. Which one ended the wait? Both did:

=== "YAML"

    ```yaml title="docs/snippets/yaml/wait_tie.yaml:tie"
    simulation: {sim_id: Shop, factor: 0}

    signals: [boxes, labels]

    arrivals:
      orders: {initial: 1, spawn: order}
      # both come at 5 seconds
      box_deliveries:
        dist: constant
        value: 1
        first_at: 5
        max_events: 1
        spawn: deliver_boxes
      label_deliveries:
        dist: constant
        value: 1
        first_at: 5
        max_events: 1
        spawn: deliver_labels

    tasks:
      order:
        wait:
          any:
            boxes: {signal: boxes}
            labels: {signal: labels}
        payload:
          event_type: resumed
          done:
            boxes: {gen: expr, expr: wait.boxes.done}
            labels: {gen: expr, expr: wait.labels.done}
      deliver_boxes:
        signal: boxes
        payload: {item: boxes}
      deliver_labels:
        signal: labels
        payload: {item: labels}

    run: {until: 10}
    ```

=== "Builder"

    ```python title="docs/snippets/guides/wait_for_one_or_all.py:tie"
    def two_at_once() -> dict:
        """Two signals fire at the same instant: both branches are done."""
        app, capture = _shop()
        app.add_signal("boxes").add_signal("labels")
        seen = {}

        @app.task(
            wait=Wait(any={"boxes": Wait(signal="boxes"), "labels": Wait(signal="labels")})
        )
        def order(task_id, wait):
            seen.update({name: branch["done"] for name, branch in wait.items()})
            return {"event_type": "resumed"}

        @app.task(signal="boxes")
        def deliver_boxes(task_id):
            return {"item": "boxes"}

        @app.task(signal="labels")
        def deliver_labels(task_id):
            return {"item": "labels"}

        def script(context):
            context.spawn(order(0))
            yield context.env.timeout(5)
            context.spawn(deliver_boxes(0))
            context.spawn(deliver_labels(0))

        app.add_process(script)
        app.run(until=10)
        return seen
    ```

=== "Low-level"

    ```python title="docs/snippets/guides/wait_for_one_or_all_low_level.py:tie"
    def two_at_once() -> dict:
        """Two signals fire at the same instant: both branches are done."""
        env = DynamicRealtimeEnvironment(factor=0)
        boxes, labels = Signal(env, "boxes"), Signal(env, "labels")
        seen = {}

        def order():
            branches = {"boxes": boxes.wait(), "labels": labels.wait()}
            done = yield env.any_of(list(branches.values()))
            seen.update({name: event in done for name, event in branches.items()})

        def deliver():
            yield env.timeout(5)
            boxes.fire({"item": "boxes"})
            labels.fire({"item": "labels"})

        env.process(order())
        env.process(deliver())
        env.run(until=10)
        env.teardown()
        return seen
    ```

The record says `{"boxes": true, "labels": true}`. So do not conclude from `labels.done` that the boxes are missing. Ask for the branch that you need.

### Wait for All

An `all` group ends when everything has happened. **If one part fails, the wait fails at once**, and so does the task. Here an order needs a restock and an inspection of 4 seconds. The restock at 2 seconds is broken:

=== "YAML"

    ```yaml title="docs/snippets/yaml/wait_all.yaml:all"
    simulation: {sim_id: Shop, factor: 0}

    signals: [restocked]

    services:
      inspecting: {dist: constant, value: 4}

    arrivals:
      orders: {initial: 1, spawn: order}
      restocks:
        dist: constant
        value: 1
        first_at: 2
        max_events: 1
        attributes: {broken: 1}
        spawn: restock

    tasks:
      order:
        wait:
          all:
            stock: {signal: restocked}
            check: {task: inspect}
        payload: {event_type: resumed}
      inspect:
        service: inspecting
        payload: {event_type: inspected}
      restock:
        signal: restocked
        fail: attr.broken == 1
        fail_reason: broken delivery
        payload: {boxes: 6}

    run: {until: 10, on_unhandled_failure: continue}
    ```

=== "Builder"

    ```python title="docs/snippets/guides/wait_for_one_or_all.py:all"
    def all_with_a_failure() -> list:
        """(time, task, status) of the order and its inspection: the restock fails at 2,
        the order fails at once, and the inspection, still running, ends at 4."""
        app, capture = _shop()
        app.add_signal("restocked")
        app.add_service("inspecting", dist="constant", value=4)

        @app.task(
            wait=Wait(
                all={"stock": Wait(signal="restocked"), "check": Wait(task="inspect")}
            )
        )
        def order(task_id):
            return {"event_type": "resumed"}

        @app.task(service_id="inspecting")
        def inspect(task_id):
            return {"event_type": "inspected"}

        @app.task(
            signal="restocked", fail="attr.broken == 1", fail_reason="broken delivery"
        )
        def restock(task_id):
            return {"boxes": 6}

        def script(context):
            context.spawn(order(0))
            yield context.env.timeout(2)
            delivery = Entity("restocks-1", "restocks", {"broken": 1})
            context.spawn(restock(0, entity=delivery))

        app.add_process(script)
        app.run(until=10, on_unhandled_failure="continue")
        return [
            (e["sim_ts"], e["task"], e["value"].get("status", "finished"))
            for e in capture.events
            if e["task"] in ("order", "inspect") and e["value"].get("status") != "started"
        ]
    ```

=== "Low-level"

    ```python title="docs/snippets/guides/wait_for_one_or_all_low_level.py:all"
    def all_with_a_failure() -> list:
        """(time, task, status) of the order and its inspection: the restock fails at 2,
        the order fails at once, and the inspection, still running, ends at 4."""
        env = DynamicRealtimeEnvironment(factor=0)
        restocked = Signal(env, "restocked")
        seen = []

        def inspect():
            yield env.timeout(4)
            seen.append((env.now, "inspect", "finished"))

        def order():
            seen.append((env.now, "order", "queued"))
            try:
                yield env.all_of([restocked.wait(), env.process(inspect())])
            except SignalFailed:
                # A failed branch fails the AllOf at once; the inspection runs on
                seen.append((env.now, "order", "failed"))

        def restock():
            yield env.timeout(2)
            restocked.fail("broken delivery")

        env.process(order())
        env.process(restock())
        env.run(until=10)
        env.teardown()
        return seen
    ```

The order fails at 2 seconds. The inspection had started, so it goes on to 4.

What happens next is up to you. Name a task in `on_fail`, and the order goes there. It can read what went wrong as `upstream.reason`. Without `on_fail`, the order ends.

A failure that nobody handles stops the whole run. Here nobody handles the broken restock, so the model says `on_unhandled_failure: continue`. A low-level process catches `SignalFailed` instead.

**Do you need two workers at once?** Then this is not the way. A wait for signals or times holds nobody, so somebody else can take the first worker while you wait for the second. List both on the task: `resource: [picker, bench]`. [Hold Several Resources](../../user-guide/resources/several-resources.md#take-two-at-once-or-hand-one-on) explains it.

### Nest Any and All

A group can be a part of another group. This order needs its invoice, and either two boxes or 5 seconds of patience:

=== "YAML"

    ```yaml title="docs/snippets/yaml/wait_groups.yaml:nested"
    # Go on once the invoice is printed and either two boxes are taken or 5 seconds pass
    wait:
      all:
        invoice: {timeout: 4 s}
        either:
          any:
            boxes:
              get: {container: boxes, amount: 2}
            limit: {timeout: 5 s}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/wait_groups.py:nested"
    @app.task(
        # Go on once the invoice is printed and either two boxes are taken or 5 seconds
        # pass
        wait=Wait(
            all={
                "invoice": Wait(timeout=4),
                "either": Wait(
                    any={
                        "boxes": Wait(get=Transfer(container="boxes", amount=2)),
                        "limit": Wait(timeout=5),
                    }
                ),
            }
        ),
        next="inspect",
    )
    def ship(task_id):
        return {"event_type": "shipped"}
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/wait_groups_low_level.py:nested"
    def ship(env):
        """Go on once the invoice is printed and either two boxes are taken or 5 seconds
        pass."""
        invoice = env.timeout(4)
        taken = boxes.get(2)
        limit = env.timeout(5)
        yield (taken | limit) & invoice
        if not taken.triggered:
            taken.cancel()  # or the order would still take two boxes later
    ```

Every name is used once, also in the inner groups. `wait.either.done` tells whether the inner group is done.

### Wait for Some of Them

Two of three answers are enough? `at_least` counts them:

=== "YAML"

    ```yaml title="docs/snippets/yaml/wait_groups.yaml:at-least"
    # Go on once two of the three checks have answered
    wait:
      at_least: 2
      of:
        stock: {timeout: 1 s}
        payment: {timeout: 3 s}
        address: {timeout: 6 s}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/wait_groups.py:at-least"
    @app.task(
        # Go on once two of the three checks have answered
        wait=Wait(
            at_least=2,
            of={
                "stock": Wait(timeout=1),
                "payment": Wait(timeout=3),
                "address": Wait(timeout=6),
            },
        ),
        next="reserve",
    )
    def approve(task_id):
        return {"event_type": "approved"}
    ```

=== "Low-level"

    `Condition` comes from `simpy.events`. Its function gets the events and how many of them are done:

    ```python title="docs/snippets/pages/wait_groups_low_level.py:at-least"
    def approve(env):
        """Go on once two of the three checks have answered."""
        checks = [env.timeout(1), env.timeout(3), env.timeout(6)]
        yield Condition(env, lambda events, count: count >= 2, checks)
    ```

Sometimes it matters which ones. `when` takes an expression. This order needs two answers, and the stock must be one of them:

=== "YAML"

    ```yaml title="docs/snippets/yaml/wait_when.yaml:when"
    # Go on when the expression holds, read each time a branch is processed
    wait:
      when: done_count >= 2 and wait.stock.done
      of:
        stock: {timeout: 1 s}
        payment: {timeout: 3 s}
        address: {timeout: 6 s}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/wait_when.py:when"
    @app.task(
        # Go on when the expression holds, read each time a branch is processed
        wait=Wait(
            when="done_count >= 2 and wait.stock.done",
            of={
                "stock": Wait(timeout=1),
                "payment": Wait(timeout=3),
                "address": Wait(timeout=6),
            },
        )
    )
    def approve(task_id):
        return APPROVED
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/wait_groups_low_level.py:when"
    def approve_with_stock(env):
        """Go on with two answers, the stock among them."""
        stock, payment, address = env.timeout(1), env.timeout(3), env.timeout(6)

        def enough(events, count):
            return count >= 2 and stock.processed

        yield Condition(env, enough, [stock, payment, address])
    ```

The answers come at 1, 3 and 6 seconds, so the wait ends at 3.

### Wait for a Unit, an Item or Room

A part of a group can also be a worker (`request`), an item to take (`get`) or an item to put away (`put`). So an order can give up on a worker and go on without one. This one waits up to 30 seconds for a packer. If it gets one, it keeps them until it is packed:

=== "YAML"

    ```yaml title="docs/snippets/yaml/wait_groups.yaml:request"
    # A packer asked for with priority 1 and without taking the unit from another order,
    # or give up after 30 seconds; a packer won is held through packing
    wait:
      any:
        unit:
          request: {resource: packers, priority: 1, preempt: false}
        limit: {timeout: 30 s}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/wait_groups.py:request"
    @app.task(
        service_id="packing",
        # A packer asked for with priority 1 and without taking the unit from another
        # order, or give up after 30 seconds; a packer won is held through packing
        wait=Wait(
            any={
                "unit": Wait(
                    request=Request(resource="packers", priority=1, preempt=False)
                ),
                "limit": Wait(timeout=30),
            }
        ),
        # Two deliveries start for each packed order
        spawn=Spawn(task="deliver", count=2),
        next="close",
    )
    def pack(task_id):
        return {"event_type": "packed"}
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/wait_groups_low_level.py:request"
    def pack(env):
        """A packer, or give up after 30 seconds; a packer won is held through packing."""
        with packers.request(priority=1, preempt=False) as unit:
            result = yield unit | env.timeout(30)
            if unit not in result:
                unit.cancel()  # or it would still get a packer during the packing
            yield env.timeout(3)  # the packing, with a packer or without one
        # Leaving the block gives the packer back
    ```

This one takes two boxes, or goes on without them:

=== "YAML"

    ```yaml title="docs/snippets/yaml/wait_groups.yaml:get"
    # Two boxes, or go on without them after 5 seconds with the value "no boxes"
    wait:
      any:
        boxes:
          get: {container: boxes, amount: 2}
        limit:
          timeout: {after: 5 s, value: no boxes}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/wait_groups.py:get"
    @app.task(
        # Two boxes, or go on without them after 5 seconds with the value "no boxes"
        wait=Wait(
            any={
                "boxes": Wait(get=Transfer(container="boxes", amount=2)),
                "limit": Wait(timeout=After(after=5, value="no boxes")),
            }
        ),
        next="pack",
    )
    def reserve(task_id):
        return {"event_type": "reserved"}
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/wait_groups_low_level.py:get"
    def reserve(env):
        """Two boxes, or go on without them after 5 seconds."""
        taken = boxes.get(2)
        yield taken | env.timeout(5)
        if not taken.triggered:
            taken.cancel()
    ```

This one waits until there is room on the shelf:

=== "YAML"

    ```yaml title="docs/snippets/yaml/wait_groups.yaml:put"
    # Put the closed order's payload on the shelf, waiting while the shelf is full
    wait:
      put: {store: shelf}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/wait_groups.py:put"
    # Put the closed order's payload on the shelf, waiting while the shelf is full
    @app.task(wait=Wait(put=Transfer(store="shelf")), next="ship")
    def file(task_id):
        return {"event_type": "filed"}
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/wait_groups_low_level.py:put"
    def file(env):
        """Put the order on the shelf, waiting while the shelf is full."""
        yield shelf.put({"event_type": "closed"})
    ```

??? note "Rules for a request, a get and a put in a wait"

    - A `request` that wins holds its unit through the task's service and gives it back when the task ends. `wait.<name>.value` is the request.
    - A `get` that wins has taken its item, and `wait.<name>.value` is that item.
    - A `put` adds the payload of the task before it, or `None` for the first task of a flow.
    - Alone, a `request` is named after its resource, and the others are named `get` and `put`.
    - A `request` that is not granted in time is cancelled and holds nothing.
    - **At the same instant:** a request, get or put that is granted just after the wait has ended does not win. The item of the `get` is lost. The unit of the `request` stays with the task until the task ends.
    - **Interrupted with `on_interrupt: restart`:** a request that has its unit keeps it, and everything else starts again. One that still waits goes to the back of the line, or keeps its place under `resume`. An item that was already taken is used by neither wait, because SimPy cannot put it back.
    - **Order of acquisition:** the requests of a wait come before the task's `resource` list. The requests of an `all`, or of an `at_least` of 2 or more, are made together. A single request in an `any` holds nothing while it waits, so it sets no order. A model whose tasks take two resources in opposite orders logs one WARNING when it is loaded.
    - A task cannot `keep` a resource for a next task that requests the same one in its wait. The model is refused, because the request would wait behind the unit kept for it.

### Wait for Nothing

A group with no parts, such as `{any: {}}`, is done at once, also with a `patience` of 0. This is handy when a program writes the blueprint.

---

## Check the Result

The whole shop uses both kinds. An order waits for a restock or 30 seconds, whichever comes first, and is packed or refunded. A restock waits for all of two things: its delivery, 10 seconds, and a stock count, 20 seconds. Save the form that you use from [Full Files](#full-files) and run it:

=== "YAML"

    ```bash
    desflow run wait_for_one_or_all_example.yaml --stdout > records.jsonl
    grep -oE '"path_id":"Shop.stats.tasks.(pack|refund).finished","value":[0-9]+' records.jsonl | tail -n 2
    grep '"event_type":"restocked"' records.jsonl | grep -oE '"sim_ts":[0-9.]+'
    ```

    The first `grep` keeps the last count of each task, and the second the time of each restock:

    ```text
    "path_id":"Shop.stats.tasks.refund.finished","value":19
    "path_id":"Shop.stats.tasks.pack.finished","value":22
    "sim_ts":80.0
    "sim_ts":140.0
    "sim_ts":200.0
    "sim_ts":260.0
    "sim_ts":320.0
    "sim_ts":380.0
    "sim_ts":440.0
    "sim_ts":500.0
    "sim_ts":560.0
    ```

=== "Builder"

    ```bash
    uv run --no-project --with desflow wait_for_one_or_all_example.py
    ```

    ```text
    {'pack': 22, 'refund': 19, 'restocked_at': [80.0, 140.0, 200.0, 260.0, 320.0, 380.0, 440.0, 500.0, 560.0]}
    ```

=== "Low-level"

    ```bash
    uv run --no-project --with desflow wait_for_one_or_all_example_low_level.py
    ```

    ```text
    {'pack': 22, 'refund': 19, 'restocked_at': [80, 140, 200, 260, 320, 380, 440, 500, 560]}
    ```

In 10 minutes, 22 orders are packed after a restock and 19 are refunded. A delivery starts every minute, and its restock comes 20 seconds later, at 80, 140 and so on: `all` waits for the slower of the two parts.

The shop declares its signal with `once: false`, because it is restocked more than once.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/yaml/wait_for_one_or_all_example.yaml"
        # The Wait for One or All guide: a shop where orders wait for a restock or a time
        # limit, as wait_for_one_or_all_example.py builds it. Run it with:
        # desflow run wait_for_one_or_all_example.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        signals:
          restocked: {once: false}

        arrivals:
          orders: {dist: exponential, rate: 0.1, spawn: order}
          deliveries: {dist: constant, value: 60, spawn: restock}

        services:
          counting: {dist: constant, value: 20}

        tasks:
          # Each order waits for the next restock or 30 seconds, whichever comes first
          order:
            wait:
              any:
                stock: {signal: restocked}
                limit: {timeout: 30}
            payload: {event_type: waited}
            next:
              when:
                - {condition: wait.stock.done, task: pack}
              default: refund
          pack:
            payload: {event_type: packed}
          refund:
            payload: {event_type: refunded}
          # A restock waits for its delivery, 10 seconds, and a stock count, a child flow
          # of 20 seconds; when both are done it finishes and fires restocked
          restock:
            wait:
              all:
                delivery: {timeout: 10}
                count: {task: count_stock}
            signal: restocked
            payload: {event_type: restocked}
          count_stock:
            service: counting
            payload: {event_type: counted}

        stats: basic

        run: {until: 10 min}
        ```

    === "Builder"

        ```python title="docs/snippets/guides/wait_for_one_or_all_example.py"
        """Wait for one or all: a shop where orders wait for a restock or a time limit.

        Each order waits for the next restock or 30 seconds, whichever comes first, and is
        packed after a restock or refunded at the limit. A restock waits for both its
        delivery and a stock count, then fires the signal the orders wait for. The script
        runs 10 minutes at factor 0 and prints how many orders were packed and refunded, and
        the times of the restocks: python wait_for_one_or_all_example.py.
        """

        from desflow import Next, Rule, SimulationContext, Wait

        app = (
            SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            .add_arrival("orders", dist="exponential", rate=0.1, spawn="order")
            .add_arrival("deliveries", dist="constant", value=60, spawn="restock")
            .add_service("counting", dist="constant", value=20)
            .add_signal("restocked", once=False)
            .with_stats("basic")
        )


        # Each order waits for the next restock or 30 seconds, whichever comes first
        @app.task(
            wait=Wait(any={"stock": Wait(signal="restocked"), "limit": Wait(timeout=30)}),
            next=Next(
                when=[Rule(condition="wait.stock.done", task="pack")],
                default="refund",
            ),
        )
        def order(task_id):
            return {"event_type": "waited"}


        @app.task()
        def pack(task_id):
            return {"event_type": "packed"}


        @app.task()
        def refund(task_id):
            return {"event_type": "refunded"}


        restocked_at = []  # the time of each restock


        # A restock waits for its delivery, 10 seconds, and a stock count, a child flow of
        # 20 seconds; when both are done it finishes and fires restocked
        @app.task(
            wait=Wait(all={"delivery": Wait(timeout=10), "count": Wait(task="count_stock")}),
            signal="restocked",
        )
        def restock(task_id):
            restocked_at.append(app.env.now)
            return {"event_type": "restocked"}


        @app.task(service_id="counting")
        def count_stock(task_id):
            return {"event_type": "counted"}


        def outcome() -> dict:
            """Runs 10 minutes and returns the orders packed and refunded, and the times of
            the restocks."""
            app.run(until="10 min")
            readings = app.env.stats.readings()
            counts = {
                task: readings[f"Shop.stats.tasks.{task}.finished"]
                for task in ("pack", "refund")
            }
            return {**counts, "restocked_at": restocked_at}


        if __name__ == "__main__":
            print(outcome())
        ```

    === "Low-level"

        ```python title="docs/snippets/guides/wait_for_one_or_all_example_low_level.py"
        """Wait for one or all, low-level API: a shop where orders wait for a restock or a
        time limit.

        The low-level version of wait_for_one_or_all_example.py. Each order waits for the
        next restock or 30 seconds, whichever comes first, and is packed after a restock or
        refunded at the limit. A restock waits for both its delivery and a stock count, then
        fires the signal the orders wait for. The script runs 10 minutes at factor 0 and
        prints how many orders were packed and refunded, and the times of the restocks:
        python wait_for_one_or_all_example_low_level.py.
        """

        import itertools

        from desflow import (
            DistributionConfig,
            DynamicRealtimeEnvironment,
            Sampler,
            SimParameter,
            Signal,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.1)},
        )


        def outcome() -> dict:
            """Runs 10 minutes and returns the orders packed and refunded, and the times of
            the restocks."""
            env = DynamicRealtimeEnvironment(factor=0)
            env.registry.register_sim_parameter(PARAMS)
            restocked = Signal(env, "restocked", once=False)
            counts = {"pack": 0, "refund": 0}
            restocked_at = []  # the time of each restock

            # Each order waits for the next restock or 30 seconds, whichever comes first
            def order():
                stock = restocked.wait()
                done = yield env.any_of([stock, env.timeout(30)])
                counts["pack" if stock in done else "refund"] += 1

            def count_stock():
                yield env.timeout(20)

            # A restock waits for its delivery, 10 seconds, and a stock count, a child
            # process of 20 seconds; when both are done it fires restocked
            def restock():
                yield env.all_of([env.timeout(10), env.process(count_stock())])
                restocked_at.append(env.now)
                restocked.fire()

            def orders(sampler):
                gap = env.registry.get_config("Shop.arrival.orders")
                while True:
                    yield env.timeout(sampler.sample(gap))
                    env.process(order())

            def deliveries():
                for _ in itertools.count():
                    yield env.timeout(60)
                    env.process(restock())

            env.process(orders(Sampler(seed=42)))
            env.process(deliveries())
            env.run(until=600)
            env.teardown()
            return {**counts, "restocked_at": restocked_at}


        if __name__ == "__main__":
            print(outcome())
        ```

??? example "One script for every step"

    === "YAML"

        Each blueprint above is a file of its own.

    === "Builder"

        The script runs the Builder form of every step, and of the three models on [Advanced Waiting](../../user-guide/tasks-and-processes/advanced-waiting.md):

        ```bash
        # With uv
        uv run --no-project --with desflow wait_for_one_or_all.py
        # With pip
        pip install desflow
        python wait_for_one_or_all.py
        ```

        ```text
        restock after 10 s: {'stock': True, 'limit': False}
        restock after 50 s: {'stock': False, 'limit': True}
        two at once: {'boxes': True, 'labels': True}
        all, with a failure: [(0.0, 'order', 'queued'), (2.0, 'order', 'failed'), (4.0, 'inspect', 'finished')]
        suspend and resume: [(5.0, 'truck-1'), (5.0, 'truck-1')]
        two of three boxes: (5.0, [True, True, False])
        the first of three packers: (2.0, [True, False, False], 3.0)
        ```

        ```python title="docs/snippets/guides/wait_for_one_or_all.py"
        """Wait for one or all: a task's wait for the first or for every one of several branches.

        Each function runs one small model and returns what the order saw when its wait ended.
        Run it with: python wait_for_one_or_all.py
        """

        # ruff: noqa: E402

        import asyncio
        import queue


        class Capture:
            """An egress that keeps every event it receives."""

            def __init__(self):
                self.events = []

            async def run(self, egress_queue):
                try:
                    while True:
                        try:
                            batch = egress_queue.get_nowait()
                            self.events += [r for r in batch if r["stream_type"] == "event"]
                        except queue.Empty:
                            await asyncio.sleep(0.005)
                except asyncio.CancelledError:
                    pass


        def _events(task: str, capture: Capture) -> list:
            return [e for e in capture.events if e["task"] == task]


        from desflow import After, Entity, Group, Release, Resume, SimulationContext, Wait


        def _shop():
            app = SimulationContext("Shop", factor=0)
            capture = Capture()
            app.add_egress(capture)
            return app, capture


        def first(gap: float) -> dict:
            """Which branches were done when the order's wait ended."""
            app, capture = _shop()
            app.add_signal("restocked")
            seen = {}

            @app.task(
                wait=Wait(any={"stock": Wait(signal="restocked"), "limit": Wait(timeout=30)})
            )
            def order(task_id, wait):
                # `wait` holds each branch's done, ok and value
                seen.update({name: branch["done"] for name, branch in wait.items()})
                return {"event_type": "resumed"}

            @app.task(signal="restocked")
            def restock(task_id):
                return {"boxes": 6}

            def script(context):
                context.spawn(order(0))
                yield context.env.timeout(gap)
                context.spawn(restock(0))

            app.add_process(script)
            app.run(until=60)
            return seen


        def two_at_once() -> dict:
            """Two signals fire at the same instant: both branches are done."""
            app, capture = _shop()
            app.add_signal("boxes").add_signal("labels")
            seen = {}

            @app.task(
                wait=Wait(any={"boxes": Wait(signal="boxes"), "labels": Wait(signal="labels")})
            )
            def order(task_id, wait):
                seen.update({name: branch["done"] for name, branch in wait.items()})
                return {"event_type": "resumed"}

            @app.task(signal="boxes")
            def deliver_boxes(task_id):
                return {"item": "boxes"}

            @app.task(signal="labels")
            def deliver_labels(task_id):
                return {"item": "labels"}

            def script(context):
                context.spawn(order(0))
                yield context.env.timeout(5)
                context.spawn(deliver_boxes(0))
                context.spawn(deliver_labels(0))

            app.add_process(script)
            app.run(until=10)
            return seen


        def all_with_a_failure() -> list:
            """(time, task, status) of the order and its inspection: the restock fails at 2,
            the order fails at once, and the inspection, still running, ends at 4."""
            app, capture = _shop()
            app.add_signal("restocked")
            app.add_service("inspecting", dist="constant", value=4)

            @app.task(
                wait=Wait(
                    all={"stock": Wait(signal="restocked"), "check": Wait(task="inspect")}
                )
            )
            def order(task_id):
                return {"event_type": "resumed"}

            @app.task(service_id="inspecting")
            def inspect(task_id):
                return {"event_type": "inspected"}

            @app.task(
                signal="restocked", fail="attr.broken == 1", fail_reason="broken delivery"
            )
            def restock(task_id):
                return {"boxes": 6}

            def script(context):
                context.spawn(order(0))
                yield context.env.timeout(2)
                delivery = Entity("restocks-1", "restocks", {"broken": 1})
                context.spawn(restock(0, entity=delivery))

            app.add_process(script)
            app.run(until=10, on_unhandled_failure="continue")
            return [
                (e["sim_ts"], e["task"], e["value"].get("status", "finished"))
                for e in capture.events
                if e["task"] in ("order", "inspect") and e["value"].get("status") != "started"
            ]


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


        def _pool_result(capture: Capture) -> tuple:
            """(time the order is packed, its granted flags, time the next order is packed),
            with None for a record that never comes."""
            packed = [e for e in _events("order", capture) if "granted" in e["value"]]
            late = [e for e in _events("late_order", capture) if "event_type" in e["value"]]
            return (
                packed[0]["sim_ts"],
                packed[0]["value"]["granted"],
                late[0]["sim_ts"] if late else None,
            )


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


        if __name__ == "__main__":
            print("restock after 10 s:", first(10))
            print("restock after 50 s:", first(50))
            print("two at once:", two_at_once())
            print("all, with a failure:", all_with_a_failure())
            print("suspend and resume:", suspend_and_resume())
            print("two of three boxes:", each_of_three())
            print("the first of three packers:", pool_of_requests())
        ```

    === "Low-level"

        The script runs the Low-level form of the same models. The times are whole numbers, because its timeouts are:

        ```bash
        # With uv
        uv run --no-project --with desflow wait_for_one_or_all_low_level.py
        # With pip
        pip install desflow
        python wait_for_one_or_all_low_level.py
        ```

        ```text
        restock after 10 s: {'stock': True, 'limit': False}
        restock after 50 s: {'stock': False, 'limit': True}
        two at once: {'boxes': True, 'labels': True}
        all, with a failure: [(0, 'order', 'queued'), (2, 'order', 'failed'), (4, 'inspect', 'finished')]
        suspend and resume: [(5, 'truck-1'), (5, 'truck-1')]
        two of three boxes: (5, [True, True, False])
        the first of three packers: (2, [True, False, False], 3)
        ```

        ```python title="docs/snippets/guides/wait_for_one_or_all_low_level.py"
        """Wait for one or all, low-level API: SimPy's AnyOf and AllOf with desflow signals.

        The low-level version of wait_for_one_or_all.py. `first(gap)` runs an order that
        waits for a restock signal or 30 seconds, with the restock `gap` seconds later, and
        returns which branches were done. `two_at_once()` fires two signals at the same
        instant. `all_with_a_failure()` waits for a signal and a child process, and the
        signal fails while the child still runs.
        """

        from desflow import DynamicRealtimeEnvironment, Signal, SignalFailed

        # ruff: noqa: E402


        def first(gap: float) -> dict:
            """Which branches were done when the order's wait ended."""
            env = DynamicRealtimeEnvironment(factor=0)
            restocked = Signal(env, "restocked")
            seen = {}

            def order():
                branches = {"stock": restocked.wait(), "limit": env.timeout(30)}
                done = yield env.any_of(list(branches.values()))
                # The value of AnyOf holds the events that had happened
                seen.update({name: event in done for name, event in branches.items()})

            def restock():
                yield env.timeout(gap)
                restocked.fire({"boxes": 6})

            env.process(order())
            env.process(restock())
            env.run(until=60)
            env.teardown()
            return seen


        def two_at_once() -> dict:
            """Two signals fire at the same instant: both branches are done."""
            env = DynamicRealtimeEnvironment(factor=0)
            boxes, labels = Signal(env, "boxes"), Signal(env, "labels")
            seen = {}

            def order():
                branches = {"boxes": boxes.wait(), "labels": labels.wait()}
                done = yield env.any_of(list(branches.values()))
                seen.update({name: event in done for name, event in branches.items()})

            def deliver():
                yield env.timeout(5)
                boxes.fire({"item": "boxes"})
                labels.fire({"item": "labels"})

            env.process(order())
            env.process(deliver())
            env.run(until=10)
            env.teardown()
            return seen


        def all_with_a_failure() -> list:
            """(time, task, status) of the order and its inspection: the restock fails at 2,
            the order fails at once, and the inspection, still running, ends at 4."""
            env = DynamicRealtimeEnvironment(factor=0)
            restocked = Signal(env, "restocked")
            seen = []

            def inspect():
                yield env.timeout(4)
                seen.append((env.now, "inspect", "finished"))

            def order():
                seen.append((env.now, "order", "queued"))
                try:
                    yield env.all_of([restocked.wait(), env.process(inspect())])
                except SignalFailed:
                    # A failed branch fails the AllOf at once; the inspection runs on
                    seen.append((env.now, "order", "failed"))

            def restock():
                yield env.timeout(2)
                restocked.fail("broken delivery")

            env.process(order())
            env.process(restock())
            env.run(until=10)
            env.teardown()
            return seen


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


        if __name__ == "__main__":
            print("restock after 10 s:", first(10))
            print("restock after 50 s:", first(50))
            print("two at once:", two_at_once())
            print("all, with a failure:", all_with_a_failure())
            print("suspend and resume:", suspend_and_resume())
            print("two of three boxes:", each_of_three())
            print("the first of three packers:", pool_of_requests())
        ```
