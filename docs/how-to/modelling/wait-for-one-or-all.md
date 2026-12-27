# Wait for One or All

A task can wait for the first of several things, for all of them, or for a number of them. [Signals and Waiting](../../user-guide/tasks-and-processes/signals-and-waiting.md) shows a wait for one thing. This page shows how to wait for several, how to see what ended the wait, and what happens when two things come at the same moment or when one fails.

---

## Before You Start

- [Waiting for a Signal](../../learn/shop-logic/process-interaction.md) introduces signals and a wait with a limit.
- [Signals and Waiting](../../user-guide/tasks-and-processes/signals-and-waiting.md#wait-conditions) lists what a task can wait for.

Every example is a part of a file that you can save and run. The whole files are in [Full Files](#full-files), under the name of the step.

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

    ```python title="docs/snippets/full/wait-for-one-or-all/wait_first.py:first"
    @app.task(wait=Wait(any={"stock": Wait(signal="restocked"), "limit": Wait(timeout=30)}))
    def order(task_id, wait):
        # `wait` holds each branch's done, ok and value
        done = {name: branch["done"] for name, branch in wait.items()}
        return {"event_type": "resumed", "done": done}


    @app.task(signal="restocked")
    def restock(task_id):
        return {"boxes": 6}
    ```

=== "Low-level"

    ```python title="docs/snippets/full/wait-for-one-or-all/wait_first_low_level.py:first"
    def order(env, restocked):
        branches = {"stock": restocked.wait(), "limit": env.timeout(30)}
        happened = yield env.any_of(list(branches.values()))
        # The value of AnyOf holds the events that had happened
        done = {name: event in happened for name, event in branches.items()}
        env.publish_event("orders-1", {"event_type": "resumed", "done": done}, task="order")


    def restock(env, restocked, at):
        yield env.timeout(at)
        restocked.fire({"boxes": 6})
        env.publish_event("restocks-1", {"boxes": 6}, task="restock")
    ```

Run it with a restock in time, and with one that is too late:

=== "YAML"

    ```bash
    desflow run wait_first.yaml --sample 5
    desflow run wait_first.yaml --sample 5 --var RESTOCK_AT=50
    ```

=== "Builder"

    ```bash
    python wait_first.py
    RESTOCK_AT=50 python wait_first.py
    ```

=== "Low-level"

    ```bash
    python wait_first_low_level.py
    RESTOCK_AT=50 python wait_first_low_level.py
    ```

The first time, `done` is `{"stock": true, "limit": false}`: the restock came first. The second time it is `{"stock": false, "limit": true}`: the 30 seconds were over.

To send the order to different tasks, use the same names in a condition: `condition: wait.stock.done`. The [whole shop](#check-the-result) below does so.

The other branches are dropped: a signal or a time limit has no effect later. A child flow that lost goes on to its end, because that work has started.

### Read Both Branches When They Tie

Boxes and labels are delivered at the same second, and both ended the wait:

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

    ```python title="docs/snippets/full/wait-for-one-or-all/wait_tie.py:tie"
    @app.task(
        wait=Wait(any={"boxes": Wait(signal="boxes"), "labels": Wait(signal="labels")})
    )
    def order(task_id, wait):
        done = {name: branch["done"] for name, branch in wait.items()}
        return {"event_type": "resumed", "done": done}


    @app.task(signal="boxes")
    def deliver_boxes(task_id):
        return {"item": "boxes"}


    @app.task(signal="labels")
    def deliver_labels(task_id):
        return {"item": "labels"}
    ```

=== "Low-level"

    ```python title="docs/snippets/full/wait-for-one-or-all/wait_tie_low_level.py:tie"
    def order(env, boxes, labels):
        branches = {"boxes": boxes.wait(), "labels": labels.wait()}
        happened = yield env.any_of(list(branches.values()))
        done = {name: event in happened for name, event in branches.items()}
        env.publish_event("orders-1", {"event_type": "resumed", "done": done}, task="order")


    def deliver(env, boxes, labels):
        yield env.timeout(5)
        boxes.fire({"item": "boxes"})
        labels.fire({"item": "labels"})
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

    ```python title="docs/snippets/full/wait-for-one-or-all/wait_all.py:all"
    @app.task(
        wait=Wait(all={"stock": Wait(signal="restocked"), "check": Wait(task="inspect")})
    )
    def order(task_id):
        return {"event_type": "resumed"}


    @app.task(service_id="inspecting")
    def inspect(task_id):
        return {"event_type": "inspected"}


    @app.task(signal="restocked", fail="attr.broken == 1", fail_reason="broken delivery")
    def restock(task_id):
        return {"boxes": 6}
    ```

=== "Low-level"

    ```python title="docs/snippets/full/wait-for-one-or-all/wait_all_low_level.py:all"
    def inspect(env):
        yield env.timeout(4)
        env.publish_event("orders-1", {"event_type": "inspected"}, task="inspect")


    def order(env, restocked):
        try:
            yield env.all_of([restocked.wait(), env.process(inspect(env))])
        except SignalFailed:
            # A failed branch fails the AllOf at once; the inspection runs on
            value = {"status": "failed", "reason": "broken delivery"}
            env.publish_event("orders-1", value, task="order")
        else:
            env.publish_event("orders-1", {"event_type": "resumed"}, task="order")


    def restock(env, restocked):
        yield env.timeout(2)
        restocked.fail("broken delivery")
    ```

The order fails at 2 seconds. The inspection had started, so it goes on to 4.

With a task in `on_fail`, the order goes there. That task reads the reason as `upstream.reason`. Without `on_fail`, the order ends.

A failure that nobody handles stops the whole run. Here nobody handles the broken restock, so the model says `on_unhandled_failure: continue`. A low-level process catches `SignalFailed` instead.

**For two resources at once,** list both on the task. A wait for signals or times holds no unit, so another order can take the first while this one waits for the second: `resource: [picker, bench]`. [Hold Several Resources](../../user-guide/resources/several-resources.md#request-several-resources) explains it.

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

`at_least` ends the wait after a number of branches, here two of three answers:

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

`when` takes an expression that can name the branches. This order needs two answers, and the stock must be one of them:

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

    ```python title="docs/snippets/full/wait-for-one-or-all/wait_when_low_level.py:when"
    def approve(env):
        """Go on with two answers, the stock among them."""
        stock, payment, address = env.timeout(1), env.timeout(3), env.timeout(6)

        def enough(events, count):
            return count >= 2 and stock.processed

        yield Condition(env, enough, [stock, payment, address])
        value = {"event_type": "approved", "address_done": address.processed}
        env.publish_event("orders-1", value, task="approve")
    ```

The answers come at 1, 3 and 6 seconds, so the wait ends at 3.

### Wait for a Unit, an Item or Room

A part of a group can also be a worker (`request`), an item to take (`get`) or an item to put away (`put`). So an order can stop waiting for a worker and go on without one. This one waits up to 30 seconds for a packer. If it gets one, it keeps them until it is packed:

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
    - **Interrupted with `on_interrupt: restart`:** a request that has its unit keeps it, and everything else starts again. One that still waits goes to the back of the queue, or keeps its place under `resume`. An item that was already taken is used by neither wait, because SimPy cannot put it back.
    - **Order of acquisition:** the requests of a wait come before the task's `resource` list. The requests of an `all`, or of an `at_least` of 2 or more, are made together. A single request in an `any` holds nothing while it waits, so it sets no order. A model whose tasks take two resources in opposite orders logs one WARNING when it is loaded.
    - A task cannot `keep` a resource for a next task that requests the same one in its wait. The model is refused, because the request would wait behind the unit kept for it.

### Wait for Nothing

A group with no parts, such as `{any: {}}`, is done at once, also with a `patience` of 0. This is useful when a program writes the blueprint.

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

??? example "Wait for the First"

    === "YAML"

        ```yaml title="docs/snippets/yaml/wait_first.yaml"
        # The Wait for One or All guide: an order waits for a restock or 30 seconds. Run it
        # with desflow run wait_first.yaml --sample 5, and with --var RESTOCK_AT=50 for a late
        # restock.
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

        ```python title="docs/snippets/full/wait-for-one-or-all/wait_first.py"
        """An order waits for a restock or 30 seconds, whichever comes first.

        wait_first.yaml in the builder. Run it with: python wait_first.py, and with a late
        restock: RESTOCK_AT=50 python wait_first.py
        """

        import os

        from desflow import ConsoleEgress, SimulationContext, Wait

        app = SimulationContext("Shop", factor=0).add_signal("restocked")
        app.add_arrival("orders", gap=float("inf"), initial=1, spawn="order")  # one, at 0
        # One restock, at 10 seconds unless RESTOCK_AT says otherwise
        restock_at = float(os.environ.get("RESTOCK_AT", 10))
        app.add_arrival("restocks", gap=1, first_at=restock_at, max_events=1, spawn="restock")


        @app.task(wait=Wait(any={"stock": Wait(signal="restocked"), "limit": Wait(timeout=30)}))
        def order(task_id, wait):
            # `wait` holds each branch's done, ok and value
            done = {name: branch["done"] for name, branch in wait.items()}
            return {"event_type": "resumed", "done": done}


        @app.task(signal="restocked")
        def restock(task_id):
            return {"boxes": 6}


        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until=60)
        ```

    === "Low-level"

        ```python title="docs/snippets/full/wait-for-one-or-all/wait_first_low_level.py"
        """An order waits for a restock or 30 seconds, whichever comes first.

        wait_first.yaml in the low-level API. Run it with: python wait_first_low_level.py, and
        with a late restock: RESTOCK_AT=50 python wait_first_low_level.py
        """

        import os

        from desflow import ConsoleEgress, Signal, SimulationContext


        def order(env, restocked):
            branches = {"stock": restocked.wait(), "limit": env.timeout(30)}
            happened = yield env.any_of(list(branches.values()))
            # The value of AnyOf holds the events that had happened
            done = {name: event in happened for name, event in branches.items()}
            env.publish_event("orders-1", {"event_type": "resumed", "done": done}, task="order")


        def restock(env, restocked, at):
            yield env.timeout(at)
            restocked.fire({"boxes": 6})
            env.publish_event("restocks-1", {"boxes": 6}, task="restock")


        def model(env, sampler):
            restocked = Signal(env, "restocked")
            # The restock comes at 10 seconds unless RESTOCK_AT says otherwise
            at = float(os.environ.get("RESTOCK_AT", 10))
            return [
                env.process(order(env, restocked)),
                env.process(restock(env, restocked, at)),
            ]


        app = SimulationContext("Shop", factor=0).add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until=60)
        ```

??? example "Read Both Branches When They Tie"

    === "YAML"

        ```yaml title="docs/snippets/yaml/wait_tie.yaml"
        # The Wait for One or All guide: two signals fire at the same instant, 5 seconds
        # after the order starts to wait. Run it with desflow run wait_tie.yaml --sample 5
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

        ```python title="docs/snippets/full/wait-for-one-or-all/wait_tie.py"
        """Two signals fire at the same instant, 5 seconds after an order starts to wait.

        wait_tie.yaml in the builder. Run it with: python wait_tie.py
        """

        from desflow import ConsoleEgress, SimulationContext, Wait

        app = SimulationContext("Shop", factor=0).add_signal("boxes").add_signal("labels")
        app.add_arrival("orders", gap=float("inf"), initial=1, spawn="order")
        # Both come at 5 seconds
        app.add_arrival(
            "box_deliveries", gap=1, first_at=5, max_events=1, spawn="deliver_boxes"
        )
        app.add_arrival(
            "label_deliveries", gap=1, first_at=5, max_events=1, spawn="deliver_labels"
        )


        @app.task(
            wait=Wait(any={"boxes": Wait(signal="boxes"), "labels": Wait(signal="labels")})
        )
        def order(task_id, wait):
            done = {name: branch["done"] for name, branch in wait.items()}
            return {"event_type": "resumed", "done": done}


        @app.task(signal="boxes")
        def deliver_boxes(task_id):
            return {"item": "boxes"}


        @app.task(signal="labels")
        def deliver_labels(task_id):
            return {"item": "labels"}


        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until=10)
        ```

    === "Low-level"

        ```python title="docs/snippets/full/wait-for-one-or-all/wait_tie_low_level.py"
        """Two signals fire at the same instant, 5 seconds after an order starts to wait.

        wait_tie.yaml in the low-level API. Run it with: python wait_tie_low_level.py
        """

        from desflow import ConsoleEgress, Signal, SimulationContext


        def order(env, boxes, labels):
            branches = {"boxes": boxes.wait(), "labels": labels.wait()}
            happened = yield env.any_of(list(branches.values()))
            done = {name: event in happened for name, event in branches.items()}
            env.publish_event("orders-1", {"event_type": "resumed", "done": done}, task="order")


        def deliver(env, boxes, labels):
            yield env.timeout(5)
            boxes.fire({"item": "boxes"})
            labels.fire({"item": "labels"})


        def model(env, sampler):
            boxes, labels = Signal(env, "boxes"), Signal(env, "labels")
            return [
                env.process(order(env, boxes, labels)),
                env.process(deliver(env, boxes, labels)),
            ]


        app = SimulationContext("Shop", factor=0).add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until=10)
        ```

??? example "Wait for All"

    === "YAML"

        ```yaml title="docs/snippets/yaml/wait_all.yaml"
        # The Wait for One or All guide: an order waits for a restock and an inspection, a
        # child flow of 4 seconds. The restock at 2 seconds is broken, so it fails. Run it with
        # desflow run wait_all.yaml --sample 10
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

        ```python title="docs/snippets/full/wait-for-one-or-all/wait_all.py"
        """An order waits for a restock and an inspection, and the restock is broken.

        wait_all.yaml in the builder. Run it with: python wait_all.py
        """

        from desflow import ConsoleEgress, SimulationContext, Wait

        app = SimulationContext("Shop", factor=0).add_signal("restocked")
        app.add_service("inspecting", dist="constant", value=4)
        app.add_arrival("orders", gap=float("inf"), initial=1, spawn="order")
        app.add_arrival(
            "restocks",
            gap=1,
            first_at=2,
            max_events=1,
            attributes={"broken": 1},
            spawn="restock",
        )


        @app.task(
            wait=Wait(all={"stock": Wait(signal="restocked"), "check": Wait(task="inspect")})
        )
        def order(task_id):
            return {"event_type": "resumed"}


        @app.task(service_id="inspecting")
        def inspect(task_id):
            return {"event_type": "inspected"}


        @app.task(signal="restocked", fail="attr.broken == 1", fail_reason="broken delivery")
        def restock(task_id):
            return {"boxes": 6}


        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until=10, on_unhandled_failure="continue")
        ```

    === "Low-level"

        ```python title="docs/snippets/full/wait-for-one-or-all/wait_all_low_level.py"
        """An order waits for a restock and an inspection, and the restock is broken.

        wait_all.yaml in the low-level API. Run it with: python wait_all_low_level.py
        """

        from desflow import ConsoleEgress, Signal, SignalFailed, SimulationContext


        def inspect(env):
            yield env.timeout(4)
            env.publish_event("orders-1", {"event_type": "inspected"}, task="inspect")


        def order(env, restocked):
            try:
                yield env.all_of([restocked.wait(), env.process(inspect(env))])
            except SignalFailed:
                # A failed branch fails the AllOf at once; the inspection runs on
                value = {"status": "failed", "reason": "broken delivery"}
                env.publish_event("orders-1", value, task="order")
            else:
                env.publish_event("orders-1", {"event_type": "resumed"}, task="order")


        def restock(env, restocked):
            yield env.timeout(2)
            restocked.fail("broken delivery")


        def model(env, sampler):
            restocked = Signal(env, "restocked")
            return [env.process(order(env, restocked)), env.process(restock(env, restocked))]


        app = SimulationContext("Shop", factor=0).add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until=10)
        ```

??? example "Wait for Some of Them"

    === "YAML"

        ```yaml title="docs/snippets/yaml/wait_when.yaml"
        # The Wait for One or All guide: an order goes on once two of three checks have
        # answered, which a `when` wait reads as done_count >= 2. Run it with:
        # desflow run wait_when.yaml --stdout
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        arrivals:
          orders: {initial: 1, spawn: approve}

        tasks:
          approve:
            # Go on when the expression holds, read each time a branch is processed
            wait:
              when: done_count >= 2 and wait.stock.done
              of:
                stock: {timeout: 1 s}
                payment: {timeout: 3 s}
                address: {timeout: 6 s}
            payload:
              event_type: approved
              address_done: {gen: expr, expr: wait.address.done}

        run: {until: 30}
        ```

    === "Builder"

        ```python title="docs/snippets/pages/wait_when.py"
        """wait_when.yaml in the builder: an order goes on with two answers, the stock among them."""

        from desflow import ConsoleEgress, SimulationContext, Wait
        from desflow.values import Template

        app = (
            SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            .add_egress(ConsoleEgress())
            .add_arrival("orders", gap=float("inf"), initial=1, spawn="approve")
        )

        APPROVED = Template(
            {
                "event_type": "approved",
                "address_done": {"gen": "expr", "expr": "wait.address.done"},
            },
            name="tasks.approve",
        )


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


        if __name__ == "__main__":
            app.run(until=30)
        ```

    === "Low-level"

        ```python title="docs/snippets/full/wait-for-one-or-all/wait_when_low_level.py"
        """An order goes on with two answers of three, the stock among them.

        wait_when.yaml in the low-level API. Run it with: python wait_when_low_level.py
        """

        from simpy.events import Condition

        from desflow import ConsoleEgress, SimulationContext


        def approve(env):
            """Go on with two answers, the stock among them."""
            stock, payment, address = env.timeout(1), env.timeout(3), env.timeout(6)

            def enough(events, count):
                return count >= 2 and stock.processed

            yield Condition(env, enough, [stock, payment, address])
            value = {"event_type": "approved", "address_done": address.processed}
            env.publish_event("orders-1", value, task="approve")


        def model(env, sampler):
            return [env.process(approve(env))]


        app = SimulationContext("Shop", factor=0).add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until=30)
        ```

??? example "Nest Any and All, and Wait for a Unit, an Item or Room"

    === "YAML"

        ```yaml title="docs/snippets/yaml/wait_groups.yaml"
        # The Wait for One or All guide: every kind of wait group, on one order's way.
        # Run it with: desflow run wait_groups.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        resources:
          packers: {current_cap: 1, max_cap: 1, queue: priority}
          vans: {current_cap: 1, max_cap: 1}

        signals:
          second_done: {once: false}

        containers:
          boxes: {current_cap: 50, max_cap: 50, level: 6}

        stores:
          shelf: {current_cap: 100, max_cap: 100}

        services:
          packing: {dist: constant, value: 3 s}
          driving: {dist: constant, value: 20 s}

        arrivals:
          orders: {dist: constant, value: 10 s, spawn: print}

        tasks:
          print:
            # Go on once both the label and the invoice are printed
            wait:
              all:
                label: {timeout: 2 s}
                invoice: {timeout: 4 s}
            payload: {event_type: printed}
            next: approve
          approve:
            # Go on once two of the three checks have answered
            wait:
              at_least: 2
              of:
                stock: {timeout: 1 s}
                payment: {timeout: 3 s}
                address: {timeout: 6 s}
            payload: {event_type: approved}
            next: reserve
          reserve:
            # Two boxes, or go on without them after 5 seconds with the value "no boxes"
            wait:
              any:
                boxes:
                  get: {container: boxes, amount: 2}
                limit:
                  timeout: {after: 5 s, value: no boxes}
            payload: {event_type: reserved}
            next: pack
          pack:
            # A packer asked for with priority 1 and without taking the unit from another order,
            # or give up after 30 seconds; a packer won is held through packing
            wait:
              any:
                unit:
                  request: {resource: packers, priority: 1, preempt: false}
                limit: {timeout: 30 s}
            service: packing
            payload: {event_type: packed}
            # Two deliveries start for each packed order
            spawn: {task: deliver, count: 2}
            next: close
          deliver:
            service: driving
            resource: vans
            payload: {event_type: delivered}
          close:
            # Wait until every flow of the deliver task has ended, unless it has left with the
            # van
            wait:
              running: {task: deliver, where: process.target != 'service', whole_flow: true}
            payload: {event_type: closed}
            next: file
          file:
            # Put the closed order's payload on the shelf, waiting while the shelf is full
            wait:
              put: {store: shelf}
            payload: {event_type: filed}
            next: ship
          ship:
            # Go on once the invoice is printed and either two boxes are taken or 5 seconds pass
            wait:
              all:
                invoice: {timeout: 4 s}
                either:
                  any:
                    boxes:
                      get: {container: boxes, amount: 2}
                    limit: {timeout: 5 s}
            payload: {event_type: shipped}
            next: inspect
          inspect:
            # Pack three boxes and go on when two are done; the group reads only done_count
            wait:
              all:
                boxes:
                  each: [2, 5, 9]
                  group: {when: done_count >= 2}
                  branch:
                    timeout: {after: each.value}
            payload: {event_type: inspected}
            next: sort
          sort:
            # Start a child flow of label_box for this entity, with the box number as arg.box
            wait:
              any:
                child:
                  task: label_box
                  args: {box: 7}
                limit: {timeout: 30 s}
            payload: {event_type: sorted}
            next: stage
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
            service: packing
            on_interrupt: abandon
            on_interrupt_next: box_stopped
            payload:
              event_type: box_labelled
              box: {gen: expr, expr: arg.box}
          box_stopped:
            payload:
              event_type: box_stopped
              box: {gen: expr, expr: arg.box}

        egress:
          - {type: Console}

        run: {until: 5 min}
        ```

    === "Builder"

        ```python title="docs/snippets/pages/wait_groups.py"
        """wait_groups.yaml in the builder: every kind of wait group, on one order's way.

        tests/docs checks that it publishes the same records as the blueprint.
        """

        from desflow import (
            After,
            Cancel,
            ConsoleEgress,
            Fire,
            Group,
            Interrupt,
            Listen,
            On,
            Release,
            Request,
            Running,
            SimulationContext,
            Spawn,
            Transfer,
            Wait,
        )
        from desflow.values import Template

        app = (
            SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            .add_egress(ConsoleEgress())
            .add_resource("packers", current_cap=1, max_cap=1, queue="priority")
            .add_resource("vans", current_cap=1, max_cap=1)
            .add_signal("second_done", once=False)
            .add_container("boxes", current_cap=50, max_cap=50, level=6)
            .add_store("shelf", current_cap=100, max_cap=100)
            .add_service("packing", dist="constant", value=3)
            .add_service("driving", dist="constant", value=20)
            .add_arrival("orders", dist="constant", value=10, spawn="print")
        )


        @app.task(
            name="print",
            wait=Wait(all={"label": Wait(timeout=2), "invoice": Wait(timeout=4)}),
            next="approve",
        )
        def print_papers(task_id):
            return {"event_type": "printed"}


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


        @app.task(service_id="driving", resource_id="vans")
        def deliver(task_id):
            return {"event_type": "delivered"}


        @app.task(
            # Wait until every flow of the deliver task has ended, unless it has left with
            # the van
            wait=Wait(
                running=Running(
                    task="deliver",
                    where="process.target != 'service'",
                    whole_flow=True,
                )
            ),
            next="file",
        )
        def close(task_id):
            return {"event_type": "closed"}


        # Put the closed order's payload on the shelf, waiting while the shelf is full
        @app.task(wait=Wait(put=Transfer(store="shelf")), next="ship")
        def file(task_id):
            return {"event_type": "filed"}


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


        @app.task(
            wait=Wait(
                all={
                    "boxes": Wait(
                        each=[2, 5, 9],
                        group=Group(when="done_count >= 2"),
                        branch=Wait(timeout=After(after="each.value")),
                    )
                }
            ),
            next="sort",
        )
        def inspect(task_id):
            return {"event_type": "inspected"}


        @app.task(
            # Start a child flow of label_box for this entity, with the box number as arg.box
            wait=Wait(
                any={
                    "child": Wait(task="label_box", args={"box": 7}),
                    "limit": Wait(timeout=30),
                }
            ),
            next="stage",
        )
        def sort(task_id):
            return {"event_type": "sorted"}


        BOX = {"gen": "expr", "expr": "each.index"}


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


        @app.task(service_id="packing", on_interrupt="abandon", on_interrupt_next="box_stopped")
        def label_box(task_id):
            return LABELLED


        @app.task()
        def box_stopped(task_id):
            return STOPPED


        if __name__ == "__main__":
            app.run(until=300)
        ```

    === "Low-level"

        ```python title="docs/snippets/pages/wait_groups_low_level.py"
        """The wait groups of wait_groups.yaml and wait_when.yaml, low-level.

        Each function is the wait of one task. The script runs them one after the other and
        checks when each goes on.
        """

        from simpy.events import Condition

        from desflow import (
            CapacityConfig,
            ContainerConfig,
            DynamicContainer,
            DynamicRealtimeEnvironment,
            DynamicResource,
            DynamicStore,
            SimParameter,
        )

        env = DynamicRealtimeEnvironment(factor=0)
        env.registry.register_sim_parameter(
            SimParameter(
                sim_id="Shop",
                resources={"packers": CapacityConfig(current_cap=1, max_cap=1)},
                containers={"boxes": ContainerConfig(current_cap=50, max_cap=50, level=2)},
                stores={"shelf": CapacityConfig(current_cap=100, max_cap=100)},
            )
        )
        packers = DynamicResource(env, "Shop", "packers")
        boxes = DynamicContainer(env, "Shop", "boxes")
        shelf = DynamicStore(env, "Shop", "shelf")


        def ship(env):
            """Go on once the invoice is printed and either two boxes are taken or 5 seconds
            pass."""
            invoice = env.timeout(4)
            taken = boxes.get(2)
            limit = env.timeout(5)
            yield (taken | limit) & invoice
            if not taken.triggered:
                taken.cancel()  # or the order would still take two boxes later


        def approve(env):
            """Go on once two of the three checks have answered."""
            checks = [env.timeout(1), env.timeout(3), env.timeout(6)]
            yield Condition(env, lambda events, count: count >= 2, checks)


        def approve_with_stock(env):
            """Go on with two answers, the stock among them."""
            stock, payment, address = env.timeout(1), env.timeout(3), env.timeout(6)

            def enough(events, count):
                return count >= 2 and stock.processed

            yield Condition(env, enough, [stock, payment, address])


        def pack(env):
            """A packer, or give up after 30 seconds; a packer won is held through packing."""
            with packers.request(priority=1, preempt=False) as unit:
                result = yield unit | env.timeout(30)
                if unit not in result:
                    unit.cancel()  # or it would still get a packer during the packing
                yield env.timeout(3)  # the packing, with a packer or without one
            # Leaving the block gives the packer back


        def reserve(env):
            """Two boxes, or go on without them after 5 seconds."""
            taken = boxes.get(2)
            yield taken | env.timeout(5)
            if not taken.triggered:
                taken.cancel()


        def file(env):
            """Put the order on the shelf, waiting while the shelf is full."""
            yield shelf.put({"event_type": "closed"})


        def label_box(env, box):
            """Labels one box; its number is an argument."""
            yield env.timeout(3)
            return {"event_type": "box_labelled", "box": box}


        def sort(env):
            """Wait for the label of box 7, for 30 seconds at most."""
            child = env.process(label_box(env, box=7))
            yield child | env.timeout(30)
            if child.triggered:
                print(child.value)  # {'event_type': 'box_labelled', 'box': 7}


        def weigh(env, args):
            yield env.timeout(20)
            args["weight"] = 3


        def price(env, args):
            yield env.timeout(30)
            args["amount"] = 45


        def check_order(env):
            """Both children write into one dictionary, which the order reads after them."""
            args = {}
            yield env.process(weigh(env, args)) & env.process(price(env, args))
            print({"event_type": "packed", **args})


        def deliver(env):
            yield env.timeout(20)


        deliveries = []


        def packed(env):
            """Two deliveries start for each packed order, and nobody waits for them."""
            yield env.timeout(3)  # the packing
            deliveries.extend(env.process(deliver(env)) for _ in range(2))


        def close(env):
            """Wait until every delivery that still runs has ended."""
            yield env.all_of([one for one in deliveries if one.is_alive])


        if __name__ == "__main__":
            for wait, lasts in [
                (ship, 4),  # the first two boxes are there at once, so the invoice decides
                (approve, 3),
                (approve_with_stock, 3),
                (pack, 3),
                (reserve, 5),  # no box is left
                (file, 0),
                (sort, 3),
                (check_order, 30),
                (packed, 3),
                (close, 20),
            ]:
                start = env.now
                env.run(until=env.process(wait(env)))
                assert env.now - start == lasts, wait.__name__
            env.teardown()
        ```

??? example "Check the Result"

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
