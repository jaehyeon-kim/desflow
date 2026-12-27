# Task Flow, Routing and Rework

Most work takes more than one step. An order is checked, perhaps wrapped as a gift, packed, sometimes packed again, and shipped. This page shows how to say which task comes next, and how to give an order properties that every task can read.

[A Flow of Tasks](../../learn/shop-logic/flow-of-tasks.md) in the tutorial builds such a flow step by step.

---

## Always the Same Next Task

Name it: `next: pack_order`. The order goes on when the task finishes. A task with no `next` is the last one.

---

## Choose by a Rule

Give a list of conditions. desflow tries them from the top and takes the first that is true. `default` is for all the others:

=== "YAML"

    ```yaml title="docs/snippets/yaml/task_flow.yaml:condition"
    check_order:
      payload: {total: 80}
      # Rules are tried in order; the first match wins. Otherwise, use the default.
      next:
        when:
          - {condition: "level.stock == 0", task: backorder}
          - {condition: "payload.total >= 100 or attr.gift == 1", task: wrap_gift}
        default: pack_order
    ```

=== "Builder"

    ```python title="docs/snippets/pages/task_flow.py:builder-condition"
    # Rules are tried in order; the first match wins. Otherwise, use the default.
    @app.task(
        next=Next(
            when=[
                Rule(condition="level.stock == 0", task="backorder"),
                Rule(
                    condition="payload.total >= 100 or attr.gift == 1",
                    task="wrap_gift",
                ),
            ],
            default="pack_order",
        )
    )
    def check_order(task_id: int):
        return {"total": 80}
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/task_flow.py:low-level-condition"
    # The same rules as next, as a Router; choose() returns the next task's name
    route = Router(
        Next(
            when=[Rule(condition="attr.gift == 1", task="wrap_gift")],
            default="pack_order",
        )
    )
    order = Entity("orders-1", "orders", {"gift": 0})  # key, arrival, attributes
    finished = Upstream(0, order.key, order.attributes, {"total": 80})
    assert route.choose(finished, env=None) == "pack_order"
    ```

    A `Router` takes the same rules as `next`. When a task finishes, its process builds the `Upstream`, asks `route.choose(upstream, env, levels=...)` for the next task's name, and starts that task with the same entity. `env` lets a condition read `registry[...]` and `t`. `levels`, a mapping from store and container names to the objects, lets it read `level.<name>`.

Here an order waits for stock when the shelf is empty, an expensive order or a gift is wrapped, and the rest go straight to packing. **With no `default`, an order that matches nothing leaves.** So "30% are checked and the rest are sent" is one drawn field and one condition: give the payload `needs_check: {gen: boolean, p: 0.3}`, and write `next: {when: [{condition: payload.needs_check, task: check_order}]}`.

A condition can read the result of the task that just finished (`payload.`), the properties of the order (`attr.`), the stock (`level.`) and much more. [Expressions](../../reference/expressions.md#names) lists it all.

---

## Choose at Random

Sometimes you know only how often something happens: one parcel in ten has to be packed again. Give each next task a weight. This is for orders that all go on to some task:

=== "YAML"

    ```yaml title="docs/snippets/yaml/task_flow.yaml:weights" hl_lines="7 8"
    pack_order:
      service: packing
      resource: packers
      get: {container: stock, amount: 1}
      payload: {event_type: order_packed}
      # A task drawn in proportion to its weight: one in ten is packed again
      next:
        weights: {ship_order: 9, pack_order: 1}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/task_flow.py:builder-weights" hl_lines="6"
    # A task drawn in proportion to its weight: one in ten is packed again
    @app.task(
        service_id="packing",
        resource_id="packers",
        get=Transfer(container="stock", amount=1),
        next=Next(weights={"ship_order": 9, "pack_order": 1}),
    )
    def pack_order(task_id: int):
        return {"event_type": "order_packed"}
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/task_flow.py:low-level-weights"
    # Weights draw from a generator: the routing task's own stream, as the builder's do
    rework = Router(Next(weights={"ship_order": 9, "pack_order": 1}))
    rework.rng = Sampler(seed=42).generator("route.pack_order")
    choices = [rework.choose(finished) for _ in range(1000)]
    ```

The weights are 9 and 1, so nine in ten are shipped. They need not add up to 10 or 100.

**Work that comes back adds load.** One order in ten is packed twice, one in a hundred three times, and so on. That is 1 ÷ 0.9 = 1.11 packings for each order, so the packers have 11% more work than there are orders. Count it when you decide how many packers you need.

A weight can also be an expression, such as `pack_order: "attr.rework"`, which is read each time the task finishes. `desflow explain` cannot work out the load of such a flow before the run.

---

## Properties of an Order

Is it a gift? Did it have to wait for stock? Such facts belong to the order and not to one task. They are its **attributes**. The arrival sets them at the start, and a task changes them with `set` when it finishes:

=== "YAML"

    ```yaml title="docs/snippets/yaml/task_flow.yaml:attributes"
    arrivals:
      # Each order starts with these attributes, read as attr.gift
      # An order every 2 s on average (rate 0.5)
      orders:
        dist: exponential
        rate: 0.5
        spawn: check_order
        attributes: {gift: 0}
      # A gift order every 10 s on average (rate 0.1)
      gifts:
        dist: exponential
        rate: 0.1
        spawn: check_order
        attributes: {gift: 1}
    ```

    ```yaml title="docs/snippets/yaml/task_flow.yaml:set"
    # Applied to the order's attributes when the task finishes
    set: {backordered: 1}
    ```

    A task's `attributes` list adds the named attributes to a mapping payload, as `ship_order` does in the full blueprint, [`task_flow.yaml`](https://github.com/jaehyeon-kim/desflow/blob/main/docs/snippets/yaml/task_flow.yaml).

=== "Builder"

    ```python title="docs/snippets/pages/task_flow.py:builder-attributes"
    # Each order starts with these attributes, read as attr.gift
    # An order every 2 s on average (rate 0.5)
    app.add_arrival("orders", dist="exponential", rate=0.5, attributes={"gift": 0})
    # A gift order every 10 s on average (rate 0.1)
    app.add_arrival("gifts", dist="exponential", rate=0.1, attributes={"gift": 1})
    ```

    ```python title="docs/snippets/pages/task_flow.py:builder-set"
    # `set` is applied to the order's attributes when the task finishes
    @app.task(service_id="supplying", set={"backordered": 1}, next="check_order")
    def backorder(task_id: int):
        return {"event_type": "order_backordered"}
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/shop_parts_low_level.py:attributes"
    def check_order(env, order):
        yield env.timeout(1)
        order.attributes["backordered"] = 1  # changed when the task finishes
        env.publish_event(order.key, {"event_type": "checked", **order.attributes})

    # Each order starts with these attributes
    env.process(check_order(env, Entity("orders-1", "orders", {"gift": 0})))
    env.process(check_order(env, Entity("gifts-1", "gifts", {"gift": 1})))
    ```

Attributes are not published on their own. Add them to a record when you want to see them there.

---

## Follow One Order

Every record of an order has the same key, from its first task to its last. The key is the name of the arrival and a number: `gifts-5` is the fifth gift order. These are the records its tasks wrote when they finished:

<!-- records: gift-flow -->
```text
[EVT] {'sim_ts': 33.55388955498106, 'timestamp': '...', 'key': 'gifts-5', 'task': 'check_order', 'instance': 17, 'value': {'total': 80}}
[EVT] {'sim_ts': 36.55388955498106, 'timestamp': '...', 'key': 'gifts-5', 'task': 'wrap_gift', 'instance': 3, 'value': {'event_type': 'gift_wrapped'}}
[EVT] {'sim_ts': 38.05388955498106, 'timestamp': '...', 'key': 'gifts-5', 'task': 'pack_order', 'instance': 12, 'value': {'event_type': 'order_packed'}}
[EVT] {'sim_ts': 39.55388955498106, 'timestamp': '...', 'key': 'gifts-5', 'task': 'pack_order', 'instance': 13, 'value': {'event_type': 'order_packed'}}
[EVT] {'sim_ts': 39.55388955498106, 'timestamp': '...', 'key': 'gifts-5', 'task': 'ship_order', 'instance': 11, 'value': {'event_type': 'order_shipped', 'gift': 1, 'backordered': None}}
```

It was wrapped, packed twice and shipped. It never waited for stock, so `backordered` is `None`.

In Kafka, records with the same key stay in order, so a program that reads them sees the steps of one order as they happened. To choose the key yourself:

=== "YAML"

    Give the arrival a `key`, which is text, a number or a generator:

    ```yaml title="docs/snippets/yaml/shop_forms.yaml:key"
    # Keys ret-00001, ret-00002 instead of returns-1
    returns:
      dist: exponential
      rate: 0.05
      key: {gen: sequence, start: 1, format: "ret-{:05d}"}
      spawn: check_return
    ```

=== "Builder"

    ```python title="docs/snippets/pages/task_flow.py:builder-key"
    # Keys ret-00001, ret-00002 instead of returns-1, from the counter, which starts at 1
    # A return every 20 s on average (rate 0.05)
    app.add_arrival("returns", dist="exponential", rate=0.05, key=lambda n: f"ret-{n:05d}")
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/shop_parts_low_level.py:keys"
    def returns(env, sampler, gap):
        number = 0
        while True:
            yield env.timeout(sampler.sample(gap))
            number += 1
            # ret-00001, ret-00002 instead of returns-1
            env.process(check_order(env, Entity(f"ret-{number:05d}", "returns")))
    ```

---

## Read What the Task Before Did

A task can use the result of the one that sent the order to it. This is its **upstream**:

=== "YAML"

    A blueprint task has no function to declare `upstream`. Its `payload` names the attributes it carries, its generators read the finished task's payload as `{gen: upstream, path: <field>}`, and an expression reads it as `upstream.<field>`. Its `next` conditions read the finished task's payload as `payload.<field>` and the entity's attributes as `attr.<name>`.

=== "Builder"

    ```python title="docs/snippets/pages/task_flow.py:builder-upstream"
    # A function declaring `upstream` receives what the previous task handed on,
    # and `entity` the order itself; a payload includes attributes only when it asks
    @app.task()
    def ship_order(task_id: int, upstream, entity):
        return {
            "event_type": "order_shipped",
            "packed_by": upstream.task_id,  # the instance of pack_order before it
            "gift": entity.attributes.get("gift"),
            "backordered": entity.attributes.get("backordered"),
        }


    # A rule can also be a function of the Upstream, returning a task name or None
    @app.task(next=lambda upstream: "check_order" if upstream.payload["ok"] else None)
    def inspect_return(task_id: int):
        return {"ok": False}
    ```

=== "Low-level"

    A low-level process holds the order and its attributes itself. It can build an `Upstream` and call `Router.choose`, as in [Choose by a Rule](#choose-by-a-rule), or decide the next step in plain Python.

The first task of a flow has no upstream. A task that is reached because the one before failed or the customer gave up can read why, as `upstream.status` and `upstream.reason`.

---

## Good to Know

- **A rule sees what `set` changed.** `set` is applied first and the rules are read after it. The [`on` actions](../tasks-and-processes/actions-on-events.md) run later, so a rule does not see what they change.
- **No time passes between tasks.** The next one starts at the same moment of the simulation. If it needs a packer, it waits in the queue like any other.
- **A loop needs time.** If tasks send an order round and round and none of them takes any time, the clock never moves. desflow stops such a run after 10,000 rounds and names the tasks.
- **Weights must make sense.** A weight below 0, a text, or weights that add up to 0 stop the run.
- **One order has one next task.** To split an order into several, let a task [`spawn`](../tasks-and-processes/signals-and-waiting.md#start-work-and-do-not-wait) others. To put several together, use [`batch`](../../how-to/modelling/serve-entities-together.md).

---

## Example: A Flow of Tasks

In the `flow` example, orders are picked, gift orders are wrapped, one parcel in ten is packed again, and every order is shipped. Wrapping and shipping are timed steps. It needs no Docker service and ends on its own.

=== "YAML"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get flow --api yaml
        cd flow/yaml

        # 3. Find the bottleneck, with no run
        desflow explain flow.yaml

        # 4. Run it
        desflow run flow.yaml
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get flow --api yaml
        cd flow/yaml

        # 3. Find the bottleneck, with no run
        desflow explain flow.yaml

        # 4. Run it
        desflow run flow.yaml
        ```

    ```yaml title="examples/yaml/flow.yaml:routes"
    tasks:
      pick:
        service: picking
        resource: pickers
        payload: {event_type: order_picked}
        # The first rule that holds wins; default catches the rest.
        next:
          when:
            - {condition: "attr.gift == 1", task: wrap}
          default: pack
      wrap:
        # A timed step: a service and no resource, so no queued event and no wait.
        service: wrapping
        payload: {event_type: gift_wrapped}
        # Applied to the entity's attributes when the task finishes.
        set: {wrapped: 1}
        next: pack
      pack:
        service: packing
        resource: packers
        payload: {event_type: order_packed}
        # Drawn from this task's own random sequence: one parcel in ten is packed again.
        next:
          weights: {ship: 9, pack: 1}
    ```

    The whole file is [`examples/yaml/flow.yaml`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/yaml/flow.yaml).

=== "Builder"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get flow --api builder
        cd flow/builder

        # 3. Run it
        uv run --no-project --with desflow flow_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get flow --api builder
        cd flow/builder

        # 3. Run it
        python flow_example.py
        ```

    ```python title="examples/builder/flow_example.py:routes"
    @app.task(
        service_id="picking",
        resource_id="pickers",
        # The first rule that holds wins; default catches the rest
        next=Next(when=[Rule(condition="attr.gift == 1", task="wrap")], default="pack"),
    )
    def pick(task_id, context):
        """Picks the order's items."""
        return {"event_type": "order_picked"}


    # A timed step: a service and no resource, so no queued event and no wait.
    # `set` is applied to the entity's attributes when the task finishes.
    @app.task(service_id="wrapping", set={"wrapped": 1}, next="pack")
    def wrap(task_id, context):
        """Wraps a gift."""
        return {"event_type": "gift_wrapped"}


    # Drawn from this task's own random sequence: one parcel in ten is packed again
    @app.task(
        service_id="packing",
        resource_id="packers",
        next=Next(weights={"ship": 9, "pack": 1}),
    )
    def pack(task_id, context):
        """Packs the order."""
        return {"event_type": "order_packed"}
    ```

    The whole file is [`examples/builder/flow_example.py`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/builder/flow_example.py).

=== "Low-level"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get flow --api low-level
        cd flow/low-level

        # 3. Run it
        uv run --no-project --with desflow flow_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get flow --api low-level
        cd flow/low-level

        # 3. Run it
        python flow_example.py
        ```

    ```python title="examples/low-level/flow_example.py:routes"
    ROUTES = {
        "pick": Router(
            Next(when=[Rule(condition="attr.gift == 1", task="wrap")], default="pack")
        ),
        "wrap": Router("pack"),
        # Weights draw from a generator, set in processes()
        "pack": Router(Next(weights={"ship": 9, "pack": 1})),
        "ship": Router(None),
    }
    SETS = {"wrap": {"wrapped": 1}}
    ```

    The whole file is [`examples/low-level/flow_example.py`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/low-level/flow_example.py).
